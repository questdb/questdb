use super::{version_from_i32, writer_compression_from_i64};
use crate::parquet::error::{fmt_err, ParquetErrorExt, ParquetResult};
use crate::parquet_metadata::convert::RowGroupDedupSort;
use crate::parquet_metadata::jni::reader::JniParquetMetaReader;
use crate::parquet_metadata::types::{SeqTxn, DEDUP_SORT_VERSION_UNSET};
use crate::parquet_write::file::{
    ChunkedWriter, ParquetWriter, DEFAULT_BLOOM_FILTER_FPP, DEFAULT_ROW_GROUP_SIZE,
};
use crate::parquet_write::frames::{FrameAccumulator, PartitionFrameWriter};
use crate::parquet_write::schema::{build_column_infos_from_partition, Column, Partition};
use crate::parquet_write::update::ParquetUpdater;
use qdb_core::col_type::ColumnType;
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::slice;

use crate::allocator::QdbAllocator;
use crate::parquet::io::FromRawFdI32Ext;
use jni::objects::JClass;
use jni::sys::{jboolean, jdouble, jint, jlong};
use jni::JNIEnv;
use parquet2::metadata::{KeyValue, SortingColumn};

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_copyRowGroup(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    rg_index: jint,
    dedup_sort_version: jlong,
    source_parquet_meta_reader: *const JniParquetMetaReader,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.copyRowGroup");
        return err.into_cairo_exception().throw(env);
    }

    let parquet_updater = unsafe { &mut *updater };
    let mut copy = || -> ParquetResult<()> {
        parquet_updater.copy_row_group(rg_index)?;
        // The copy keeps the rows, and with them the keys of the first and last row the source
        // `_pm` holds for the claim.
        let keys = if dedup_sort_version == DEDUP_SORT_VERSION_UNSET
            || source_parquet_meta_reader.is_null()
        {
            None
        } else {
            // SAFETY: Java passes the native reader of the source `_pm`, alive for the call.
            let source = unsafe { &*source_parquet_meta_reader }.reader();
            usize::try_from(rg_index)
                .ok()
                .filter(|&rg| rg < source.row_group_count() as usize)
                .filter(|&rg| {
                    source.footer().row_group_dedup_sort_version(rg).ok()
                        == Some(dedup_sort_version)
                })
                .map(|rg| source.row_group_dedup_sort_keys(rg))
                .transpose()?
                .flatten()
                .map(|(first, last)| (first.to_vec(), last.to_vec()))
        };
        parquet_updater
            .set_last_row_group_dedup_sort(RowGroupDedupSort { version: dedup_sort_version, keys })
    };
    match copy() {
        Ok(_) => (),
        Err(mut err) => {
            err.add_context(format!("could not copy row group {rg_index}"));
            err.add_context("error in PartitionUpdater.copyRowGroup");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_removeRowGroup(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    rg_index: jint,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.removeRowGroup");
        return err.into_cairo_exception().throw(env);
    }

    let parquet_updater = unsafe { &mut *updater };
    if let Err(mut err) = parquet_updater.remove_row_group(rg_index) {
        err.add_context(format!("could not remove row group {rg_index}"));
        err.add_context("error in PartitionUpdater.removeRowGroup");
        err.into_cairo_exception().throw(env)
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_setTargetSchema(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    table_name_ptr: *const u8,
    table_name_len: jint,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_data_ptr: *const i64,
    col_data_len: jlong,
    timestamp_index: jint,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.setTargetSchema");
        return err.into_cairo_exception().throw(env);
    }

    let parquet_updater = unsafe { &mut *updater };

    let mut set_schema = || -> ParquetResult<()> {
        // Reuse the standard partition descriptor format (9 entries per column)
        // but only the name length (offset 0) and packed id/type (offset 1) are
        // read. Data pointers at offsets 3-8 are ignored for schema building
        // because from_raw_data accepts null pointers with zero sizes.
        let partition = create_partition_descriptor(
            table_name_ptr,
            table_name_len,
            col_count,
            col_names_ptr,
            col_names_len,
            col_data_ptr,
            col_data_len,
            0, // row_count = 0 for schema-only
            timestamp_index,
        )?;
        parquet_updater.set_target_schema(&partition)
    };

    match set_schema() {
        Ok(_) => (),
        Err(mut err) => {
            err.add_context("could not set target schema");
            err.add_context("error in PartitionUpdater.setTargetSchema");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_rewriteRowGroupColumns(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    table_name_len: u32,
    table_name_ptr: *const u8,
    row_group_id: jint,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_data_ptr: *const i64,
    col_data_len: jlong,
    timestamp_index: jint,
    row_count: jlong,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.rewriteRowGroupColumns");
        return err.into_cairo_exception().throw(env);
    }
    let parquet_updater = unsafe { &mut *updater };

    let mut rewrite = || -> ParquetResult<()> {
        let partition = create_partition_descriptor(
            table_name_ptr,
            table_name_len as i32,
            col_count,
            col_names_ptr,
            col_names_len,
            col_data_ptr,
            col_data_len,
            row_count,
            timestamp_index,
        )?;
        parquet_updater.rewrite_row_group_columns(row_group_id, &partition)
    };

    match rewrite() {
        Ok(_) => (),
        Err(mut err) => {
            err.add_context(format!(
                "could not rewrite columns in row group {row_group_id}"
            ));
            err.add_context("error in PartitionUpdater.rewriteRowGroupColumns");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_copyRowGroupWithNullColumns(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    rg_index: jint,
    null_col_desc_ptr: *const i64,
    null_col_count: jint,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.copyRowGroupWithNullColumns");
        return err.into_cairo_exception().throw(env);
    }

    let parquet_updater = unsafe { &mut *updater };

    let mut copy = || -> ParquetResult<()> {
        let null_columns: Vec<(usize, ColumnType)> = if null_col_count > 0
            && !null_col_desc_ptr.is_null()
        {
            let desc =
                unsafe { slice::from_raw_parts(null_col_desc_ptr, (null_col_count as usize) * 2) };
            (0..null_col_count as usize)
                .map(|i| {
                    let target_pos = desc[i * 2] as usize;
                    let col_type_raw = desc[i * 2 + 1] as i32;
                    let col_type: ColumnType =
                        (col_type_raw & 0x7FFFFFFF).try_into().map_err(|_| {
                            fmt_err!(InvalidType, "invalid column type {}", col_type_raw)
                        })?;
                    Ok((target_pos, col_type))
                })
                .collect::<ParquetResult<Vec<_>>>()?
        } else {
            vec![]
        };
        parquet_updater.copy_row_group_with_null_columns(rg_index, &null_columns)
    };

    match copy() {
        Ok(_) => (),
        Err(mut err) => {
            err.add_context(format!(
                "could not copy row group {rg_index} with null columns"
            ));
            err.add_context("error in PartitionUpdater.copyRowGroupWithNullColumns");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_create(
    mut env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
    src_path_len: u32,
    src_path_ptr: *const u8,
    reader_fd: i32,
    read_file_size: u64,
    writer_fd: i32,
    write_file_size: u64,
    timestamp_index: jint,
    compression_codec: jlong,
    statistics_enabled: jboolean,
    raw_array_encoding: jboolean,
    row_group_size: jlong,
    data_page_size: jlong,
    bloom_filter_fpp: jdouble,
    min_compression_ratio: jdouble,
    parquet_meta_fd: jint,
    parquet_meta_file_size: jlong,
    append_base: jlong,
    existing_parquet_file_size: jlong,
    seq_txn: jlong,
    byte_stream_split_enabled: jboolean,
) -> *mut ParquetUpdater {
    let env = &mut env;
    let create = || -> ParquetResult<ParquetUpdater> {
        let (reader_file, writer_file, parquet_meta_fd_handle) =
            take_partition_updater_fds(reader_fd, writer_fd, parquet_meta_fd)?;

        let compression_options =
            writer_compression_from_i64(compression_codec).context("CompressionCodec")?;
        // SAFETY: Pointer was passed from Java and points to a valid allocator for the JNI call duration.
        let allocator = unsafe { &*allocator }.clone();

        let statistics_enabled = statistics_enabled != 0;
        let raw_array_encoding = raw_array_encoding != 0;

        let row_group_size = if row_group_size > 0 {
            Some(row_group_size as usize)
        } else {
            None
        };

        let data_page_size = if data_page_size > 0 {
            Some(data_page_size as usize)
        } else {
            None
        };

        let sorting_columns = if timestamp_index != -1 {
            Some(vec![SortingColumn::new(timestamp_index, false, false)])
        } else {
            None
        };

        let mut updater = ParquetUpdater::new(
            allocator,
            reader_file,
            read_file_size,
            writer_file,
            write_file_size,
            sorting_columns,
            statistics_enabled,
            raw_array_encoding,
            compression_options,
            row_group_size,
            data_page_size,
            bloom_filter_fpp,
            min_compression_ratio,
            parquet_meta_fd_handle,
            parquet_meta_file_size as u64,
            append_base as u64,
            existing_parquet_file_size,
            SeqTxn::new(seq_txn),
        )?;
        updater.set_byte_stream_split_enabled(byte_stream_split_enabled != 0);
        Ok(updater)
    };

    match create() {
        Ok(updater) => Box::into_raw(Box::new(updater)),
        Err(mut err) => {
            // SAFETY: JNI caller guarantees a valid pointer to `src_path_len` bytes of path data.
            // The memory remains valid for the JNI call duration.
            let src_path = unsafe { slice::from_raw_parts(src_path_ptr, src_path_len as usize) };
            let src_path = std::str::from_utf8(src_path).unwrap_or("!!invalid path utf8!!");
            err.add_context(format!(
                "could not open parquet file for update from path {src_path}"
            ));
            err.add_context("error in PartitionUpdater.create");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_destroy(
    _env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
) {
    if updater.is_null() {
        return;
    }

    // SAFETY: Pointer was created by `Box::into_raw` in the corresponding create function.
    // Java guarantees a single destroy call and no further use after destroy.
    let _ = unsafe { Box::from_raw(updater) };
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_dropIndexRowMap(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.dropIndexRowMap");
        err.into_cairo_exception().throw::<()>(env);
        return;
    }

    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    // Single-threaded JNI access guarantees no aliasing.
    let parquet_updater = unsafe { &mut *updater };
    parquet_updater.drop_index_row_map();
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_updateFileMetadata(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
) -> jlong {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.updateFileMetadata");
        return err.into_cairo_exception().throw::<jlong>(env);
    }

    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    // Single-threaded JNI access guarantees no aliasing.
    let parquet_updater = unsafe { &mut *updater };
    match parquet_updater.end(None) {
        Ok(file_size) => file_size as jlong,
        Err(mut err) => {
            err.add_context("could not update partition metadata");
            err.add_context("error in PartitionUpdater.updateFileMetadata");
            err.into_cairo_exception().throw::<jlong>(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_getResultUnusedBytes(
    mut env: JNIEnv,
    _class: JClass,
    updater: *const ParquetUpdater,
) -> jlong {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.getResultUnusedBytes");
        return err.into_cairo_exception().throw::<jlong>(env);
    }

    let parquet_updater = unsafe { &*updater };
    parquet_updater.result_unused_bytes() as jlong
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_getResultParquetMetaFileSize(
    mut env: JNIEnv,
    _class: JClass,
    updater: *const ParquetUpdater,
) -> jlong {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.getResultParquetMetaFileSize");
        return err.into_cairo_exception().throw::<jlong>(env);
    }

    let parquet_updater = unsafe { &*updater };
    parquet_updater.result_parquet_meta_size()
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_commitParquetMeta(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    sync: jboolean,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.commitParquetMeta");
        err.into_cairo_exception().throw::<()>(env);
        return;
    }

    let parquet_updater = unsafe { &mut *updater };
    if let Err(mut err) = parquet_updater.commit_parquet_meta(sync != 0) {
        err.add_context("error in PartitionUpdater.commitParquetMeta");
        err.into_cairo_exception().throw::<()>(env);
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_setSourceParquetMeta(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    parquet_meta_ptr: *const u8,
    parquet_meta_file_size: jlong,
) {
    let env = &mut env;
    let set_source_parquet_meta = || -> ParquetResult<()> {
        if updater.is_null() {
            return Err(fmt_err!(InvalidType, "ParquetUpdater pointer is null"));
        }
        if parquet_meta_ptr.is_null() || parquet_meta_file_size <= 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "invalid source _pm [addr={:?}, size={}]",
                parquet_meta_ptr,
                parquet_meta_file_size
            ));
        }
        // SAFETY: Java passes the address of its read-only map of the source _pm and the size of
        // the snapshot it resolved in it, which the map covers, and keeps the map for the call.
        let parquet_meta =
            unsafe { slice::from_raw_parts(parquet_meta_ptr, parquet_meta_file_size as usize) };
        // SAFETY: Pointer was created by `Box::into_raw` in the create function.
        // Single-threaded JNI access guarantees no aliasing.
        unsafe { &mut *updater }
            .set_source_parquet_meta(parquet_meta, parquet_meta_file_size as u64)
    };
    if let Err(mut err) = set_source_parquet_meta() {
        err.add_context("error in PartitionUpdater.setSourceParquetMeta");
        err.into_cairo_exception().throw::<()>(env);
    }
}

fn row_offset_from(row_offset: jlong) -> ParquetResult<usize> {
    usize::try_from(row_offset)
        .map_err(|_| fmt_err!(InvalidLayout, "negative row_offset: {}", row_offset))
}

fn row_count_from(row_count: jlong) -> ParquetResult<usize> {
    usize::try_from(row_count)
        .map_err(|_| fmt_err!(InvalidLayout, "negative row_count: {}", row_count))
}

/// The ids of the dedup key columns Java passes, see `PartitionUpdater.setDedupKeyColumns`.
fn dedup_key_ids_from(ids_ptr: *const jint, count: jint) -> ParquetResult<Vec<i32>> {
    let count = usize::try_from(count)
        .map_err(|_| fmt_err!(InvalidLayout, "negative dedup key count: {}", count))?;
    if count == 0 {
        return Ok(Vec::new());
    }
    if ids_ptr.is_null() {
        return Err(fmt_err!(
            InvalidLayout,
            "null dedup key ids for {} keys",
            count
        ));
    }
    // SAFETY: Java passes `count` ints, alive for the call.
    Ok(unsafe { slice::from_raw_parts(ids_ptr, count) }.to_vec())
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_setDedupKeyColumns(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    ids_ptr: *const jint,
    count: jint,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.setDedupKeyColumns");
        return err.into_cairo_exception().throw(env);
    }
    let parquet_updater = unsafe { &mut *updater };
    match dedup_key_ids_from(ids_ptr, count) {
        Ok(ids) => parquet_updater.set_dedup_key_ids(ids),
        Err(mut err) => {
            err.add_context("error in PartitionUpdater.setDedupKeyColumns");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_isRowGroupRewriteUnchanged(
    mut env: JNIEnv,
    _class: JClass,
    updater: *const ParquetUpdater,
    row_group_lo: jint,
    row_group_hi: jint,
    row_offset: jlong,
) -> jboolean {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.isRowGroupRewriteUnchanged");
        return err.into_cairo_exception().throw(env);
    }
    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    // Single-threaded JNI access guarantees no aliasing.
    let parquet_updater = unsafe { &*updater };
    let is_unchanged = usize::try_from(row_group_lo)
        .ok()
        .zip(usize::try_from(row_group_hi).ok())
        .ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "negative row group index: [{},{}]",
                row_group_lo,
                row_group_hi
            )
        })
        .and_then(|(rg_lo, rg_hi)| {
            parquet_updater.is_row_group_rewrite_unchanged(
                rg_lo,
                rg_hi,
                row_offset_from(row_offset)?,
            )
        });
    match is_unchanged {
        Ok(is_unchanged) => is_unchanged as jboolean,
        Err(mut err) => {
            err.add_context("error in PartitionUpdater.isRowGroupRewriteUnchanged");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_setColumnTopRowLimit(
    mut env: JNIEnv,
    _class: JClass,
    updater: *mut ParquetUpdater,
    limit: jlong,
) {
    let env = &mut env;
    if updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.setColumnTopRowLimit");
        return err.into_cairo_exception().throw(env);
    }
    match usize::try_from(limit) {
        Ok(limit) => {
            // SAFETY: Pointer was created by `Box::into_raw` in the create function.
            // Single-threaded JNI access guarantees no aliasing.
            unsafe { &mut *updater }.set_column_top_row_limit(limit);
        }
        Err(_) => {
            let mut err = fmt_err!(InvalidLayout, "negative column top row limit: {}", limit);
            err.add_context("error in PartitionUpdater.setColumnTopRowLimit");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_updateRowGroup(
    mut env: JNIEnv,
    _class: JClass,
    parquet_updater: *mut ParquetUpdater,
    table_name_len: u32,
    table_name_ptr: *const u8,
    row_group_id: jint,
    row_offset: jlong,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_data_ptr: *const i64,
    col_data_len: jlong,
    timestamp_index: jint,
    row_count: jlong,
    dedup_sort_version: jlong,
) {
    let env = &mut env;
    if parquet_updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.updateRowGroup");
        return err.into_cairo_exception().throw(env);
    }

    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    // Single-threaded JNI access guarantees no aliasing.
    let parquet_updater = unsafe { &mut *parquet_updater };

    let mut update = || -> ParquetResult<()> {
        let partition = create_partition_descriptor(
            table_name_ptr,
            table_name_len as i32,
            col_count,
            col_names_ptr,
            col_names_len,
            col_data_ptr,
            col_data_len,
            row_count,
            timestamp_index,
        )?;
        parquet_updater.replace_row_group(
            &partition,
            row_group_id,
            row_offset_from(row_offset)?,
        )?;
        let sort = parquet_updater.row_group_dedup_sort(
            dedup_sort_version,
            &partition,
            row_count_from(row_count)?,
        )?;
        parquet_updater.set_last_row_group_dedup_sort(sort)
    };

    match update() {
        Ok(_) => (),
        Err(mut err) => {
            // SAFETY: JNI caller guarantees a valid pointer to `table_name_len` bytes of table name data.
            // The memory remains valid for the JNI call duration.
            let table_name =
                unsafe { slice::from_raw_parts(table_name_ptr, table_name_len as usize) };
            let table_name =
                std::str::from_utf8(table_name).unwrap_or("!!invalid table_dir_name utf8!!");
            err.add_context(format!(
                "could not update row group {row_group_id} for table {table_name}"
            ));
            err.add_context("error in PartitionUpdater.updateRowGroup");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionUpdater_insertRowGroup(
    mut env: JNIEnv,
    _class: JClass,
    parquet_updater: *mut ParquetUpdater,
    table_name_len: u32,
    table_name_ptr: *const u8,
    position: jint,
    row_offset: jlong,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_data_ptr: *const i64,
    col_data_len: jlong,
    timestamp_index: jint,
    row_count: jlong,
    dedup_sort_version: jlong,
) {
    let env = &mut env;
    if parquet_updater.is_null() {
        let mut err = fmt_err!(InvalidType, "ParquetUpdater pointer is null");
        err.add_context("error in PartitionUpdater.insertRowGroup");
        return err.into_cairo_exception().throw(env);
    }
    let parquet_updater = unsafe { &mut *parquet_updater };

    let mut insert = || -> ParquetResult<()> {
        let partition = create_partition_descriptor(
            table_name_ptr,
            table_name_len as i32,
            col_count,
            col_names_ptr,
            col_names_len,
            col_data_ptr,
            col_data_len,
            row_count,
            timestamp_index,
        )?;
        parquet_updater.insert_row_group(&partition, position, row_offset_from(row_offset)?)?;
        let sort = parquet_updater.row_group_dedup_sort(
            dedup_sort_version,
            &partition,
            row_count_from(row_count)?,
        )?;
        parquet_updater.set_last_row_group_dedup_sort(sort)
    };

    match insert() {
        Ok(_) => (),
        Err(mut err) => {
            let table_name =
                unsafe { slice::from_raw_parts(table_name_ptr, table_name_len as usize) };
            let table_name =
                std::str::from_utf8(table_name).unwrap_or("!!invalid table_dir_name utf8!!");
            err.add_context(format!(
                "could not insert row group at position {position} for table {table_name}"
            ));
            err.add_context("error in PartitionUpdater.insertRowGroup");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_encodePartition(
    mut env: JNIEnv,
    _class: JClass,
    table_name_ptr: *const u8,
    table_name_size: jint,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_data_ptr: *const i64,
    col_data_len: jlong,
    timestamp_index: jint,
    row_count: jlong,
    dest_path: *const u8,
    dest_path_len: i32,
    compression_codec: jlong,
    statistics_enabled: jboolean,
    raw_array_encoding: jboolean,
    row_group_size: jlong,
    row_group_max_bytes: jlong,
    data_page_size: jlong,
    version: jint,
    bloom_filter_column_indexes: *const jint,
    bloom_filter_column_count: jint,
    bloom_filter_fpp: jdouble,
    min_compression_ratio: jdouble,
    parquet_meta_fd: jint,
    squash_tracker: jlong,
    seq_txn: jlong,
    dedup_sort_version: jlong,
    dedup_key_ids_ptr: *const jint,
    dedup_key_count: jint,
    dedup_sort_checked: jboolean,
    byte_stream_split_enabled: jboolean,
) -> jlong {
    let env = &mut env;
    let encode = || -> ParquetResult<i64> {
        let partition = create_partition_descriptor(
            table_name_ptr,
            table_name_size,
            col_count,
            col_names_ptr,
            col_names_len,
            col_data_ptr,
            col_data_len,
            row_count,
            timestamp_index,
        )?;

        // SAFETY: JNI caller guarantees a valid pointer to `dest_path_len` bytes of path data.
        // The memory is backed by Java and remains valid for the JNI call duration.
        // Java guarantees valid UTF-8 for file paths (validated on creation).
        let dest_path = unsafe {
            std::str::from_utf8_unchecked(slice::from_raw_parts(dest_path, dest_path_len as usize))
        };

        let dest_path = Path::new(&dest_path);
        let compression_options =
            writer_compression_from_i64(compression_codec).context("CompressionCodec")?;

        let statistics_enabled = statistics_enabled != 0;
        let raw_array_encoding = raw_array_encoding != 0;
        let row_group_size = if row_group_size > 0 {
            Some(row_group_size as usize)
        } else {
            None
        };
        if row_group_max_bytes < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "row_group_max_bytes must be non-negative: {row_group_max_bytes}"
            ));
        }
        let row_group_max_bytes = if row_group_max_bytes > 0 {
            Some(row_group_max_bytes as usize)
        } else {
            None
        };
        let data_page_size = if data_page_size > 0 {
            Some(data_page_size as usize)
        } else {
            None
        };
        let version = version_from_i32(version)?;

        let bloom_filter_cols = build_bloom_filter_set(
            bloom_filter_column_indexes,
            bloom_filter_column_count,
            partition.columns.len(),
        )?;

        let file: ParquetResult<_> = File::create(dest_path).map_err(|e| e.into());
        let file = file.with_context(|_| {
            format!("Could not create parquet file for {}", dest_path.display())
        })?;
        let mut file = BufWriter::with_capacity(64 * 1024, file);

        let local_timestamp_index = partition.columns.iter().enumerate().find_map(|(i, c)| {
            if c.designated_timestamp {
                Some(i as i32)
            } else {
                None
            }
        });
        let sorting_columns =
            local_timestamp_index.map(|i| vec![SortingColumn::new(i, false, false)]);
        let seq_txn = SeqTxn::new(seq_txn);

        // Break apart ParquetWriter::finish() to access row groups after writing.
        let writer = ParquetWriter::new(&mut file)
            .with_version(version)
            .with_compression(compression_options)
            .with_statistics(statistics_enabled)
            .with_raw_array_encoding(raw_array_encoding)
            .with_row_group_size(row_group_size)
            .with_row_group_max_bytes(row_group_max_bytes)
            .with_data_page_size(data_page_size)
            .with_sorting_columns(sorting_columns.clone())
            .with_bloom_filter_columns(bloom_filter_cols)
            .with_bloom_filter_fpp(bloom_filter_fpp)
            .with_min_compression_ratio(min_compression_ratio)
            .with_squash_tracker(squash_tracker)
            .with_seq_txn(seq_txn)
            .with_adaptive_byte_stream_split(byte_stream_split_enabled != 0);

        let (schema, additional_meta) = crate::parquet_write::schema::to_parquet_schema(
            &partition,
            raw_array_encoding,
            squash_tracker,
            seq_txn,
        )?;
        let encodings = crate::parquet_write::schema::to_encodings(&partition);
        let compressions = crate::parquet_write::schema::to_compressions(&partition);
        let mut chunked = writer.chunked_with_compressions(schema, encodings, compressions)?;
        if parquet_meta_fd >= 0 {
            chunked.track_chunk_ascii();
        }
        chunked.write_chunk(&partition)?;
        let parquet_file_size = chunked
            .finish(additional_meta)
            .context("ParquetWriter::finish failed")?;

        // Generate _pm from the in-memory thrift row groups.
        if parquet_meta_fd < 0 {
            return Ok(parquet_file_size as i64);
        }

        let footer_offset = chunked.parquet_footer_offset();
        let footer_length = parquet_file_size
            .checked_sub(footer_offset)
            .and_then(|v| v.checked_sub(8))
            .ok_or_else(|| {
                crate::parquet::error::fmt_err!(
                    InvalidLayout,
                    "parquet footer offset {} exceeds file size {}",
                    footer_offset,
                    parquet_file_size
                )
            })? as u32;
        let col_infos = build_column_infos_from_partition(
            &partition,
            chunked.schema().columns(),
            sorting_columns.as_deref(),
        );
        let sorting_col_indices: Vec<u32> = sorting_columns
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .map(|sc| sc.column_idx as u32)
            .collect();

        let designated_ts = partition
            .columns
            .iter()
            .position(|c| c.designated_timestamp)
            .map(|i| i as i32)
            .unwrap_or(-1);

        // Either the caller vouches that every row is in the key order of the dedup version, so every row
        // group is, or each row group checks its own rows.
        let dedup_sorts = if dedup_sort_version == DEDUP_SORT_VERSION_UNSET {
            Vec::new()
        } else {
            let key_ids = dedup_key_ids_from(dedup_key_ids_ptr, dedup_key_count)?;
            let mut sorts = Vec::with_capacity(chunked.row_groups().len());
            let mut row_lo = 0usize;
            for row_group in chunked.row_groups() {
                let row_hi = row_lo + row_group.num_rows.max(0) as usize;
                sorts.push(if dedup_sort_checked != 0 {
                    super::dedup_sort::checked_row_group_dedup_sort(
                        dedup_sort_version,
                        &partition,
                        &key_ids,
                        row_lo,
                        row_hi,
                    )?
                } else {
                    super::dedup_sort::row_group_dedup_sort(
                        dedup_sort_version,
                        &partition,
                        &key_ids,
                        row_lo,
                        row_hi,
                    )?
                });
                row_lo = row_hi;
            }
            sorts
        };
        let (parquet_meta_bytes, _parquet_meta_footer_offset) =
            crate::parquet_metadata::convert::generate_parquet_metadata_with_dedup_sorts(
                &col_infos,
                chunked.row_groups(),
                designated_ts,
                &sorting_col_indices,
                footer_offset,
                footer_length,
                chunked.bloom_bitsets(),
                None, // written from scratch: write order is final order
                0,    // unused_bytes: new file, no dead space
                squash_tracker,
                seq_txn,
                true,
                &dedup_sorts,
                chunked.chunk_ascii(),
            )
            .context("generate_parquet_metadata failed")?;

        // Write to the parquet metadata fd. ManuallyDrop ensures Rust never
        // closes the fd — Java owns it.
        let mut parquet_meta_file: std::mem::ManuallyDrop<File> =
            std::mem::ManuallyDrop::new(unsafe {
                crate::parquet::io::FromRawFdI32Ext::from_raw_fd_i32(parquet_meta_fd)
            });
        parquet_meta_file
            .write_all(&parquet_meta_bytes)
            .map_err(crate::parquet::error::ParquetError::from)
            .context("could not write _pm file")?;

        Ok(parquet_file_size as i64)
    };

    match encode() {
        Ok(size) => size,
        Err(mut err) => {
            // SAFETY: JNI caller guarantees a valid pointer to `table_name_size` bytes of table name data.
            // The memory remains valid for the JNI call duration.
            let table_name = unsafe {
                std::str::from_utf8(slice::from_raw_parts(
                    table_name_ptr,
                    table_name_size as usize,
                ))
                .unwrap_or("!!invalid table name utf8!!")
            };
            err.add_context(format!(
                "could not encode partition for table {table_name} and timestamp index {timestamp_index}"
            ));
            err.add_context("error in PartitionEncoder.encodePartition");
            err.into_cairo_exception().throw::<i64>(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_hasUnreferencedBytes(
    _env: JNIEnv,
    _class: JClass,
    file_addr: jlong,
    file_size: jlong,
) -> jboolean {
    if file_addr == 0 || file_size <= 0 {
        return 1;
    }
    let Ok(len) = usize::try_from(file_size) else {
        return 1;
    };
    // SAFETY: Caller passes a valid mmap address and committed size covering [file_addr, file_addr + len).
    let file_bytes = unsafe { slice::from_raw_parts(file_addr as *const u8, len) };
    u8::from(crate::parquet_write::update::has_unreferenced_parquet_bytes(file_bytes))
}

/// Whether the rows of a partition, given as for `encodePartition`, are in the key order of a
/// dedup version within each designated timestamp: its non-timestamp keys are the columns with
/// the `key_count` ids at `key_ids_ptr`, in that order, see `dedup_sort::is_dedup_key_ordered`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_isDedupKeyOrdered(
    mut env: JNIEnv,
    _class: JClass,
    table_name_ptr: *const u8,
    table_name_size: jint,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_data_ptr: *const i64,
    col_data_len: jlong,
    timestamp_index: jint,
    row_count: jlong,
    key_ids_ptr: *const jint,
    key_count: jint,
) -> jboolean {
    let env = &mut env;
    let check = || -> ParquetResult<bool> {
        let partition = create_partition_descriptor(
            table_name_ptr,
            table_name_size,
            col_count,
            col_names_ptr,
            col_names_len,
            col_data_ptr,
            col_data_len,
            row_count,
            timestamp_index,
        )?;
        let key_ids = dedup_key_ids_from(key_ids_ptr, key_count)?;
        let rows = usize::try_from(row_count)
            .map_err(|_| fmt_err!(InvalidLayout, "negative row count: {}", row_count))?;
        super::dedup_sort::is_dedup_key_ordered(&[(&partition, 0, rows)], &key_ids)
    };
    match check() {
        Ok(is_ordered) => is_ordered as jboolean,
        Err(mut err) => {
            err.add_context("error in PartitionEncoder.isDedupKeyOrdered");
            err.into_cairo_exception().throw::<jboolean>(env)
        }
    }
}

/// Takes ownership of the raw fds passed by Java, returning (reader, writer,
/// optional parquet meta) `File` wrappers. Both `reader_fd` and `writer_fd` must be
/// distinct OS file descriptors; aliased fds would otherwise be closed twice
/// on Drop.
///
/// On any error, the fds that have already been wrapped are dropped here, so
/// the caller does not need to clean them up. `parquet_meta_fd < 0` means
/// "no parquet meta file" (the Some/None toggle on the returned tuple element).
fn take_partition_updater_fds(
    reader_fd: i32,
    writer_fd: i32,
    parquet_meta_fd: i32,
) -> ParquetResult<(File, File, Option<File>)> {
    // Wrap in File FIRST so Drop closes every fd on any error path; Java has
    // already detached these fds from its side. Avoid wrapping writer_fd when
    // it aliases reader_fd, because dropping two File wrappers over the same
    // fd would cause a double-close.
    let reader_file = unsafe { File::from_raw_fd_i32(reader_fd) };
    let writer_file_opt = if reader_fd == writer_fd {
        None
    } else {
        Some(unsafe { File::from_raw_fd_i32(writer_fd) })
    };
    let parquet_meta_fd_handle = if parquet_meta_fd >= 0 {
        Some(unsafe { FromRawFdI32Ext::from_raw_fd_i32(parquet_meta_fd) })
    } else {
        None
    };

    match writer_file_opt {
        Some(writer_file) => Ok((reader_file, writer_file, parquet_meta_fd_handle)),
        // reader_file and parquet_meta_fd_handle drop here, closing their fds exactly once.
        None => Err(fmt_err!(
            InvalidLayout,
            "reader_fd and writer_fd must be different file descriptors, got {}",
            reader_fd
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn create_partition_descriptor(
    table_name_ptr: *const u8,
    table_name_size: jint,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_data_ptr: *const i64,
    col_data_len: jlong,
    row_count: jlong,
    timestamp_index: jint,
) -> ParquetResult<Partition> {
    const COL_DATA_ENTRY_SIZE: usize = 10;
    // These arrive straight from JNI; a corrupt _txn can make any of them negative
    // (e.g. a negative symbol count from a damaged symbol-count section), so validate
    // before the raw pointers and lengths reach `from_raw_parts`/`split_at`.
    let col_count = checked_non_negative_usize(i64::from(col_count), "column count")?;
    let col_names_len = checked_slice_len::<u8>(i64::from(col_names_len), "column names length")?;
    let table_name_size = checked_slice_len::<u8>(i64::from(table_name_size), "table name size")?;
    let row_count = checked_non_negative_usize(row_count, "row count")?;
    let col_data_len = checked_slice_len::<i64>(col_data_len, "column data length")?;

    if !col_data_len.is_multiple_of(COL_DATA_ENTRY_SIZE) {
        return Err(fmt_err!(
            Layout,
            "col_data_len {} is not a multiple of {}",
            col_data_len,
            COL_DATA_ENTRY_SIZE
        ));
    }
    if col_count > col_data_len / COL_DATA_ENTRY_SIZE {
        return Err(fmt_err!(
            Layout,
            "column count {} exceeds column data entries {}",
            col_count,
            col_data_len / COL_DATA_ENTRY_SIZE
        ));
    }

    // SAFETY: JNI caller guarantees a valid pointer to `col_names_len` bytes of column name data.
    // The memory is backed by Java and remains valid for the JNI call duration.
    // Java guarantees valid UTF-8 for column names (validated on creation).
    let mut col_names = unsafe {
        std::str::from_utf8_unchecked(slice::from_raw_parts(col_names_ptr, col_names_len))
    };
    // SAFETY: JNI caller guarantees a valid pointer to `col_data_len` elements of column metadata.
    // The memory is backed by Java and remains valid for the JNI call duration.
    let col_data = unsafe { slice::from_raw_parts(col_data_ptr, col_data_len) };

    let mut columns = vec![];
    for col_idx in 0..col_count {
        let raw_idx = col_idx * COL_DATA_ENTRY_SIZE;

        let col_name_size = checked_slice_len::<u8>(col_data[raw_idx], "column name size")?;
        let (col_name, tail) = col_names.split_at_checked(col_name_size).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "column name size {} is invalid for remaining name buffer {}, column index: {}",
                col_name_size,
                col_names.len(),
                col_idx
            )
        })?;
        col_names = tail;

        let packed = col_data[raw_idx + 1];
        let col_id = (packed >> 32) as i32;
        let col_type = (packed & 0xFFFFFFFF) as i32;

        let col_top = col_data[raw_idx + 2];
        if checked_non_negative_usize(col_top, "column top")? > row_count {
            return Err(fmt_err!(
                InvalidLayout,
                "column top {} exceeds row count {}, column index: {}",
                col_top,
                row_count,
                col_idx
            ));
        }

        let primary_col_addr = col_data[raw_idx + 3];
        let primary_col_size =
            checked_slice_len::<u8>(col_data[raw_idx + 4], "primary column size")?;

        let secondary_col_addr = col_data[raw_idx + 5];
        let secondary_col_size =
            checked_slice_len::<u8>(col_data[raw_idx + 6], "secondary column size")?;

        let symbol_offsets_addr = col_data[raw_idx + 7];
        let symbol_offsets_count =
            checked_slice_len::<u64>(col_data[raw_idx + 8], "symbol offsets count")?;

        let parquet_encoding_config = col_data[raw_idx + 9] as i32;

        let designated_timestamp = col_id == timestamp_index;

        let column = Column::from_raw_data(
            col_id,
            col_name,
            col_type,
            col_top,
            row_count,
            primary_col_addr as *const u8,
            primary_col_size,
            secondary_col_addr as *const u8,
            secondary_col_size,
            symbol_offsets_addr as *const u64,
            symbol_offsets_count,
            designated_timestamp,
            true,
            parquet_encoding_config,
        )?;

        columns.push(column);
    }

    // SAFETY: JNI caller guarantees a valid pointer to `table_name_size` bytes of table name data.
    // The memory is backed by Java and remains valid for the JNI call duration.
    // Java guarantees valid UTF-8 for table names (validated on creation).
    let table = unsafe {
        std::str::from_utf8_unchecked(slice::from_raw_parts(table_name_ptr, table_name_size))
    }
    .to_string();

    let partition = Partition { table, columns };
    Ok(partition)
}

fn build_bloom_filter_set(
    indexes_ptr: *const jint,
    count: jint,
    max_columns: usize,
) -> ParquetResult<HashSet<usize>> {
    if indexes_ptr.is_null() || count <= 0 {
        return Ok(HashSet::new());
    }
    let indexes = unsafe { slice::from_raw_parts(indexes_ptr, count as usize) };
    let mut out = HashSet::with_capacity(indexes.len());
    for &i in indexes {
        if i < 0 || (i as usize) >= max_columns {
            return Err(fmt_err!(
                InvalidType,
                "invalid bloom filter column index: {i}"
            ));
        }
        out.insert(i as usize);
    }
    Ok(out)
}

struct BufferWriter {
    buffer: *mut Vec<u8, QdbAllocator>,
    offset: usize,
    init_offset: usize,
}

impl BufferWriter {
    unsafe fn new_with_offset(buffer: *mut Vec<u8, QdbAllocator>, offset: usize) -> Self {
        Self { buffer, offset, init_offset: offset }
    }
}

impl Write for BufferWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // SAFETY: `self.buffer` points to a heap-allocated Vec created in `new_with_offset`.
        // `try_reserve` guarantees sufficient capacity. `copy_nonoverlapping` initializes the bytes
        // up to the new length.
        unsafe {
            let buffer_ref = &mut *self.buffer;
            if buffer_ref.len() <= self.init_offset {
                let needed = self.init_offset - buffer_ref.len();
                buffer_ref.try_reserve(needed).map_err(|e| {
                    let _ = crate::allocator::take_last_alloc_error();
                    std::io::Error::new(std::io::ErrorKind::OutOfMemory, e)
                })?;
                buffer_ref.resize(self.init_offset, 0);
                self.offset = self.init_offset;
            }

            let total_size = self.offset.checked_add(buf.len()).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::OutOfMemory, "buffer size overflow")
            })?;
            if buffer_ref.capacity() < total_size {
                let exact = total_size - buffer_ref.len();
                let growth = exact.max(8192);
                if buffer_ref.try_reserve(growth).is_err() {
                    let _ = crate::allocator::take_last_alloc_error();
                    buffer_ref.try_reserve(exact).map_err(|e| {
                        let _ = crate::allocator::take_last_alloc_error();
                        std::io::Error::new(std::io::ErrorKind::OutOfMemory, e)
                    })?;
                }
            }
            std::ptr::copy_nonoverlapping(
                buf.as_ptr(),
                buffer_ref.as_mut_ptr().add(self.offset),
                buf.len(),
            );
            self.offset += buf.len();
            buffer_ref.set_len(self.offset);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub struct StreamingParquetWriter {
    partition: Partition,
    // We need Box<Vec<u8>> here to ensure the Vec itself has a stable heap address
    #[allow(clippy::box_collection)]
    current_buffer: Box<Vec<u8, QdbAllocator>>,
    chunked_writer: ChunkedWriter<BufferWriter>,
    additional_data: Vec<KeyValue>,

    // Decoded frames carry the RowGroupBuffers their columns point into.
    frames: FrameAccumulator<Option<crate::parquet_read::RowGroupBuffers>>,
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_createStreamingParquetWriter(
    mut env: JNIEnv,
    _class: JClass,
    allocator_ptr: *const QdbAllocator,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_meta_data: *const i64,
    timestamp_index: jint,
    timestamp_descending: jboolean,
    compression_codec: jlong,
    statistics_enabled: jboolean,
    raw_array_encoding: jboolean,
    row_group_size: jlong,
    row_group_max_bytes: jlong,
    data_page_size: jlong,
    version: jint,
    bloom_filter_column_indexes: *const jint,
    bloom_filter_column_count: jint,
    bloom_filter_fpp: jdouble,
    min_compression_ratio: jdouble,
    dense_symbol_dictionary: jboolean,
) -> *mut StreamingParquetWriter {
    let env = &mut env;
    let create = || -> ParquetResult<StreamingParquetWriter> {
        let mut partition_template = create_partition_template(
            col_count,
            col_names_ptr,
            col_names_len,
            col_meta_data,
            timestamp_index,
            timestamp_descending,
        )?;
        if dense_symbol_dictionary != 0 {
            // The frames clone the template's columns, so every row group of a Symbol
            // column gets a dictionary of only the symbols it uses.
            for column in partition_template.columns.iter_mut() {
                if column.data_type.tag() == qdb_core::col_type::ColumnTypeTag::Symbol {
                    column.dense_symbol_dictionary = true;
                }
            }
        }
        let compression_options =
            writer_compression_from_i64(compression_codec).context("CompressionCodec")?;
        let row_group_size_opt = if row_group_size > 0 {
            Some(row_group_size as usize)
        } else {
            None
        };
        if row_group_max_bytes < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "row_group_max_bytes must be non-negative: {row_group_max_bytes}"
            ));
        }
        let row_group_max_bytes_opt = if row_group_max_bytes > 0 {
            Some(row_group_max_bytes as usize)
        } else {
            None
        };
        let data_page_size_opt = if data_page_size > 0 {
            Some(data_page_size as usize)
        } else {
            None
        };
        let local_timestamp_index =
            partition_template
                .columns
                .iter()
                .enumerate()
                .find_map(|(i, c)| {
                    if c.designated_timestamp {
                        Some(i as i32)
                    } else {
                        None
                    }
                });
        let sorting_columns = local_timestamp_index
            .map(|i| vec![SortingColumn::new(i, timestamp_descending != 0, false)]);

        let (parquet_schema, additional_data) = crate::parquet_write::schema::to_parquet_schema(
            &partition_template,
            raw_array_encoding != 0,
            -1,
            SeqTxn::UNSET,
        )?;
        // SAFETY: Pointer was passed from Java and points to a valid allocator for the JNI call duration.
        let allocator = unsafe { &*allocator_ptr };
        let encodings = crate::parquet_write::schema::to_encodings(&partition_template);
        let per_column_compressions =
            crate::parquet_write::schema::to_compressions(&partition_template);
        let mut current_buffer = Box::new(Vec::with_capacity_in(8192, allocator.clone()));
        // Reserve 16 bytes for header: [8 bytes data_len][8 bytes rows_written_to_row_groups]
        // SAFETY: `current_buffer` is a Box, so `&mut *current_buffer` yields a valid reference.
        // The raw pointer is stable because Box guarantees a fixed heap address.
        let buffer_writer = unsafe {
            BufferWriter::new_with_offset(&mut *current_buffer as *mut Vec<u8, QdbAllocator>, 16)
        };
        let bloom_filter_cols = build_bloom_filter_set(
            bloom_filter_column_indexes,
            bloom_filter_column_count,
            partition_template.columns.len(),
        )?;
        let bloom_fpp = if bloom_filter_fpp > 0.0 && bloom_filter_fpp < 1.0 {
            bloom_filter_fpp
        } else {
            DEFAULT_BLOOM_FILTER_FPP
        };

        let parquet_writer = ParquetWriter::new(buffer_writer)
            .with_version(version_from_i32(version)?)
            .with_compression(compression_options)
            .with_statistics(statistics_enabled != 0)
            .with_raw_array_encoding(raw_array_encoding != 0)
            .with_row_group_size(row_group_size_opt)
            .with_row_group_max_bytes(row_group_max_bytes_opt)
            .with_data_page_size(data_page_size_opt)
            .with_sorting_columns(sorting_columns.clone())
            .with_bloom_filter_columns(bloom_filter_cols)
            .with_bloom_filter_fpp(bloom_fpp)
            .with_min_compression_ratio(min_compression_ratio)
            .with_adaptive_byte_stream_split(false);
        let chunked_writer = parquet_writer.chunked_with_compressions(
            parquet_schema,
            encodings,
            per_column_compressions,
        )?;

        let effective_row_group_size = row_group_size_opt.unwrap_or(DEFAULT_ROW_GROUP_SIZE);

        Ok(StreamingParquetWriter {
            partition: partition_template,
            current_buffer,
            chunked_writer,
            additional_data,
            frames: FrameAccumulator::new_with_max_bytes(
                effective_row_group_size,
                row_group_max_bytes_opt,
            ),
        })
    };

    match create() {
        Ok(encoder) => Box::into_raw(Box::new(encoder)),
        Err(mut err) => {
            err.add_context("error in createStreamingParquetWriter");
            err.into_cairo_exception()
                .throw::<*mut StreamingParquetWriter>(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_writeStreamingParquetChunk(
    mut env: JNIEnv,
    _class: JClass,
    encoder: *mut StreamingParquetWriter,
    col_data_ptr: *const i64,
    row_count: jlong,
) -> *const u8 {
    let env = &mut env;
    if encoder.is_null() {
        let mut err = fmt_err!(InvalidType, "StreamingParquetEncoder pointer is null");
        err.add_context("error in StreamingPartitionEncoder.writeChunk");
        err.into_cairo_exception().throw::<*const u8>(env);
        return std::ptr::null();
    }
    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    // Single-threaded JNI access guarantees no aliasing.
    let encoder = unsafe { &mut *encoder };
    let mut write_chunk = || -> ParquetResult<*const u8> {
        let row_count = checked_non_negative_usize(row_count, "row count")?;
        if row_count > 0 {
            let mut new_partition = Partition {
                table: String::new(),
                columns: encoder.partition.columns.clone(),
            };
            update_partition_data(&mut new_partition, col_data_ptr, row_count)?;
            encoder.frames.push(new_partition, None);
        }
        flush_pending_partitions(encoder)
    };

    match write_chunk() {
        Ok(ptr) => ptr,
        Err(mut err) => {
            err.add_context("error in StreamingPartitionEncoder.writeChunk");
            err.into_cairo_exception().throw::<*const u8>(env);
            std::ptr::null()
        }
    }
}

fn flush_pending_partitions(encoder: &mut StreamingParquetWriter) -> ParquetResult<*const u8> {
    if encoder.frames.has_full_row_group() {
        // SAFETY: Truncating to zero is always valid.
        unsafe {
            encoder.current_buffer.set_len(0);
        }
        encoder
            .frames
            .write_row_group(&mut encoder.chunked_writer)?;
        // Buffer layout: [8 bytes data_len][8 bytes rows_written_to_row_groups][data...]
        debug_assert!(
            encoder.current_buffer.len() >= 16,
            "streaming parquet writer must produce at least a 16-byte header",
        );
        let data_len = encoder.current_buffer.len().saturating_sub(16) as u64;
        encoder.current_buffer[0..8].copy_from_slice(&data_len.to_le_bytes());
        encoder.current_buffer[8..16]
            .copy_from_slice(&(encoder.frames.rows_written_to_row_groups() as u64).to_le_bytes());
        Ok(encoder.current_buffer.as_ptr())
    } else {
        Ok(std::ptr::null())
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_finishStreamingParquetWrite(
    mut env: JNIEnv,
    _class: JClass,
    encoder: *mut StreamingParquetWriter,
) -> *const u8 {
    let env = &mut env;
    if encoder.is_null() {
        let mut err = fmt_err!(InvalidType, "StreamingParquetEncoder pointer is null");
        err.add_context("error in StreamingPartitionEncoder.finish");
        err.into_cairo_exception().throw::<*const u8>(env);
        return std::ptr::null();
    }

    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    // Single-threaded JNI access guarantees no aliasing.
    let encoder = unsafe { &mut *encoder };
    let mut finish = || -> ParquetResult<*const u8> {
        // SAFETY: Truncating to zero is always valid.
        unsafe {
            encoder.current_buffer.set_len(0);
        }

        encoder
            .frames
            .write_remaining(&mut encoder.chunked_writer)?;

        encoder
            .chunked_writer
            .finish(encoder.additional_data.clone())?;
        // Buffer layout: [8 bytes data_len][8 bytes rows_written_to_row_groups][data...]
        debug_assert!(
            encoder.current_buffer.len() >= 16,
            "streaming parquet writer must produce at least a 16-byte header",
        );
        let data_len = encoder.current_buffer.len().saturating_sub(16) as u64;
        encoder.current_buffer[0..8].copy_from_slice(&data_len.to_le_bytes());
        encoder.current_buffer[8..16]
            .copy_from_slice(&(encoder.frames.rows_written_to_row_groups() as u64).to_le_bytes());
        Ok(encoder.current_buffer.as_ptr())
    };

    match finish() {
        Ok(ptr) => ptr,
        Err(mut err) => {
            err.add_context("error in StreamingPartitionEncoder.finish");
            err.into_cairo_exception().throw::<*const u8>(env);
            std::ptr::null()
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_closeStreamingParquetWriter(
    mut env: JNIEnv,
    _class: JClass,
    encoder: *mut StreamingParquetWriter,
) {
    let env = &mut env;
    if encoder.is_null() {
        let mut err = fmt_err!(InvalidType, "StreamingParquetEncoder pointer is null");
        err.add_context("error in StreamingPartitionEncoder.destroy");
        return err.into_cairo_exception().throw::<()>(env);
    }

    // SAFETY: Pointer was created by `Box::into_raw` in the corresponding create function.
    // Java guarantees a single destroy call and no further use after destroy.
    let _ = unsafe { Box::from_raw(encoder) };
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetEncoding_isEncodingValid0(
    _env: JNIEnv,
    _class: JClass,
    encoding_id: jint,
    col_type_tag: jint,
) -> jboolean {
    if crate::parquet_write::schema::is_encoding_valid_for_column_tag(encoding_id, col_type_tag) {
        1
    } else {
        0
    }
}

/// Opens a [`PartitionFrameWriter`]; Java keeps column names and the `_pm` fd alive until destroy.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionFrameEncoder_create(
    mut env: JNIEnv,
    _class: JClass,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_meta_data: *const i64,
    timestamp_index: jint,
    dest_path: *const u8,
    dest_path_len: jint,
    compression_codec: jlong,
    statistics_enabled: jboolean,
    raw_array_encoding: jboolean,
    row_group_size: jlong,
    row_group_max_bytes: jlong,
    data_page_size: jlong,
    version: jint,
    bloom_filter_column_indexes: *const jint,
    bloom_filter_column_count: jint,
    bloom_filter_fpp: jdouble,
    min_compression_ratio: jdouble,
    parquet_meta_fd: jint,
    squash_tracker: jlong,
    seq_txn: jlong,
    dedup_sort_version: jlong,
    dedup_key_ids_ptr: *const jint,
    dedup_key_count: jint,
    dedup_sort_checked: jboolean,
    byte_stream_split_enabled: jboolean,
) -> *mut PartitionFrameWriter {
    let env = &mut env;
    let create = || -> ParquetResult<PartitionFrameWriter> {
        let template = create_partition_template(
            col_count,
            col_names_ptr,
            col_names_len,
            col_meta_data,
            timestamp_index,
            0,
        )?;
        let dest_path_len =
            checked_slice_len::<u8>(i64::from(dest_path_len), "destination path length")?;
        // SAFETY: JNI caller guarantees a valid pointer to `dest_path_len` bytes of UTF-8 path data.
        let dest_path = unsafe {
            std::str::from_utf8_unchecked(slice::from_raw_parts(dest_path, dest_path_len))
        };
        let dest_path = Path::new(dest_path);
        let compression_options =
            writer_compression_from_i64(compression_codec).context("CompressionCodec")?;
        let row_group_size = if row_group_size > 0 {
            Some(row_group_size as usize)
        } else {
            None
        };
        if row_group_max_bytes < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "row_group_max_bytes must be non-negative: {row_group_max_bytes}"
            ));
        }
        let row_group_max_bytes = if row_group_max_bytes > 0 {
            Some(row_group_max_bytes as usize)
        } else {
            None
        };
        let data_page_size = if data_page_size > 0 {
            Some(data_page_size as usize)
        } else {
            None
        };
        let bloom_filter_cols = build_bloom_filter_set(
            bloom_filter_column_indexes,
            bloom_filter_column_count,
            template.columns.len(),
        )?;
        let bloom_fpp = if bloom_filter_fpp > 0.0 && bloom_filter_fpp < 1.0 {
            bloom_filter_fpp
        } else {
            DEFAULT_BLOOM_FILTER_FPP
        };
        let sorting_columns = template
            .columns
            .iter()
            .position(|c| c.designated_timestamp)
            .map(|i| vec![SortingColumn::new(i as i32, false, false)]);
        let seq_txn = SeqTxn::new(seq_txn);

        let file: ParquetResult<_> = File::create(dest_path).map_err(|e| e.into());
        let file = file.with_context(|_| {
            format!("could not create parquet file for {}", dest_path.display())
        })?;
        let sync_handle: ParquetResult<_> = file.try_clone().map_err(|e| e.into());
        let sync_handle = sync_handle.context("could not duplicate parquet file handle")?;
        let file = BufWriter::with_capacity(64 * 1024, file);

        let (schema, additional_meta) = crate::parquet_write::schema::to_parquet_schema(
            &template,
            raw_array_encoding != 0,
            squash_tracker,
            seq_txn,
        )?;
        let encodings = crate::parquet_write::schema::to_encodings(&template);
        let compressions = crate::parquet_write::schema::to_compressions(&template);
        let chunked_writer = ParquetWriter::new(file)
            .with_version(version_from_i32(version)?)
            .with_compression(compression_options)
            .with_statistics(statistics_enabled != 0)
            .with_raw_array_encoding(raw_array_encoding != 0)
            .with_row_group_size(row_group_size)
            .with_row_group_max_bytes(row_group_max_bytes)
            .with_data_page_size(data_page_size)
            .with_sorting_columns(sorting_columns.clone())
            .with_bloom_filter_columns(bloom_filter_cols)
            .with_bloom_filter_fpp(bloom_fpp)
            .with_min_compression_ratio(min_compression_ratio)
            .with_squash_tracker(squash_tracker)
            .with_seq_txn(seq_txn)
            .with_adaptive_byte_stream_split(byte_stream_split_enabled != 0)
            .chunked_with_compressions(schema, encodings, compressions)?;

        let mut writer = PartitionFrameWriter::new(
            template,
            sync_handle,
            chunked_writer,
            additional_meta,
            row_group_size.unwrap_or(DEFAULT_ROW_GROUP_SIZE),
            row_group_max_bytes,
            sorting_columns,
            parquet_meta_fd,
            squash_tracker,
            seq_txn,
        );
        if dedup_sort_version != DEDUP_SORT_VERSION_UNSET {
            writer.set_dedup_sort(
                dedup_sort_version,
                dedup_key_ids_from(dedup_key_ids_ptr, dedup_key_count)?,
                dedup_sort_checked != 0,
            );
        }
        Ok(writer)
    };

    match create() {
        Ok(writer) => Box::into_raw(Box::new(writer)),
        Err(mut err) => {
            err.add_context("error in PartitionFrameEncoder.create");
            err.into_cairo_exception()
                .throw::<*mut PartitionFrameWriter>(env)
        }
    }
}

/// Hands one frame (layout as `writeStreamingParquetChunk`) to the writer. Its memory must
/// stay valid until the returned count of rows written to row groups covers it.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionFrameEncoder_writeFrame(
    mut env: JNIEnv,
    _class: JClass,
    writer: *mut PartitionFrameWriter,
    col_data_ptr: *const i64,
    row_count: jlong,
) -> jlong {
    let env = &mut env;
    if writer.is_null() {
        let mut err = fmt_err!(InvalidType, "PartitionFrameWriter pointer is null");
        err.add_context("error in PartitionFrameEncoder.writeFrame");
        return err.into_cairo_exception().throw::<jlong>(env);
    }
    // SAFETY: from `Box::into_raw` in create; single-threaded JNI access, no aliasing.
    let writer = unsafe { &mut *writer };
    let mut write_frame = || -> ParquetResult<jlong> {
        let row_count = checked_non_negative_usize(row_count, "row count")?;
        if row_count > 0 {
            let mut frame = Partition {
                table: String::new(),
                columns: writer.template().columns.clone(),
            };
            update_partition_data(&mut frame, col_data_ptr, row_count)?;
            return Ok(writer.write_frame(frame)? as jlong);
        }
        Ok(writer.rows_written_to_row_groups() as jlong)
    };
    match write_frame() {
        Ok(rows) => rows,
        Err(mut err) => {
            err.add_context("error in PartitionFrameEncoder.writeFrame");
            err.into_cairo_exception().throw::<jlong>(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionFrameEncoder_finish(
    mut env: JNIEnv,
    _class: JClass,
    writer: *mut PartitionFrameWriter,
    sync: jboolean,
) -> jlong {
    let env = &mut env;
    if writer.is_null() {
        let mut err = fmt_err!(InvalidType, "PartitionFrameWriter pointer is null");
        err.add_context("error in PartitionFrameEncoder.finish");
        return err.into_cairo_exception().throw::<jlong>(env);
    }
    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    let writer = unsafe { &mut *writer };
    match writer.finish(sync != 0) {
        Ok(size) => size as jlong,
        Err(mut err) => {
            err.add_context("error in PartitionFrameEncoder.finish");
            err.into_cairo_exception().throw::<jlong>(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionFrameEncoder_destroy(
    _env: JNIEnv,
    _class: JClass,
    writer: *mut PartitionFrameWriter,
) {
    if writer.is_null() {
        return;
    }
    // SAFETY: from `Box::into_raw` in create; Java destroys it exactly once and never reuses it.
    let _ = unsafe { Box::from_raw(writer) };
}

fn create_partition_template(
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_meta_data_ptr: *const i64,
    timestamp_index: jint,
    timestamp_descending: jboolean,
) -> ParquetResult<Partition> {
    let col_count = col_count as usize;
    let col_names_len = col_names_len as usize;

    // SAFETY: JNI caller guarantees a valid pointer to `col_names_len` bytes of column name data.
    // The memory is backed by Java and remains valid for the JNI call duration.
    // Java guarantees valid UTF-8 for column names (validated on creation).
    let mut col_names = unsafe {
        std::str::from_utf8_unchecked(slice::from_raw_parts(col_names_ptr, col_names_len))
    };
    // SAFETY: JNI caller guarantees a valid pointer to `col_count * 3` elements of column metadata
    // (name length, packed writer-index/type, parquet encoding config). The memory is backed by
    // Java and remains valid for the JNI call duration.
    let col_meta_datas = unsafe { slice::from_raw_parts(col_meta_data_ptr, col_count * 3) };
    let mut columns = vec![];
    let mut max_id: i32 = 0;

    for col_idx in 0..col_count {
        let raw_idx = col_idx * 3;
        let col_name_size = col_meta_datas[raw_idx] as usize;
        if col_name_size > col_names.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "column name size {} exceeds remaining name buffer length {}",
                col_name_size,
                col_names.len()
            ));
        }
        let (col_name, tail) = col_names.split_at(col_name_size);
        col_names = tail;

        let packed = col_meta_datas[raw_idx + 1];
        let col_id = (packed >> 32) as i32;
        let col_type = (packed & 0xFFFFFFFF) as i32;
        let parquet_encoding_config = col_meta_datas[raw_idx + 2] as i32;
        let designated_timestamp = col_idx as i32 == timestamp_index;
        let column = Column::from_raw_data(
            col_id,
            col_name,
            col_type,
            0,
            0,
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            designated_timestamp,
            timestamp_descending == 0,
            parquet_encoding_config,
        )?;

        if col_id < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "column '{}' (index {}) has invalid field_id {}",
                col_name,
                col_idx,
                col_id
            ));
        }

        if col_id > max_id {
            max_id = col_id;
        }

        columns.push(column);
    }

    // Check for duplicate field_ids (ids are dense non-negative).
    let mut seen = vec![false; (max_id + 1) as usize];
    for (i, c) in columns.iter().enumerate() {
        let id = c.id as usize;
        if seen[id] {
            return Err(fmt_err!(
                InvalidLayout,
                "duplicate field_id {} at column '{}' (index {})",
                c.id,
                c.name,
                i
            ));
        }
        seen[id] = true;
    }

    Ok(Partition { table: String::new(), columns })
}

fn update_partition_data(
    partition: &mut Partition,
    col_data_ptr: *const i64,
    row_count: usize,
) -> ParquetResult<()> {
    const COL_DATA_ENTRY_SIZE: usize = 7;
    // SAFETY: JNI caller guarantees a valid pointer to `columns.len() * COL_DATA_ENTRY_SIZE`
    // elements of column data. The memory is backed by Java and remains valid for the JNI call duration.
    let col_data = unsafe {
        slice::from_raw_parts(col_data_ptr, partition.columns.len() * COL_DATA_ENTRY_SIZE)
    };

    for (col_idx, column) in partition.columns.iter_mut().enumerate() {
        let raw_idx = col_idx * COL_DATA_ENTRY_SIZE;
        let col_top = col_data[raw_idx];
        let primary_col_addr = col_data[raw_idx + 1];
        let primary_col_size = col_data[raw_idx + 2];
        let secondary_col_addr = col_data[raw_idx + 3];
        let secondary_col_size = col_data[raw_idx + 4];
        let symbol_offsets_addr = col_data[raw_idx + 5];
        let symbol_offsets_count = col_data[raw_idx + 6];
        let col_top = checked_non_negative_usize(col_top, "column top")?;
        if col_top > row_count {
            return Err(fmt_err!(
                InvalidLayout,
                "column top {} exceeds row count {}, column index: {}",
                col_top,
                row_count,
                col_idx
            ));
        }
        let primary_ptr = primary_col_addr as *const u8;
        let secondary_ptr = secondary_col_addr as *const u8;
        let symbol_offsets_ptr = symbol_offsets_addr as *const u64;

        column.column_top = col_top;
        column.row_count = row_count;
        // A null pointer carries a producer sentinel size (e.g. PageFrame.getAuxPageSize()
        // reports -1 for a frame without an aux vector), so each size is validated only
        // when its pointer is live.
        column.primary_data = if primary_ptr.is_null() {
            &[]
        } else {
            let primary_col_size =
                checked_slice_len::<u8>(primary_col_size, "primary column size")?;
            // SAFETY: JNI caller guarantees a valid pointer to `primary_col_size` bytes of column data.
            // The memory is backed by Java memory-mapped files and remains valid for the JNI call duration.
            unsafe { slice::from_raw_parts(primary_ptr, primary_col_size) }
        };
        column.secondary_data = if secondary_ptr.is_null() {
            &[]
        } else {
            let secondary_col_size =
                checked_slice_len::<u8>(secondary_col_size, "secondary column size")?;
            // SAFETY: JNI caller guarantees a valid pointer to `secondary_col_size` bytes of column data.
            // The memory is backed by Java memory-mapped files and remains valid for the JNI call duration.
            unsafe { slice::from_raw_parts(secondary_ptr, secondary_col_size) }
        };
        column.symbol_offsets = if symbol_offsets_ptr.is_null() {
            &[]
        } else {
            let symbol_offsets_count =
                checked_slice_len::<u64>(symbol_offsets_count, "symbol offsets count")?;
            // SAFETY: JNI caller guarantees a valid pointer to `symbol_offsets_count` elements of symbol offset data.
            // The memory is backed by Java memory-mapped files and remains valid for the JNI call duration.
            unsafe { slice::from_raw_parts(symbol_offsets_ptr, symbol_offsets_count) }
        };
    }

    Ok(())
}

fn checked_non_negative_usize(value: i64, field: &str) -> ParquetResult<usize> {
    if value < 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "{} must not be negative: {}",
            field,
            value
        ));
    }
    #[cfg(target_pointer_width = "32")]
    if value > isize::MAX as i64 {
        return Err(fmt_err!(
            InvalidLayout,
            "{} exceeds maximum supported length: {}",
            field,
            value
        ));
    }
    Ok(usize::try_from(value).expect("non-negative value bounded by isize::MAX fits usize"))
}

fn checked_slice_len<T>(value: i64, field: &str) -> ParquetResult<usize> {
    let len = checked_non_negative_usize(value, field)?;
    let max_len = (isize::MAX as usize) / std::mem::size_of::<T>();
    if len > max_len {
        return Err(fmt_err!(
            InvalidLayout,
            "{} exceeds maximum slice length: {}",
            field,
            value
        ));
    }
    Ok(len)
}

fn checked_non_negative_u32(value: jint, field: &str) -> ParquetResult<u32> {
    if value < 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "{} must not be negative: {}",
            field,
            value
        ));
    }
    Ok(value as u32)
}

fn checked_streaming_buffer_row_count(row_count: jint) -> ParquetResult<usize> {
    checked_non_negative_usize(i64::from(row_count), "row count")
}

fn checked_row_group_buffers_ptr(
    row_group_buffers_ptr: jlong,
) -> ParquetResult<*const crate::parquet_read::RowGroupBuffers> {
    if row_group_buffers_ptr == 0 {
        return Err(fmt_err!(InvalidType, "row group buffers pointer is null"));
    }
    Ok(row_group_buffers_ptr as *const crate::parquet_read::RowGroupBuffers)
}

/// A `parquet_columns` entry for an encoder column that the source parquet file does not hold,
/// such as a column added after the file was written. The column exports as NULL.
const ABSENT_PARQUET_COLUMN: i32 = -1;

/// Reads the source parquet column of each encoder column: one entry per encoder column, either
/// a column index of the source parquet file or `ABSENT_PARQUET_COLUMN`. The caller resolves the
/// entries by column id, since the file keeps its own column set and order, which differs from
/// the exported query's after a projection or DROP COLUMN.
fn checked_parquet_columns<'a>(
    parquet_columns_ptr: jlong,
    parquet_column_count: jint,
    encoder_column_count: usize,
) -> ParquetResult<&'a [i32]> {
    let parquet_column_count =
        checked_non_negative_usize(i64::from(parquet_column_count), "parquet column count")?;
    if parquet_column_count != encoder_column_count {
        return Err(fmt_err!(
            InvalidLayout,
            "parquet column count {} does not match encoder column count {}",
            parquet_column_count,
            encoder_column_count
        ));
    }
    if parquet_columns_ptr == 0 {
        return Err(fmt_err!(InvalidType, "parquet columns pointer is null"));
    }
    // SAFETY: Java passes the address of a list of `parquet_column_count` ints, which stays
    // valid for the JNI call duration.
    let parquet_columns =
        unsafe { slice::from_raw_parts(parquet_columns_ptr as *const i32, parquet_column_count) };
    if let Some((i, &parquet_column)) = parquet_columns
        .iter()
        .enumerate()
        .find(|(_, &parquet_column)| parquet_column < ABSENT_PARQUET_COLUMN)
    {
        return Err(fmt_err!(
            InvalidLayout,
            "invalid parquet column index {}, column index: {}",
            parquet_column,
            i
        ));
    }
    Ok(parquet_columns)
}

fn checked_row_group_args(
    row_group_index: jint,
    row_group_lo: jint,
    row_group_hi: jint,
) -> ParquetResult<(u32, u32, u32, usize)> {
    let row_group_index = checked_non_negative_u32(row_group_index, "row group index")?;
    let row_group_lo = checked_non_negative_u32(row_group_lo, "row group lower bound")?;
    let row_group_hi = checked_non_negative_u32(row_group_hi, "row group upper bound")?;
    let row_count = row_group_hi.checked_sub(row_group_lo).ok_or_else(|| {
        fmt_err!(
            InvalidLayout,
            "row group upper bound {} is less than lower bound {}",
            row_group_hi,
            row_group_lo
        )
    })? as usize;
    Ok((row_group_index, row_group_lo, row_group_hi, row_count))
}

fn validate_row_group_bounds(
    row_group_sizes: &[u32],
    row_group_index: u32,
    row_group_lo: u32,
    row_group_hi: u32,
) -> ParquetResult<()> {
    let row_group_size = row_group_sizes
        .get(row_group_index as usize)
        .ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                row_group_sizes.len()
            )
        })?;
    if row_group_hi > *row_group_size {
        return Err(fmt_err!(
            InvalidLayout,
            "row group bounds [{}, {}) exceed row group {} size {}",
            row_group_lo,
            row_group_hi,
            row_group_index,
            row_group_size
        ));
    }
    Ok(())
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_writeStreamingParquetChunkFromRowGroup(
    mut env: JNIEnv,
    _class: JClass,
    encoder: *mut StreamingParquetWriter,
    allocator_ptr: *const QdbAllocator,
    symbol_data_ptr: jlong,
    source_parquet_addr: jlong,
    source_parquet_size: jlong,
    parquet_columns_ptr: jlong,
    parquet_column_count: jint,
    row_group_index: jint,
    row_group_lo: jint,
    row_group_hi: jint,
) -> *const u8 {
    let env = &mut env;
    if encoder.is_null() {
        let mut err = fmt_err!(InvalidType, "StreamingParquetWriter pointer is null");
        err.add_context("error in writeStreamingParquetChunkFromParquet");
        err.into_cairo_exception().throw::<*const u8>(env);
        return std::ptr::null();
    }

    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    // Single-threaded JNI access guarantees no aliasing.
    let encoder = unsafe { &mut *encoder };
    let mut write_chunk = || -> ParquetResult<*const u8> {
        let (row_group_index, row_group_lo, row_group_hi, row_count) =
            checked_row_group_args(row_group_index, row_group_lo, row_group_hi)?;
        if row_count > 0 {
            let parquet_columns = checked_parquet_columns(
                parquet_columns_ptr,
                parquet_column_count,
                encoder.partition.columns.len(),
            )?;
            let source_parquet_size =
                checked_slice_len::<u8>(source_parquet_size, "source parquet size")?;
            if source_parquet_addr == 0 {
                // Permanent guard: a partition whose parquet file is not mapped locally
                // reports getFileAddr() == 0 while getFileSize() is non-zero. Refuse here
                // rather than build a slice from a null address, which is undefined behaviour
                // that aborts the whole JVM. Such partitions must route the row group through
                // the decode-from-buffers path instead.
                return Err(fmt_err!(
                    InvalidType,
                    "source parquet address is null (partition is not mapped locally)"
                ));
            }
            use crate::parquet_read::{DecodeContext, ParquetDecoder, RowGroupBuffers};
            use std::io::Cursor;
            // SAFETY: JNI caller guarantees a valid pointer to `source_parquet_size` bytes
            // of source parquet data. The memory remains valid for the JNI call duration.
            let source_data = unsafe {
                slice::from_raw_parts(source_parquet_addr as *const u8, source_parquet_size)
            };
            let mut reader = Cursor::new(source_data);
            // SAFETY: Pointer was passed from Java and points to a valid allocator for the JNI call duration.
            let allocator = unsafe { &*allocator_ptr }.clone();
            let source_parquet_size = source_parquet_size as u64;
            let decoder =
                ParquetDecoder::read(allocator.clone(), &mut reader, source_parquet_size)?;
            validate_row_group_bounds(
                &decoder.row_group_sizes,
                row_group_index,
                row_group_lo,
                row_group_hi,
            )?;
            let mut row_group_bufs = RowGroupBuffers::new(allocator);
            let mut ctx = DecodeContext::new(source_parquet_addr as *const u8, source_parquet_size);
            // Decode only the file columns the export reads, in encoder column order;
            // convert_row_group_buffers_to_partition() maps them back to encoder columns.
            let columns: Vec<(i32, qdb_core::col_type::ColumnType)> = encoder
                .partition
                .columns
                .iter()
                .zip(parquet_columns)
                .filter(|(_, &parquet_column)| parquet_column != ABSENT_PARQUET_COLUMN)
                .map(|(col, &parquet_column)| (parquet_column, col.data_type))
                .collect();

            decoder.decode_row_group(
                &mut ctx,
                &mut row_group_bufs,
                &columns,
                row_group_index,
                row_group_lo,
                row_group_hi,
            )?;

            let partition = convert_row_group_buffers_to_partition(
                &encoder.partition,
                row_group_bufs.column_buffers(),
                parquet_columns,
                row_count,
                symbol_data_ptr,
            )?;
            encoder.frames.push(partition, Some(row_group_bufs));
        }

        flush_pending_partitions(encoder)
    };

    match write_chunk() {
        Ok(ptr) => ptr,
        Err(mut err) => {
            err.add_context("error in writeStreamingParquetChunkFromRowGroup");
            err.into_cairo_exception().throw::<*const u8>(env);
            std::ptr::null()
        }
    }
}

/// Streaming-export counterpart of `writeStreamingParquetChunkFromRowGroup` for a row group
/// whose parquet bytes are not mapped locally. The caller decodes the row group into
/// `row_group_buffers_ptr` through the decoder (which acquires and pins a decode resource),
/// then hands those buffers here. We copy them into encoder-owned storage so the pending
/// partition no longer references the caller's pinned buffers, letting the caller release the
/// decode resource as soon as this returns. Symbol values come from `symbol_data_ptr`,
/// identical to the mmap path. The caller decodes the file columns of the `parquet_columns`
/// entries other than `ABSENT_PARQUET_COLUMN`, in encoder column order.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_PartitionEncoder_writeStreamingParquetChunkFromRowGroupBuffers(
    mut env: JNIEnv,
    _class: JClass,
    encoder: *mut StreamingParquetWriter,
    allocator_ptr: *const QdbAllocator,
    symbol_data_ptr: jlong,
    row_group_buffers_ptr: jlong,
    parquet_columns_ptr: jlong,
    parquet_column_count: jint,
    row_count: jint,
) -> *const u8 {
    let env = &mut env;
    if encoder.is_null() {
        let mut err = fmt_err!(InvalidType, "StreamingParquetWriter pointer is null");
        err.add_context("error in writeStreamingParquetChunkFromRowGroupBuffers");
        err.into_cairo_exception().throw::<*const u8>(env);
        return std::ptr::null();
    }

    // SAFETY: Pointer was created by `Box::into_raw` in the create function.
    // Single-threaded JNI access guarantees no aliasing.
    let encoder = unsafe { &mut *encoder };
    let mut write_chunk = || -> ParquetResult<*const u8> {
        let row_count = checked_streaming_buffer_row_count(row_count)?;
        if row_count > 0 {
            let parquet_columns = checked_parquet_columns(
                parquet_columns_ptr,
                parquet_column_count,
                encoder.partition.columns.len(),
            )?;
            let row_group_buffers_ptr = checked_row_group_buffers_ptr(row_group_buffers_ptr)?;
            // SAFETY: Java passes the live pointer of a RowGroupBuffers it just decoded into;
            // it stays valid for this call and we only read from it.
            let source_bufs = unsafe { &*row_group_buffers_ptr };
            // SAFETY: Pointer was passed from Java and points to a valid allocator for the JNI call duration.
            let allocator = unsafe { &*allocator_ptr }.clone();
            let decoded_column_count = parquet_columns
                .iter()
                .filter(|&&parquet_column| parquet_column != ABSENT_PARQUET_COLUMN)
                .count();
            let owned_bufs = source_bufs.copy_first_n_columns(decoded_column_count, allocator)?;
            let partition = convert_row_group_buffers_to_partition(
                &encoder.partition,
                owned_bufs.column_buffers(),
                parquet_columns,
                row_count,
                symbol_data_ptr,
            )?;
            encoder.frames.push(partition, Some(owned_bufs));
        }

        flush_pending_partitions(encoder)
    };

    match write_chunk() {
        Ok(ptr) => ptr,
        Err(mut err) => {
            err.add_context("error in writeStreamingParquetChunkFromRowGroupBuffers");
            err.into_cairo_exception().throw::<*const u8>(env);
            std::ptr::null()
        }
    }
}

/// Builds the partition of one decoded row group. `column_bufs` holds the decoded file columns
/// of the `parquet_columns` entries other than `ABSENT_PARQUET_COLUMN`, in encoder column order;
/// an absent encoder column becomes a column top over the whole row group, i.e. all NULL.
fn convert_row_group_buffers_to_partition(
    partition_template: &Partition,
    column_bufs: &[crate::parquet_read::ColumnChunkBuffers],
    parquet_columns: &[i32],
    row_count: usize,
    symbol_data_ptr: jlong,
) -> ParquetResult<Partition> {
    use qdb_core::col_type::ColumnTypeTag;

    let mut new_partition = Partition {
        table: String::new(),
        columns: Vec::with_capacity(partition_template.columns.len()),
    };
    // For each Symbol column: [values_ptr (i64), values_size (i64), offsets_ptr (i64), symbol_count (i64)]
    let symbol_data = if symbol_data_ptr != 0 {
        let symbol_count = partition_template
            .columns
            .iter()
            .filter(|col| col.data_type.tag() == ColumnTypeTag::Symbol)
            .count();

        if symbol_count > 0 {
            // SAFETY: JNI caller guarantees a valid pointer to `symbol_count * 4` elements of
            // symbol metadata. The memory is backed by Java and remains valid for the JNI call duration.
            unsafe { slice::from_raw_parts(symbol_data_ptr as *const i64, symbol_count * 4) }
        } else {
            &[]
        }
    } else {
        &[]
    };

    if parquet_columns.len() != partition_template.columns.len() {
        return Err(fmt_err!(
            InvalidLayout,
            "parquet column count {} does not match encoder column count {}",
            parquet_columns.len(),
            partition_template.columns.len()
        ));
    }

    let mut symbol_data_idx = 0;
    let mut decoded_column_idx = 0;

    for (i, (column_template, &parquet_column)) in partition_template
        .columns
        .iter()
        .zip(parquet_columns)
        .enumerate()
    {
        let col_buf = if parquet_column == ABSENT_PARQUET_COLUMN {
            None
        } else {
            let col_buf = column_bufs.get(decoded_column_idx).ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "decoded column index {} out of range [0,{})",
                    decoded_column_idx,
                    column_bufs.len()
                )
            })?;
            decoded_column_idx += 1;
            if let Some(&[_, top_rows_hi]) = col_buf.top_rows().last() {
                if top_rows_hi > row_count as u64 {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "decoded column top rows end {} past row count {}, column index: {}",
                        top_rows_hi,
                        row_count,
                        i
                    ));
                }
            }
            Some(col_buf)
        };
        // An absent column has the empty layout of an all-null decoded chunk.
        let (data_ptr, data_size, aux_ptr, aux_size) =
            col_buf.map_or((std::ptr::null(), 0, std::ptr::null(), 0), |col_buf| {
                (
                    col_buf.data_ptr as *const u8,
                    col_buf.data_size,
                    col_buf.aux_ptr as *const u8,
                    col_buf.aux_size,
                )
            });
        let mut column = *column_template;
        column.row_count = row_count;
        // A _pm-backed decoder may elide a known all-null chunk entirely. Materialized
        // buffers already contain their column-top null rows, so only the empty layout
        // becomes a writer column top; forwarding the decode annotation unconditionally
        // would apply those rows twice.
        column.column_top = if data_size != 0 || aux_size != 0 {
            0
        } else {
            row_count
        };
        column.primary_data = if data_size == 0 {
            &[]
        } else {
            if data_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decoded primary data pointer is null with non-zero size {}, column index: {}",
                    data_size,
                    i
                ));
            }
            // SAFETY: `data_ptr` points to decoded row group data owned by
            // `row_group_bufs`, which remains alive as long as the partition references it.
            unsafe { slice::from_raw_parts(data_ptr, data_size) }
        };

        if column.data_type.tag() == ColumnTypeTag::Symbol {
            if symbol_data_idx + 4 > symbol_data.len() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "symbol metadata is missing, column index: {}",
                    i
                ));
            }
            let values_ptr = symbol_data[symbol_data_idx] as *const u8;
            let values_size =
                checked_slice_len::<u8>(symbol_data[symbol_data_idx + 1], "symbol values size")?;
            let offsets_ptr = symbol_data[symbol_data_idx + 2] as *const u64;
            let symbol_count =
                checked_slice_len::<u64>(symbol_data[symbol_data_idx + 3], "symbol count")?;
            symbol_data_idx += 4;
            if !values_ptr.is_null() && values_size > 0 {
                // SAFETY: JNI caller guarantees a valid pointer to `values_size` bytes of symbol value data.
                // The memory is backed by Java and remains valid for the JNI call duration.
                column.secondary_data = unsafe { slice::from_raw_parts(values_ptr, values_size) };
            } else {
                column.secondary_data = &[];
            }

            if !offsets_ptr.is_null() && symbol_count > 0 {
                // SAFETY: JNI caller guarantees a valid pointer to `symbol_count` elements of symbol offset data.
                // The memory is backed by Java and remains valid for the JNI call duration.
                column.symbol_offsets = unsafe { slice::from_raw_parts(offsets_ptr, symbol_count) };
            } else {
                column.symbol_offsets = &[];
            }
        } else {
            column.secondary_data = if aux_size == 0 {
                &[]
            } else {
                if aux_ptr.is_null() {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "decoded auxiliary data pointer is null with non-zero size {}, column index: {}",
                        aux_size,
                        i
                    ));
                }
                // SAFETY: `aux_ptr` points to decoded row group auxiliary data owned by
                // `row_group_bufs`, which remains alive as long as the partition references it.
                unsafe { slice::from_raw_parts(aux_ptr, aux_size) }
            };
            column.symbol_offsets = &[];
        }

        new_partition.columns.push(column);
    }
    Ok(new_partition)
}

#[cfg(test)]
mod validation_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_read::ColumnChunkBuffers;
    use crate::parquet_write::schema::ParquetEncodingConfig;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};

    fn assert_error_contains<T>(result: ParquetResult<T>, expected: &str) {
        let err = result.err().expect("expected validation error");
        assert!(err.to_string().contains(expected), "got: {err}");
    }

    fn one_column_partition(data_type: ColumnType) -> Partition {
        Partition {
            table: String::new(),
            columns: vec![Column {
                id: 0,
                name: "column",
                data_type,
                row_count: 1,
                column_top: 0,
                primary_data: &[],
                secondary_data: &[],
                symbol_offsets: &[],
                designated_timestamp: false,
                not_null_hint: false,
                strided_timestamp_16: false,
                designated_timestamp_ascending: false,
                parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
                dense_symbol_dictionary: false,
            }],
        }
    }

    fn partition_of(data_types: &[ColumnType]) -> Partition {
        let template = one_column_partition(ColumnTypeTag::Int.into_type()).columns[0];
        Partition {
            table: String::new(),
            columns: data_types
                .iter()
                .enumerate()
                .map(|(i, &data_type)| Column { id: i as i32, data_type, ..template })
                .collect(),
        }
    }

    fn int_column_bufs(allocator_state: &TestAllocatorState, values: &[i32]) -> ColumnChunkBuffers {
        let mut column_bufs = ColumnChunkBuffers::new(allocator_state.allocator());
        for value in values {
            column_bufs
                .data_vec
                .extend_from_slice(&value.to_ne_bytes())
                .unwrap();
        }
        column_bufs.refresh_ptrs().unwrap();
        column_bufs
    }

    #[test]
    fn parquet_columns_are_validated() {
        let parquet_columns = [3i32, ABSENT_PARQUET_COLUMN, 0];
        let ptr = parquet_columns.as_ptr() as jlong;
        assert_eq!(
            checked_parquet_columns(ptr, 3, 3).unwrap(),
            &[3, ABSENT_PARQUET_COLUMN, 0]
        );
        assert_error_contains(
            checked_parquet_columns(ptr, 2, 3),
            "parquet column count 2 does not match encoder column count 3",
        );
        assert_error_contains(
            checked_parquet_columns(ptr, -1, 3),
            "parquet column count must not be negative: -1",
        );
        assert_error_contains(
            checked_parquet_columns(0, 3, 3),
            "parquet columns pointer is null",
        );
        let invalid = [0i32, -2];
        assert_error_contains(
            checked_parquet_columns(invalid.as_ptr() as jlong, 2, 2),
            "invalid parquet column index -2, column index: 1",
        );
        let invalid = [i32::MIN];
        assert_error_contains(
            checked_parquet_columns(invalid.as_ptr() as jlong, 1, 1),
            "invalid parquet column index -2147483648, column index: 0",
        );
    }

    #[test]
    fn decoded_partition_maps_decoded_columns_to_encoder_columns() {
        // The file holds the decoded columns of encoder columns 0 and 2, in that order;
        // encoder column 1 is absent from it.
        let allocator_state = TestAllocatorState::new();
        let column_bufs = vec![
            int_column_bufs(&allocator_state, &[10, 11, 12]),
            int_column_bufs(&allocator_state, &[20, 21, 22]),
        ];
        let int_type = ColumnTypeTag::Int.into_type();
        let partition = partition_of(&[int_type, int_type, int_type]);

        let converted = convert_row_group_buffers_to_partition(
            &partition,
            &column_bufs,
            &[7, ABSENT_PARQUET_COLUMN, 4],
            3,
            0,
        )
        .unwrap();

        assert_eq!(converted.columns.len(), 3);
        let expected_first: Vec<u8> = [10i32, 11, 12]
            .iter()
            .flat_map(|v| v.to_ne_bytes())
            .collect();
        let expected_last: Vec<u8> = [20i32, 21, 22]
            .iter()
            .flat_map(|v| v.to_ne_bytes())
            .collect();
        assert_eq!(converted.columns[0].primary_data, expected_first.as_slice());
        assert_eq!(converted.columns[0].column_top, 0);
        assert_eq!(converted.columns[1].column_top, 3);
        assert!(converted.columns[1].primary_data.is_empty());
        assert!(converted.columns[1].secondary_data.is_empty());
        assert_eq!(converted.columns[2].primary_data, expected_last.as_slice());
        assert_eq!(converted.columns[2].column_top, 0);
        for (i, column) in converted.columns.iter().enumerate() {
            assert_eq!(column.id, i as i32);
            assert_eq!(column.row_count, 3);
        }

        // Every encoder column absent: nothing decoded, all of them NULL.
        let converted = convert_row_group_buffers_to_partition(
            &partition,
            &[],
            &[ABSENT_PARQUET_COLUMN; 3],
            3,
            0,
        )
        .unwrap();
        assert!(converted
            .columns
            .iter()
            .all(|column| column.column_top == 3 && column.primary_data.is_empty()));
    }

    #[test]
    fn decoded_partition_rejects_too_few_decoded_columns() {
        let allocator_state = TestAllocatorState::new();
        let column_bufs = vec![int_column_bufs(&allocator_state, &[1])];
        let int_type = ColumnTypeTag::Int.into_type();
        let partition = partition_of(&[int_type, int_type]);

        assert_error_contains(
            convert_row_group_buffers_to_partition(&partition, &column_bufs, &[0, 1], 1, 0),
            "decoded column index 1 out of range [0,1)",
        );
        assert_error_contains(
            convert_row_group_buffers_to_partition(&partition, &column_bufs, &[0], 1, 0),
            "parquet column count 1 does not match encoder column count 2",
        );
    }

    #[test]
    fn decoded_partition_keeps_symbol_metadata_of_absent_symbol_columns() {
        // Symbol metadata has an entry per SYMBOL encoder column, absent ones included, so
        // the decoded SYMBOL column after an absent one takes the second entry.
        let allocator_state = TestAllocatorState::new();
        let column_bufs = vec![int_column_bufs(&allocator_state, &[0, 1])];
        let symbol_type = ColumnTypeTag::Symbol.into_type();
        let partition = partition_of(&[symbol_type, symbol_type]);
        let first_values = [1u8, 2];
        let first_offsets = [0u64];
        let second_values = [3u8, 4, 5];
        let second_offsets = [0u64, 1];
        let metadata = [
            first_values.as_ptr() as i64,
            first_values.len() as i64,
            first_offsets.as_ptr() as i64,
            first_offsets.len() as i64,
            second_values.as_ptr() as i64,
            second_values.len() as i64,
            second_offsets.as_ptr() as i64,
            second_offsets.len() as i64,
        ];

        let converted = convert_row_group_buffers_to_partition(
            &partition,
            &column_bufs,
            &[ABSENT_PARQUET_COLUMN, 0],
            2,
            metadata.as_ptr() as jlong,
        )
        .unwrap();

        assert_eq!(converted.columns[0].column_top, 2);
        assert!(converted.columns[0].primary_data.is_empty());
        assert_eq!(converted.columns[0].secondary_data, &first_values);
        assert_eq!(converted.columns[0].symbol_offsets, &first_offsets);
        assert_eq!(converted.columns[1].column_top, 0);
        assert_eq!(converted.columns[1].primary_data.len(), 8);
        assert_eq!(converted.columns[1].secondary_data, &second_values);
        assert_eq!(converted.columns[1].symbol_offsets, &second_offsets);
    }

    #[test]
    fn decoded_partition_rejects_missing_symbol_metadata_of_absent_column() {
        let symbol_type = ColumnTypeTag::Symbol.into_type();
        let partition = partition_of(&[symbol_type]);

        assert_error_contains(
            convert_row_group_buffers_to_partition(&partition, &[], &[ABSENT_PARQUET_COLUMN], 1, 0),
            "symbol metadata is missing, column index: 0",
        );
    }

    #[test]
    fn decoded_symbol_metadata_rejects_negative_lengths() {
        let allocator_state = TestAllocatorState::new();
        let column_bufs = vec![ColumnChunkBuffers::new(allocator_state.allocator())];
        let partition = one_column_partition(ColumnTypeTag::Symbol.into_type());

        for (field, metadata) in [
            ("symbol values size must not be negative", [0i64, -1, 0, 0]),
            ("symbol count must not be negative", [0i64, 0, 0, -1]),
        ] {
            let result = convert_row_group_buffers_to_partition(
                &partition,
                &column_bufs,
                &[0],
                1,
                metadata.as_ptr() as jlong,
            );
            assert_error_contains(result, field);
        }
    }

    #[test]
    fn decoded_partition_rejects_column_index_out_of_range() {
        let column_bufs = vec![];
        let partition = one_column_partition(ColumnTypeTag::Int.into_type());

        assert_error_contains(
            convert_row_group_buffers_to_partition(&partition, &column_bufs, &[0], 1, 0),
            "decoded column index 0 out of range [0,0)",
        );
    }

    #[test]
    fn decoded_partition_rejects_column_top_past_row_count() {
        let allocator_state = TestAllocatorState::new();
        let mut column_bufs = vec![ColumnChunkBuffers::new(allocator_state.allocator())];
        column_bufs[0].add_top_rows(0, 2).unwrap();
        let partition = one_column_partition(ColumnTypeTag::Int.into_type());

        assert_error_contains(
            convert_row_group_buffers_to_partition(&partition, &column_bufs, &[0], 1, 0),
            "decoded column top rows end 2 past row count 1, column index: 0",
        );

        // top rows up to the row count are of the decoded rows
        column_bufs[0].reset();
        column_bufs[0].add_top_rows(0, 1).unwrap();
        assert!(
            convert_row_group_buffers_to_partition(&partition, &column_bufs, &[0], 1, 0).is_ok()
        );
    }

    #[test]
    fn decoded_partition_rejects_missing_symbol_metadata() {
        let allocator_state = TestAllocatorState::new();
        let column_bufs = vec![ColumnChunkBuffers::new(allocator_state.allocator())];
        let partition = one_column_partition(ColumnTypeTag::Symbol.into_type());

        assert_error_contains(
            convert_row_group_buffers_to_partition(&partition, &column_bufs, &[0], 1, 0),
            "symbol metadata is missing, column index: 0",
        );
    }

    #[test]
    fn decoded_partition_rejects_null_aux_pointer_with_non_zero_size() {
        let allocator_state = TestAllocatorState::new();
        let mut column_bufs = vec![ColumnChunkBuffers::new(allocator_state.allocator())];
        column_bufs[0].aux_size = 1;
        let partition = one_column_partition(ColumnTypeTag::String.into_type());

        assert_error_contains(
            convert_row_group_buffers_to_partition(&partition, &column_bufs, &[0], 1, 0),
            "decoded auxiliary data pointer is null with non-zero size 1, column index: 0",
        );
    }

    #[test]
    fn decoded_partition_rejects_null_data_pointer_with_non_zero_size() {
        let allocator_state = TestAllocatorState::new();
        let mut column_bufs = vec![ColumnChunkBuffers::new(allocator_state.allocator())];
        column_bufs[0].data_size = 1;
        let partition = one_column_partition(ColumnTypeTag::Int.into_type());

        assert_error_contains(
            convert_row_group_buffers_to_partition(&partition, &column_bufs, &[0], 1, 0),
            "decoded primary data pointer is null with non-zero size 1, column index: 0",
        );
    }

    #[test]
    fn streaming_buffer_row_count_rejects_negative_values() {
        assert_eq!(checked_streaming_buffer_row_count(0).unwrap(), 0);
        assert_error_contains(
            checked_streaming_buffer_row_count(-1),
            "row count must not be negative: -1",
        );
        assert_error_contains(
            checked_streaming_buffer_row_count(jint::MIN),
            "row count must not be negative: -2147483648",
        );
        assert_error_contains(
            checked_non_negative_usize(jlong::MIN, "row count"),
            "row count must not be negative: -9223372036854775808",
        );
    }

    #[test]
    fn streaming_buffers_pointer_rejects_null() {
        assert_error_contains(
            checked_row_group_buffers_ptr(0),
            "row group buffers pointer is null",
        );
    }

    #[test]
    fn streaming_column_metadata_ignores_sentinel_sizes_on_null_pointers() {
        // Producers pair a null pointer with a sentinel size (e.g. PageFrame.getAuxPageSize()
        // reports -1 for a frame without an aux vector); the size must be ignored, not rejected.
        let mut partition = one_column_partition(ColumnTypeTag::Int.into_type());
        let mut metadata = [0i64; 7];
        metadata[2] = -1;
        metadata[4] = -1;
        metadata[6] = -1;
        update_partition_data(&mut partition, metadata.as_ptr(), 1)
            .expect("negative sizes alongside null pointers are producer sentinels");
        assert!(partition.columns[0].primary_data.is_empty());
        assert!(partition.columns[0].secondary_data.is_empty());
        assert!(partition.columns[0].symbol_offsets.is_empty());
    }

    #[test]
    fn streaming_column_metadata_rejects_negative_lengths() {
        let mut valid_partition = one_column_partition(ColumnTypeTag::Int.into_type());
        let valid_metadata = [0i64; 7];
        update_partition_data(&mut valid_partition, valid_metadata.as_ptr(), 1)
            .expect("zero-length metadata is valid");

        // A negative size on a live pointer is corrupt metadata, not a sentinel.
        let payload = [0u8; 8];
        let offsets = [0u64; 1];
        for (expected, addr_index, size_index, addr) in [
            (
                "primary column size must not be negative",
                1,
                2,
                payload.as_ptr() as i64,
            ),
            (
                "secondary column size must not be negative",
                3,
                4,
                payload.as_ptr() as i64,
            ),
            (
                "symbol offsets count must not be negative",
                5,
                6,
                offsets.as_ptr() as i64,
            ),
        ] {
            let mut partition = one_column_partition(ColumnTypeTag::Int.into_type());
            let mut metadata = [0i64; 7];
            metadata[addr_index] = addr;
            metadata[size_index] = -1;
            assert_error_contains(
                update_partition_data(&mut partition, metadata.as_ptr(), 1),
                expected,
            );
        }

        let mut negative_top = one_column_partition(ColumnTypeTag::Int.into_type());
        let mut metadata = [0i64; 7];
        metadata[0] = -1;
        assert_error_contains(
            update_partition_data(&mut negative_top, metadata.as_ptr(), 1),
            "column top must not be negative",
        );

        let mut partition = one_column_partition(ColumnTypeTag::Int.into_type());
        let mut metadata = [0i64; 7];
        metadata[0] = 2;
        assert_error_contains(
            update_partition_data(&mut partition, metadata.as_ptr(), 1),
            "column top 2 exceeds row count 1",
        );
    }

    #[test]
    fn slice_lengths_reject_element_count_overflow() {
        let too_many_u64s = (isize::MAX as usize / std::mem::size_of::<u64>()) + 1;
        assert!(checked_slice_len::<u64>(too_many_u64s as i64, "u64 count").is_err());
        assert_eq!(checked_slice_len::<u8>(7, "byte count").unwrap(), 7);
    }

    #[test]
    fn streaming_row_group_rejects_invalid_bounds() {
        assert_eq!(checked_row_group_args(0, 7, 7).unwrap(), (0, 7, 7, 0));
        assert_eq!(checked_row_group_args(2, 7, 9).unwrap(), (2, 7, 9, 2));
        assert!(checked_row_group_args(0, 9, 7).is_err());
        assert!(checked_row_group_args(-1, 0, 0).is_err());
        assert!(checked_row_group_args(0, -1, 0).is_err());
        assert!(checked_row_group_args(0, 0, -1).is_err());
        assert!(checked_row_group_args(0, jint::MIN, jint::MAX).is_err());
    }

    #[test]
    fn streaming_row_group_rejects_bounds_past_decoded_size() {
        let row_group_sizes = [10, 20];
        validate_row_group_bounds(&row_group_sizes, 0, 0, 10).unwrap();
        validate_row_group_bounds(&row_group_sizes, 1, 10, 20).unwrap();
        assert!(validate_row_group_bounds(&row_group_sizes, 0, 0, 11).is_err());
        assert!(validate_row_group_bounds(&row_group_sizes, 1, 21, 21).is_err());
        assert!(validate_row_group_bounds(&row_group_sizes, 2, 0, 0).is_err());
    }

    fn int_column_entry() -> [i64; 10] {
        // stride: [name_size, packed(id<<32|type), col_top, prim_addr, prim_size,
        //          sec_addr, sec_size, sym_addr, sym_count, encoding]
        let mut entry = [0i64; 10];
        entry[0] = 1; // one-byte column name "c"
        entry[1] = i64::from(ColumnType::new(ColumnTypeTag::Int, 0).code());
        entry
    }

    fn encode_one_column(col_data: &[i64; 10], row_count: i64) -> ParquetResult<Partition> {
        create_partition_descriptor(
            b"t".as_ptr(),
            1,
            1,
            b"c".as_ptr(),
            1,
            col_data.as_ptr(),
            10,
            row_count,
            -1,
        )
    }

    #[test]
    fn encode_partition_accepts_absent_columns_with_zero_sizes() {
        // populateEmptyPartition and absent secondary/symbol columns pass null pointers
        // with zero sizes; the unconditional non-negative checks must not reject them.
        let partition =
            encode_one_column(&int_column_entry(), 1).expect("null pointers with zero sizes");
        assert_eq!(partition.columns.len(), 1);
        assert!(partition.columns[0].primary_data.is_empty());
    }

    #[test]
    fn encode_partition_rejects_negative_column_sizes() {
        let live = [0u64; 1];
        let live_addr = live.as_ptr() as i64;
        for (expected, addr_slot, size_slot) in [
            ("primary column size must not be negative", 3, 4),
            ("secondary column size must not be negative", 5, 6),
            ("symbol offsets count must not be negative", 7, 8),
        ] {
            let mut entry = int_column_entry();
            entry[addr_slot] = live_addr;
            entry[size_slot] = -1;
            assert_error_contains(encode_one_column(&entry, 1), expected);
        }
    }

    #[test]
    fn encode_partition_rejects_negative_column_top_and_top_past_row_count() {
        let mut entry = int_column_entry();
        entry[2] = -1;
        assert_error_contains(
            encode_one_column(&entry, 1),
            "column top must not be negative",
        );

        entry[2] = 5;
        assert_error_contains(
            encode_one_column(&entry, 1),
            "column top 5 exceeds row count 1",
        );
    }

    #[test]
    fn encode_partition_rejects_oversized_column_name() {
        // A corrupt name size that overruns the name buffer must error, not panic-abort
        // the JVM through str::split_at.
        let mut entry = int_column_entry();
        entry[0] = 5; // name buffer is only one byte
        assert!(encode_one_column(&entry, 1).is_err());
    }

    #[test]
    fn encode_partition_rejects_negative_function_level_sizes() {
        let empty: [i64; 0] = [];
        assert_error_contains(
            create_partition_descriptor(
                b"t".as_ptr(),
                1,
                0,
                b"".as_ptr(),
                0,
                empty.as_ptr(),
                0,
                -1,
                -1,
            ),
            "row count must not be negative",
        );
        assert_error_contains(
            create_partition_descriptor(
                b"t".as_ptr(),
                1,
                -1,
                b"".as_ptr(),
                0,
                empty.as_ptr(),
                0,
                0,
                -1,
            ),
            "column count must not be negative",
        );
    }

    #[test]
    fn negative_row_offset_is_rejected() {
        assert_eq!(row_offset_from(0).unwrap(), 0);
        assert_eq!(row_offset_from(i64::MAX).unwrap(), i64::MAX as usize);
        assert_error_contains(row_offset_from(-1), "negative row_offset: -1");
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::io::AsRawFd;

    /// Creates a pipe and returns its (read_end, write_end) as raw fds. The
    /// caller owns both and must close whatever it still holds.
    fn make_pipe() -> (i32, i32) {
        let mut fds = [0i32; 2];
        // SAFETY: `fds` is a valid 2-element buffer for pipe(2) to populate.
        let rc = unsafe { libc::pipe(fds.as_mut_ptr()) };
        assert_eq!(rc, 0, "pipe() failed");
        (fds[0], fds[1])
    }

    /// Returns true iff the write end of the pipe whose read end is `read_fd`
    /// has been fully closed (no open fd refers to it).
    ///
    /// This observes the kernel pipe's write-side reference count via EOF, NOT
    /// a global fd number, so it is immune to fd-number recycling by the other
    /// tests cargo runs in parallel -- a thread reopening the same fd *number*
    /// for a different file does not add a reference to this pipe. A
    /// non-blocking read keeps it from hanging while the write end is open.
    fn pipe_write_end_closed(read_fd: i32) -> bool {
        // SAFETY: `read_fd` is a pipe read end owned by the caller.
        unsafe {
            let flags = libc::fcntl(read_fd, libc::F_GETFL);
            libc::fcntl(read_fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
            let mut buf = [0u8; 1];
            // read() == 0 means EOF: every write end is closed. -1 (EAGAIN)
            // means the write end is still open with no data buffered.
            libc::read(read_fd, buf.as_mut_ptr().cast::<libc::c_void>(), 1) == 0
        }
    }

    #[test]
    fn reader_writer_fd_aliased_returns_err_and_closes_fd() {
        // Hand the pipe's write end in as an aliased reader==writer fd. The
        // error path must take ownership and close it (seen as EOF on the read
        // end), not leak it.
        let (read_fd, write_fd) = make_pipe();
        let result = take_partition_updater_fds(write_fd, write_fd, -1);
        assert!(result.is_err(), "expected Err for aliased fds");
        assert!(
            pipe_write_end_closed(read_fd),
            "aliased reader/writer fd was not closed by the error path"
        );
        // SAFETY: `read_fd` is still owned here.
        unsafe { libc::close(read_fd) };
    }

    #[test]
    fn reader_writer_fd_aliased_also_closes_parquet_meta_fd() {
        let (read_shared, write_shared) = make_pipe();
        let (read_meta, write_meta) = make_pipe();

        let result = take_partition_updater_fds(write_shared, write_shared, write_meta);
        assert!(
            result.is_err(),
            "expected Err for aliased reader/writer fds"
        );
        assert!(
            pipe_write_end_closed(read_shared),
            "shared fd was not closed"
        );
        assert!(
            pipe_write_end_closed(read_meta),
            "parquet_meta fd was not closed on the error path"
        );
        // SAFETY: both read ends are still owned here.
        unsafe {
            libc::close(read_shared);
            libc::close(read_meta);
        }
    }

    #[test]
    fn distinct_fds_return_ok_and_retain_ownership() {
        let (read_r, write_r) = make_pipe();
        let (read_w, write_w) = make_pipe();

        let result = take_partition_updater_fds(write_r, write_w, -1);
        let (reader_file, writer_file, parquet_meta_fd_handle) =
            result.expect("distinct fds must succeed");
        assert!(parquet_meta_fd_handle.is_none());
        // Ownership transferred: the returned Files wrap exactly our fds...
        assert_eq!(reader_file.as_raw_fd(), write_r);
        assert_eq!(writer_file.as_raw_fd(), write_w);
        // ...and the helper did NOT close them itself -- both write ends stay
        // open while we hold the Files.
        assert!(
            !pipe_write_end_closed(read_r),
            "reader fd was closed; ownership not retained"
        );
        assert!(
            !pipe_write_end_closed(read_w),
            "writer fd was closed; ownership not retained"
        );
        // Dropping the returned Files closes the fds (OwnedFd guarantee) -> EOF.
        drop(reader_file);
        drop(writer_file);
        assert!(
            pipe_write_end_closed(read_r),
            "dropping reader File did not close the fd"
        );
        assert!(
            pipe_write_end_closed(read_w),
            "dropping writer File did not close the fd"
        );
        // SAFETY: both read ends are still owned here.
        unsafe {
            libc::close(read_r);
            libc::close(read_w);
        }
    }

    #[test]
    fn buffer_writer_returns_oom_io_error_instead_of_panicking() {
        use crate::allocator::TestAllocatorState;

        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(64);
        let mut backing: Vec<u8, QdbAllocator> = Vec::new_in(tas.allocator());
        // SAFETY: `backing` lives for the duration of `writer`.
        let mut writer = unsafe { BufferWriter::new_with_offset(&mut backing, 0) };
        let payload = vec![0xABu8; 4096];
        let err = writer
            .write(&payload)
            .expect_err("OOM must return io::Error instead of panicking");
        assert_eq!(err.kind(), std::io::ErrorKind::OutOfMemory);
        assert!(backing.is_empty());
        assert!(crate::allocator::take_last_alloc_error().is_none());

        // Also test OOM on init_offset resize path.
        let mut backing2: Vec<u8, QdbAllocator> = Vec::new_in(tas.allocator());
        let mut writer2 = unsafe { BufferWriter::new_with_offset(&mut backing2, 4096) };
        let err2 = writer2
            .write(b"hi")
            .expect_err("init_offset OOM must return io::Error");
        assert_eq!(err2.kind(), std::io::ErrorKind::OutOfMemory);
        assert!(backing2.is_empty());
        assert!(crate::allocator::take_last_alloc_error().is_none());

        // Speculative growth (8192) exceeds RSS limit, exact fallback (256) succeeds and must
        // clear the thread-local ALLOC_ERROR left by the failed speculative reservation.
        let tas_fallback = TestAllocatorState::new();
        tas_fallback.set_mem_rss_limit(4096);
        let mut backing3: Vec<u8, QdbAllocator> = Vec::new_in(tas_fallback.allocator());
        // SAFETY: `backing3` lives for the duration of `writer3`.
        let mut writer3 = unsafe { BufferWriter::new_with_offset(&mut backing3, 0) };
        let small_payload = vec![0x5Au8; 256];
        let written = writer3
            .write(&small_payload)
            .expect("exact fallback reservation must succeed under 4096-byte RSS limit");
        assert_eq!(written, small_payload.len());
        assert_eq!(backing3.as_slice(), small_payload.as_slice());
        assert!(crate::allocator::take_last_alloc_error().is_none());
        drop(backing3);
        assert_eq!(tas_fallback.rss_mem_used(), 0);
    }
}
