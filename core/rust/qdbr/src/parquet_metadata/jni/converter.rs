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

//! JNI bindings that generate `_pm` metadata and update its writer flag and base seqTxn.

use crate::allocator::QdbAllocator;
use crate::parquet::error::parquet_meta_err;
use crate::parquet::error::{fmt_err, ParquetError, ParquetErrorExt, ParquetResult};
use crate::parquet::io::FromRawFdI32Ext;
use crate::parquet::qdb_metadata::extract_qdb_meta;
use crate::parquet_read::decode_column::{decode_single_timestamp_value, reconstruct_descriptor};
use crate::parquet_write::update::publish_parquet_meta_with_sync;
use jni::objects::JClass;
use jni::sys::jboolean;
use jni::JNIEnv;
use memmap2::Mmap;
use parquet2::metadata::FileMetaData;
use parquet2::read::read_metadata_with_size;
use qdb_parquet_meta::convert::{
    convert_from_parquet, is_written_by_questdb, physical_type_to_u8, SliceBloomFilterSource,
    TsStatsBackfill,
};
use qdb_parquet_meta::error::{ParquetMetaError, ParquetMetaErrorKind};
use qdb_parquet_meta::types::{
    SeqTxn, FOOTER_CHECKSUM_SIZE, FOOTER_TRAILER_SIZE, HEADER_PARQUET_META_FILE_SIZE_OFF,
};
use qdb_parquet_meta::{ParquetMetaReader, ParquetMetaUpdateWriter};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::mem::ManuallyDrop;

/// Reads parquet metadata, generates the `_pm` file, writes it, and returns
/// the parquet meta file size. On error, throws a `CairoException` and returns -1.
///
/// `allocator` is a `QdbAllocator` pointer (from `Unsafe.getNativeAllocator`)
/// used only when we have to backfill missing designated-timestamp statistics.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetMetadataWriter_generate(
    mut env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
    parquet_fd: i32,
    parquet_file_size: i64,
    parquet_meta_fd: i32,
) -> i64 {
    let env = &mut env;
    if parquet_file_size < 0 {
        let err = parquet_meta_err!(
            ParquetMetaErrorKind::InvalidValue,
            "negative parquet file size: {}",
            parquet_file_size
        );
        return err.into_cairo_exception().throw::<i64>(env);
    }
    match generate_parquet_meta(
        allocator,
        parquet_fd,
        parquet_file_size as u64,
        parquet_meta_fd,
    ) {
        Ok(parquet_meta_file_size) => parquet_meta_file_size as i64,
        Err(mut err) => {
            err.add_context("error in ParquetMetadataWriter.generate");
            err.into_cairo_exception().throw::<i64>(env)
        }
    }
}

/// Records in an existing `_pm` that QuestDB's parquet writer wrote the partition, for a `_pm`
/// written before the record existed. Appends a footer that repeats the committed snapshot with
/// `WRITTEN_BY_QUESTDB_BIT` set and publishes it through the header, as an incremental update
/// does, so a crash before the header patch leaves the committed snapshot in place.
///
/// Returns the new `_pm` size, 0 when the committed footer already carries the bit, and -1 when
/// another writer wrote the parquet file or the committed footer does not describe
/// `parquet_file_size` (a stale `_pm` the table writer regenerates). On error, throws a
/// `CairoException`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetMetadataWriter_markWrittenByQuestDB(
    mut env: JNIEnv,
    _class: JClass,
    parquet_fd: i32,
    parquet_file_size: i64,
    parquet_meta_fd: i32,
) -> i64 {
    let env = &mut env;
    let res = (|| -> ParquetResult<i64> {
        let parquet_file_size = u64::try_from(parquet_file_size).map_err(|_| {
            parquet_meta_err!(
                ParquetMetaErrorKind::InvalidValue,
                "negative parquet file size: {}",
                parquet_file_size
            )
        })?;
        // Java owns the fds.
        let mut parquet_file = ManuallyDrop::new(unsafe { File::from_raw_fd_i32(parquet_fd) });
        let mut parquet_meta_file =
            ManuallyDrop::new(unsafe { File::from_raw_fd_i32(parquet_meta_fd) });
        mark_written_by_questdb(&mut parquet_file, parquet_file_size, &mut parquet_meta_file)
    })();
    match res {
        Ok(result) => result,
        Err(mut err) => {
            err.add_context("error in ParquetMetadataWriter.markWrittenByQuestDB");
            err.into_cairo_exception().throw::<i64>(env)
        }
    }
}

pub(crate) fn mark_written_by_questdb(
    parquet_file: &mut File,
    parquet_file_size: u64,
    parquet_meta_file: &mut File,
) -> ParquetResult<i64> {
    mark_written_by_questdb_with_sync_data(
        parquet_file,
        parquet_file_size,
        parquet_meta_file,
        File::sync_data,
    )
}

fn mark_written_by_questdb_with_sync_data<S>(
    parquet_file: &mut File,
    parquet_file_size: u64,
    parquet_meta_file: &mut File,
    sync_data: S,
) -> ParquetResult<i64>
where
    S: FnMut(&File) -> std::io::Result<()>,
{
    let mut committed_size = [0u8; 8];
    parquet_meta_file.seek(SeekFrom::Start(0))?;
    parquet_meta_file.read_exact(&mut committed_size)?;
    let committed_size = u64::from_le_bytes(committed_size);
    let file_size = parquet_meta_file.metadata()?.len();
    if committed_size > file_size {
        return Err(parquet_meta_err!(
            ParquetMetaErrorKind::Truncated,
            "_pm header size {} exceeds file size {}",
            committed_size,
            file_size
        ));
    }
    let mut existing = vec![0u8; committed_size as usize];
    parquet_meta_file.seek(SeekFrom::Start(0))?;
    parquet_meta_file
        .read_exact(&mut existing)
        .context("could not read _pm file")?;

    let reader = ParquetMetaReader::from_file_size(&existing, committed_size)?;
    reader.verify_checksum()?;
    let footer = reader.footer();
    if footer.parquet_file_size()? != parquet_file_size {
        return Ok(-1);
    }
    if footer.feature_flags().is_written_by_questdb() {
        return Ok(0);
    }
    let metadata = read_metadata_with_size(parquet_file, parquet_file_size)
        .context("could not read parquet metadata")?;
    if !is_written_by_questdb(metadata.created_by.as_deref()) {
        return Ok(-1);
    }

    let mut updater = ParquetMetaUpdateWriter::new(&existing, committed_size)?;
    updater.inherit_seq_txn();
    updater.written_by_questdb(true);
    let (append_bytes, new_size) = updater.finish_appending_at(committed_size)?;
    parquet_meta_file.seek(SeekFrom::Start(committed_size))?;
    parquet_meta_file
        .write_all(&append_bytes)
        .context("could not append _pm footer")?;
    publish_parquet_meta_with_sync(parquet_meta_file, new_size, true, true, sync_data)?;
    Ok(new_size as i64)
}

/// Stamps `seq_txn` as the base seqTxn of the `_pm` footer that describes `parquet_file_size`
/// (or clears `SEQ_TXN_BIT` when `seq_txn == -1`), appending a footer and committing it through
/// the header (skipping fsync barriers when `sync` is `0`). Throws a `CairoException` on error.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetMetadataWriter_setBaseSeqTxn(
    mut env: JNIEnv,
    _class: JClass,
    parquet_meta_fd: i32,
    parquet_file_size: i64,
    seq_txn: i64,
    sync: jboolean,
) {
    let env = &mut env;
    if parquet_file_size < 0 || seq_txn < -1 {
        let err = parquet_meta_err!(
            ParquetMetaErrorKind::InvalidValue,
            "invalid base seqTxn stamp [parquetFileSize={}, seqTxn={}]",
            parquet_file_size,
            seq_txn
        );
        return err.into_cairo_exception().throw::<()>(env);
    }
    // Java owns the fd: ManuallyDrop keeps Rust from closing it.
    let mut file = ManuallyDrop::new(unsafe { File::from_raw_fd_i32(parquet_meta_fd) });
    if let Err(mut err) = set_base_seq_txn(&mut file, parquet_file_size as u64, seq_txn, sync != 0)
    {
        err.add_context("error in ParquetMetadataWriter.setBaseSeqTxn");
        err.into_cairo_exception().throw::<()>(env)
    }
}

fn set_base_seq_txn(
    file: &mut File,
    parquet_file_size: u64,
    seq_txn: i64,
    sync: bool,
) -> ParquetResult<()> {
    let seq_txn = if seq_txn < 0 {
        SeqTxn::UNSET
    } else {
        SeqTxn::new(seq_txn)
    };
    let expected = seq_txn.is_set().then_some(seq_txn);
    append_footer_with_sync(
        file,
        parquet_file_size,
        sync,
        |reader| reader.seq_txn() == expected,
        |update| {
            update.seq_txn(seq_txn);
        },
        File::sync_data,
        File::sync_all,
    )
}

// The chain walk bounds both offsets by the mapping. Keep the size calculation checked
// independently so a change to footer resolution cannot wrap a corrupt offset.
fn resolved_footer_size(offset: u64, crc_offset: usize) -> ParquetResult<u64> {
    offset
        .checked_add(crc_offset as u64)
        .and_then(|s| s.checked_add((FOOTER_CHECKSUM_SIZE + FOOTER_TRAILER_SIZE) as u64))
        .ok_or_else(|| {
            parquet_meta_err!(
                ParquetMetaErrorKind::InvalidValue,
                "resolved _pm size overflow [footer_offset={}, crc_offset={}]",
                offset,
                crc_offset
            )
        })
}

/// Appends a copy of the footer that describes `parquet_file_size`, changed by `update`, and commits
/// it through the header. Appends nothing when `is_done` holds for that footer; when `sync` is
/// false (`CommitMode.NOSYNC`), skips all fsync barriers and returns immediately on replay.
fn append_footer_with_sync<SD, SA>(
    file: &mut File,
    parquet_file_size: u64,
    sync: bool,
    is_done: impl FnOnce(&ParquetMetaReader) -> bool,
    update: impl FnOnce(&mut ParquetMetaUpdateWriter),
    sync_data: SD,
    sync_all: SA,
) -> ParquetResult<()>
where
    SD: FnMut(&File) -> std::io::Result<()>,
    SA: FnMut(&File) -> std::io::Result<()>,
{
    // 1. Resolve the footer of `parquet_file_size` below the committed size the header holds.
    // SAFETY: Java holds the writer lock over the partition, and the map is dropped before any write.
    let mmap = unsafe { Mmap::map(&*file) }.map_err(ParquetError::from)?;
    let off = HEADER_PARQUET_META_FILE_SIZE_OFF;
    if mmap.len() < off + 8 {
        return Err(parquet_meta_err!(
            ParquetMetaErrorKind::Truncated,
            "_pm too small to hold its committed size: {} bytes",
            mmap.len()
        ));
    }
    let committed_size = u64::from_le_bytes(mmap[off..off + 8].try_into().expect("8 bytes"));
    let (offset, footer) =
        ParquetMetaReader::find_footer_for_parquet_size(&mmap, committed_size, parquet_file_size)?;
    let resolved_size = resolved_footer_size(offset, footer.crc_offset())?;
    let reader = ParquetMetaReader::from_file_size(&mmap[..], resolved_size)?;
    reader.verify_checksum()?;

    // 2. A replay after the header write keeps the footer it finds. In sync modes, that write's
    // final fsync may have failed and left the page clean: dirty it with the same bytes so this
    // fsync reaches disk. In NOSYNC mode, do zero writes and zero syncs.
    if is_done(&reader) {
        drop(mmap);
        if !sync {
            return Ok(());
        }
        return publish_parquet_meta_with_sync(file, committed_size, true, false, sync_all);
    }

    // 3. Append the changed footer, preserving any newer footer past the resolved one.
    let mut writer = ParquetMetaUpdateWriter::new(&mmap[..], resolved_size)?;
    update(&mut writer);
    let (append_bytes, new_parquet_meta_file_size) = writer.finish_appending_at(committed_size)?;
    drop(mmap);
    file.seek(SeekFrom::Start(committed_size))?;
    file.write_all(&append_bytes)
        .context("could not append _pm footer")?;
    publish_parquet_meta_with_sync(file, new_parquet_meta_file_size, sync, true, sync_data)
}

#[allow(clippy::explicit_auto_deref)]
fn generate_parquet_meta(
    allocator: *const QdbAllocator,
    parquet_fd: i32,
    parquet_file_size: u64,
    parquet_meta_fd: i32,
) -> ParquetResult<u64> {
    // Wrap fds in ManuallyDrop so Rust never closes them — Java owns the fds.
    let mut parquet_file = ManuallyDrop::new(unsafe { File::from_raw_fd_i32(parquet_fd) });

    // Read parquet file metadata.
    let metadata = read_metadata_with_size(&mut *parquet_file, parquet_file_size)
        .context("could not read parquet metadata")?;

    // Extract optional QuestDB metadata.
    let qdb_meta = extract_qdb_meta(&metadata)?;

    // Compute parquet footer offset and length.
    // Parquet file layout: [data] [thrift footer] [footer_length: i32 LE] [PAR1: 4B]
    // So footer_length is at file_size - 8, and footer starts at file_size - 8 - footer_length.
    let footer_length = read_parquet_footer_length(&mut *parquet_file, parquet_file_size)
        .context("could not read parquet footer length")?;
    let parquet_footer_offset = parquet_file_size
        .checked_sub(8)
        .and_then(|s| s.checked_sub(footer_length as u64))
        .ok_or_else(|| {
            parquet_meta_err!(
                ParquetMetaErrorKind::InvalidValue,
                "parquet footer length {} exceeds file size {}",
                footer_length,
                parquet_file_size
            )
        })?;

    // mmap the parquet file so the converter can: (1) inline parquet bloom
    // bitsets into `_pm`, and (2) backfill missing inline min/max ts stats
    // for the designated timestamp column. mmap overhead is negligible on
    // the migration path; both lookups are invoked only when needed.
    //
    // Safety: we hold an exclusive ManuallyDrop borrow on `parquet_file` for
    // the duration of the mmap, and the file is not truncated or written to
    // concurrently because Mig940/snapshot-restore open it read-only.
    let file_data = unsafe { Mmap::map(&*parquet_file) }.map_err(|e| {
        parquet_meta_err!(
            ParquetMetaErrorKind::InvalidValue,
            "could not mmap parquet file: {}",
            e
        )
    })?;
    let bloom_source = SliceBloomFilterSource::new(&file_data);

    let sorting_cols =
        qdb_parquet_meta::convert::resolve_sorting_columns(&metadata, qdb_meta.as_ref())
            .map_err(ParquetError::from)?;
    let designated_ts = qdb_parquet_meta::convert::detect_designated_timestamp(
        &metadata,
        qdb_meta.as_ref(),
        &sorting_cols,
    );

    let backfill: Option<Box<TsStatsBackfill<'_>>> = if designated_ts >= 0 {
        let ts_col = designated_ts as usize;
        let allocator_ptr = allocator;
        let metadata_ref = &metadata;
        let file_data_ref: &[u8] = &file_data;
        Some(Box::new(move |rg_idx, row_lo, row_hi| {
            decode_single_ts_value_from_parquet(
                allocator_ptr,
                file_data_ref,
                metadata_ref,
                rg_idx,
                ts_col,
                row_lo,
                row_hi,
            )
            .map_err(|e| {
                ParquetMetaError::with_descr(ParquetMetaErrorKind::Conversion, e.to_string())
            })
        }))
    } else {
        None
    };

    let (parquet_meta_bytes, _parquet_meta_footer_offset) = convert_from_parquet(
        &metadata,
        qdb_meta.as_ref(),
        parquet_footer_offset,
        footer_length,
        &bloom_source,
        backfill.as_deref(),
    )
    .context("could not convert parquet metadata to parquet meta file")?;

    let parquet_meta_file_size = parquet_meta_bytes.len() as u64;

    // Write the _pm file. ManuallyDrop ensures the fd is never closed by Rust.
    let mut parquet_meta_file =
        ManuallyDrop::new(unsafe { File::from_raw_fd_i32(parquet_meta_fd) });
    parquet_meta_file
        .write_all(&parquet_meta_bytes)
        .map_err(ParquetError::from)
        .context("could not write parquet meta file")?;
    // Persist the new _pm before the JNI call returns. Java is expected to
    // fsync as well, but doing it here provides defence in depth: every
    // caller of this entry point gets a durable _pm regardless of the Java
    // close ordering.
    parquet_meta_file
        .sync_data()
        .map_err(ParquetError::from)
        .context("could not fsync parquet meta file")?;

    Ok(parquet_meta_file_size)
}

/// Decode a single i64 timestamp value from a parquet column chunk using
/// `FileMetaData`. Mirrors `decode_single_ts_from_pm` but reads from parquet
/// metadata directly, so it is callable from Mig941 before any `_pm` exists.
pub(crate) fn decode_single_ts_value_from_parquet(
    allocator: *const QdbAllocator,
    file_data: &[u8],
    metadata: &FileMetaData,
    rg_idx: usize,
    ts_col: usize,
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<i64> {
    let rg_meta = metadata.row_groups.get(rg_idx).ok_or_else(|| {
        fmt_err!(
            InvalidType,
            "row group index {} out of range [0, {})",
            rg_idx,
            metadata.row_groups.len()
        )
    })?;
    let cols = rg_meta.columns();
    let col_chunk = cols.get(ts_col).ok_or_else(|| {
        fmt_err!(
            InvalidType,
            "timestamp column index {} out of range [0, {})",
            ts_col,
            cols.len()
        )
    })?;
    let (byte_range_start, total_compressed) = col_chunk.byte_range();
    let col_desc = col_chunk.descriptor();
    let field_info = &col_desc.descriptor.primitive_type.field_info;
    let column_name = field_info.name.clone();
    let descriptor = reconstruct_descriptor(
        physical_type_to_u8(col_desc.descriptor.primitive_type.physical_type),
        match col_desc.descriptor.primitive_type.physical_type {
            parquet2::schema::types::PhysicalType::FixedLenByteArray(len) => len as i32,
            _ => 0,
        },
        col_desc.descriptor.max_rep_level.try_into().unwrap_or(0),
        col_desc.descriptor.max_def_level.try_into().unwrap_or(0),
        field_info.repetition,
    );
    decode_single_timestamp_value(
        allocator,
        file_data,
        byte_range_start as usize,
        total_compressed as usize,
        col_chunk.compression(),
        descriptor,
        col_chunk.num_values().max(0),
        &column_name,
        rg_idx,
        row_lo,
        row_hi,
    )
}

fn read_parquet_footer_length(file: &mut File, file_size: u64) -> ParquetResult<u32> {
    // The last 8 bytes of a parquet file are: [footer_length: i32 LE] [PAR1: 4B]
    let seek_pos = file_size.checked_sub(8).ok_or_else(|| {
        parquet_meta_err!(
            ParquetMetaErrorKind::Truncated,
            "parquet file too small: {} bytes",
            file_size
        )
    })?;
    file.seek(SeekFrom::Start(seek_pos))
        .map_err(ParquetError::from)?;
    let mut buf = [0u8; 4];
    file.read_exact(&mut buf).map_err(ParquetError::from)?;
    Ok(u32::from_le_bytes(buf))
}

#[cfg(test)]
mod tests {
    use super::{mark_written_by_questdb, set_base_seq_txn, SeqTxn};
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_write::file::ParquetWriter;
    use crate::parquet_write::schema::{Column, Partition};
    use parquet2::read::read_metadata_with_size;
    use qdb_core::col_type::ColumnTypeTag;
    use qdb_parquet_meta::convert::{convert_from_parquet, NoBloomFilterSource};
    use qdb_parquet_meta::types::ColumnFlags;
    use qdb_parquet_meta::{
        ParquetMetaReader, ParquetMetaUpdateWriter, ParquetMetaWriter, RowGroupBlockBuilder,
    };
    use std::fs::{File, OpenOptions};
    use std::io::{Cursor, Read, Seek, SeekFrom, Write};
    use tempfile::NamedTempFile;

    fn questdb_parquet(values: &[f64]) -> Vec<u8> {
        let data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let column = Column::from_raw_data(
            0,
            "d",
            ColumnTypeTag::Double.into_type().code(),
            0,
            values.len(),
            data.as_ptr(),
            data.len(),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(Partition { table: "t".to_string(), columns: vec![column] })
            .unwrap();
        buf.into_inner()
    }

    /// Writes the parquet bytes and a `_pm` built from them as a writer from before
    /// `WRITTEN_BY_QUESTDB_BIT` built it, or as it builds one for a file with `created_by`.
    fn files(parquet: &[u8], created_by: Option<&str>) -> (NamedTempFile, NamedTempFile) {
        let mut parquet_file = NamedTempFile::new().unwrap();
        parquet_file.write_all(parquet).unwrap();
        let mut metadata =
            read_metadata_with_size(&mut Cursor::new(parquet), parquet.len() as u64).unwrap();
        metadata.created_by = created_by.map(str::to_string);
        let footer_length = u32::from_le_bytes(
            parquet[parquet.len() - 8..parquet.len() - 4]
                .try_into()
                .unwrap(),
        );
        let footer_offset = (parquet.len() - 8 - footer_length as usize) as u64;
        let (pm, _) = convert_from_parquet(
            &metadata,
            None,
            footer_offset,
            footer_length,
            &NoBloomFilterSource,
            None,
        )
        .unwrap();
        let mut pm_file = NamedTempFile::new().unwrap();
        pm_file.write_all(&pm).unwrap();
        (parquet_file, pm_file)
    }

    fn mark(parquet: &NamedTempFile, parquet_size: u64, pm: &NamedTempFile) -> i64 {
        let mut parquet_file = File::open(parquet.path()).unwrap();
        let mut pm_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(pm.path())
            .unwrap();
        mark_written_by_questdb(&mut parquet_file, parquet_size, &mut pm_file).unwrap()
    }

    fn read_pm(pm: &NamedTempFile) -> Vec<u8> {
        let mut bytes = Vec::new();
        File::open(pm.path())
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        bytes
    }

    fn committed_footer_is_written_by_questdb(pm: &[u8]) -> bool {
        let size = u64::from_le_bytes(pm[..8].try_into().unwrap());
        let reader = ParquetMetaReader::from_file_size(pm, size).unwrap();
        reader.verify_checksum().unwrap();
        reader.footer().feature_flags().is_written_by_questdb()
    }

    #[test]
    fn mark_sync_failure_preserves_a_readable_committed_snapshot_and_retries() {
        for fail_on in [1, 2] {
            let parquet = questdb_parquet(&[1.0, 2.0, 3.0]);
            let (parquet_file, pm_file) = files(&parquet, None);
            let before = read_pm(&pm_file);
            let old_size = before.len() as u64;
            let mut parquet_fd = File::open(parquet_file.path()).unwrap();
            let mut pm_fd = OpenOptions::new()
                .read(true)
                .write(true)
                .open(pm_file.path())
                .unwrap();
            let mut calls = 0;
            let err = super::mark_written_by_questdb_with_sync_data(
                &mut parquet_fd,
                parquet.len() as u64,
                &mut pm_fd,
                |_| {
                    calls += 1;
                    let bytes = read_pm(&pm_file);
                    let header = u64::from_le_bytes(bytes[..8].try_into().unwrap());
                    assert_eq!(
                        header,
                        if calls == 1 {
                            old_size
                        } else {
                            bytes.len() as u64
                        }
                    );
                    assert_eq!(&before[8..], &bytes[8..before.len()]);
                    assert!(bytes.len() > before.len());
                    let appended =
                        ParquetMetaReader::from_file_size(&bytes, bytes.len() as u64).unwrap();
                    appended.verify_checksum().unwrap();
                    assert!(appended.footer().feature_flags().is_written_by_questdb());
                    assert_eq!(appended.footer().prev_parquet_meta_file_size(), old_size);
                    assert_eq!(appended.row_group_count(), 1);
                    if calls == fail_on {
                        Err(std::io::Error::other("marker sync fault"))
                    } else {
                        Ok(())
                    }
                },
            )
            .unwrap_err();
            assert_eq!(calls, fail_on);
            let expected = if fail_on == 1 {
                "could not fsync appended _pm snapshot before publication"
            } else {
                "could not fsync published _pm header"
            };
            assert!(err.to_string().contains(expected), "{err}");
            assert!(err.to_string().contains("marker sync fault"), "{err}");
            let failed = read_pm(&pm_file);
            let committed_size = u64::from_le_bytes(failed[..8].try_into().unwrap());
            let committed = ParquetMetaReader::from_file_size(&failed, committed_size).unwrap();
            committed.verify_checksum().unwrap();
            assert_eq!(committed.row_group_count(), 1);
            assert_eq!(
                committed.footer().feature_flags().is_written_by_questdb(),
                fail_on == 2
            );
            let retry = mark(&parquet_file, parquet.len() as u64, &pm_file);
            assert_eq!(retry, if fail_on == 1 { failed.len() as i64 } else { 0 });
            let after = read_pm(&pm_file);
            assert!(committed_footer_is_written_by_questdb(&after));
            assert_eq!(failed.len(), after.len());
            assert_eq!(0, mark(&parquet_file, parquet.len() as u64, &pm_file));
            assert_eq!(after, read_pm(&pm_file));
        }
    }

    #[test]
    fn mark_appends_a_footer_to_a_questdb_file_once() {
        let parquet = questdb_parquet(&[1.0, 2.0, 3.0]);
        let (parquet_file, pm_file) = files(&parquet, None);
        let before = read_pm(&pm_file);
        assert!(!committed_footer_is_written_by_questdb(&before));

        let new_size = mark(&parquet_file, parquet.len() as u64, &pm_file);
        assert!(new_size as usize > before.len());
        let after = read_pm(&pm_file);
        assert_eq!(new_size as usize, after.len());
        assert!(committed_footer_is_written_by_questdb(&after));
        // The committed snapshot stays byte for byte in place, and the new footer chains to it.
        assert_eq!(before[8..], after[8..before.len()]);
        let reader = ParquetMetaReader::from_file_size(&after, new_size as u64).unwrap();
        assert_eq!(
            reader.footer().prev_parquet_meta_file_size(),
            before.len() as u64
        );
        assert_eq!(reader.row_group_count(), 1);

        assert_eq!(0, mark(&parquet_file, parquet.len() as u64, &pm_file));
        assert_eq!(after, read_pm(&pm_file));
    }

    #[test]
    fn mark_records_a_file_questdb_8_wrote() {
        let parquet = std::fs::read(format!(
            "{}/../../src/test/resources/parquet/questdb_8_3_5_nan.parquet",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let (parquet_file, pm_file) = files(&parquet, None);
        assert!(mark(&parquet_file, parquet.len() as u64, &pm_file) > 0);
        assert!(committed_footer_is_written_by_questdb(&read_pm(&pm_file)));
    }

    #[test]
    fn mark_leaves_another_writers_file_and_a_stale_pm_alone() {
        let mut parquet = questdb_parquet(&[1.0, 2.0, 3.0]);
        let created_by = b"QuestDB version 9.0";
        let at = parquet
            .windows(created_by.len())
            .position(|w| w == created_by)
            .unwrap();
        parquet[at] = b'X';
        let (parquet_file, pm_file) = files(&parquet, None);
        let before = read_pm(&pm_file);
        assert_eq!(-1, mark(&parquet_file, parquet.len() as u64, &pm_file));
        assert_eq!(before, read_pm(&pm_file));

        let parquet = questdb_parquet(&[1.0, 2.0, 3.0]);
        let (parquet_file, pm_file) = files(&parquet, None);
        let before = read_pm(&pm_file);
        assert_eq!(-1, mark(&parquet_file, parquet.len() as u64 + 1, &pm_file));
        assert_eq!(before, read_pm(&pm_file));
    }

    #[test]
    fn mark_fails_on_a_corrupt_pm_or_parquet_file() {
        let parquet = questdb_parquet(&[1.0, 2.0, 3.0]);
        let try_mark = |parquet: &[u8], pm: &[u8]| {
            let mut parquet_file = NamedTempFile::new().unwrap();
            parquet_file.write_all(parquet).unwrap();
            let mut pm_file = NamedTempFile::new().unwrap();
            pm_file.write_all(pm).unwrap();
            let mut parquet_file = File::open(parquet_file.path()).unwrap();
            let mut pm_file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(pm_file.path())
                .unwrap();
            mark_written_by_questdb(&mut parquet_file, parquet.len() as u64, &mut pm_file)
        };
        let (_, pm_file) = files(&parquet, None);
        let pm = read_pm(&pm_file);

        assert!(try_mark(&parquet, &[]).is_err());
        let mut oversized = pm.clone();
        oversized[..8].copy_from_slice(&(pm.len() as u64 + 1).to_le_bytes());
        assert!(try_mark(&parquet, &oversized).is_err());
        let mut truncated = pm.clone();
        truncated[..8].copy_from_slice(&16u64.to_le_bytes());
        assert!(try_mark(&parquet, &truncated).is_err());
        let mut corrupt = pm.clone();
        corrupt[40] ^= 0xFF;
        assert!(try_mark(&parquet, &corrupt).is_err());
        // The _pm describes the file, but its parquet footer does not parse.
        let mut unreadable = parquet.clone();
        let footer_length = u32::from_le_bytes(
            parquet[parquet.len() - 8..parquet.len() - 4]
                .try_into()
                .unwrap(),
        );
        let footer_offset = parquet.len() - 8 - footer_length as usize;
        unreadable[footer_offset..parquet.len() - 8].fill(0xFF);
        assert!(try_mark(&unreadable, &pm).is_err());
    }

    #[test]
    fn mark_overwrites_the_tail_a_crash_before_the_header_patch_left() {
        let parquet = questdb_parquet(&[1.0, 2.0, 3.0]);
        let (parquet_file, pm_file) = files(&parquet, None);
        let before = read_pm(&pm_file);
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(pm_file.path())
                .unwrap();
            file.write_all(&[0xAB; 37]).unwrap();
        }
        assert!(mark(&parquet_file, parquet.len() as u64, &pm_file) > before.len() as i64);
        let after = read_pm(&pm_file);
        let size = u64::from_le_bytes(after[..8].try_into().unwrap());
        assert!(committed_footer_is_written_by_questdb(
            &after[..size as usize]
        ));

        let mut header = [0u8; 8];
        let mut file = File::open(pm_file.path()).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.read_exact(&mut header).unwrap();
        assert_eq!(size, u64::from_le_bytes(header));
    }

    // A `_pm` whose only footer describes a 4360-byte parquet file.
    fn write_pm(seq_txn: i64) -> (NamedTempFile, u64) {
        let mut writer = ParquetMetaWriter::new();
        writer.designated_timestamp(0);
        writer.add_column("ts", 0, 8, ColumnFlags::new(), 0, 0, 0, 0);
        let mut row_group = RowGroupBlockBuilder::new(1);
        row_group.set_num_rows(10);
        writer.add_row_group(row_group);
        writer.parquet_footer(4096, 256);
        writer.seq_txn(SeqTxn::new(seq_txn));
        let (bytes, _) = writer.finish().unwrap();
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(&bytes).unwrap();
        (file, 4096 + 256 + 8)
    }

    fn stamp(file: &NamedTempFile, parquet_size: u64) -> Option<SeqTxn> {
        let bytes = std::fs::read(file.path()).unwrap();
        let committed = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let (offset, footer) =
            ParquetMetaReader::find_footer_for_parquet_size(&bytes, committed, parquet_size)
                .unwrap();
        let size = offset + footer.crc_offset() as u64 + 8;
        ParquetMetaReader::from_file_size(&bytes, size)
            .unwrap()
            .seq_txn()
    }

    #[test]
    fn resolved_footer_size_checks_both_additions() {
        use super::{resolved_footer_size, ParquetMetaErrorKind};
        use crate::parquet::error::ParquetErrorReason;

        // The checksum and trailer each occupy four bytes.
        assert_eq!(resolved_footer_size(0, 0).unwrap(), 8);
        assert_eq!(resolved_footer_size(u64::MAX - 24, 16).unwrap(), u64::MAX);
        for offset in [u64::MAX - 23, u64::MAX - 15, u64::MAX] {
            let err = resolved_footer_size(offset, 16).unwrap_err();
            assert!(matches!(
                err.reason(),
                ParquetErrorReason::ParquetMeta(ParquetMetaErrorKind::InvalidValue)
            ));
            assert_eq!(
                err.to_string(),
                format!("resolved _pm size overflow [footer_offset={offset}, crc_offset=16]")
            );
        }
    }

    #[test]
    fn set_base_seq_txn_replaces_a_lower_or_higher_stamp() {
        for (old, new) in [(7, 42), (42, 7)] {
            let (pm, parquet_size) = write_pm(old);
            let mut file = File::options()
                .read(true)
                .write(true)
                .open(pm.path())
                .unwrap();
            set_base_seq_txn(&mut file, parquet_size, new, true).unwrap();
            assert_eq!(stamp(&pm, parquet_size), Some(SeqTxn::new(new)));
            // A replay finds its own stamp and appends nothing.
            let len = std::fs::metadata(pm.path()).unwrap().len();
            set_base_seq_txn(&mut file, parquet_size, new, true).unwrap();
            assert_eq!(std::fs::metadata(pm.path()).unwrap().len(), len);
        }
    }

    #[test]
    fn set_base_seq_txn_unsets_stamp_when_negative_one() {
        let (pm, parquet_size) = write_pm(42);
        let mut file = File::options()
            .read(true)
            .write(true)
            .open(pm.path())
            .unwrap();
        set_base_seq_txn(&mut file, parquet_size, -1, true).unwrap();
        assert_eq!(stamp(&pm, parquet_size), None);
        // Replaying unset finds SEQ_TXN_BIT already cleared and appends nothing.
        let len = std::fs::metadata(pm.path()).unwrap().len();
        set_base_seq_txn(&mut file, parquet_size, -1, false).unwrap();
        assert_eq!(std::fs::metadata(pm.path()).unwrap().len(), len);
    }

    #[test]
    fn set_base_seq_txn_sync_flag_controls_fsync_and_replay_writes() {
        use super::append_footer_with_sync;
        use std::sync::atomic::{AtomicUsize, Ordering};

        // 1. sync=false: appends and commits with 0 syncs; replay does 0 writes & 0 syncs
        //    (succeeding even on a read-only fd).
        let (pm, parquet_size) = write_pm(7);
        let mut file = File::options()
            .read(true)
            .write(true)
            .open(pm.path())
            .unwrap();
        let data_syncs = AtomicUsize::new(0);
        let all_syncs = AtomicUsize::new(0);
        let run_stamp = |target: &mut File, seq: SeqTxn, sync: bool| {
            append_footer_with_sync(
                target,
                parquet_size,
                sync,
                |r| r.seq_txn() == Some(seq),
                |u| {
                    u.seq_txn(seq);
                },
                |_| {
                    data_syncs.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                },
                |_| {
                    all_syncs.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                },
            )
            .unwrap();
        };

        let seq = SeqTxn::new(19);
        run_stamp(&mut file, seq, false);
        assert_eq!(stamp(&pm, parquet_size), Some(seq));
        assert_eq!(data_syncs.load(Ordering::Relaxed), 0);
        assert_eq!(all_syncs.load(Ordering::Relaxed), 0);

        let mut read_only = File::open(pm.path()).unwrap();
        run_stamp(&mut read_only, seq, false);
        assert_eq!(data_syncs.load(Ordering::Relaxed), 0);
        assert_eq!(all_syncs.load(Ordering::Relaxed), 0);

        // 2. sync=true: append runs 2 sync_data barriers; replay runs 1 sync_all barrier.
        let seq2 = SeqTxn::new(23);
        run_stamp(&mut file, seq2, true);
        assert_eq!(stamp(&pm, parquet_size), Some(seq2));
        assert_eq!(data_syncs.load(Ordering::Relaxed), 2);
        assert_eq!(all_syncs.load(Ordering::Relaxed), 0);

        run_stamp(&mut file, seq2, true);
        assert_eq!(data_syncs.load(Ordering::Relaxed), 2);
        assert_eq!(all_syncs.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn writer_flag_and_base_seq_txn_survive_each_others_updates() {
        let parquet = questdb_parquet(&[1.0, 2.0, 3.0]);
        let parquet_size = parquet.len() as u64;
        let (parquet_file, pm) = files(&parquet, None);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(pm.path())
            .unwrap();

        set_base_seq_txn(&mut file, parquet_size, 7, true).unwrap();
        assert!(mark(&parquet_file, parquet_size, &pm) > 0);
        assert_eq!(stamp(&pm, parquet_size), Some(SeqTxn::new(7)));

        set_base_seq_txn(&mut file, parquet_size, 8, true).unwrap();
        assert_eq!(stamp(&pm, parquet_size), Some(SeqTxn::new(8)));
        assert!(committed_footer_is_written_by_questdb(&read_pm(&pm)));
    }

    #[test]
    fn set_base_seq_txn_replay_keeps_a_newer_footer_committed() {
        let (pm, parquet_size) = write_pm(7);
        let mut bytes = std::fs::read(pm.path()).unwrap();
        let base_size = bytes.len() as u64;
        let mut update = ParquetMetaUpdateWriter::new(&bytes, base_size).unwrap();
        update.parquet_footer(8192, 256).seq_txn(SeqTxn::new(9));
        let (append, new_size) = update.finish().unwrap();
        bytes.extend_from_slice(&append);
        bytes[..8].copy_from_slice(&new_size.to_le_bytes());
        std::fs::write(pm.path(), &bytes).unwrap();
        let mut file = File::options()
            .read(true)
            .write(true)
            .open(pm.path())
            .unwrap();

        set_base_seq_txn(&mut file, parquet_size, 7, true).unwrap();

        assert_eq!(std::fs::read(pm.path()).unwrap(), bytes);
    }

    #[test]
    fn set_base_seq_txn_replay_rewrites_the_committed_size() {
        let (pm, parquet_size) = write_pm(7);
        let bytes = std::fs::read(pm.path()).unwrap();

        // A read-only handle fsyncs fine on Linux but cannot dirty the header page.
        let mut read_only = File::open(pm.path()).unwrap();
        assert!(set_base_seq_txn(&mut read_only, parquet_size, 7, true).is_err());

        let mut file = File::options()
            .read(true)
            .write(true)
            .open(pm.path())
            .unwrap();
        set_base_seq_txn(&mut file, parquet_size, 7, true).unwrap();
        assert_eq!(std::fs::read(pm.path()).unwrap(), bytes);
    }

    #[test]
    fn set_base_seq_txn_refuses_an_unknown_parquet_size() {
        let (pm, parquet_size) = write_pm(7);
        let mut file = File::options()
            .read(true)
            .write(true)
            .open(pm.path())
            .unwrap();
        assert!(set_base_seq_txn(&mut file, parquet_size + 1, 9, true).is_err());
        assert_eq!(stamp(&pm, parquet_size), Some(SeqTxn::new(7)));
    }

    #[test]
    fn mark_rejects_overflowing_parquet_footer_offset() {
        let parquet = questdb_parquet(&[1.0, 2.0, 3.0]);
        let mut parquet_file = NamedTempFile::new().unwrap();
        parquet_file.write_all(&parquet).unwrap();

        // Craft a valid-CRC `_pm` whose footer records parquet_footer_offset = u64::MAX
        // so `parquet_footer_offset + parquet_footer_length + 8` overflows u64.
        let mut writer = ParquetMetaWriter::new();
        writer.add_column(
            "d",
            0,
            ColumnTypeTag::Double as i32,
            ColumnFlags::new(),
            0,
            5,
            0,
            1,
        );
        writer.parquet_footer(u64::MAX, 0);
        let (pm_bytes, _) = writer.finish().unwrap();

        let mut pm_file = NamedTempFile::new().unwrap();
        pm_file.write_all(&pm_bytes).unwrap();

        let mut parquet_fd = File::open(parquet_file.path()).unwrap();
        let mut pm_fd = OpenOptions::new()
            .read(true)
            .write(true)
            .open(pm_file.path())
            .unwrap();
        let err = mark_written_by_questdb(&mut parquet_fd, parquet.len() as u64, &mut pm_fd)
            .expect_err("overflowing parquet_footer_offset must return Err, not panic or wrap");
        assert!(
            err.to_string().contains("parquet file size overflow"),
            "unexpected error: {err}"
        );
    }
}
