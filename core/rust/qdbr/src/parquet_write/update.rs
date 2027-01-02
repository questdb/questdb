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
use crate::allocator::QdbAllocator;
use crate::parquet::error::{
    fmt_err, ParquetError, ParquetErrorExt, ParquetErrorReason, ParquetResult,
};
use crate::parquet::qdb_metadata::{
    column_top_evidence, ColumnTopEvidence, QdbMeta, QdbMetaCol, QdbMetaColFormat, QDB_META_KEY,
};
use crate::parquet_metadata::convert::RowGroupDedupSort;
use crate::parquet_metadata::types::{SeqTxn, DEDUP_SORT_VERSION_UNSET};
use crate::parquet_write::file::{
    create_row_group_with_compression, pre_encode_compression, WriteOptions, WriterCompression,
};
use crate::parquet_write::schema::{
    to_compressions, to_encodings, to_parquet_schema, Column, Partition,
};
use parquet2::encoding::uleb128;
use parquet2::metadata::{FileMetaData, KeyValue, SchemaDescriptor, SortingColumn};
use parquet2::read::{read_metadata_with_footer_bytes, read_metadata_with_size};
use parquet2::schema::types::ParquetType;
use parquet2::schema::Repetition;
use parquet2::write;
use parquet2::write::footer_cache::FooterCache;
use parquet2::write::{
    write_row_group, ColumnOffsetsMetadata, CopiedColumnIndex, ParquetFile, Version,
};
use parquet_format_safe::thrift::protocol::{TCompactInputProtocol, TCompactOutputProtocol};
use parquet_format_safe::{
    ColumnChunk, ColumnMetaData, CompressionCodec, DataPageHeader, DictionaryPageHeader,
    Encoding as ThriftEncoding, OffsetIndex, PageEncodingStats, PageHeader, PageType, RowGroup,
    Statistics, Type,
};
use qdb_core::col_type::{ColumnType, ColumnTypeTag};
use qdb_parquet_meta::convert::{is_written_by_questdb, resolve_column_id};
use rapidhash::RapidHashMap;
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufWriter, Read as _, Seek, SeekFrom, Write as _};

/// Computes the contiguous byte range [start, end) of a row group's column
/// data, including the last column's bloom filter when present.  Non-last
/// columns' bloom filters sit between column chunks and are already covered
/// by the byte ranges; only the last column's bloom filter can extend past
/// the final column chunk.
trait RowGroupByteRange {
    fn data_byte_range<R: std::io::Read + Seek>(&self, reader: &mut R)
        -> ParquetResult<(u64, u64)>;
}

impl RowGroupByteRange for parquet2::metadata::RowGroupMetaData {
    fn data_byte_range<R: std::io::Read + Seek>(
        &self,
        reader: &mut R,
    ) -> ParquetResult<(u64, u64)> {
        let columns = self.columns();
        if columns.is_empty() {
            return Ok((0, 0));
        }
        let mut rg_start = u64::MAX;
        let mut rg_end = 0u64;
        let mut last_col_idx = 0usize;
        for (i, col) in columns.iter().enumerate() {
            let (start, len) = col.byte_range();
            rg_start = rg_start.min(start);
            let end = start + len;
            if end >= rg_end {
                rg_end = end;
                last_col_idx = i;
            }
        }
        if columns[last_col_idx]
            .metadata()
            .bloom_filter_offset
            .is_some()
        {
            let bf_total = parquet2::bloom_filter::total_size(&columns[last_col_idx], reader)?;
            if bf_total > 0 {
                let bf_offset = columns[last_col_idx]
                    .metadata()
                    .bloom_filter_offset
                    .unwrap() as u64;
                rg_end = rg_end.max(bf_offset + bf_total);
            }
        }
        Ok((rg_start, rg_end))
    }
}

#[repr(C)]
pub struct ParquetUpdater {
    allocator: QdbAllocator,
    reader: File,
    read_file_size: u64,
    parquet_file: ParquetFile<BufWriter<File>>,
    compression_options: WriterCompression,
    row_group_size: Option<usize>,
    data_page_size: Option<usize>,
    raw_array_encoding: bool,
    byte_stream_split_enabled: bool,
    bloom_filter_columns: HashSet<usize>,
    min_compression_ratio: f64,
    copy_buffer: Vec<u8>,
    file_metadata: FileMetaData,
    accumulated_unused_bytes: u64,
    old_footer_size: u64,
    is_rewrite: bool,
    symbol_schema_checked: bool,
    result_file_size: u64,
    result_unused_bytes: u64,
    target_qdb_meta: Option<QdbMeta>,
    target_col_id_to_pos: Option<RapidHashMap<i32, usize>>,
    /// The QuestDB column id of each column of the old file, resolved from QDB metadata with
    /// fallback to legacy parquet `field_id`, in the order of the old file's schema.
    old_column_ids: Vec<Option<i32>>,
    /// Column top of each column of the old file, keyed by column id: the top its QDB
    /// metadata gives, or 0 when the chunk null counts contradict it, see column_top_evidence().
    old_column_tops: RapidHashMap<i32, usize>,
    /// The QuestDB type of each column of the old file, in the order of its schema, as its QDB
    /// metadata gives it, see is_row_group_rewrite_unchanged().
    old_column_types: Vec<ColumnType>,
    /// The columns whose old top the chunk null counts cannot verify. with_kept_column_tops()
    /// keeps such a top only over rows the caller passes as 0.
    unverified_column_tops: HashSet<i32>,
    /// The row at which with_kept_column_tops() found a value below an unverified top, keyed by
    /// column id: the column keeps no top from that row on.
    lowered_column_tops: RapidHashMap<i32, usize>,
    /// Row count of the old file, the top of a column the old file lacks.
    old_row_count: usize,
    /// The update keeps a column top below this row count: the rows below it keep their
    /// position and values. 0 (the default) zeroes every top.
    column_top_row_limit: usize,
    parquet_meta_fd: Option<File>,
    parquet_meta_file_size: u64,
    // The append base: the `_pm` offset-0 header (the reader's getFileSize()),
    // threaded in from Java parallel to the parse anchor (parquet_meta_file_size).
    // New incremental bytes land here, strictly past any orphaned dead footer a
    // rolled-back update left between the parse anchor and the append base.
    append_base: u64,
    // The existing parquet data-file size, used only as a first-time (`<= 0`) vs
    // incremental gate in end(). It is not a `_pm` size.
    existing_parquet_file_size: i64,
    result_parquet_meta_size: i64,
    /// Apply-time `seqTxn` for the new `_pm` snapshot.
    seq_txn: SeqTxn,
    // Per-VARCHAR-column "still all-ASCII" tracker, keyed by column id.
    // Seeded at construction from the old qdb_meta's ascii flag:
    //   old.ascii == Some(true)  -> initial value `true`  (new writes verify it)
    //   old.ascii == Some(false) -> initial value `false` (any copied old row
    //                               group already carries non-ASCII bytes, so
    //                               the final flag can only be `Some(false)`)
    //   old.ascii == None        -> initial value `false` (unknown about old,
    //                               so be conservative)
    // set_target_schema() additionally seeds fresh VARCHAR columns from
    // ADD COLUMN as `true`: existing rows backfill with nulls, which have
    // no bytes to check, so a new column is trivially all-ASCII until a
    // write proves otherwise. Each write takes the encoder's check of the
    // bytes of every VARCHAR chunk it encodes, for this tracker and for the
    // per-chunk flags of `_pm` (see `chunk_ascii`).
    // Columns missing from the map at end() (no old entry and no
    // set_target_schema seeding) resolve to `false` via unwrap_or(false).
    varchar_all_ascii: RapidHashMap<i32, bool>,
    /// Deterministic work counters used by resource/performance regression
    /// tests. They also make hybrid-rewrite behavior observable without a
    /// timing-sensitive wall-clock assertion.
    hybrid_copied_column_chunks: u64,
    hybrid_encoded_column_chunks: u64,
    /// Set by [`Self::drop_index_row_map`]: an incremental `_pm` update keeps the identity index row map.
    is_index_row_map_dropped: bool,
    /// The dedup sort claim of each row group this updater wrote with one, see
    /// [`Self::set_last_row_group_dedup_sort`], keyed by the file offset of the row group's
    /// first page: end() finds the row group by it once the footer has its final row group order.
    dedup_sorts: RapidHashMap<u64, RowGroupDedupSort>,
    /// The ids of the written partitions' columns that are the non-timestamp dedup keys, in
    /// column id order, see [`Self::set_dedup_key_ids`].
    dedup_key_ids: Vec<i32>,
    /// For each row group written so far, by the file offset of its first page (see
    /// `row_group_first_page_offset()`): whether every value of each column chunk is ASCII, by
    /// output column. `_pm` keeps the flags per chunk; the parquet footer has one per column. A
    /// row group that flags no chunk is absent.
    chunk_ascii: RapidHashMap<u64, Vec<bool>>,
    /// The same flags of the source file, by row group and source column, as its `_pm` gives
    /// them, see [`Self::set_source_parquet_meta`]. A rewrite hands them to the chunks it copies.
    /// Empty when the caller gave no `_pm`: a copied chunk then carries no flag of its own.
    source_chunk_ascii: Vec<Vec<bool>>,
    /// The row groups of the source file an in-place update replaced or removed; it keeps the
    /// others.
    displaced_row_groups: HashSet<usize>,
}

pub(crate) fn publish_parquet_meta_with_sync<S>(
    parquet_meta_file: &mut File,
    new_file_size: u64,
    sync: bool,
    sync_tail_before_publish: bool,
    mut sync_data: S,
) -> ParquetResult<()>
where
    S: FnMut(&File) -> std::io::Result<()>,
{
    if sync && sync_tail_before_publish {
        sync_data(parquet_meta_file)
            .map_err(ParquetError::from)
            .context("could not fsync appended _pm snapshot before publication")?;
    }
    parquet_meta_file
        .seek(SeekFrom::Start(
            crate::parquet_metadata::types::HEADER_PARQUET_META_FILE_SIZE_OFF as u64,
        ))
        .map_err(ParquetError::from)?;
    parquet_meta_file
        .write_all(&new_file_size.to_le_bytes())
        .map_err(ParquetError::from)
        .context("could not patch header parquet_meta_file_size in _pm file")?;
    if sync {
        sync_data(parquet_meta_file)
            .map_err(ParquetError::from)
            .context("could not fsync published _pm header")?;
    }
    Ok(())
}

impl ParquetUpdater {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        allocator: QdbAllocator,
        mut reader: File,
        read_file_size: u64,
        writer: File,
        write_file_size: u64,
        sorting_columns: Option<Vec<SortingColumn>>,
        write_statistics: bool,
        raw_array_encoding: bool,
        compression_options: impl Into<WriterCompression>,
        row_group_size: Option<usize>,
        data_page_size: Option<usize>,
        bloom_filter_fpp: f64,
        min_compression_ratio: f64,
        parquet_meta_fd: Option<File>,
        parquet_meta_file_size: u64,
        append_base: u64,
        existing_parquet_file_size: i64,
        seq_txn: SeqTxn,
    ) -> ParquetResult<Self> {
        fn version_from(value: i32) -> ParquetResult<Version> {
            match value {
                1 => Ok(Version::V1),
                2 => Ok(Version::V2),
                _ => Err(fmt_err!(
                    InvalidLayout,
                    "invalid parquet version number: {value}"
                )),
            }
        }

        let is_rewrite = write_file_size == 0;

        let (metadata, footer_cache, old_footer_size) = if is_rewrite {
            let metadata = read_metadata_with_size(&mut reader, read_file_size)?;
            (metadata, None, 0u64)
        } else {
            // In update mode, also capture raw footer bytes for incremental serialization.
            let (metadata, raw_footer_bytes, footer_size) =
                read_metadata_with_footer_bytes(&mut reader, read_file_size)?;
            let cache = FooterCache::from_footer_bytes(raw_footer_bytes).map_err(|e| {
                ParquetError::with_descr(
                    ParquetErrorReason::Parquet2(parquet2::error::Error::oos(e.to_string())),
                    "could not build footer cache",
                )
            })?;
            (metadata, Some(cache), footer_size)
        };

        let file_metadata = metadata.clone();

        // Validate that the file was written by QuestDB and has consistent metadata.
        // O3 merge relies on QuestDB-specific metadata (column types, symbol tables,
        // unused_bytes tracking) that external Parquet writers don't produce.
        let num_parquet_cols = metadata.schema_descr.columns().len();
        let qdb_meta = metadata.key_value_metadata.as_ref().and_then(|kvs| {
            kvs.iter()
                .find(|kv| kv.key == QDB_META_KEY)
                .and_then(|kv| kv.value.as_ref())
        });
        let source_qdb_meta = match qdb_meta {
            None => {
                return Err(fmt_err!(
                    InvalidLayout,
                    "parquet file lacks '{}' metadata key; O3 merge requires files written by QuestDB",
                    QDB_META_KEY
                ));
            }
            Some(raw) => {
                let meta = QdbMeta::deserialize(raw)?;
                if meta.schema.len() != num_parquet_cols {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "QuestDB metadata schema has {} columns but parquet schema has {}",
                        meta.schema.len(),
                        num_parquet_cols
                    ));
                }
                meta
            }
        };

        // The caller's `sorting_columns` use the raw timestamp slot, stale after a
        // DROP COLUMN; recompute from the dense designated position in the source
        // qdb_meta, keeping a sort column only when both the caller and source have
        // one. Schema-change rewrites recompute it again in set_target_schema.
        let sorting_columns = sorting_columns.and(designated_ts_sorting_columns(&source_qdb_meta));

        // Detect which columns had bloom filters in any row group of the original file.
        let mut bloom_filter_columns = HashSet::new();
        for rg in &metadata.row_groups {
            for (i, col) in rg.columns().iter().enumerate() {
                if col.metadata().bloom_filter_offset.is_some() {
                    bloom_filter_columns.insert(i);
                }
            }
        }

        let version = version_from(metadata.version)?;
        let created_by = metadata.created_by.clone();
        let schema = metadata.schema_descr.clone();

        // Append/update matches the source's statistics setting so the file does
        // not end up with footer min/max on some row groups but not others: encode
        // them for the new groups iff the source carries any chunk statistics.
        // Read that from the statistics, not the page index. ADD COLUMN raw-copies
        // the data columns (keeping their stats) without a ColumnIndex and
        // backfills a null column whose statistics hold only its null_count, or
        // nothing when the rewrite writes no statistics, so a file can
        // legitimately carry statistics with no index; hence `any`, not `all`
        // (the null column may have none). ColumnIndex uniformity is a separate
        // decision, gated by source_column_indexed in end(). A rewrite keeps the
        // runtime config; an empty source has nothing to match.
        let write_statistics = if is_rewrite || metadata.row_groups.is_empty() {
            write_statistics
        } else {
            metadata
                .row_groups
                .iter()
                .any(|rg| rg.columns().iter().any(|c| c.statistics().is_some()))
        };
        let options = write::WriteOptions { write_statistics, version, bloom_filter_fpp };

        let old_column_ids: Vec<Option<i32>> = metadata
            .schema_descr
            .fields()
            .iter()
            .enumerate()
            .map(|(i, field)| {
                let qdb_id = source_qdb_meta.schema.get(i).and_then(|c| c.id);
                let resolved = resolve_column_id(qdb_id, field.get_field_info().id);
                (resolved >= 0).then_some(resolved)
            })
            .collect();

        // Seed the per-column "still all-ASCII" tracker from the old qdb_meta.
        // Columns whose old ascii was already Some(false) or None get `false`
        // here: there is no path back to Some(true) once any old data has
        // been seen as non-ASCII (or as unknown), because copied row groups
        // carry that data through. track_varchar_all_ascii() downgrades a column
        // starting at `true` to `false` on the first chunk whose bytes the
        // encoder found non-ASCII.
        let mut varchar_all_ascii: RapidHashMap<i32, bool> = RapidHashMap::default();
        for (i, col) in source_qdb_meta.schema.iter().enumerate() {
            if col.column_type.tag() != ColumnTypeTag::Varchar {
                continue;
            }
            if let Some(col_id) = old_column_ids.get(i).copied().flatten() {
                varchar_all_ascii.insert(col_id, col.ascii == Some(true));
            }
        }

        let (parquet_file, accumulated_unused_bytes) = if is_rewrite {
            // Rewrite mode: write to a fresh file
            let writer = BufWriter::with_capacity(64 * 1024, writer);
            let pf = ParquetFile::with_sorting_columns(
                writer,
                schema,
                options,
                created_by,
                sorting_columns,
            );
            (pf, 0u64)
        } else {
            // Update mode: append to existing file.
            let accumulated_unused_bytes = source_qdb_meta.unused_bytes;

            // Seek writer to end of file before wrapping in BufWriter so new data is appended
            // after existing content. The reader and writer are separate fds; reading metadata
            // only moves the reader cursor.
            let mut writer = writer;
            writer.seek(SeekFrom::Start(write_file_size))?;
            let writer = BufWriter::with_capacity(64 * 1024, writer);

            let pf = ParquetFile::new_updater(
                writer,
                write_file_size,
                schema,
                options,
                created_by,
                sorting_columns,
                metadata.into_thrift(),
                footer_cache,
            );
            (pf, accumulated_unused_bytes)
        };

        // An O3 merge of QuestDB 9.3.3 or older kept the footer metadata of the file it updated
        // in place, so a top there can cover rows the merge gave values. A top that the chunk
        // null counts contradict ends, as the merge would have ended it natively.
        let mut unverified_column_tops = HashSet::new();
        let old_column_tops: RapidHashMap<i32, usize> = source_qdb_meta
            .schema
            .iter()
            .enumerate()
            .filter_map(|(index, col)| {
                let id = old_column_ids.get(index).copied().flatten()?;
                let top = match column_top_evidence(
                    &file_metadata,
                    index,
                    col.column_type,
                    col.column_top,
                ) {
                    ColumnTopEvidence::Verified => col.column_top,
                    ColumnTopEvidence::Contradicted => 0,
                    ColumnTopEvidence::Unverifiable => {
                        unverified_column_tops.insert(id);
                        col.column_top
                    }
                };
                Some((id, top))
            })
            .collect();
        let old_column_types = source_qdb_meta
            .schema
            .iter()
            .map(|col| col.column_type)
            .collect();
        let old_row_count = file_metadata
            .row_groups
            .iter()
            .map(|rg| rg.num_rows())
            .sum();

        Ok(ParquetUpdater {
            allocator,
            reader,
            read_file_size,
            parquet_file,
            compression_options: compression_options.into(),
            raw_array_encoding,
            byte_stream_split_enabled: false,
            row_group_size,
            data_page_size,
            bloom_filter_columns,
            min_compression_ratio,
            copy_buffer: Vec::new(),
            file_metadata,
            accumulated_unused_bytes,
            old_footer_size,
            is_rewrite,
            symbol_schema_checked: false,
            result_file_size: 0,
            result_unused_bytes: 0,
            target_qdb_meta: None,
            target_col_id_to_pos: None,
            old_column_ids,
            old_column_tops,
            old_column_types,
            unverified_column_tops,
            lowered_column_tops: RapidHashMap::default(),
            old_row_count,
            column_top_row_limit: 0,
            parquet_meta_fd,
            parquet_meta_file_size,
            append_base,
            existing_parquet_file_size,
            result_parquet_meta_size: -1,
            seq_txn,
            varchar_all_ascii,
            hybrid_copied_column_chunks: 0,
            hybrid_encoded_column_chunks: 0,
            is_index_row_map_dropped: false,
            dedup_sorts: RapidHashMap::default(),
            dedup_key_ids: Vec::new(),
            chunk_ascii: RapidHashMap::default(),
            source_chunk_ascii: Vec::new(),
            displaced_row_groups: HashSet::new(),
        })
    }

    /// Enables or disables adaptive `BYTE_STREAM_SPLIT` selection for newly encoded
    /// DEFAULT FLOAT/DOUBLE columns in this updater. Explicit per-column overrides still apply.
    pub fn set_byte_stream_split_enabled(&mut self, enabled: bool) {
        self.byte_stream_split_enabled = enabled;
    }

    /// Reads the ASCII flags of the source file's column chunks from its `_pm`, at the snapshot
    /// of `parquet_meta_file_size` bytes. A rewrite copies most row groups as they are, and a
    /// copied chunk keeps the flag its writer gave it. A flag that describes the whole column,
    /// the `_pm` header's or the parquet footer's, flags no chunk: no writer checked it chunk by
    /// chunk, and 9.3.4 and 9.3.5 left the footer's true over non-ASCII values.
    pub fn set_source_parquet_meta(
        &mut self,
        parquet_meta: &[u8],
        parquet_meta_file_size: u64,
    ) -> ParquetResult<()> {
        let reader = crate::parquet_metadata::ParquetMetaReader::from_file_size(
            parquet_meta,
            parquet_meta_file_size,
        )?;
        let row_group_count = reader.row_group_count() as usize;
        let column_count = reader.column_count() as usize;
        if row_group_count != self.file_metadata.row_groups.len()
            || column_count != self.file_metadata.schema_descr.columns().len()
        {
            return Err(fmt_err!(
                InvalidLayout,
                "source _pm describes {} row groups of {} columns, the parquet file holds {} of {}",
                row_group_count,
                column_count,
                self.file_metadata.row_groups.len(),
                self.file_metadata.schema_descr.columns().len()
            ));
        }
        let mut source_chunk_ascii = Vec::with_capacity(row_group_count);
        for rg in 0..row_group_count {
            let block = reader.row_group(rg)?;
            let mut is_chunk_ascii = Vec::with_capacity(column_count);
            for col in 0..column_count {
                is_chunk_ascii.push(block.column_chunk(col)?.flags().is_ascii());
            }
            source_chunk_ascii.push(is_chunk_ascii);
        }
        self.source_chunk_ascii = source_chunk_ascii;
        Ok(())
    }

    /// Whether the source `_pm` flags the chunk of a source row group and column ASCII.
    fn is_source_chunk_ascii(&self, rg_idx: usize, source_pos: usize) -> bool {
        self.source_chunk_ascii
            .get(rg_idx)
            .and_then(|is_chunk_ascii| is_chunk_ascii.get(source_pos))
            .copied()
            .unwrap_or(false)
    }

    /// Records the ASCII flags, by output column, of the chunks of the row group just written,
    /// the last one the file holds.
    fn record_chunk_ascii(&mut self, is_chunk_ascii: Vec<bool>) {
        if !is_chunk_ascii.contains(&true) {
            return;
        }
        let first_page_offset = self
            .parquet_file
            .row_groups()
            .last()
            .and_then(crate::parquet_metadata::row_group_first_page_offset);
        debug_assert!(
            first_page_offset.is_some(),
            "a written row group has a first column chunk"
        );
        if let Some(first_page_offset) = first_page_offset {
            self.chunk_ascii.insert(first_page_offset, is_chunk_ascii);
        }
    }

    /// Keeps the identity index row map on an incremental `_pm` update, for a table without a symbol index: no
    /// index file refers to index rows, and an older binary rejects a footer that carries a map.
    pub fn drop_index_row_map(&mut self) {
        self.is_index_row_map_dropped = true;
    }

    /// The ids of the columns of the partitions this updater writes that are the non-timestamp
    /// dedup keys, in column id order: a row group claim records the keys of its first and last
    /// rows from them, see [`Self::last_row_group_dedup_sort`].
    pub fn set_dedup_key_ids(&mut self, ids: Vec<i32>) {
        self.dedup_key_ids = ids;
    }

    /// The claim of `partition`, written as one row group, in the key order of dedup `version`.
    pub fn row_group_dedup_sort(
        &self,
        version: i64,
        partition: &Partition,
        row_count: usize,
    ) -> ParquetResult<RowGroupDedupSort> {
        super::dedup_sort::row_group_dedup_sort(
            version,
            partition,
            &self.dedup_key_ids,
            0,
            row_count,
        )
    }

    /// Claims that the rows of the row group this updater wrote last are in dedup key order
    /// within each timestamp under dedup version `sort.version`: end() records the claim for that
    /// row group in `_pm`. The caller vouches for the order, this updater does not check it.
    /// `DEDUP_SORT_VERSION_UNSET` makes no claim, and neither does a row group written without
    /// this call, whatever claim the row group it replaces or copies has.
    pub fn set_last_row_group_dedup_sort(&mut self, sort: RowGroupDedupSort) -> ParquetResult<()> {
        let version = sort.version;
        if version == DEDUP_SORT_VERSION_UNSET {
            return Ok(());
        }
        let first_page_offset = self
            .parquet_file
            .row_groups()
            .last()
            .and_then(row_group_first_page_offset)
            .ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "no written row group to claim dedup sort version {} for",
                    version
                )
            })?;
        self.dedup_sorts.insert(first_page_offset, sort);
        Ok(())
    }

    /// Ends the all-ASCII state of each VARCHAR column of `partition` whose chunk in the row group
    /// just encoded holds a value with non-ASCII bytes. `is_chunk_ascii` comes from the encoder,
    /// by column of `partition`.
    fn track_varchar_all_ascii(&mut self, partition: &Partition, is_chunk_ascii: &[bool]) {
        for (col, &is_ascii) in partition.columns.iter().zip(is_chunk_ascii) {
            if col.data_type.tag() == ColumnTypeTag::Varchar && !is_ascii {
                self.varchar_all_ascii.insert(col.id, false);
            }
        }
    }

    /// The committed `_pm` bytes up to the append base, for an update that appends to it: an
    /// in-place update of a file that has a `_pm`. A rewrite or a first-time generation creates
    /// `_pm` anew.
    fn read_existing_parquet_meta(&mut self) -> ParquetResult<Option<Vec<u8>>> {
        if self.is_rewrite || self.existing_parquet_file_size <= 0 {
            return Ok(None);
        }
        let Some(parquet_meta_file) = self.parquet_meta_fd.as_mut() else {
            return Ok(None);
        };
        let mut existing_parquet_meta = vec![0u8; self.append_base as usize];
        parquet_meta_file
            .seek(SeekFrom::Start(0))
            .map_err(ParquetError::from)?;
        parquet_meta_file
            .read_exact(&mut existing_parquet_meta)
            .map_err(ParquetError::from)
            .context("could not read existing _pm file")?;
        Ok(Some(existing_parquet_meta))
    }

    /// For an in-place update that starts from a snapshot whose `_pm` header flags columns ASCII
    /// but does not vouch for them (QuestDB 10.2.0 and older appended such snapshots), checks the
    /// bytes of those columns in the row groups the update keeps. Returns whether every one is
    /// ASCII; [`crate::parquet_metadata::update_parquet_metadata`] then vouches for the header.
    ///
    /// The Parquet footer's `ascii` alone cannot vouch: QuestDB 9.3.4 and 9.3.5 left it true over
    /// non-ASCII values. It only spares the decode where the answer cannot be yes, and a column
    /// the check finds non-ASCII has its footer flag cleared, so the next update does not decode
    /// again. A snapshot that vouches for its header needs no check, so the decode runs at most
    /// once per partition.
    fn check_kept_header_ascii(&mut self, existing_parquet_meta: &[u8]) -> ParquetResult<bool> {
        let reader = crate::parquet_metadata::ParquetMetaReader::from_file_size(
            existing_parquet_meta,
            self.parquet_meta_file_size,
        )?;
        if reader.is_header_ascii_valid() {
            return Ok(false);
        }
        // An update keeps the schema: the columns of _pm, of the parquet file and of its row
        // groups share their positions.
        let mut header_columns = Vec::new();
        for col in 0..reader.column_count() as usize {
            if reader.column_descriptor(col)?.flags().is_ascii() {
                // still claimed ASCII by the footer and by the row groups this update wrote
                let id = self
                    .active_column_id(col)
                    .filter(|id| self.varchar_all_ascii.get(id).copied().unwrap_or(false));
                let Some(id) = id else {
                    return Ok(false);
                };
                header_columns.push((col, id));
            }
        }
        if header_columns.is_empty() {
            return Ok(false);
        }
        for (rg_idx, row_group) in self.file_metadata.row_groups.iter().enumerate() {
            // removed, or replaced by a row group the encoder flagged
            if self.displaced_row_groups.contains(&rg_idx) {
                continue;
            }
            let columns = row_group.columns();
            for &(col, id) in &header_columns {
                let is_ascii = columns
                    .get(col)
                    .map(|column| {
                        is_byte_array_chunk_ascii(&mut self.reader, self.read_file_size, column)
                    })
                    .transpose()?
                    .unwrap_or(false);
                if !is_ascii {
                    self.varchar_all_ascii.insert(id, false);
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn old_column_id(&self, pos: usize) -> Option<i32> {
        self.old_column_ids.get(pos).copied().flatten()
    }

    fn active_column_id(&self, pos: usize) -> Option<i32> {
        if let Some(target) = &self.target_qdb_meta {
            let qdb_id = target.schema.get(pos).and_then(|c| c.id);
            let field_id = self
                .parquet_file
                .schema()
                .fields()
                .get(pos)
                .and_then(|f| f.get_field_info().id);
            let resolved = resolve_column_id(qdb_id, field_id);
            (resolved >= 0).then_some(resolved)
        } else {
            self.old_column_id(pos)
        }
    }

    /// Sets the row count below which the update keeps the old column tops: the caller
    /// guarantees that the rows below it keep their position and values in the output.
    /// `end()` writes a top below the limit to the file, and each re-encoded row group
    /// starting below it encodes the top rows of a BOOLEAN, BYTE, SHORT or CHAR column as
    /// NULL definition levels. Other types carry the NULL sentinel in their top rows.
    pub fn set_column_top_row_limit(&mut self, limit: usize) {
        self.column_top_row_limit = limit;
    }

    /// The top that the output keeps for the column: its old top (the old row count for a
    /// column the old file lacks), lowered where with_kept_column_tops() found a value below
    /// it, when it is below the limit, 0 otherwise.
    fn kept_column_top(&self, column_id: i32) -> usize {
        let top = self
            .old_column_tops
            .get(&column_id)
            .copied()
            .unwrap_or(self.old_row_count);
        let top = self
            .lowered_column_tops
            .get(&column_id)
            .map_or(top, |&lowered| top.min(lowered));
        if top < self.column_top_row_limit {
            top
        } else {
            0
        }
    }

    /// Whether the update can leave the old row groups `[rg_lo, rg_hi]` as they are instead of
    /// re-encoding, from output row `row_offset`, the rows they hold, as a merge that replaces
    /// their rows with identical rows does in one row group: the re-encode writes the same NULLs
    /// and keeps the same column tops. It does when each BOOLEAN, BYTE and SHORT chunk holds as
    /// NULLs exactly the rows of the kept top, which with_kept_column_tops() encodes as NULLs,
    /// the only NULLs of these types (see column_top_evidence()), and no chunk would lower an
    /// unverified top that covers some of its rows, see with_kept_column_tops() and
    /// check_kept_tops_against_written_row_group(). A chunk without a null count shows neither.
    /// CHAR reads a NULL and a 0 alike. A column that the output drops does not count.
    ///
    /// Call after set_column_top_row_limit() and before the update writes a row group that
    /// starts below the limit, which can lower an unverified top.
    pub fn is_row_group_rewrite_unchanged(
        &self,
        rg_lo: usize,
        rg_hi: usize,
        row_offset: usize,
    ) -> ParquetResult<bool> {
        let row_groups = &self.file_metadata.row_groups;
        if rg_lo > rg_hi || rg_hi >= row_groups.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "is_row_group_rewrite_unchanged: row groups [{},{}] out of range [0,{})",
                rg_lo,
                rg_hi,
                row_groups.len()
            ));
        }
        let row_groups = &row_groups[rg_lo..=rg_hi];
        for index in 0..self.file_metadata.schema_descr.fields().len() {
            let (Some(column_id), Some(&column_type)) =
                (self.old_column_id(index), self.old_column_types.get(index))
            else {
                return Ok(false);
            };
            if self
                .target_col_id_to_pos
                .as_ref()
                .is_some_and(|positions| !positions.contains_key(&column_id))
            {
                continue;
            }
            let top = self.kept_column_top(column_id);
            let is_unverified = self.unverified_column_tops.contains(&column_id);
            let mut row_group_lo = row_offset;
            for row_group in row_groups {
                let row_count = row_group.num_rows();
                let top_rows = top.saturating_sub(row_group_lo).min(row_count) as u64;
                let null_count = row_group
                    .columns()
                    .get(index)
                    .and_then(|chunk| chunk.metadata().statistics.as_ref())
                    .and_then(|statistics| statistics.null_count)
                    .and_then(|null_count| u64::try_from(null_count).ok());
                let is_unchanged = if is_no_null_sentinel_type(column_type) {
                    (top_rows == 0 || !is_unverified)
                        && (column_type.tag() == ColumnTypeTag::Char
                            || null_count == Some(top_rows))
                } else {
                    // the re-encoded chunk counts the NULLs of the chunk
                    top_rows == 0 || null_count.is_some_and(|null_count| null_count >= top_rows)
                };
                if !is_unchanged {
                    return Ok(false);
                }
                row_group_lo += row_count;
            }
        }
        Ok(true)
    }

    /// Returns a copy of the partition whose BOOLEAN, BYTE, SHORT and CHAR columns start
    /// with the rows of the kept top that fall into it, as a column top, for a row group
    /// that starts at output row `row_offset`. Returns `None` when no column needs it.
    ///
    /// A top that the chunk null counts cannot verify is kept only over rows that the
    /// partition holds as 0, the value of a NULL of these types: a row with another value
    /// shows the top stale, and the column keeps no top from `row_offset` on. The row groups
    /// come in output row order, so the rows before `row_offset` that already went out as
    /// the top hold 0.
    fn with_kept_column_tops(
        &mut self,
        partition: &Partition,
        row_offset: usize,
    ) -> ParquetResult<Option<Partition>> {
        if row_offset >= self.column_top_row_limit {
            return Ok(None);
        }
        let mut columns: Option<Vec<Column>> = None;
        for (i, col) in partition.columns.iter().enumerate() {
            let value_size = match col.data_type.tag() {
                ColumnTypeTag::Boolean | ColumnTypeTag::Byte => 1,
                ColumnTypeTag::Short | ColumnTypeTag::Char => 2,
                _ => continue,
            };
            let top = self
                .kept_column_top(col.id)
                .saturating_sub(row_offset)
                .min(col.row_count);
            if top <= col.column_top {
                continue;
            }
            let skipped_bytes = (top - col.column_top) * value_size;
            if skipped_bytes > col.primary_data.len() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "column {} has {} bytes, fewer than its top of {} rows",
                    col.name,
                    col.primary_data.len(),
                    top
                ));
            }
            let (skipped_data, primary_data) = col.primary_data.split_at(skipped_bytes);
            if self.unverified_column_tops.contains(&col.id)
                && skipped_data.iter().any(|&byte| byte != 0)
            {
                self.lowered_column_tops.insert(col.id, row_offset);
                continue;
            }
            let columns = columns.get_or_insert_with(|| partition.columns.clone());
            columns[i].column_top = top;
            columns[i].primary_data = primary_data;
        }
        Ok(columns.map(|columns| Partition { table: partition.table.clone(), columns }))
    }

    pub fn replace_row_group(
        &mut self,
        partition: &Partition,
        row_group_id: i32,
        row_offset: usize,
    ) -> ParquetResult<()> {
        let aligned = self.align_columns_to_schema(partition)?;
        let partition = aligned.as_ref().unwrap_or(partition);
        self.ensure_schema_matches_columns(partition)?;
        let row_count = partition
            .columns
            .first()
            .ok_or_else(|| fmt_err!(InvalidLayout, "replace_row_group: partition has no columns"))?
            .row_count;
        let topped = self.with_kept_column_tops(partition, row_offset)?;
        let partition = topped.as_ref().unwrap_or(partition);
        let options = self.row_group_options();
        let (row_group, bloom_hashes, is_chunk_ascii) = create_row_group_with_compression(
            partition,
            0,
            row_count,
            self.parquet_file.schema().fields(),
            &to_encodings(partition),
            options,
            self.compression_options,
            &to_compressions(partition),
            &self.bloom_filter_columns,
            false,
            true, // check_ascii
            self.byte_stream_split_enabled,
        )?;
        self.track_varchar_all_ascii(partition, &is_chunk_ascii);

        if self.is_rewrite {
            self.parquet_file
                .write(row_group, &bloom_hashes)
                .with_context(|_| {
                    format!("Failed to write row group {row_group_id} in rewrite mode")
                })
                .map(|()| {
                    self.record_chunk_ascii(is_chunk_ascii);
                    self.check_kept_tops_against_written_row_group(partition, row_offset, row_count)
                })
        } else {
            if row_group_id < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "replace_row_group: negative row_group_id: {}",
                    row_group_id
                ));
            }
            self.parquet_file
                .replace(row_group, Some(row_group_id), &bloom_hashes)
                .with_context(|_| format!("Failed to replace row group {row_group_id}"))?;
            self.displaced_row_groups.insert(row_group_id as usize);
            self.record_chunk_ascii(is_chunk_ascii);
            // Track the old row group's bytes that became dead space. Only
            // after parquet2 accepted the replacement, so a rejected call
            // (e.g. of a removed group) leaves the accounting untouched.
            self.account_displaced_row_group(row_group_id as usize)?;
            self.check_kept_tops_against_written_row_group(partition, row_offset, row_count);
            Ok(())
        }
    }

    /// Update mode only: removes original row group `rg_index` (pre-update
    /// index space, same as [`Self::replace_row_group`]) from the footer that
    /// [`Self::end`] writes. Its data, bloom filter and page-index bytes are
    /// accounted as unused, exactly as a replacement accounts the group it
    /// displaces.
    ///
    /// Errors in rewrite mode (the caller removes a group there by not copying
    /// it) and on a negative, out-of-range, already removed or already
    /// replaced index. Must not panic: `rg_index` comes from Java and the byte
    /// range from file contents.
    pub fn remove_row_group(&mut self, rg_index: i32) -> ParquetResult<()> {
        if self.is_rewrite {
            return Err(fmt_err!(
                InvalidLayout,
                "remove_row_group: not supported in rewrite mode (rg {})",
                rg_index
            ));
        }
        // parquet2 validates the index and the double-remove/replace
        // conflicts first, so a rejected call leaves the accounting untouched.
        self.parquet_file.remove(rg_index).map_err(|e| {
            ParquetError::with_descr(ParquetErrorReason::Parquet2(e), "invalid row group removal")
        })?;
        self.displaced_row_groups.insert(rg_index as usize);
        self.account_displaced_row_group(rg_index as usize)
    }

    /// Adds original row group `rg_idx`'s bytes, which the next footer no
    /// longer references, to the unused-bytes counter: its contiguous data
    /// range (including the last column's bloom filter) plus every column's
    /// ColumnIndex and OffsetIndex. An out-of-range index adds nothing.
    fn account_displaced_row_group(&mut self, rg_idx: usize) -> ParquetResult<()> {
        // Callers pass an index parquet2 has already validated.
        if let Some(old_rg) = self.file_metadata.row_groups.get(rg_idx) {
            let (rg_start, rg_end) = old_rg
                .data_byte_range(&mut self.reader)
                .with_context(|_| format!("failed to compute byte range for rg {rg_idx}"))?;
            let mut displaced = rg_end.saturating_sub(rg_start);
            // Column/offset indexes are stored separately from row group data.
            // Lengths come from the file: a negative one counts as zero, and
            // the sums saturate rather than overflow.
            for col in old_rg.columns() {
                for len in [col.column_index_length(), col.offset_index_length()]
                    .into_iter()
                    .flatten()
                {
                    displaced = displaced.saturating_add(u64::try_from(len).unwrap_or(0));
                }
            }
            self.accumulated_unused_bytes = self.accumulated_unused_bytes.saturating_add(displaced);
        }
        Ok(())
    }

    pub fn insert_row_group(
        &mut self,
        partition: &Partition,
        position: i32,
        row_offset: usize,
    ) -> ParquetResult<()> {
        let aligned = self.align_columns_to_schema(partition)?;
        let partition = aligned.as_ref().unwrap_or(partition);
        self.ensure_schema_matches_columns(partition)?;
        let row_count = partition
            .columns
            .first()
            .ok_or_else(|| fmt_err!(InvalidLayout, "insert_row_group: partition has no columns"))?
            .row_count;
        let topped = self.with_kept_column_tops(partition, row_offset)?;
        let partition = topped.as_ref().unwrap_or(partition);
        let options = self.row_group_options();
        let (row_group, bloom_hashes, is_chunk_ascii) = create_row_group_with_compression(
            partition,
            0,
            row_count,
            self.parquet_file.schema().fields(),
            &to_encodings(partition),
            options,
            self.compression_options,
            &to_compressions(partition),
            &self.bloom_filter_columns,
            false,
            true, // check_ascii
            self.byte_stream_split_enabled,
        )?;
        self.track_varchar_all_ascii(partition, &is_chunk_ascii);

        let written = if self.is_rewrite {
            self.parquet_file
                .write(row_group, &bloom_hashes)
                .with_context(|_| {
                    format!("Failed to write row group at position {position} in rewrite mode")
                })
        } else {
            self.parquet_file
                .insert(row_group, position, &bloom_hashes)
                .with_context(|_| format!("Failed to insert row group at position {position}"))
        };
        written.map(|()| {
            self.record_chunk_ascii(is_chunk_ascii);
            self.check_kept_tops_against_written_row_group(partition, row_offset, row_count)
        })
    }

    /// Checks the unverified top that the output keeps for a column with a NULL sentinel against
    /// the null count of the row group just encoded at output row `row_offset`, the last one the
    /// file holds. with_kept_column_tops() checks the values below the top of a column without a
    /// NULL sentinel before the encode; a column with one encodes its NULLs as NULL definition
    /// levels, and the encoder counts them: the caller passes every row as a value, top 0.
    ///
    /// The footer decoder skips a row group that the top covers whole, and a reader turns the
    /// rows below the top into the column top of a type without a NULL sentinel, so the file must
    /// not keep a top over a value. QuestDB 9.3.3 and older kept the top of a file it merged rows
    /// into, and a merge that splits the row group the top ends in can leave one of its values in
    /// a row group that the top covers whole. A count below the rows that the top covers shows a
    /// value below it: the top is stale, and it ends, as the native merge that wrote the value
    /// ended it. A row group that lies wholly below the top and has no null count, written with
    /// statistics off, cannot show its rows NULL: the top keeps only the rows before it. A count
    /// that covers the rows below the top cannot verify them in the row group the top ends in;
    /// the decoder reads that one through its definition levels.
    fn check_kept_tops_against_written_row_group(
        &mut self,
        partition: &Partition,
        row_offset: usize,
        row_count: usize,
    ) {
        if row_offset >= self.column_top_row_limit {
            return;
        }
        // the row group just written holds a chunk for each column of the partition
        let written_chunks = self
            .parquet_file
            .row_groups()
            .last()
            .map_or(&[][..], |row_group| &row_group.columns[..]);
        let mut lowered = Vec::new();
        for (col, chunk) in partition.columns.iter().zip(written_chunks) {
            if is_no_null_sentinel_type(col.data_type)
                || !self.unverified_column_tops.contains(&col.id)
            {
                continue;
            }
            let top = self.kept_column_top(col.id);
            if top <= row_offset {
                continue;
            }
            let rows_below_top = (top.min(row_offset + row_count) - row_offset) as u64;
            let null_count = chunk
                .meta_data
                .as_ref()
                .and_then(|meta_data| meta_data.statistics.as_ref())
                .and_then(|statistics| statistics.null_count)
                .and_then(|null_count| u64::try_from(null_count).ok());
            match null_count {
                Some(null_count) if null_count < rows_below_top => lowered.push((col.id, 0)),
                None if rows_below_top == row_count as u64 => lowered.push((col.id, row_offset)),
                _ => {}
            }
        }
        // the kept top lies past row_offset, so it is below any row lowered before
        for (column_id, row) in lowered {
            self.lowered_column_tops.insert(column_id, row);
        }
    }

    pub fn copy_row_group(&mut self, rg_index: i32) -> ParquetResult<()> {
        if rg_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "copy_row_group: negative rg_index: {}",
                rg_index
            ));
        }
        let rg_idx = rg_index as usize;
        if rg_idx >= self.file_metadata.row_groups.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "copy_row_group: row group index {} out of range [0,{})",
                rg_idx,
                self.file_metadata.row_groups.len()
            ));
        }

        let old_rg = &self.file_metadata.row_groups[rg_idx];
        let row_count = old_rg.num_rows();

        let (rg_start, rg_end) = old_rg.data_byte_range(&mut self.reader).with_context(|_| {
            format!(
                "copy_row_group: failed to compute byte range for rg {}",
                rg_idx
            )
        })?;

        if rg_start >= rg_end {
            return Err(fmt_err!(
                InvalidLayout,
                "copy_row_group: empty byte range for row group {}",
                rg_idx
            ));
        }

        // Read the raw bytes from the reader file, reusing the buffer across copies.
        let raw_len = (rg_end - rg_start) as usize;
        self.copy_buffer.resize(raw_len, 0);
        self.reader.seek(SeekFrom::Start(rg_start))?;
        self.reader.read_exact(&mut self.copy_buffer)?;

        // Extract bloom filter bitsets from the copy buffer before taking columns.
        // The copy buffer contains data from rg_start..rg_end, which includes
        // bloom filters. The bloom filter offset is absolute in the old file;
        // subtract rg_start to get the offset within the copy buffer.
        let bloom_bitsets = extract_bloom_bitsets_from_buffer(
            &self.file_metadata.row_groups[rg_idx],
            &self.copy_buffer,
            rg_start,
        );

        // Ensure the PAR1 file header is written before computing offsets.
        self.parquet_file.ensure_started().map_err(|s| {
            ParquetError::with_descr(
                ParquetErrorReason::Parquet2(s),
                "Failed to write file header before raw copy",
            )
        })?;

        let new_offset = self.parquet_file.current_offset();
        let offset_delta = new_offset as i64 - rg_start as i64;

        // Take ownership of columns — each row group is processed exactly once.
        let mut columns: Vec<ColumnChunk> = self.file_metadata.row_groups[rg_idx]
            .take_columns()
            .into_iter()
            .map(|c| c.into_thrift())
            .collect();

        // Capture the source page index before adjust_column_chunk_offsets
        // clears the index pointers.
        let copied_page_index = build_copied_page_index(&columns, &mut self.reader, offset_delta)?;

        for col in &mut columns {
            adjust_column_chunk_offsets(col, offset_delta);
        }

        let sorting_columns = self.parquet_file.sorting_columns().map(<[_]>::to_vec);
        let thrift_rg = build_raw_row_group(columns, row_count, sorting_columns)?;

        self.parquet_file
            .write_raw_row_group_with_index(
                &self.copy_buffer,
                thrift_rg,
                bloom_bitsets,
                copied_page_index,
            )
            .map_err(|s| {
                ParquetError::with_descr(
                    ParquetErrorReason::Parquet2(s),
                    format!("Failed to raw-copy row group {rg_idx}"),
                )
            })
            .map(|()| {
                // the copy keeps the columns where they are
                if let Some(is_chunk_ascii) = self.source_chunk_ascii.get(rg_idx) {
                    self.record_chunk_ascii(is_chunk_ascii.clone());
                }
            })
    }

    /// Sets the target schema for the output file, replacing the schema read
    /// from the input file. Use this when the table schema has changed (ADD/DROP
    /// COLUMN) since the parquet file was written. The target schema defines
    /// the column layout in the output footer.
    ///
    /// Also builds a target QdbMeta that `end()` uses instead of the old file's
    /// metadata. Format hints (e.g. `LocalKeyIsGlobal` for SYMBOL columns)
    /// are preserved from the old schema for columns that still exist.
    pub fn set_target_schema(&mut self, partition: &Partition) -> ParquetResult<()> {
        let (schema, _kv) =
            to_parquet_schema(partition, self.raw_array_encoding, -1, SeqTxn::UNSET)?;
        self.parquet_file.set_schema(schema);

        // Build column_id → old schema index from the old file's resolved column ids.
        let old_col_id_to_idx: RapidHashMap<i32, usize> = self
            .old_column_ids
            .iter()
            .enumerate()
            .filter_map(|(i, id)| id.map(|id| (id, i)))
            .collect();

        let old_qdb_meta = self
            .file_metadata
            .key_value_metadata
            .as_ref()
            .and_then(|kvs| {
                kvs.iter()
                    .find(|kv| kv.key == QDB_META_KEY)
                    .and_then(|kv| kv.value.as_ref())
            })
            .and_then(|v| QdbMeta::deserialize(v).ok());

        let mut qdb_meta = QdbMeta::new(partition.columns.len());
        for col in &partition.columns {
            let is_existing_col = old_col_id_to_idx.contains_key(&col.id);

            // Preserve format hint from old schema for existing columns.
            let format = old_col_id_to_idx
                .get(&col.id)
                .and_then(|&old_idx| {
                    old_qdb_meta
                        .as_ref()
                        .and_then(|m| m.schema.get(old_idx))
                        .and_then(|c| c.format)
                })
                .or_else(|| {
                    // New column: set format based on type.
                    if col.data_type.tag() == ColumnTypeTag::Symbol {
                        Some(QdbMetaColFormat::LocalKeyIsGlobal)
                    } else {
                        None
                    }
                });

            // Seed a fresh VARCHAR column added by ADD COLUMN as `true`:
            // existing rows backfill with nulls, which have no bytes to
            // check, so the column is trivially all-ASCII until a write
            // proves otherwise. track_varchar_all_ascii() will downgrade it on
            // the first chunk whose bytes the encoder found non-ASCII.
            // Existing columns already have a tracker entry from new() and
            // must not be overwritten here.
            if !is_existing_col && col.data_type.tag() == ColumnTypeTag::Varchar {
                self.varchar_all_ascii.insert(col.id, true);
            }

            let column_type = if col.designated_timestamp {
                col.data_type
                    .into_designated_with_order(col.designated_timestamp_ascending)?
            } else {
                col.data_type
            };

            let ascii = old_col_id_to_idx
                .get(&col.id)
                .and_then(|&old_idx| old_qdb_meta.as_ref().and_then(|m| m.schema.get(old_idx)))
                .and_then(|old_col| old_col.ascii);

            qdb_meta.schema.push(QdbMetaCol {
                column_type,
                column_top: 0,
                format,
                ascii,
                id: Some(col.id),
            });
        }

        // Cache column_id → target schema position map for use during
        // copy_row_group_with_null_columns(). The target schema is invariant
        // across all row group copies, so building this once avoids a HashMap
        // allocation per row group.
        let target_col_id_to_pos: RapidHashMap<i32, usize> = partition
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| (col.id, i))
            .collect();

        // Remap bloom_filter_columns from old schema indices to target schema indices
        // and include any column whose target parquet_encoding_config enables bloom filters.
        let mut remapped_bloom_columns = HashSet::new();
        for (target_pos, col) in partition.columns.iter().enumerate() {
            let had_old_bloom = old_col_id_to_idx
                .get(&col.id)
                .is_some_and(|old_idx| self.bloom_filter_columns.contains(old_idx));
            if had_old_bloom || col.parquet_encoding_config.has_bloom_filter() {
                remapped_bloom_columns.insert(target_pos);
            }
        }
        self.bloom_filter_columns = remapped_bloom_columns;
        self.target_col_id_to_pos = Some(target_col_id_to_pos);

        // Re-stamp the sort order from the dense target schema: ADD/DROP COLUMN
        // can shift the timestamp index. Must run before the copy/insert calls
        // that follow, which read sorting_columns().
        self.parquet_file
            .set_sorting_columns(designated_ts_sorting_columns(&qdb_meta));

        self.target_qdb_meta = Some(qdb_meta);
        Ok(())
    }

    /// Copies an existing row group from the input file and appends null column
    /// chunks for columns that are missing from the old schema but present in
    /// the target schema. `null_columns` contains `(target_schema_position,
    /// column_type)` pairs for each column that needs a null chunk.
    ///
    /// A missing column's top is the old row count. When the output does not keep
    /// it (see `kept_column_top()`), a BOOLEAN, BYTE, SHORT or CHAR column gets a
    /// chunk of 0/false values instead: these types have no NULL sentinel, the
    /// native merge materializes an ended top as 0/false, and the null chunk would
    /// read NULL through its definition levels and null count after a change to a
    /// type with NULL.
    pub fn copy_row_group_with_null_columns(
        &mut self,
        rg_index: i32,
        null_columns: &[(usize, ColumnType)],
    ) -> ParquetResult<()> {
        if rg_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "copy_row_group_with_null_columns: negative rg_index: {}",
                rg_index
            ));
        }
        let rg_idx = rg_index as usize;
        if rg_idx >= self.file_metadata.row_groups.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "copy_row_group_with_null_columns: row group index {} out of range [0,{})",
                rg_idx,
                self.file_metadata.row_groups.len()
            ));
        }

        let old_rg = &self.file_metadata.row_groups[rg_idx];
        let row_count = old_rg.num_rows();

        // Check whether any source column is dropped relative to the target schema.
        // When columns are dropped, copy only surviving column chunks (and their bloom
        // filters) instead of the full [rg_start, rg_end) span so dropped column data
        // is excluded from the rewritten output file.
        let has_dropped_columns = {
            let target_col_id_to_pos = self.target_col_id_to_pos.as_ref().ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "copy_row_group_with_null_columns: target schema not set"
                )
            })?;
            old_rg.columns().iter().enumerate().any(|(old_pos, _)| {
                !self
                    .old_column_ids
                    .get(old_pos)
                    .copied()
                    .flatten()
                    .is_some_and(|id| target_col_id_to_pos.contains_key(&id))
            })
        };

        let (bulk_offset_delta, mut source_bloom_bitsets) = if !has_dropped_columns {
            // Determine byte range of existing column chunk data, including
            // the last column's bloom filter when present.
            let (rg_start, rg_end) =
                old_rg.data_byte_range(&mut self.reader).with_context(|_| {
                    format!(
                        "copy_row_group_with_null_columns: failed to compute byte range for rg {}",
                        rg_idx
                    )
                })?;
            if rg_start >= rg_end {
                return Err(fmt_err!(
                    InvalidLayout,
                    "copy_row_group_with_null_columns: empty byte range for row group {}",
                    rg_idx
                ));
            }

            // Read existing raw bytes, reusing the buffer across copies.
            let raw_len = (rg_end - rg_start) as usize;
            self.copy_buffer.resize(raw_len, 0);
            self.reader.seek(SeekFrom::Start(rg_start))?;
            self.reader.read_exact(&mut self.copy_buffer)?;

            // Extract bloom filter bitsets before taking columns. These are indexed
            // in source (pre-drop) column order; the remap loop below moves them into
            // target order in lockstep with merged_cols.
            let bitsets = extract_bloom_bitsets_from_buffer(
                &self.file_metadata.row_groups[rg_idx],
                &self.copy_buffer,
                rg_start,
            );

            self.parquet_file.ensure_started().map_err(|s| {
                ParquetError::with_descr(
                    ParquetErrorReason::Parquet2(s),
                    "Failed to write file header before raw copy with null columns",
                )
            })?;

            let new_offset = self.parquet_file.current_offset();
            (new_offset as i64 - rg_start as i64, bitsets)
        } else {
            self.parquet_file.ensure_started().map_err(|s| {
                ParquetError::with_descr(
                    ParquetErrorReason::Parquet2(s),
                    "Failed to write file header before raw copy with null columns",
                )
            })?;
            self.copy_buffer.clear();
            (0i64, Vec::new())
        };

        let new_offset = self.parquet_file.current_offset();

        // Use the cached column_id → target schema position map built in
        // set_target_schema(). This avoids a HashMap allocation per row group.
        let target_fields = self.parquet_file.schema().fields();
        let target_descriptors = self.parquet_file.schema().columns();
        let target_col_id_to_pos = self.target_col_id_to_pos.as_ref().ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "copy_row_group_with_null_columns: target schema not set"
            )
        })?;

        // Merge existing and null column chunks in target schema order. Each
        // survivor's bloom bitset moves to the same target slot: the bitsets were
        // extracted in source order, but a DROP COLUMN shifts surviving columns,
        // and the _pm writer indexes bitsets positionally against target columns.
        let target_col_count = target_fields.len();
        let mut merged_cols: Vec<Option<ColumnChunk>> = vec![None; target_col_count];
        let mut bloom_bitsets: Vec<Option<Vec<u8>>> = vec![None; target_col_count];
        // A copied chunk keeps its ASCII flag at its new position; a null chunk holds no value.
        let mut is_chunk_ascii = vec![false; target_col_count];

        // Take ownership of existing columns — each row group is processed exactly once.
        // NLL allows mutable access here because `old_rg` is no longer used.
        let existing_cols = self.file_metadata.row_groups[rg_idx].take_columns();
        for (old_pos, col_meta) in existing_cols.into_iter().enumerate() {
            let id = self.old_column_ids.get(old_pos).copied().flatten();
            if let Some(col_id) = id {
                if let Some(&target_pos) = target_col_id_to_pos.get(&col_id) {
                    let source_descriptor = col_meta.descriptor();
                    let target_descriptor = target_descriptors.get(target_pos).ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "copy_row_group_with_null_columns: target position {} out of descriptor range {}",
                            target_pos,
                            target_descriptors.len()
                        )
                    })?;
                    let source_primitive = &source_descriptor.descriptor.primitive_type;
                    let target_primitive = &target_descriptor.descriptor.primitive_type;
                    // Compare physical type and rep/def levels only: older files (e.g.
                    // pre-10.0 IPv4 with converted_type = None vs Uint32) may differ in
                    // logical/converted annotations while having identical page encoding.
                    if source_primitive.physical_type != target_primitive.physical_type
                        || source_descriptor.descriptor.max_def_level
                            != target_descriptor.descriptor.max_def_level
                        || source_descriptor.descriptor.max_rep_level
                            != target_descriptor.descriptor.max_rep_level
                    {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "copy_row_group_with_null_columns: column id {} has incompatible source and target parquet types",
                            col_id
                        ));
                    }
                    if !has_dropped_columns {
                        let mut col_chunk = col_meta.into_thrift();
                        adjust_column_chunk_offsets(&mut col_chunk, bulk_offset_delta);
                        col_chunk.meta_data.as_mut().unwrap().path_in_schema =
                            target_descriptor.path_in_schema.clone();
                        merged_cols[target_pos] = Some(col_chunk);
                        if let Some(bitset) = source_bloom_bitsets.get_mut(old_pos) {
                            bloom_bitsets[target_pos] = bitset.take();
                        }
                    } else {
                        let (source_data_offset, source_data_len) = col_meta.byte_range();
                        let data_len_usize = usize::try_from(source_data_len).map_err(|_| {
                            fmt_err!(
                                InvalidLayout,
                                "copy_row_group_with_null_columns: column chunk size {} does not fit usize",
                                source_data_len
                            )
                        })?;
                        let prev_len = self.copy_buffer.len();
                        let dst_data_offset = new_offset + prev_len as u64;
                        let col_offset_delta = dst_data_offset as i64 - source_data_offset as i64;
                        let new_copy_len =
                            prev_len.checked_add(data_len_usize).ok_or_else(|| {
                                fmt_err!(
                                    InvalidLayout,
                                    "copy_row_group_with_null_columns: copy buffer size overflow"
                                )
                            })?;
                        self.copy_buffer.resize(new_copy_len, 0);
                        self.reader.seek(SeekFrom::Start(source_data_offset))?;
                        self.reader.read_exact(&mut self.copy_buffer[prev_len..])?;

                        let source_bloom_offset = col_meta
                            .metadata()
                            .bloom_filter_offset
                            .filter(|&offset| offset > 0);
                        let bloom_size = if source_bloom_offset.is_some() {
                            parquet2::bloom_filter::total_size(&col_meta, &mut self.reader)?
                        } else {
                            0
                        };

                        let mut col_chunk = col_meta.into_thrift();
                        adjust_column_chunk_offsets(&mut col_chunk, col_offset_delta);
                        col_chunk.file_offset = 0;
                        if let Some(bf_offset) = source_bloom_offset {
                            if bloom_size > 0 {
                                let bloom_size_usize = usize::try_from(bloom_size).map_err(|_| {
                                    fmt_err!(
                                        InvalidLayout,
                                        "copy_row_group_with_null_columns: bloom filter size {} does not fit usize",
                                        bloom_size
                                    )
                                })?;
                                let bf_prev_len = self.copy_buffer.len();
                                let dst_bloom_offset = new_offset + bf_prev_len as u64;
                                let bf_new_len =
                                    bf_prev_len.checked_add(bloom_size_usize).ok_or_else(|| {
                                        fmt_err!(
                                            InvalidLayout,
                                            "copy_row_group_with_null_columns: bloom copy buffer overflow"
                                        )
                                    })?;
                                self.copy_buffer.resize(bf_new_len, 0);
                                self.reader.seek(SeekFrom::Start(bf_offset as u64))?;
                                self.reader
                                    .read_exact(&mut self.copy_buffer[bf_prev_len..])?;
                                col_chunk.meta_data.as_mut().unwrap().bloom_filter_offset =
                                    Some(dst_bloom_offset as i64);
                                bloom_bitsets[target_pos] =
                                    parquet2::bloom_filter::read_from_slice_at_offset(
                                        0,
                                        &self.copy_buffer[bf_prev_len..],
                                    )
                                    .ok()
                                    .filter(|bitset| !bitset.is_empty())
                                    .map(<[u8]>::to_vec);
                            } else {
                                let meta = col_chunk.meta_data.as_mut().unwrap();
                                meta.bloom_filter_offset = None;
                                meta.bloom_filter_length = None;
                            }
                        }
                        col_chunk.meta_data.as_mut().unwrap().path_in_schema =
                            target_descriptor.path_in_schema.clone();
                        merged_cols[target_pos] = Some(col_chunk);
                    }
                    is_chunk_ascii[target_pos] = self
                        .source_chunk_ascii
                        .get(rg_idx)
                        .and_then(|is_source_chunk_ascii| is_source_chunk_ascii.get(old_pos))
                        .copied()
                        .unwrap_or(false);
                }
            }
        }

        // Generate null column chunk bytes for missing columns.
        // Null column bytes are appended after the existing raw data.
        let null_chunk_offset_base = new_offset + self.copy_buffer.len() as u64;
        let mut null_bytes_buf: Vec<u8> = Vec::new();

        for &(target_pos, col_type) in null_columns {
            let field = target_fields.get(target_pos).ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "null column target position {} out of target schema range {}",
                    target_pos,
                    target_fields.len()
                )
            })?;

            let col_offset = null_chunk_offset_base + null_bytes_buf.len() as u64;
            // the target schema declares these types Optional, see column_type_to_parquet_type()
            let is_ended_top = is_no_null_sentinel_type(col_type)
                && self
                    .active_column_id(target_pos)
                    .is_some_and(|id| self.kept_column_top(id) == 0);
            let write_statistics = self.parquet_file.options().write_statistics;
            let (chunk_bytes, thrift_col) = if is_ended_top {
                generate_zero_column_chunk_bytes(
                    field,
                    col_type,
                    row_count,
                    col_offset,
                    write_statistics,
                )?
            } else {
                generate_null_column_chunk_bytes(
                    field,
                    col_type,
                    row_count,
                    col_offset,
                    write_statistics,
                )?
            };
            null_bytes_buf.extend_from_slice(&chunk_bytes);
            merged_cols[target_pos] = Some(thrift_col);
        }

        // Collect into final column list; every slot must be filled.
        let columns: Vec<ColumnChunk> = merged_cols
            .into_iter()
            .enumerate()
            .map(|(i, slot)| {
                slot.ok_or_else(|| {
                    fmt_err!(
                        InvalidLayout,
                        "copy_row_group_with_null_columns: merged column slot {} is empty \
                         (target schema has {} columns)",
                        i,
                        target_col_count
                    )
                })
            })
            .collect::<ParquetResult<Vec<_>>>()?;

        let sorting_columns = self.parquet_file.sorting_columns().map(<[_]>::to_vec);
        let thrift_rg = build_raw_row_group(columns, row_count, sorting_columns)?;

        // Concatenate existing + null bytes and write as one raw row group.
        self.copy_buffer.extend_from_slice(&null_bytes_buf);

        self.parquet_file
            .write_raw_row_group_with_bloom(&self.copy_buffer, thrift_rg, bloom_bitsets)
            .map_err(|s| {
                ParquetError::with_descr(
                    ParquetErrorReason::Parquet2(s),
                    format!("Failed to raw-copy row group {rg_idx} with null columns"),
                )
            })
            .map(|()| self.record_chunk_ascii(is_chunk_ascii))
    }

    /// Rewrites only the columns supplied in `partition` and streams every
    /// other target-schema column chunk byte-for-byte from the source row
    /// group. The supplied columns are matched by stable column id (from
    /// QdbMeta, with legacy parquet field_id fallback), so their order does
    /// not need to match the target schema.
    ///
    /// This operation is rewrite-only and requires `set_target_schema()` first.
    /// Chunk statistics, encodings, compression, bloom filters, and page
    /// indexes are preserved for copied columns; changed columns get freshly
    /// generated page indexes.
    pub fn rewrite_row_group_columns(
        &mut self,
        rg_index: i32,
        partition: &Partition,
    ) -> ParquetResult<()> {
        if !self.is_rewrite {
            return Err(fmt_err!(
                InvalidLayout,
                "rewrite_row_group_columns requires rewrite mode"
            ));
        }
        if rg_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "rewrite_row_group_columns: negative rg_index: {}",
                rg_index
            ));
        }
        let rg_idx = rg_index as usize;
        if rg_idx >= self.file_metadata.row_groups.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "rewrite_row_group_columns: row group index {} out of range [0,{})",
                rg_idx,
                self.file_metadata.row_groups.len()
            ));
        }
        if partition.columns.is_empty() {
            return Err(fmt_err!(
                InvalidLayout,
                "rewrite_row_group_columns: no changed columns"
            ));
        }
        if self.target_col_id_to_pos.is_none() {
            return Err(fmt_err!(
                InvalidLayout,
                "rewrite_row_group_columns: target schema not set"
            ));
        }

        let row_count = self.file_metadata.row_groups[rg_idx].num_rows();
        if partition
            .columns
            .iter()
            .any(|col| col.row_count != row_count)
        {
            return Err(fmt_err!(
                InvalidLayout,
                "rewrite_row_group_columns: changed column row count does not match source row group {}",
                row_count
            ));
        }

        let target_fields = self.parquet_file.schema().fields().to_vec();
        let target_descriptors = self.parquet_file.schema().columns().to_vec();
        let target_col_count = target_fields.len();
        let target_col_id_to_pos = self.target_col_id_to_pos.as_ref().unwrap();
        let old_col_id_to_pos: RapidHashMap<i32, usize> = self
            .old_column_ids
            .iter()
            .enumerate()
            .filter_map(|(i, id)| id.map(|id| (id, i)))
            .collect();

        let mut changed_target_positions = Vec::with_capacity(partition.columns.len());
        let mut changed_ids = HashSet::with_capacity(partition.columns.len());
        for col in &partition.columns {
            let target_pos = target_col_id_to_pos.get(&col.id).copied().ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "rewrite_row_group_columns: changed column id {} is absent from target schema",
                    col.id
                )
            })?;
            if !changed_ids.insert(col.id) {
                return Err(fmt_err!(
                    InvalidLayout,
                    "rewrite_row_group_columns: duplicate changed column id {}",
                    col.id
                ));
            }
            changed_target_positions.push(target_pos);
        }
        // by target column: a re-encoded chunk takes the flag of its new values, a copied one
        // keeps the flag of the source chunk
        let mut is_chunk_ascii = vec![false; target_col_count];

        self.parquet_file.ensure_started().map_err(|e| {
            ParquetError::with_descr(
                ParquetErrorReason::Parquet2(e),
                "Failed to write file header before hybrid row-group rewrite",
            )
        })?;
        let output_start = self.parquet_file.current_offset();
        let mut bytes_written = 0u64;
        let mut columns: Vec<Option<ColumnChunk>> = vec![None; target_col_count];
        let mut bloom_bitsets: Vec<Option<Vec<u8>>> = vec![None; target_col_count];
        let mut copied_page_index = std::iter::repeat_with(|| None)
            .take(target_col_count)
            .collect::<Vec<_>>();
        let mut stream_buf = [0u8; 64 * 1024];

        // Stream unchanged compressed page bytes (and their serialized bloom
        // filters) directly from source to destination. Only the fixed-size
        // transfer buffer above is retained, independent of table width.
        for target_pos in 0..target_fields.len() {
            let target_id = self.active_column_id(target_pos).ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "rewrite_row_group_columns: target column {} has no column id",
                    target_pos
                )
            })?;
            if changed_ids.contains(&target_id) {
                continue;
            }
            let source_pos = old_col_id_to_pos.get(&target_id).copied().ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "rewrite_row_group_columns: unchanged target column id {} is absent from source",
                    target_id
                )
            })?;
            is_chunk_ascii[target_pos] = self.is_source_chunk_ascii(rg_idx, source_pos);
            let source_col = self.file_metadata.row_groups[rg_idx].columns()[source_pos].clone();
            let source_descriptor = source_col.descriptor();
            let target_descriptor = &target_descriptors[target_pos];
            let source_primitive = &source_descriptor.descriptor.primitive_type;
            let target_primitive = &target_descriptor.descriptor.primitive_type;
            if source_primitive.physical_type != target_primitive.physical_type
                || source_primitive.logical_type != target_primitive.logical_type
                || source_primitive.converted_type != target_primitive.converted_type
                || source_descriptor.descriptor.max_def_level
                    != target_descriptor.descriptor.max_def_level
                || source_descriptor.descriptor.max_rep_level
                    != target_descriptor.descriptor.max_rep_level
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "rewrite_row_group_columns: unchanged column id {} has incompatible source and target parquet types",
                    target_id
                ));
            }

            let (source_data_offset, source_data_len) = source_col.byte_range();
            let target_data_offset = output_start + bytes_written;
            let offset_delta = target_data_offset as i64 - source_data_offset as i64;
            copied_page_index[target_pos] = build_copied_column_index(
                source_col.column_chunk(),
                &mut self.reader,
                offset_delta,
            )?;
            copy_file_range(
                &mut self.reader,
                self.parquet_file.writer_mut(),
                source_data_offset,
                source_data_len,
                &mut stream_buf,
            )?;
            bytes_written += source_data_len;

            let mut thrift_col = source_col.column_chunk().clone();
            adjust_column_chunk_offsets(&mut thrift_col, offset_delta);
            if let Some(source_bloom_offset) = source_col
                .metadata()
                .bloom_filter_offset
                .filter(|&offset| offset > 0)
            {
                let bloom_size = parquet2::bloom_filter::total_size(&source_col, &mut self.reader)?;
                if bloom_size > 0 {
                    let bloom_size_usize = usize::try_from(bloom_size).map_err(|_| {
                        fmt_err!(
                            InvalidLayout,
                            "rewrite_row_group_columns: bloom filter size {} does not fit usize",
                            bloom_size
                        )
                    })?;
                    let mut bloom_bytes = Vec::new();
                    bloom_bytes.try_reserve_exact(bloom_size_usize).map_err(|_| {
                        fmt_err!(
                            InvalidLayout,
                            "rewrite_row_group_columns: bloom filter size {} exceeds available memory",
                            bloom_size
                        )
                    })?;
                    bloom_bytes.resize(bloom_size_usize, 0);
                    self.reader
                        .seek(SeekFrom::Start(source_bloom_offset as u64))?;
                    self.reader.read_exact(&mut bloom_bytes)?;
                    let target_bloom_offset = output_start + bytes_written;
                    self.parquet_file.writer_mut().write_all(&bloom_bytes)?;
                    bytes_written += bloom_size as u64;
                    thrift_col.meta_data.as_mut().unwrap().bloom_filter_offset =
                        Some(target_bloom_offset as i64);
                    bloom_bitsets[target_pos] =
                        parquet2::bloom_filter::read_from_slice_at_offset(0, &bloom_bytes)
                            .ok()
                            .filter(|bitset| !bitset.is_empty())
                            .map(<[u8]>::to_vec);
                }
            }
            thrift_col.meta_data.as_mut().unwrap().path_in_schema =
                target_descriptor.path_in_schema.clone();
            columns[target_pos] = Some(thrift_col);
        }

        // Encode only changed columns. Their temporary schema is deliberately
        // narrow, so the encoder's CPU and working set scale with the number of
        // changes rather than with the full table width. The rewrite moves no
        // row: the row group starts where the source row group starts.
        let row_offset = self.file_metadata.row_groups[..rg_idx]
            .iter()
            .map(|rg| rg.num_rows())
            .sum();
        let topped = self.with_kept_column_tops(partition, row_offset)?;
        let partition = topped.as_ref().unwrap_or(partition);
        let (changed_schema, _) =
            to_parquet_schema(partition, self.raw_array_encoding, -1, SeqTxn::UNSET)?;
        let changed_bloom_columns: HashSet<usize> = changed_target_positions
            .iter()
            .enumerate()
            .filter_map(|(changed_pos, target_pos)| {
                self.bloom_filter_columns
                    .contains(target_pos)
                    .then_some(changed_pos)
            })
            .collect();
        let options = self.row_group_options();
        let (changed_iter, changed_bloom_hashes, is_changed_chunk_ascii) =
            create_row_group_with_compression(
                partition,
                0,
                row_count,
                changed_schema.fields(),
                &to_encodings(partition),
                options,
                self.compression_options,
                &to_compressions(partition),
                &changed_bloom_columns,
                false,
                true, // check_ascii
                self.byte_stream_split_enabled,
            )?;
        self.track_varchar_all_ascii(partition, &is_changed_chunk_ascii);
        for (&target_pos, &is_ascii) in changed_target_positions.iter().zip(&is_changed_chunk_ascii)
        {
            is_chunk_ascii[target_pos] = is_ascii;
        }
        let changed_offset = output_start + bytes_written;
        let bloom_filter_fpp = self.parquet_file.options().bloom_filter_fpp;
        let (changed_rg, changed_page_specs, changed_size, changed_blooms) = write_row_group(
            self.parquet_file.writer_mut(),
            changed_offset,
            changed_schema.columns(),
            changed_iter,
            &None,
            rg_idx,
            bloom_filter_fpp,
            &changed_bloom_hashes,
        )?;
        bytes_written += changed_size;
        let mut page_specs = (0..target_col_count)
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        for (changed_pos, (mut changed_col, changed_specs)) in changed_rg
            .columns
            .into_iter()
            .zip(changed_page_specs)
            .enumerate()
        {
            let target_pos = changed_target_positions[changed_pos];
            changed_col.meta_data.as_mut().unwrap().path_in_schema =
                target_descriptors[target_pos].path_in_schema.clone();
            columns[target_pos] = Some(changed_col);
            bloom_bitsets[target_pos] = changed_blooms[changed_pos].clone();
            page_specs[target_pos] = changed_specs;
        }

        let columns = columns
            .into_iter()
            .enumerate()
            .map(|(position, col)| {
                col.ok_or_else(|| {
                    fmt_err!(
                        InvalidLayout,
                        "rewrite_row_group_columns: target column slot {} is empty",
                        position
                    )
                })
            })
            .collect::<ParquetResult<Vec<_>>>()?;
        let sorting_columns = self.parquet_file.sorting_columns().map(<[_]>::to_vec);
        let thrift_rg = build_raw_row_group(columns, row_count, sorting_columns)?;
        self.parquet_file.register_streamed_hybrid_row_group(
            bytes_written,
            thrift_rg,
            bloom_bitsets,
            page_specs,
            copied_page_index,
        );
        self.record_chunk_ascii(is_chunk_ascii);
        self.hybrid_copied_column_chunks += (target_col_count - partition.columns.len()) as u64;
        self.hybrid_encoded_column_chunks += partition.columns.len() as u64;
        Ok(())
    }

    pub fn end(&mut self, key_value_metadata: Option<Vec<KeyValue>>) -> ParquetResult<u64> {
        // Build updated QDB metadata with unused_bytes and pass it as KV metadata.
        // When a target schema was set (ADD/DROP COLUMN), use the pre-built
        // target_qdb_meta which already has the correct column list.
        // Otherwise fall back to the old file's QDB metadata.
        //
        // After an O3 merge, row group sizes change, so an old column_top
        // may cover rows that the merge moved or replaced. The decoder
        // uses column_top together with the *new* row group sizes to skip
        // the row groups below the top and to read the leading NULLs of a
        // BOOLEAN, BYTE, SHORT or CHAR column, which have no NULL sentinel.
        // A top at or past the first changed row would hide real rows, so
        // the file keeps a top only below column_top_row_limit, the rows
        // that keep their position and values; kept_column_top() zeroes
        // the others. The re-encoded row groups below a kept top encode its
        // rows as NULLs (with_kept_column_tops), copied row groups keep
        // their NULL definition levels, and the merged rows past the limit
        // carry the NULLs the merge wrote for them.
        let mut qdb_meta = if let Some(mut target) = self.target_qdb_meta.take() {
            let target_fields = self.parquet_file.schema().fields();
            for (i, col) in target.schema.iter_mut().enumerate() {
                let col_id = resolve_column_id(
                    col.id,
                    target_fields.get(i).and_then(|f| f.get_field_info().id),
                );
                if col_id >= 0 {
                    col.column_top = self.kept_column_top(col_id);
                }
            }
            target
        } else {
            let mut meta = self
                .file_metadata
                .key_value_metadata
                .as_ref()
                .and_then(|kvs| {
                    kvs.iter()
                        .find(|kv| kv.key == QDB_META_KEY)
                        .and_then(|kv| kv.value.as_ref())
                        .and_then(|v| QdbMeta::deserialize(v).ok())
                })
                .unwrap_or_else(|| QdbMeta::new(0));

            for (i, col) in meta.schema.iter_mut().enumerate() {
                let col_id = self.old_column_id(i);
                col.column_top = col_id.map_or(0, |id| self.kept_column_top(id));
            }
            meta
        };

        qdb_meta.seq_txn = self.seq_txn.get();

        // An in-place update appends to the committed _pm; the header check needs it before the
        // footer below takes the ascii flags of the tracker.
        let existing_parquet_meta = self.read_existing_parquet_meta()?;
        let is_kept_header_ascii_checked = match &existing_parquet_meta {
            Some(existing_parquet_meta) => self.check_kept_header_ascii(existing_parquet_meta)?,
            None => false,
        };

        // Emit the VARCHAR column-level ascii flag from the tracker built
        // during writes. Each tracker entry started life as `true` for an
        // old column whose old.ascii was Some(true) or for a fresh ADD
        // COLUMN VARCHAR (existing rows backfill with nulls, which are
        // ASCII-compatible), and as `false` otherwise. track_varchar_all_ascii()
        // flips it to `false` on the first chunk whose bytes the encoder found
        // non-ASCII. So the tracker encodes "old data was all-ASCII (or
        // absent) AND every new write stayed all-ASCII". Columns missing from
        // the tracker emit Some(false), matching the conservative default.
        let schema_fields = self.parquet_file.schema().fields();
        for (i, col) in qdb_meta.schema.iter_mut().enumerate() {
            if col.column_type.tag() != ColumnTypeTag::Varchar {
                continue;
            }
            let col_id = resolve_column_id(
                col.id,
                schema_fields.get(i).and_then(|f| f.get_field_info().id),
            );
            col.ascii = Some(
                self.varchar_all_ascii
                    .get(&col_id)
                    .copied()
                    .unwrap_or(false),
            );
        }

        if self.is_rewrite {
            qdb_meta.unused_bytes = 0;
        } else {
            // The old footer is now dead space.
            self.accumulated_unused_bytes += self.old_footer_size;
            qdb_meta.unused_bytes = self.accumulated_unused_bytes;
        }

        let qdb_meta_json = qdb_meta.serialize()?;
        let qdb_kv = KeyValue {
            key: QDB_META_KEY.to_string(),
            value: Some(qdb_meta_json),
        };

        self.result_unused_bytes = qdb_meta.unused_bytes;

        let mut kv = key_value_metadata.unwrap_or_default();
        kv.push(qdb_kv);

        let file_size = self.parquet_file.end(Some(kv)).map_err(|s| {
            ParquetError::with_descr(
                ParquetErrorReason::Parquet2(s),
                "could not update parquet file",
            )
        })?;
        self.result_file_size = file_size;

        // Generate _pm metadata from the in-memory thrift row groups.
        if let Some(ref mut parquet_meta_file) = self.parquet_meta_fd {
            let footer_offset = self.parquet_file.parquet_footer_offset();
            let footer_length = file_size
                .checked_sub(footer_offset)
                .and_then(|v| v.checked_sub(8))
                .ok_or_else(|| {
                    fmt_err!(
                        InvalidLayout,
                        "parquet footer offset {} exceeds file size {}",
                        footer_offset,
                        file_size
                    )
                })? as u32;
            let schema_columns = self.parquet_file.schema().columns().to_vec();

            // Use the parquet file's sorting columns (set at construction with
            // the target timestamp index), not the old file metadata which may
            // have stale column indices after set_target_schema().
            let sorting_cols: Vec<parquet2::metadata::SortingColumn> = self
                .parquet_file
                .sorting_columns()
                .unwrap_or_default()
                .to_vec();
            let col_infos =
                build_column_infos_from_qdb_meta(&qdb_meta, &schema_columns, &sorting_cols);
            let sorting_indices: Vec<u32> =
                sorting_cols.iter().map(|sc| sc.column_idx as u32).collect();
            let designated_ts = qdb_meta
                .schema
                .iter()
                .position(|cm| cm.column_type.is_designated())
                .map(|i| i as i32)
                .unwrap_or(-1);

            // The flags of the chunks this updater wrote or copied, in the order of the row groups
            // of the file. A row group it left alone has none here and keeps its block in _pm.
            let is_chunk_ascii: Vec<Vec<bool>> = self
                .parquet_file
                .row_groups()
                .iter()
                .map(|row_group| {
                    crate::parquet_metadata::row_group_first_page_offset(row_group)
                        .and_then(|offset| self.chunk_ascii.get(&offset))
                        .cloned()
                        .unwrap_or_default()
                })
                .collect();

            if let Some(existing_pm) = existing_parquet_meta {
                let thrift_row_groups = self.parquet_file.row_groups();
                let bloom_bitsets = self.parquet_file.bloom_bitsets();
                let origins = self.parquet_file.row_group_origins();
                let dedup_sorts = resolve_dedup_sorts(&self.dedup_sorts, thrift_row_groups);

                // Incremental update: append the new snapshot to the committed _pm. Two
                // distinct offsets drive this, both threaded in from Java:
                //  - parse anchor: the committed head resolved from `_txn`
                //    (`parquet_meta_file_size`). Drives which footer is parsed,
                //    the new footer's `prev`, and the reused row-group offsets.
                //  - append base: the `_pm` offset-0 header (the Java reader's
                //    getFileSize()). New bytes land there, strictly past any
                //    orphaned dead footer a rolled-back update left in
                //    [parse anchor, append base), so committed and reader-mapped
                //    bytes are never overwritten. The two coincide unless a prior
                //    update patched the header but crashed before its `_txn`
                //    commit (the crash window). The table write lock is held, so
                //    the header is stable between the Java read and this write.
                let parse_anchor = self.parquet_meta_file_size;
                let append_base = self.append_base;
                let result = crate::parquet_metadata::update_parquet_metadata(
                    &existing_pm,
                    parse_anchor,
                    append_base,
                    thrift_row_groups,
                    origins,
                    footer_offset,
                    footer_length,
                    bloom_bitsets,
                    self.result_unused_bytes,
                    self.seq_txn,
                    is_written_by_questdb(self.file_metadata.created_by.as_deref()),
                    self.is_index_row_map_dropped,
                    &dedup_sorts,
                    is_kept_header_ascii_checked,
                    &is_chunk_ascii,
                )?;

                // Write the new snapshot at the append base. The header still
                // points at the committed footer here: commit_parquet_meta
                // patches it after the index build. So any failure before that
                // header patch lands leaves the committed header and footer
                // intact, with the new bytes an invisible dead tail past the
                // header. In sync modes commit_parquet_meta durably flushes this
                // tail before patching the header, then flushes the header before
                // the `_txn` commit. If that second flush throws, the tail is
                // already durable and the committed `_txn` size is unchanged, so
                // readers can walk the MVCC chain back to the committed footer.
                parquet_meta_file
                    .seek(SeekFrom::Start(append_base))
                    .map_err(ParquetError::from)?;
                parquet_meta_file
                    .write_all(&result.bytes)
                    .map_err(ParquetError::from)
                    .context("could not write _pm file")?;

                self.result_parquet_meta_size = result.new_file_size as i64;
            } else {
                let thrift_row_groups = self.parquet_file.row_groups();
                let bloom_bitsets = self.parquet_file.bloom_bitsets();
                let origins = self.parquet_file.row_group_origins();
                let dedup_sorts = resolve_dedup_sorts(&self.dedup_sorts, thrift_row_groups);

                // Full create: rewrite or first-time generation.
                let (parquet_meta_bytes, _) =
                    crate::parquet_metadata::convert::generate_parquet_metadata_with_dedup_sorts(
                        &col_infos,
                        thrift_row_groups,
                        designated_ts,
                        &sorting_indices,
                        footer_offset,
                        footer_length,
                        bloom_bitsets,
                        Some(origins),
                        self.result_unused_bytes,
                        qdb_meta.squash_tracker,
                        self.seq_txn,
                        is_written_by_questdb(self.file_metadata.created_by.as_deref()),
                        &dedup_sorts,
                        &is_chunk_ascii,
                    )?;
                self.result_parquet_meta_size = parquet_meta_bytes.len() as i64;
                parquet_meta_file
                    .write_all(&parquet_meta_bytes)
                    .map_err(ParquetError::from)
                    .context("could not write _pm file")?;
            }
        }

        Ok(file_size)
    }

    pub fn result_unused_bytes(&self) -> u64 {
        self.result_unused_bytes
    }

    /// Publishes the new `_pm` snapshot. For an in-place incremental update in a
    /// sync mode, first flushes the appended snapshot while the old header is
    /// still authoritative, then patches the new `parquet_meta_file_size` into
    /// the header (the MVCC commit signal), and flushes again before the matching
    /// `_txn` commit. The first barrier prevents a power loss from exposing a
    /// header whose newest footer is torn; the second prevents `_txn` from
    /// outliving the new header. Full-create/rewrite paths write a non-authoritative
    /// file and need only the final barrier. NOSYNC deliberately skips both. A
    /// no-op when no `_pm` fd is attached.
    pub fn commit_parquet_meta(&mut self, sync: bool) -> ParquetResult<()> {
        self.commit_parquet_meta_with_sync_data(sync, File::sync_data)
    }

    fn commit_parquet_meta_with_sync_data<S>(
        &mut self,
        sync: bool,
        sync_data: S,
    ) -> ParquetResult<()>
    where
        S: FnMut(&File) -> std::io::Result<()>,
    {
        let new_file_size = self.result_parquet_meta_size;
        if let Some(ref mut parquet_meta_file) = self.parquet_meta_fd {
            debug_assert!(
                new_file_size > 0,
                "commit_parquet_meta called before end() wrote the _pm"
            );
            publish_parquet_meta_with_sync(
                parquet_meta_file,
                new_file_size as u64,
                sync,
                !self.is_rewrite && self.existing_parquet_file_size > 0,
                sync_data,
            )?;
        }
        Ok(())
    }

    /// Returns the partition with its columns reordered to the output schema,
    /// or `None` when the order already matches.
    ///
    /// Row groups are encoded positionally against the output schema, but the
    /// caller supplies columns in table writer order. The two can differ even
    /// when the column sets match: e.g. a storage-compatible ALTER COLUMN TYPE
    /// round trip (VARCHAR -> STRING -> VARCHAR) leaves the parquet file
    /// untouched while the writer moves the column to the end. Columns are
    /// therefore matched by column id (== `Column::id`, from QdbMeta or legacy
    /// parquet field_id). A schema without column ids keeps the positional match.
    fn align_columns_to_schema(&self, partition: &Partition) -> ParquetResult<Option<Partition>> {
        let fields = self.parquet_file.schema().fields();
        if partition.columns.len() != fields.len()
            || partition
                .columns
                .iter()
                .enumerate()
                .all(|(i, col)| self.active_column_id(i).is_none_or(|id| id == col.id))
        {
            return Ok(None);
        }
        let col_id_to_idx: RapidHashMap<i32, usize> = partition
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| (col.id, i))
            .collect();
        if col_id_to_idx.len() != partition.columns.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "duplicate column id in partition [table={}]",
                partition.table
            ));
        }
        let columns = fields
            .iter()
            .enumerate()
            .map(|(i, field)| {
                let col_id = self.active_column_id(i);
                col_id
                    .and_then(|id| col_id_to_idx.get(&id))
                    .map(|&idx| partition.columns[idx])
                    .ok_or_else(|| {
                        let field_info = field.get_field_info();
                        fmt_err!(
                            InvalidLayout,
                            "no column matches parquet field [name={}, id={:?}]",
                            field_info.name,
                            col_id
                        )
                    })
            })
            .collect::<ParquetResult<Vec<Column>>>()?;
        Ok(Some(Partition { table: partition.table.clone(), columns }))
    }

    /// Updates the file-level schema when any column's not_null_hint flag disagrees
    /// with the schema's repetition. This happens when an O3 merge introduces
    /// null values into a symbol column that was previously all-non-null
    /// (Required in the schema). Only safe in rewrite mode where all row groups
    /// are re-encoded; in update mode untouched row groups would have data
    /// encoded with the old schema.
    ///
    /// Handles two legacy edge cases during rewrite:
    /// 1. Symbol columns marked Required in old files (written before the
    ///    convention was established that symbols are always Optional). If the
    ///    current data contains nulls (`!col.not_null_hint`), the schema must be
    ///    downgraded to Optional so the rewritten pages include definition levels.
    /// 2. Boolean/Byte/Short/Char columns marked Required in files written
    ///    before commit 247cb447cd ("fix: known-bad null-sentinel behaviour").
    ///    Modern files always write these as Optional so column-top rows can be
    ///    materialised as NULL via def-level=0. The repetition-aware dispatch
    ///    in encode.rs preserves the Required path for these tags in update
    ///    mode, but during a rewrite the file is fully re-encoded, so the
    ///    schema is migrated to Optional unconditionally.
    ///
    /// New files always write Symbol and Boolean/Byte/Short/Char as Optional
    /// (see `column_type_to_parquet_type` in schema.rs). The `Column::not_null_hint`
    /// flag is only a write-time hint for the encoder to emit a fast all-ones
    /// RLE run for definition levels.
    fn ensure_schema_matches_columns(&mut self, partition: &Partition) -> ParquetResult<()> {
        if self.symbol_schema_checked || !self.is_rewrite {
            return Ok(());
        }
        self.symbol_schema_checked = true;
        let fields = self.parquet_file.schema().fields();
        if partition.columns.len() != fields.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "ensure_schema_matches_columns: column count ({}) != schema field count ({})",
                partition.columns.len(),
                fields.len()
            ));
        }
        let needs_migration = |col: &Column, field: &ParquetType| -> bool {
            if field.get_field_info().repetition != Repetition::Required {
                return false;
            }
            match col.data_type.tag() {
                ColumnTypeTag::Symbol => !col.not_null_hint,
                ColumnTypeTag::Boolean
                | ColumnTypeTag::Byte
                | ColumnTypeTag::Short
                | ColumnTypeTag::Char => true,
                _ => false,
            }
        };
        let needs_update = partition
            .columns
            .iter()
            .zip(fields.iter())
            .any(|(col, field)| needs_migration(col, field));
        if !needs_update {
            return Ok(());
        }
        let mut new_fields: Vec<ParquetType> = fields.to_vec();
        for (col, field) in partition.columns.iter().zip(new_fields.iter_mut()) {
            if needs_migration(col, field) {
                if let ParquetType::PrimitiveType(ref mut pt) = field {
                    pt.field_info.repetition = Repetition::Optional;
                }
            }
        }
        let schema =
            SchemaDescriptor::new(self.parquet_file.schema().name().to_string(), new_fields);
        self.parquet_file.set_schema(schema);
        Ok(())
    }

    pub fn result_parquet_meta_size(&self) -> i64 {
        self.result_parquet_meta_size
    }

    fn row_group_options(&self) -> WriteOptions {
        WriteOptions {
            write_statistics: self.parquet_file.options().write_statistics,
            compression: pre_encode_compression(self.compression_options),
            version: self.parquet_file.options().version,
            row_group_size: self.row_group_size,
            data_page_size: self.data_page_size,
            raw_array_encoding: self.raw_array_encoding,
            bloom_filter_fpp: self.parquet_file.options().bloom_filter_fpp,
            min_compression_ratio: self.min_compression_ratio,
        }
    }
}

/// The file offset of the first page of a row group, which no other row group of the file has:
/// `update_parquet_metadata` tells the row groups an update kept from the ones it wrote by it.
fn row_group_first_page_offset(row_group: &RowGroup) -> Option<u64> {
    row_group
        .columns
        .first()
        .and_then(|column| column.meta_data.as_ref())
        .map(|meta| meta.dictionary_page_offset.unwrap_or(meta.data_page_offset) as u64)
}

/// The dedup sort claim of each of `row_groups`, in their order: the one `sorts` holds for the
/// offset of the row group's first page, no claim when it holds none. Empty when no row group
/// has a claim.
fn resolve_dedup_sorts(
    sorts: &RapidHashMap<u64, RowGroupDedupSort>,
    row_groups: &[RowGroup],
) -> Vec<RowGroupDedupSort> {
    if sorts.is_empty() {
        return Vec::new();
    }
    row_groups
        .iter()
        .map(|row_group| {
            row_group_first_page_offset(row_group)
                .and_then(|offset| sorts.get(&offset).cloned())
                .unwrap_or(RowGroupDedupSort::UNSET)
        })
        .collect()
}

fn copy_file_range<W: std::io::Write>(
    reader: &mut File,
    writer: &mut W,
    offset: u64,
    len: u64,
    buffer: &mut [u8],
) -> ParquetResult<()> {
    reader.seek(SeekFrom::Start(offset))?;
    let mut remaining = len;
    while remaining > 0 {
        let chunk = usize::try_from(remaining.min(buffer.len() as u64)).map_err(|_| {
            fmt_err!(
                InvalidLayout,
                "copy_file_range: chunk length does not fit usize"
            )
        })?;
        reader.read_exact(&mut buffer[..chunk])?;
        writer.write_all(&buffer[..chunk])?;
        remaining -= chunk as u64;
    }
    Ok(())
}

/// Extracts bloom filter bitsets from a raw byte buffer that contains a copied
/// row group's data. The buffer starts at `buf_file_offset` in the original file.
/// Returns one `Option<Vec<u8>>` per column.
fn extract_bloom_bitsets_from_buffer(
    rg: &parquet2::metadata::RowGroupMetaData,
    buffer: &[u8],
    buf_file_offset: u64,
) -> Vec<Option<Vec<u8>>> {
    rg.columns()
        .iter()
        .map(|col_meta| {
            let meta = col_meta.metadata();
            let bf_offset = meta.bloom_filter_offset.filter(|&o| o > 0)?;
            let rel_offset = (bf_offset as u64).checked_sub(buf_file_offset)? as usize;
            let slice = buffer.get(rel_offset..)?;
            parquet2::bloom_filter::read_from_slice_at_offset(0, slice)
                .ok()
                .filter(|bs| !bs.is_empty())
                .map(|bs| bs.to_vec())
        })
        .collect()
}

/// Returns `true` when the committed Parquet file `[0, file_bytes.len())` contains
/// any bytes between the leading `"PAR1"` header and the footer that are not covered
/// by live column chunks, bloom filters, or page indexes referenced from the footer,
/// or when the header/footer layout is malformed.
pub fn has_unreferenced_parquet_bytes(file_bytes: &[u8]) -> bool {
    const MAGIC: &[u8; 4] = b"PAR1";
    const HEADER_LEN: u64 = 4;
    const TRAILER_LEN: usize = 8;

    let total_len = file_bytes.len();
    if total_len < HEADER_LEN as usize + TRAILER_LEN {
        return true;
    }
    if &file_bytes[..4] != MAGIC || &file_bytes[total_len - 4..] != MAGIC {
        return true;
    }
    let footer_len = u32::from_le_bytes(
        file_bytes[total_len - TRAILER_LEN..total_len - 4]
            .try_into()
            .unwrap(),
    ) as usize;
    let Some(footer_start_usize) = TRAILER_LEN
        .checked_add(footer_len)
        .and_then(|tail| total_len.checked_sub(tail))
    else {
        return true;
    };
    if footer_start_usize < HEADER_LEN as usize {
        return true;
    }
    let footer_start = footer_start_usize as u64;

    let mut cursor = std::io::Cursor::new(file_bytes);
    let Ok(metadata) = read_metadata_with_size(&mut cursor, total_len as u64) else {
        return true;
    };

    let mut spans: Vec<(u64, u64)> = Vec::new();
    for rg in &metadata.row_groups {
        for col in rg.columns() {
            let (start, len) = col.byte_range();
            let Some(end) = start.checked_add(len) else {
                return true;
            };
            if start < HEADER_LEN || end > footer_start {
                return true;
            }
            spans.push((start, end));

            let mut chunk_end = end;
            if let Some(bf_off) = col.metadata().bloom_filter_offset.filter(|&o| o > 0) {
                let Ok(bf_size) = parquet2::bloom_filter::total_size(col, &mut cursor) else {
                    return true;
                };
                let bf_start = bf_off as u64;
                let Some(bf_end) = bf_start.checked_add(bf_size) else {
                    return true;
                };
                if bf_start < HEADER_LEN || bf_end > footer_start {
                    return true;
                }
                if bf_end > bf_start {
                    spans.push((bf_start, bf_end));
                    if bf_start == chunk_end {
                        chunk_end = bf_end;
                    }
                }
            }

            // parquet2 writes an inline ColumnMetaData Thrift struct immediately
            // after each column chunk's pages (and optional bloom filter) and sets
            // ColumnChunk.file_offset to its start. Account for that exact struct
            // when it sits right at chunk_end and matches the footer's metadata.
            let inline_off = col.column_chunk().file_offset;
            if inline_off > 0
                && inline_off as u64 == chunk_end
                && (inline_off as u64) < footer_start
            {
                let inline_start = inline_off as u64;
                let rem = (footer_start - inline_start) as usize;
                let mut inline_cursor =
                    std::io::Cursor::new(&file_bytes[inline_start as usize..footer_start as usize]);
                let max_bytes = rem.min(1024 * 1024) * 2 + 1024;
                let mut prot = TCompactInputProtocol::new(&mut inline_cursor, max_bytes);
                if let Ok(inline_meta) = ColumnMetaData::read_from_in_protocol(&mut prot) {
                    let consumed = inline_cursor.position();
                    if consumed > 0
                        && inline_meta.path_in_schema == col.metadata().path_in_schema
                        && inline_meta.total_compressed_size == col.metadata().total_compressed_size
                        && inline_meta.num_values == col.metadata().num_values
                    {
                        spans.push((inline_start, inline_start + consumed));
                    }
                }
            }

            if let (Some(ci_off), Some(ci_len)) =
                (col.column_index_offset(), col.column_index_length())
            {
                if ci_off < 0 || ci_len < 0 {
                    return true;
                }
                let ci_start = ci_off as u64;
                let Some(ci_end) = ci_start.checked_add(ci_len as u64) else {
                    return true;
                };
                if ci_start < HEADER_LEN || ci_end > footer_start {
                    return true;
                }
                if ci_end > ci_start {
                    spans.push((ci_start, ci_end));
                }
            }

            if let (Some(oi_off), Some(oi_len)) =
                (col.offset_index_offset(), col.offset_index_length())
            {
                if oi_off < 0 || oi_len < 0 {
                    return true;
                }
                let oi_start = oi_off as u64;
                let Some(oi_end) = oi_start.checked_add(oi_len as u64) else {
                    return true;
                };
                if oi_start < HEADER_LEN || oi_end > footer_start {
                    return true;
                }
                if oi_end > oi_start {
                    spans.push((oi_start, oi_end));
                }
            }
        }
    }

    spans.sort_unstable_by_key(|&(start, end)| (start, end));
    let mut pos = HEADER_LEN;
    for (start, end) in spans {
        if start != pos {
            return true;
        }
        pos = end;
    }
    pos != footer_start
}

/// Shifts all offset fields in a `ColumnChunk` by `offset_delta` and clears
/// column/offset index references (they are not copied with raw row group data).
fn adjust_column_chunk_offsets(col: &mut ColumnChunk, offset_delta: i64) {
    if let Some(ref mut meta) = col.meta_data {
        meta.data_page_offset += offset_delta;
        if let Some(ref mut v) = meta.dictionary_page_offset {
            *v += offset_delta;
        }
        if let Some(ref mut v) = meta.index_page_offset {
            *v += offset_delta;
        }
        if let Some(ref mut v) = meta.bloom_filter_offset {
            *v += offset_delta;
        }
    }
    col.column_index_offset = None;
    col.column_index_length = None;
    col.offset_index_offset = None;
    col.offset_index_length = None;
}

/// Reads a copied row group's source page index, rebased for the output file:
/// the ColumnIndex is copied verbatim, the OffsetIndex page offsets are shifted
/// by `offset_delta`. `None` if any column lacks an OffsetIndex, which keeps the
/// whole output unindexed (a mixed file is rejected by strict readers). Call
/// before `adjust_column_chunk_offsets` clears `columns`' source index pointers.
fn build_copied_page_index(
    columns: &[ColumnChunk],
    reader: &mut File,
    offset_delta: i64,
) -> ParquetResult<Option<Vec<CopiedColumnIndex>>> {
    let mut result = Vec::with_capacity(columns.len());
    for col in columns {
        let Some(copied) = build_copied_column_index(col, reader, offset_delta)? else {
            return Ok(None);
        };
        result.push(copied);
    }
    Ok(Some(result))
}

fn build_copied_column_index(
    col: &ColumnChunk,
    reader: &mut File,
    offset_delta: i64,
) -> ParquetResult<Option<CopiedColumnIndex>> {
    let (Some(oi_offset), Some(oi_length)) = (col.offset_index_offset, col.offset_index_length)
    else {
        return Ok(None);
    };
    // A corrupt footer can encode a negative offset/length; reject it before casting
    // to usize/u64, which would request a usize::MAX allocation and abort the JVM.
    if oi_offset < 0 || oi_length < 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "negative offset index location: offset={oi_offset}, length={oi_length}"
        ));
    }

    // Read and rebase the OffsetIndex. Reserve fallibly: a corrupt footer can
    // encode a huge positive length, and an infallible alloc would abort the JVM.
    let mut oi_bytes = Vec::new();
    oi_bytes
        .try_reserve_exact(oi_length as usize)
        .map_err(|_| {
            fmt_err!(
                InvalidLayout,
                "offset index length {oi_length} exceeds available memory"
            )
        })?;
    oi_bytes.resize(oi_length as usize, 0);
    reader.seek(SeekFrom::Start(oi_offset as u64))?;
    reader.read_exact(&mut oi_bytes)?;
    let mut offset_index = {
        // Generous byte cap, matching parquet2's reader.
        let max_bytes = oi_bytes.len() * 2 + 1024;
        let mut prot = TCompactInputProtocol::new(oi_bytes.as_slice(), max_bytes);
        OffsetIndex::read_from_in_protocol(&mut prot)
            .map_err(|e| fmt_err!(InvalidLayout, "could not read source offset index: {e}"))?
    };
    for location in &mut offset_index.page_locations {
        location.offset = location
            .offset
            .checked_add(offset_delta)
            .ok_or_else(|| fmt_err!(InvalidLayout, "offset index page location offset overflow"))?;
    }
    let mut rebased = Vec::with_capacity(oi_bytes.len());
    {
        let mut prot = TCompactOutputProtocol::new(&mut rebased);
        offset_index
            .write_to_out_protocol(&mut prot)
            .map_err(|e| fmt_err!(InvalidLayout, "could not write offset index: {e}"))?;
    }

    // ColumnIndex has no file offsets, so copy its bytes verbatim.
    let column_index = match (col.column_index_offset, col.column_index_length) {
        (Some(ci_offset), Some(ci_length)) => {
            if ci_offset < 0 || ci_length < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "negative column index location: offset={ci_offset}, length={ci_length}"
                ));
            }
            let mut ci_bytes = Vec::new();
            ci_bytes
                .try_reserve_exact(ci_length as usize)
                .map_err(|_| {
                    fmt_err!(
                        InvalidLayout,
                        "column index length {ci_length} exceeds available memory"
                    )
                })?;
            ci_bytes.resize(ci_length as usize, 0);
            reader.seek(SeekFrom::Start(ci_offset as u64))?;
            reader.read_exact(&mut ci_bytes)?;
            Some(ci_bytes)
        }
        _ => None,
    };

    Ok(Some(CopiedColumnIndex {
        column_index,
        offset_index: rebased,
    }))
}

/// File-level `sorting_columns` for a QuestDB parquet file: the designated
/// timestamp at its dense `qdb_meta` position (not the raw timestamp slot, which
/// goes stale after a DROP COLUMN), or `None` when there is none. The sort
/// direction follows the designated timestamp's order, matching
/// `designated_sorting_col` on the read path.
fn designated_ts_sorting_columns(qdb_meta: &QdbMeta) -> Option<Vec<SortingColumn>> {
    qdb_meta
        .schema
        .iter()
        .position(|col| col.column_type.is_designated())
        .map(|pos| {
            let descending = !qdb_meta.schema[pos]
                .column_type
                .is_designated_timestamp_ascending();
            vec![SortingColumn::new(pos as i32, descending, false)]
        })
}

/// Builds a thrift `RowGroup` from a list of `ColumnChunk`s, computing
/// `file_offset`, `total_byte_size`, and `total_compressed_size` from the
/// column metadata. `sorting_columns` carries the file-level target sort order
/// so copied row groups declare the same value as freshly written ones.
fn build_raw_row_group(
    columns: Vec<ColumnChunk>,
    num_rows: usize,
    sorting_columns: Option<Vec<SortingColumn>>,
) -> ParquetResult<RowGroup> {
    let mut total_byte_size = 0i64;
    let mut total_compressed_size = 0i64;
    let mut file_offset: Option<i64> = None;
    for (column_index, column) in columns.iter().enumerate() {
        let metadata = column.meta_data.as_ref().ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "build_raw_row_group: column {} has no metadata",
                column_index
            )
        })?;
        total_byte_size = total_byte_size
            .checked_add(metadata.total_uncompressed_size)
            .ok_or_else(|| fmt_err!(InvalidLayout, "row-group uncompressed size overflow"))?;
        total_compressed_size = total_compressed_size
            .checked_add(metadata.total_compressed_size)
            .ok_or_else(|| fmt_err!(InvalidLayout, "row-group compressed size overflow"))?;

        let column_offset = ColumnOffsetsMetadata::from_column_chunk(column)
            .calc_row_group_file_offset()
            .ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "build_raw_row_group: column {} has no page offset",
                    column_index
                )
            })?;
        if column_offset < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "build_raw_row_group: column {} has negative page offset {}",
                column_index,
                column_offset
            ));
        }
        file_offset = Some(file_offset.map_or(column_offset, |current| current.min(column_offset)));
    }
    // Hybrid rewrites stream unchanged chunks before freshly encoded chunks,
    // so physical order need not match schema order. The row-group start is
    // the minimum dictionary/data page offset across every column, not the
    // first schema column's offset.
    Ok(RowGroup {
        columns,
        total_byte_size,
        num_rows: i64::try_from(num_rows)
            .map_err(|_| fmt_err!(InvalidLayout, "row count {} exceeds i64", num_rows))?,
        sorting_columns,
        file_offset,
        total_compressed_size: Some(total_compressed_size),
        ordinal: None,
    })
}

/// Generates the raw bytes and thrift `ColumnChunk` for an all-NULL (or
/// all-zero for Required types) column chunk. The output is a single
/// uncompressed DataPageV1 containing RLE-encoded definition levels
/// (all zeros for Optional) or zero-filled values (for Required).
///
/// For nested GroupType columns (arrays encoded as nested LIST), the page
/// includes both repetition and definition levels with correct bit widths
/// matching the nested schema, and the leaf physical type and full path.
///
/// With `write_statistics`, an Optional chunk carries `null_count = row_count`
/// and no min/max, the statistics the encoder writes for a row group inside a
/// column top. The `_pm` decoder reads a chunk's leading NULLs from that count,
/// and for BOOLEAN, BYTE, SHORT and CHAR, which have no NULL sentinel, the count
/// is the only way it tells the column top rows from 0/false. A Required chunk
/// holds real zero values and carries no statistics.
///
/// Returns `(raw_page_bytes, thrift_column_chunk)` where `raw_page_bytes`
/// must be written at `file_offset` in the output file, and the thrift
/// metadata references that offset.
fn generate_null_column_chunk_bytes(
    parquet_field: &ParquetType,
    column_type: ColumnType,
    row_count: usize,
    file_offset: u64,
    write_statistics: bool,
) -> ParquetResult<(Vec<u8>, ColumnChunk)> {
    let field_info = parquet_field.get_field_info();
    let is_required = field_info.repetition == Repetition::Required;
    let is_symbol = column_type.tag() == ColumnTypeTag::Symbol;

    // Walk the type tree to collect the full root-to-leaf path, the
    // maximum repetition/definition levels, and the leaf physical type.
    let (path, max_rep_level, _max_def_level, (thrift_type, _type_length)) =
        collect_leaf_info(parquet_field);

    // Build page data.
    let mut page_data = if is_required {
        // Required column: no definition levels, all-zero values.
        generate_required_zero_page(parquet_field, column_type, row_count)?
    } else {
        // Optional/nested column: RLE rep+def levels = all zeros, no values.
        generate_optional_null_page(row_count, max_rep_level)
    };

    // Symbol columns use RleDictionary encoding. The decoder does not
    // support Plain encoding for symbols, so we emit an empty dictionary
    // page and mark the data page as RLE_DICTIONARY. The data page needs
    // a trailing bit-width byte (0) for the empty dictionary indices.
    if is_symbol {
        page_data.push(0x00); // bit_width = 0 (empty dictionary)
    }

    let mut chunk_bytes = Vec::new();

    // For Symbol columns, prepend an empty dictionary page.
    let dict_page_offset = if is_symbol {
        let dict_header = PageHeader {
            type_: PageType::DICTIONARY_PAGE,
            uncompressed_page_size: 0,
            compressed_page_size: 0,
            crc: None,
            data_page_header: None,
            index_page_header: None,
            dictionary_page_header: Some(DictionaryPageHeader {
                num_values: 0,
                encoding: ThriftEncoding::PLAIN,
                is_sorted: None,
            }),
            data_page_header_v2: None,
        };
        let mut protocol = TCompactOutputProtocol::new(&mut chunk_bytes);
        dict_header
            .write_to_out_protocol(&mut protocol)
            .map_err(|e| {
                ParquetError::with_descr(
                    ParquetErrorReason::Parquet2(parquet2::error::Error::oos(e.to_string())),
                    "Failed to serialize null column dictionary page header",
                )
            })?;
        // Dictionary page has no data (0 entries), only the header.
        Some(file_offset as i64)
    } else {
        None
    };

    // Serialize the data page header.
    let data_encoding = if is_symbol {
        ThriftEncoding::RLE_DICTIONARY
    } else {
        ThriftEncoding::PLAIN
    };
    let data_page_header = PageHeader {
        type_: PageType::DATA_PAGE,
        uncompressed_page_size: page_data.len() as i32,
        compressed_page_size: page_data.len() as i32,
        crc: None,
        data_page_header: Some(DataPageHeader {
            num_values: row_count as i32,
            encoding: data_encoding,
            definition_level_encoding: ThriftEncoding::RLE,
            repetition_level_encoding: ThriftEncoding::RLE,
            statistics: None,
        }),
        index_page_header: None,
        dictionary_page_header: None,
        data_page_header_v2: None,
    };
    let data_page_offset = file_offset as i64 + chunk_bytes.len() as i64;
    {
        let mut protocol = TCompactOutputProtocol::new(&mut chunk_bytes);
        data_page_header
            .write_to_out_protocol(&mut protocol)
            .map_err(|e| {
                ParquetError::with_descr(
                    ParquetErrorReason::Parquet2(parquet2::error::Error::oos(e.to_string())),
                    "Failed to serialize null column page header",
                )
            })?;
    }
    chunk_bytes.extend_from_slice(&page_data);

    let total_size = chunk_bytes.len() as i64;

    let encodings = if is_symbol {
        vec![
            ThriftEncoding::PLAIN,
            ThriftEncoding::RLE_DICTIONARY,
            ThriftEncoding::RLE,
        ]
    } else {
        vec![ThriftEncoding::PLAIN, ThriftEncoding::RLE]
    };
    let encoding_stats = if is_symbol {
        vec![
            PageEncodingStats {
                page_type: PageType::DICTIONARY_PAGE,
                encoding: ThriftEncoding::PLAIN,
                count: 1,
            },
            PageEncodingStats {
                page_type: PageType::DATA_PAGE,
                encoding: ThriftEncoding::RLE_DICTIONARY,
                count: 1,
            },
        ]
    } else {
        vec![PageEncodingStats {
            page_type: PageType::DATA_PAGE,
            encoding: ThriftEncoding::PLAIN,
            count: 1,
        }]
    };

    let metadata = ColumnMetaData {
        type_: thrift_type,
        encodings,
        path_in_schema: path,
        codec: CompressionCodec::UNCOMPRESSED,
        num_values: row_count as i64,
        total_uncompressed_size: total_size,
        total_compressed_size: total_size,
        key_value_metadata: None,
        data_page_offset,
        index_page_offset: None,
        dictionary_page_offset: dict_page_offset,
        statistics: if write_statistics && !is_required {
            Some(Statistics {
                max: None,
                min: None,
                null_count: Some(row_count as i64),
                distinct_count: None,
                max_value: None,
                min_value: None,
                is_max_value_exact: None,
                is_min_value_exact: None,
            })
        } else {
            None
        },
        encoding_stats: Some(encoding_stats),
        bloom_filter_offset: None,
        bloom_filter_length: None,
    };

    let column_chunk = ColumnChunk {
        file_path: None,
        file_offset: file_offset as i64 + total_size,
        meta_data: Some(metadata),
        offset_index_offset: None,
        offset_index_length: None,
        column_index_offset: None,
        column_index_length: None,
        crypto_metadata: None,
        encrypted_column_metadata: None,
    };

    Ok((chunk_bytes, column_chunk))
}

/// Whether the type has no NULL sentinel: BOOLEAN, BYTE, SHORT and CHAR read a NULL
/// only through the definition levels of their chunks.
fn is_no_null_sentinel_type(column_type: ColumnType) -> bool {
    matches!(
        column_type.tag(),
        ColumnTypeTag::Boolean | ColumnTypeTag::Byte | ColumnTypeTag::Short | ColumnTypeTag::Char
    )
}

/// Generates the raw bytes and thrift `ColumnChunk` of an Optional BOOLEAN, BYTE,
/// SHORT or CHAR column chunk whose rows all hold 0/false, as the encoder writes a
/// materialized column top. The size does not grow with the row count: the
/// definition levels are one RLE run of 1s, a BOOLEAN stores its values as one RLE
/// run of false, the other types (INT32 in Parquet) as a dictionary of the single
/// value 0 and one RLE run of RLE_DICTIONARY indices. With `write_statistics` the
/// chunk carries `null_count = 0` and min = max = 0.
fn generate_zero_column_chunk_bytes(
    parquet_field: &ParquetType,
    column_type: ColumnType,
    row_count: usize,
    file_offset: u64,
    write_statistics: bool,
) -> ParquetResult<(Vec<u8>, ColumnChunk)> {
    let is_boolean = column_type.tag() == ColumnTypeTag::Boolean;
    let (path, max_rep_level, max_def_level, (thrift_type, _type_length)) =
        collect_leaf_info(parquet_field);
    if !is_no_null_sentinel_type(column_type) || max_rep_level != 0 || max_def_level != 1 {
        return Err(fmt_err!(
            InvalidLayout,
            "cannot generate a zero chunk for column type {:?} with max rep level {} and max def level {}",
            column_type,
            max_rep_level,
            max_def_level
        ));
    }

    // Definition levels: every row is defined.
    let def_levels = rle_run(row_count, 1);
    let mut page_data = Vec::with_capacity(2 * (4 + def_levels.len()));
    page_data.extend_from_slice(&(def_levels.len() as u32).to_le_bytes());
    page_data.extend_from_slice(&def_levels);
    if is_boolean {
        // RLE-encoded booleans of DataPageV1 carry a 4-byte length prefix.
        let values = rle_run(row_count, 0);
        page_data.extend_from_slice(&(values.len() as u32).to_le_bytes());
        page_data.extend_from_slice(&values);
    } else {
        // Dictionary indices of bit width 1, one RLE run of entry 0. Readers such as arrow
        // read no value from indices of bit width 0.
        page_data.push(0x01);
        page_data.extend_from_slice(&rle_run(row_count, 0));
    }

    let mut chunk_bytes = Vec::new();
    let dict_page_offset = if is_boolean {
        None
    } else {
        let dict_values = 0i32.to_le_bytes();
        let dict_header = PageHeader {
            type_: PageType::DICTIONARY_PAGE,
            uncompressed_page_size: dict_values.len() as i32,
            compressed_page_size: dict_values.len() as i32,
            crc: None,
            data_page_header: None,
            index_page_header: None,
            dictionary_page_header: Some(DictionaryPageHeader {
                num_values: 1,
                encoding: ThriftEncoding::PLAIN,
                is_sorted: None,
            }),
            data_page_header_v2: None,
        };
        write_page_header(
            &dict_header,
            &mut chunk_bytes,
            "zero column dictionary page",
        )?;
        chunk_bytes.extend_from_slice(&dict_values);
        Some(file_offset as i64)
    };

    let data_encoding = if is_boolean {
        ThriftEncoding::RLE
    } else {
        ThriftEncoding::RLE_DICTIONARY
    };
    let data_page_header = PageHeader {
        type_: PageType::DATA_PAGE,
        uncompressed_page_size: page_data.len() as i32,
        compressed_page_size: page_data.len() as i32,
        crc: None,
        data_page_header: Some(DataPageHeader {
            num_values: row_count as i32,
            encoding: data_encoding,
            definition_level_encoding: ThriftEncoding::RLE,
            repetition_level_encoding: ThriftEncoding::RLE,
            statistics: None,
        }),
        index_page_header: None,
        dictionary_page_header: None,
        data_page_header_v2: None,
    };
    let data_page_offset = file_offset as i64 + chunk_bytes.len() as i64;
    write_page_header(&data_page_header, &mut chunk_bytes, "zero column data page")?;
    chunk_bytes.extend_from_slice(&page_data);
    let total_size = chunk_bytes.len() as i64;

    let (encodings, encoding_stats) = if is_boolean {
        (
            vec![ThriftEncoding::RLE],
            vec![PageEncodingStats {
                page_type: PageType::DATA_PAGE,
                encoding: ThriftEncoding::RLE,
                count: 1,
            }],
        )
    } else {
        (
            vec![
                ThriftEncoding::PLAIN,
                ThriftEncoding::RLE_DICTIONARY,
                ThriftEncoding::RLE,
            ],
            vec![
                PageEncodingStats {
                    page_type: PageType::DICTIONARY_PAGE,
                    encoding: ThriftEncoding::PLAIN,
                    count: 1,
                },
                PageEncodingStats {
                    page_type: PageType::DATA_PAGE,
                    encoding: ThriftEncoding::RLE_DICTIONARY,
                    count: 1,
                },
            ],
        )
    };
    // the plain encoding of the value 0: one byte for a BOOLEAN, an INT32 for the others
    let zero_value = if is_boolean {
        vec![0u8]
    } else {
        0i32.to_le_bytes().to_vec()
    };
    let metadata = ColumnMetaData {
        type_: thrift_type,
        encodings,
        path_in_schema: path,
        codec: CompressionCodec::UNCOMPRESSED,
        num_values: row_count as i64,
        total_uncompressed_size: total_size,
        total_compressed_size: total_size,
        key_value_metadata: None,
        data_page_offset,
        index_page_offset: None,
        dictionary_page_offset: dict_page_offset,
        statistics: write_statistics.then(|| Statistics {
            max: None,
            min: None,
            null_count: Some(0),
            distinct_count: None,
            max_value: Some(zero_value.clone()),
            min_value: Some(zero_value),
            is_max_value_exact: None,
            is_min_value_exact: None,
        }),
        encoding_stats: Some(encoding_stats),
        bloom_filter_offset: None,
        bloom_filter_length: None,
    };
    let column_chunk = ColumnChunk {
        file_path: None,
        file_offset: file_offset as i64 + total_size,
        meta_data: Some(metadata),
        offset_index_offset: None,
        offset_index_length: None,
        column_index_offset: None,
        column_index_length: None,
        crypto_metadata: None,
        encrypted_column_metadata: None,
    };
    Ok((chunk_bytes, column_chunk))
}

fn write_page_header(header: &PageHeader, out: &mut Vec<u8>, what: &str) -> ParquetResult<()> {
    let mut protocol = TCompactOutputProtocol::new(out);
    header.write_to_out_protocol(&mut protocol).map_err(|e| {
        ParquetError::with_descr(
            ParquetErrorReason::Parquet2(parquet2::error::Error::oos(e.to_string())),
            format!("Failed to serialize {what} header"),
        )
    })?;
    Ok(())
}

/// One RLE run of `count` copies of `value`, of a bit width of at most 8: the
/// header `count << 1` as a varint, then the value in one byte.
fn rle_run(count: usize, value: u8) -> Vec<u8> {
    let mut buf = Vec::with_capacity(11);
    let mut varint_buf = [0u8; 10];
    let varint_len = uleb128::encode((count << 1) as u64, &mut varint_buf);
    buf.extend_from_slice(&varint_buf[..varint_len]);
    buf.push(value);
    buf
}

/// Collects the full root-to-leaf path for `path_in_schema` and computes
/// the leaf's max repetition/definition levels and physical type.
///
/// For primitive types the path is `["col_name"]` with levels derived from
/// the single node's repetition.  For nested LIST groups (arrays) this
/// walks down to the leaf, e.g. `["col_name", "list", "element"]`,
/// accumulating levels at each nesting step.
fn collect_leaf_info(parquet_type: &ParquetType) -> (Vec<String>, i16, i16, (Type, Option<i32>)) {
    let mut path = Vec::new();
    let mut max_rep_level: i16 = 0;
    let mut max_def_level: i16 = 0;
    let mut current = parquet_type;
    loop {
        let info = current.get_field_info();
        match info.repetition {
            Repetition::Optional => {
                max_def_level += 1;
            }
            Repetition::Repeated => {
                max_def_level += 1;
                max_rep_level += 1;
            }
            Repetition::Required => {}
        }
        path.push(info.name.clone());
        match current {
            ParquetType::PrimitiveType(pt) => {
                let thrift_type = pt.physical_type.into();
                return (path, max_rep_level, max_def_level, thrift_type);
            }
            ParquetType::GroupType { fields, .. } => {
                if let Some(child) = fields.first() {
                    current = child;
                } else {
                    // Empty group — should not happen for valid schemas.
                    return (path, max_rep_level, max_def_level, (Type::BYTE_ARRAY, None));
                }
            }
        }
    }
}

/// Generates page data for an Optional (or nested) column where all rows
/// are NULL.  For flat Optional columns `max_rep_level` is 0 and only
/// definition levels are emitted.  For nested types (e.g. LIST arrays)
/// `max_rep_level > 0` and the page contains repetition levels first,
/// then definition levels, matching the DataPageV1 wire format expected
/// by `split_buffer_v1`.
fn generate_optional_null_page(row_count: usize, max_rep_level: i16) -> Vec<u8> {
    // RLE encoding of `row_count` zeros: header = (count << 1) as varint,
    // followed by ceil(bit_width / 8) zero bytes for the value.  Since the
    // value is 0 regardless of bit_width, one 0x00 byte suffices for any
    // bit_width in [1, 8].
    let rle_all_zeros = rle_run(row_count, 0);

    let rle_section_len = rle_all_zeros.len() as u32;
    // Estimate: optional rep + def sections.
    let mut page_data = Vec::with_capacity(2 * (4 + rle_all_zeros.len()));

    // Repetition levels (only for nested types with max_rep_level > 0).
    if max_rep_level > 0 {
        page_data.extend_from_slice(&rle_section_len.to_le_bytes());
        page_data.extend_from_slice(&rle_all_zeros);
    }

    // Definition levels.
    page_data.extend_from_slice(&rle_section_len.to_le_bytes());
    page_data.extend_from_slice(&rle_all_zeros);
    page_data
}

/// Generates page data for a Required column where all values are zero/default.
/// No definition levels for Required columns — just the value bytes.
fn generate_required_zero_page(
    _parquet_field: &ParquetType,
    column_type: ColumnType,
    row_count: usize,
) -> ParquetResult<Vec<u8>> {
    let value_size = match column_type.tag() {
        ColumnTypeTag::Boolean => {
            // Boolean: packed bits, ceil(row_count / 8) bytes.
            return Ok(vec![0u8; row_count.div_ceil(8)]);
        }
        ColumnTypeTag::Byte | ColumnTypeTag::Short | ColumnTypeTag::Char => {
            // Stored as Int32 in Parquet.
            4
        }
        _ => {
            return Err(fmt_err!(
                InvalidLayout,
                "cannot generate null chunk for Required column type {:?}",
                column_type
            ));
        }
    };
    Ok(vec![0u8; row_count * value_size])
}

/// Whether the bytes of every value of a BYTE_ARRAY column chunk of the file `reader` reads, of
/// `file_size` bytes, are ASCII. Reads the chunk and decodes its pages as a scan does; an encoding
/// it does not know answers no.
fn is_byte_array_chunk_ascii(
    reader: &mut File,
    file_size: u64,
    column: &parquet2::metadata::ColumnChunkMetaData,
) -> ParquetResult<bool> {
    use crate::parquet_read::decode::{decompress_sliced_data, decompress_sliced_dict};
    use parquet2::encoding::Encoding;
    use parquet2::read::{SlicePageReader, SlicedPage};
    use parquet2::schema::types::PhysicalType;

    if column.descriptor().descriptor.primitive_type.physical_type != PhysicalType::ByteArray {
        return Ok(false);
    }
    let (chunk_start, chunk_len) = column.byte_range();
    if chunk_start
        .checked_add(chunk_len)
        .is_none_or(|end| end > file_size)
    {
        return Err(fmt_err!(
            InvalidLayout,
            "column chunk {}..+{} exceeds the parquet file of {} bytes",
            chunk_start,
            chunk_len,
            file_size
        ));
    }
    let mut chunk = vec![0u8; chunk_len as usize];
    reader.seek(SeekFrom::Start(chunk_start))?;
    reader.read_exact(&mut chunk)?;
    let pages = SlicePageReader::from_parts(
        &chunk,
        0,
        chunk.len(),
        column.compression(),
        column.descriptor().descriptor.clone(),
        column.num_values(),
        chunk.len(),
    )?;
    let mut decompress_buffer = Vec::new();
    let mut zstd_dctx = None;
    for page in pages {
        let is_ascii = match page? {
            // the dictionary holds every distinct value; data pages hold only keys
            SlicedPage::Dict(dict) => are_plain_byte_arrays_ascii(
                decompress_sliced_dict(dict, &mut decompress_buffer, &mut zstd_dctx)?.buffer,
            ),
            SlicedPage::Data(data) => match data.encoding() {
                Encoding::RleDictionary | Encoding::PlainDictionary => true,
                encoding @ (Encoding::Plain | Encoding::DeltaLengthByteArray) => {
                    let page =
                        decompress_sliced_data(&data, &mut decompress_buffer, &mut zstd_dctx)?;
                    let (_, _, values) = crate::parquet_read::page::split_buffer(&page)?;
                    if encoding == Encoding::Plain {
                        are_plain_byte_arrays_ascii(values)
                    } else {
                        are_delta_length_byte_arrays_ascii(values)?
                    }
                }
                _ => false,
            },
        };
        if !is_ascii {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether every value of PLAIN encoded byte arrays is ASCII.
fn are_plain_byte_arrays_ascii(mut values: &[u8]) -> bool {
    while let Some((length, rest)) = values.split_first_chunk::<4>() {
        let Some((value, rest)) = rest.split_at_checked(u32::from_le_bytes(*length) as usize)
        else {
            return false;
        };
        if !value.is_ascii() {
            return false;
        }
        values = rest;
    }
    values.is_empty()
}

/// Whether every value of DELTA_LENGTH_BYTE_ARRAY encoded byte arrays is ASCII: the bytes of
/// the values follow their delta encoded lengths.
fn are_delta_length_byte_arrays_ascii(values: &[u8]) -> ParquetResult<bool> {
    let (lengths, _) = crate::parquet_read::decoders::MiniblockIterator::<i32>::try_new(values)?;
    let values_offset = lengths.get_end_pointer()? as usize - values.as_ptr() as usize;
    Ok(values
        .get(values_offset..)
        .is_some_and(super::varchar::are_bytes_ascii))
}

fn build_column_infos_from_qdb_meta<'a>(
    qdb_meta: &'a QdbMeta,
    schema_columns: &'a [parquet2::metadata::ColumnDescriptor],
    sorting_columns: &[SortingColumn],
) -> Vec<crate::parquet_metadata::ParquetMetaColumnInfo<'a>> {
    schema_columns
        .iter()
        .enumerate()
        .map(|(i, col_desc)| {
            let field_info = col_desc.base_type.get_field_info();
            let cm = qdb_meta.schema.get(i);
            let col_type_code = cm.map(|c| c.column_type.code()).unwrap_or_else(|| {
                crate::parquet_read::meta::infer_column_type(col_desc)
                    .map(|ct| ct.code())
                    .unwrap_or(-1)
            });
            let mut flags = crate::parquet_metadata::types::ColumnFlags::new();
            let repetition =
                crate::parquet_metadata::types::FieldRepetition::from(field_info.repetition);
            flags = flags.with_repetition(repetition);
            if let Some(c) = cm {
                // No IS_ASCII from `c.ascii`: the chunks carry the flags this updater checked,
                // and a header flag could not be cleared by a later in-place update.
                if c.format == Some(QdbMetaColFormat::LocalKeyIsGlobal) {
                    flags = flags.with_local_key_is_global();
                }
            }
            if let Some(sc) = sorting_columns.iter().find(|sc| sc.column_idx == i as i32) {
                if sc.descending {
                    flags = flags.with_descending();
                }
            }

            let phys_type = col_desc.descriptor.primitive_type.physical_type;
            crate::parquet_metadata::ParquetMetaColumnInfo {
                name: &field_info.name,
                col_type_code,
                // Prefer QuestDB's authoritative id from QdbMeta over the parquet
                // field_id, matching the convert path's `_pm` generation.
                id: resolve_column_id(cm.and_then(|c| c.id), field_info.id),
                flags,
                fixed_byte_len: match phys_type {
                    parquet2::schema::types::PhysicalType::FixedLenByteArray(len) => len as i32,
                    _ => 0,
                },
                physical_type: crate::parquet_metadata::physical_type_to_u8(phys_type),
                max_rep_level: col_desc.descriptor.max_rep_level as u8,
                max_def_level: col_desc.descriptor.max_def_level as u8,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::SeqTxn;
    use crate::parquet::tests::ColumnTypeTagExt;
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet2::compression::CompressionOptions;
    use parquet2::write::{ParquetFile, Version};
    use qdb_parquet_meta::NoBloomFilterSource;
    use std::cell::Cell;
    use std::collections::HashSet;
    use std::env;
    use std::error::Error;
    use std::fs::File;
    use std::io::{Cursor, Read, Seek, SeekFrom, Write};
    use std::ptr::null;

    use super::adjust_column_chunk_offsets;
    use crate::parquet::qdb_metadata::{QdbMeta, QDB_META_KEY};
    use crate::parquet_write::file::DEFAULT_BLOOM_FILTER_FPP;
    use crate::parquet_write::file::{
        create_row_group, ParquetWriter, WriteOptions, WriterCompression,
    };
    use crate::parquet_write::schema::{
        to_compressions, to_encodings, to_parquet_schema, Column, ParquetEncodingConfig, Partition,
    };
    use crate::parquet_write::util::transmute_slice;
    use parquet2::metadata::FileMetaData;

    use arrow::datatypes::ToByteSlice;
    use num_traits::float::FloatCore;
    use parquet2::compression::Compression;
    use parquet2::read::read_metadata_with_size;
    use parquet2::write;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};
    use tempfile::NamedTempFile;

    fn read_pm_header(file: &NamedTempFile) -> Result<u64, Box<dyn Error>> {
        let mut bytes = [0u8; size_of::<u64>()];
        file.reopen()?.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn publish_test_updater(
        allocator: &crate::allocator::TestAllocatorState,
        pm: &NamedTempFile,
        is_rewrite: bool,
        existing_parquet_file_size: i64,
    ) -> Result<super::ParquetUpdater, Box<dyn Error>> {
        let (source, _partition) = write_initial_zstd_file()?;
        let source_len = source.as_file().metadata()?.len();
        let output = NamedTempFile::new()?;
        let writer = if is_rewrite {
            output.reopen()?
        } else {
            source.reopen()?
        };
        let write_file_size = if is_rewrite { 0 } else { source_len };
        let mut updater = super::ParquetUpdater::new(
            allocator.allocator(),
            source.reopen()?,
            source_len,
            writer,
            write_file_size,
            None,
            true,
            false,
            CompressionOptions::Zstd(None),
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            Some(pm.reopen()?),
            0,
            0,
            existing_parquet_file_size,
            SeqTxn::UNSET,
        )?;
        updater.result_parquet_meta_size = 42;
        Ok(updater)
    }

    #[test]
    fn commit_parquet_meta_tail_sync_error_does_not_publish_header() -> Result<(), Box<dyn Error>> {
        let allocator = crate::allocator::TestAllocatorState::new();
        let pm = NamedTempFile::new()?;
        pm.as_file().set_len(64)?;
        let mut updater = publish_test_updater(&allocator, &pm, false, 1)?;
        let err = updater
            .commit_parquet_meta_with_sync_data(true, |_| {
                Err(std::io::Error::other("injected sync failure"))
            })
            .unwrap_err();

        assert_eq!(read_pm_header(&pm)?, 0);
        assert!(
            err.to_string()
                .contains("could not fsync appended _pm snapshot before publication"),
            "unexpected error: {err}"
        );
        assert!(
            err.to_string().contains("injected sync failure"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn commit_parquet_meta_sync_false_skips_sync() -> Result<(), Box<dyn Error>> {
        let allocator = crate::allocator::TestAllocatorState::new();
        let pm = NamedTempFile::new()?;
        pm.as_file().set_len(64)?;
        let mut updater = publish_test_updater(&allocator, &pm, false, 1)?;
        let sync_calls = Cell::new(0);
        updater.commit_parquet_meta_with_sync_data(false, |_| {
            sync_calls.set(sync_calls.get() + 1);
            Err(std::io::Error::other("sync must be skipped"))
        })?;

        assert_eq!(sync_calls.get(), 0);
        assert_eq!(read_pm_header(&pm)?, 42);
        Ok(())
    }

    #[test]
    fn commit_parquet_meta_sync_true_orders_footer_before_header_publication(
    ) -> Result<(), Box<dyn Error>> {
        let allocator = crate::allocator::TestAllocatorState::new();
        let pm = NamedTempFile::new()?;
        pm.as_file().set_len(64)?;
        let mut updater = publish_test_updater(&allocator, &pm, false, 1)?;
        let sync_calls = Cell::new(0);
        updater.commit_parquet_meta_with_sync_data(true, |file| {
            let sync_call = sync_calls.get();
            let mut published = file.try_clone()?;
            published.seek(SeekFrom::Start(0))?;
            let mut bytes = [0u8; size_of::<u64>()];
            published.read_exact(&mut bytes)?;
            let expected_header = if sync_call == 0 { 0 } else { 42 };
            assert_eq!(u64::from_le_bytes(bytes), expected_header);
            sync_calls.set(sync_call + 1);
            Ok(())
        })?;

        assert_eq!(sync_calls.get(), 2);
        assert_eq!(read_pm_header(&pm)?, 42);
        Ok(())
    }

    #[test]
    fn commit_parquet_meta_header_sync_error_is_propagated_after_publication(
    ) -> Result<(), Box<dyn Error>> {
        let allocator = crate::allocator::TestAllocatorState::new();
        let pm = NamedTempFile::new()?;
        pm.as_file().set_len(64)?;
        let mut updater = publish_test_updater(&allocator, &pm, false, 1)?;
        let sync_calls = Cell::new(0);
        let err = updater
            .commit_parquet_meta_with_sync_data(true, |_| {
                let sync_call = sync_calls.get();
                sync_calls.set(sync_call + 1);
                if sync_call == 0 {
                    Ok(())
                } else {
                    Err(std::io::Error::other("injected sync failure"))
                }
            })
            .unwrap_err();

        assert_eq!(sync_calls.get(), 2);
        assert_eq!(read_pm_header(&pm)?, 42);
        assert!(
            err.to_string()
                .contains("could not fsync published _pm header"),
            "unexpected error: {err}"
        );
        assert!(
            err.to_string().contains("injected sync failure"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn commit_parquet_meta_non_authoritative_files_sync_only_after_publication(
    ) -> Result<(), Box<dyn Error>> {
        for (mode, is_rewrite, existing_parquet_file_size) in
            [("first-create", false, -1), ("rewrite", true, 1)]
        {
            let allocator = crate::allocator::TestAllocatorState::new();
            let pm = NamedTempFile::new()?;
            pm.as_file().set_len(64)?;
            let mut updater =
                publish_test_updater(&allocator, &pm, is_rewrite, existing_parquet_file_size)?;
            let sync_calls = Cell::new(0);
            updater.commit_parquet_meta_with_sync_data(true, |file| {
                sync_calls.set(sync_calls.get() + 1);
                let mut published = file.try_clone()?;
                published.seek(SeekFrom::Start(0))?;
                let mut bytes = [0u8; size_of::<u64>()];
                published.read_exact(&mut bytes)?;
                assert_eq!(u64::from_le_bytes(bytes), 42, "mode={mode}");
                Ok(())
            })?;

            assert_eq!(sync_calls.get(), 1, "mode={mode}");
            assert_eq!(read_pm_header(&pm)?, 42, "mode={mode}");
        }
        Ok(())
    }

    fn save_to_file(bytes: &Bytes) {
        if let Ok(path) = env::var("OUT_PARQUET_FILE") {
            let mut file = File::create(path).expect("file create failed");
            file.write_all(bytes.to_byte_slice())
                .expect("file write failed");
        };
    }

    fn make_column<T>(name: &'static str, col_type: ColumnType, values: &[T]) -> Column {
        make_column_with_id(0, name, col_type, values)
    }

    fn make_column_with_id<T>(
        id: i32,
        name: &'static str,
        col_type: ColumnType,
        values: &[T],
    ) -> Column {
        Column::from_raw_data(
            id,
            name,
            col_type.code(),
            0,
            values.len(),
            values.as_ptr() as *const u8,
            std::mem::size_of_val(values),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap()
    }

    fn exercise_hybrid_rewrite(
        unchanged_count: usize,
        changed_position: usize,
    ) -> Result<std::time::Duration, Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use arrow::array::Int64Array;

        let total_column_count = unchanged_count + 1;
        assert!(changed_position < total_column_count);
        let row_count = 32usize;
        let source_changed: Vec<i32> = (0..row_count as i32).collect();
        let target_changed: Vec<i64> = source_changed
            .iter()
            .map(|value| i64::from(*value) * 10)
            .collect();
        let unchanged_values: Vec<Vec<i64>> = (0..unchanged_count)
            .map(|column| {
                (0..row_count)
                    .map(|row| (column as i64 + 1) * 10_000 + row as i64)
                    .collect()
            })
            .collect();

        let mut source_columns = Vec::with_capacity(total_column_count);
        let mut target_columns = Vec::with_capacity(total_column_count);
        let mut expected_target_bounds = Vec::with_capacity(total_column_count);
        let mut unchanged_index = 0usize;
        for column_position in 0..total_column_count {
            let column_id = column_position as i32;
            if column_position == changed_position {
                source_columns.push(make_column_with_id(
                    column_id,
                    "changed",
                    ColumnTypeTag::Int.into_type(),
                    &source_changed,
                ));
                target_columns.push(make_column_with_id(
                    column_id,
                    "changed",
                    ColumnTypeTag::Long.into_type(),
                    &target_changed,
                ));
                expected_target_bounds.push((target_changed[0], target_changed[row_count - 1]));
            } else {
                let name: &'static str =
                    Box::leak(format!("unchanged_{column_position}").into_boxed_str());
                let values = &unchanged_values[unchanged_index];
                source_columns.push(make_column_with_id(
                    column_id,
                    name,
                    ColumnTypeTag::Long.into_type(),
                    values,
                ));
                target_columns.push(make_column_with_id(
                    column_id,
                    name,
                    ColumnTypeTag::Long.into_type(),
                    values,
                ));
                expected_target_bounds.push((values[0], values[row_count - 1]));
                unchanged_index += 1;
            }
        }

        let source_partition = Partition {
            table: "hybrid".to_string(),
            columns: source_columns,
        };
        let target_partition = Partition {
            table: "hybrid".to_string(),
            columns: target_columns,
        };
        let changed_partition = Partition {
            table: "hybrid".to_string(),
            columns: vec![target_partition.columns[changed_position]],
        };

        let source = NamedTempFile::new()?;
        ParquetWriter::new(source.reopen()?)
            .with_compression(CompressionOptions::Zstd(None))
            .finish(source_partition)?;
        let source_len = source.as_file().metadata()?.len();
        let source_bytes = std::fs::read(source.path())?;
        let source_meta = read_metadata_with_size(&mut source.reopen()?, source_len)?;
        assert!(
            source_meta.row_groups[0]
                .columns()
                .iter()
                .all(|column| column.offset_index_offset().is_some()
                    && column.column_index_offset().is_some()),
            "source fixture must carry both page indexes"
        );
        let expected_unchanged: Vec<(usize, Vec<u8>)> = source_meta.row_groups[0]
            .columns()
            .iter()
            .enumerate()
            .filter(|(position, _)| *position != changed_position)
            .map(|(position, column)| {
                let (offset, len) = column.byte_range();
                (
                    position,
                    source_bytes[offset as usize..(offset + len) as usize].to_vec(),
                )
            })
            .collect();

        let output = NamedTempFile::new()?;
        let alloc_state = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc_state.allocator(),
            source.reopen()?,
            source_len,
            output.reopen()?,
            0,
            None,
            true,
            false,
            CompressionOptions::Zstd(None),
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.set_target_schema(&target_partition)?;
        let started = std::time::Instant::now();
        updater.rewrite_row_group_columns(0, &changed_partition)?;
        let output_len = updater.end(None)?;
        let rewrite_elapsed = started.elapsed();
        assert_eq!(
            updater.copy_buffer.capacity(),
            0,
            "hybrid rewrite must not retain a row-group-sized copy buffer at width {unchanged_count}, changed position {changed_position}"
        );
        assert_eq!(
            updater.hybrid_copied_column_chunks, unchanged_count as u64,
            "every unchanged chunk must take the raw-copy path"
        );
        assert_eq!(
            updater.hybrid_encoded_column_chunks, 1,
            "encoding work must stay constant as unchanged width grows"
        );
        assert_eq!(
            alloc_state.rss_mem_used(),
            0,
            "hybrid updater retained memory in its native allocator at width {unchanged_count}, changed position {changed_position}"
        );
        drop(updater);

        let output_bytes = std::fs::read(output.path())?;
        let output_meta = read_metadata_with_size(&mut output.reopen()?, output_len)?;
        assert_eq!(
            output_meta.row_groups[0].columns().len(),
            total_column_count
        );
        assert!(
            output_meta.row_groups[0]
                .columns()
                .iter()
                .all(|column| column.offset_index_offset().is_some()
                    && column.column_index_offset().is_some()),
            "hybrid output must retain copied indexes and generate the changed column index"
        );
        for (position, expected) in expected_unchanged {
            let column = &output_meta.row_groups[0].columns()[position];
            let (offset, len) = column.byte_range();
            assert_eq!(
                &output_bytes[offset as usize..(offset + len) as usize],
                expected,
                "unchanged compressed chunk changed at width {unchanged_count}, changed position {changed_position}, column {position}"
            );
            assert_eq!(column.compression(), Compression::Zstd);
        }

        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet::file::page_index::index::Index;

        let bytes: Bytes = output_bytes.into();
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            bytes,
            ArrowReaderOptions::new().with_page_index(true),
        )?;
        {
            let metadata = builder.metadata();
            let column_index = metadata.column_index().expect("parsed mixed column index");
            let offset_index = metadata.offset_index().expect("parsed mixed offset index");
            for column_position in 0..total_column_count {
                let page_locations = offset_index[0][column_position].page_locations();
                assert_eq!(
                    page_locations[0].offset,
                    metadata.row_group(0).column(column_position).data_page_offset(),
                    "mixed offset index must point at the copied/encoded data page for column {column_position}"
                );
                match &column_index[0][column_position] {
                    Index::INT64(native) => {
                        let (expected_min, expected_max) =
                            expected_target_bounds[column_position];
                        assert_eq!(
                            native.indexes[0].min,
                            Some(expected_min),
                            "mixed column index min at column {column_position}"
                        );
                        assert_eq!(
                            native.indexes[0].max,
                            Some(expected_max),
                            "mixed column index max at column {column_position}"
                        );
                    }
                    other => panic!(
                        "expected INT64 mixed column index at column {column_position}, got {other:?}"
                    ),
                }
            }
        }
        let mut batches = builder.build()?;
        let batch = batches.next().transpose()?.expect("one output batch");
        let changed = batch
            .column(changed_position)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("changed column must be INT64");
        assert_eq!(
            changed.values().as_ref(),
            target_changed.as_slice(),
            "changed column values at width {unchanged_count}, changed position {changed_position}"
        );
        Ok(rewrite_elapsed)
    }

    #[test]
    fn hybrid_rewrite_raw_copies_unchanged_columns_across_widths() -> Result<(), Box<dyn Error>> {
        for unchanged_count in [1usize, 32, 256] {
            let total_column_count = unchanged_count + 1;
            let mut changed_positions = vec![0, total_column_count / 2, total_column_count - 1];
            changed_positions.sort_unstable();
            changed_positions.dedup();
            for changed_position in changed_positions {
                exercise_hybrid_rewrite(unchanged_count, changed_position)?;
            }
        }
        Ok(())
    }

    /// Manual CPU smoke benchmark for the hybrid rewrite's width scaling. Run with:
    /// `cargo test -p qdbr --lib hybrid_rewrite_width_sweep_benchmark -- --ignored --nocapture`.
    /// The shared helper asserts deterministic copied/encoded work counters;
    /// elapsed time is diagnostic rather than a timing-sensitive pass/fail oracle.
    #[test]
    #[ignore = "manual hybrid rewrite CPU width sweep"]
    fn hybrid_rewrite_width_sweep_benchmark() -> Result<(), Box<dyn Error>> {
        for unchanged_count in [1usize, 32, 256] {
            let changed_position = unchanged_count.div_ceil(2);
            let elapsed = exercise_hybrid_rewrite(unchanged_count, changed_position)?;
            eprintln!(
                "hybrid rewrite: unchanged_columns={unchanged_count}, encoded_columns=1, elapsed={elapsed:?}"
            );
        }
        Ok(())
    }

    /// Builds a designated (ascending) TIMESTAMP column. The encoder records the
    /// designated flag in `qdb_meta`, which is what the sorting-column derivation
    /// keys off, so sorting-column tests must use this rather than a plain
    /// TIMESTAMP column.
    fn make_designated_ts_with_id(id: i32, name: &'static str, values: &[i64]) -> Column {
        make_designated_ts_with_order(id, name, values, true)
    }

    /// Builds a designated TIMESTAMP column with an explicit sort direction.
    /// `ascending = false` records the descending order in `qdb_meta`, so the
    /// derived `sorting_columns` (and thus the ColumnIndex boundary order) are
    /// DESCENDING.
    fn make_designated_ts_with_order(
        id: i32,
        name: &'static str,
        values: &[i64],
        ascending: bool,
    ) -> Column {
        Column::from_raw_data(
            id,
            name,
            ColumnTypeTag::Timestamp.into_type().code(),
            0,
            values.len(),
            values.as_ptr() as *const u8,
            std::mem::size_of_val(values),
            null(),
            0,
            null(),
            0,
            true,
            ascending,
            0,
        )
        .unwrap()
    }

    #[test]
    fn generate_null_column_chunk_bytes_sets_encoding_stats() -> Result<(), Box<dyn Error>> {
        let int_type = ColumnTypeTag::Int.into_type();
        let symbol_type = ColumnTypeTag::Symbol.into_type();
        let int_partition = Partition {
            table: "t".to_string(),
            columns: vec![make_column_with_id(0, "i", int_type, &[1i32])],
        };
        let symbol_partition = Partition {
            table: "t".to_string(),
            columns: vec![make_column_with_id(0, "s", symbol_type, &[1i32])],
        };
        let (int_schema, _) = to_parquet_schema(&int_partition, false, -1, SeqTxn::UNSET)?;
        let (symbol_schema, _) = to_parquet_schema(&symbol_partition, false, -1, SeqTxn::UNSET)?;

        let (_, int_chunk) = super::generate_null_column_chunk_bytes(
            &int_schema.fields()[0],
            int_type,
            10,
            100,
            true,
        )?;
        let (_, symbol_chunk) = super::generate_null_column_chunk_bytes(
            &symbol_schema.fields()[0],
            symbol_type,
            10,
            200,
            true,
        )?;

        assert_eq!(
            int_chunk.meta_data.as_ref().unwrap().encoding_stats,
            Some(vec![super::PageEncodingStats {
                page_type: super::PageType::DATA_PAGE,
                encoding: super::ThriftEncoding::PLAIN,
                count: 1,
            }])
        );
        assert_eq!(
            symbol_chunk.meta_data.as_ref().unwrap().encoding_stats,
            Some(vec![
                super::PageEncodingStats {
                    page_type: super::PageType::DICTIONARY_PAGE,
                    encoding: super::ThriftEncoding::PLAIN,
                    count: 1,
                },
                super::PageEncodingStats {
                    page_type: super::PageType::DATA_PAGE,
                    encoding: super::ThriftEncoding::RLE_DICTIONARY,
                    count: 1,
                },
            ])
        );
        Ok(())
    }

    fn null_chunk_statistics(
        field: &super::ParquetType,
        column_type: ColumnType,
        row_count: usize,
        write_statistics: bool,
    ) -> Result<Option<parquet_format_safe::Statistics>, Box<dyn Error>> {
        let (_, chunk) = super::generate_null_column_chunk_bytes(
            field,
            column_type,
            row_count,
            100,
            write_statistics,
        )?;
        Ok(chunk.meta_data.expect("chunk metadata").statistics)
    }

    #[test]
    fn generate_null_column_chunk_bytes_writes_null_count() -> Result<(), Box<dyn Error>> {
        use crate::parquet_write::schema::column_type_to_parquet_type;
        use qdb_core::col_type::encode_array_type;

        let only_null_count = |row_count: usize| parquet_format_safe::Statistics {
            max: None,
            min: None,
            null_count: Some(row_count as i64),
            distinct_count: None,
            max_value: None,
            min_value: None,
            is_max_value_exact: None,
            is_min_value_exact: None,
        };
        let column_types = [
            ColumnTypeTag::Int.into_type(),
            ColumnTypeTag::Boolean.into_type(),
            ColumnTypeTag::Byte.into_type(),
            ColumnTypeTag::Short.into_type(),
            ColumnTypeTag::Char.into_type(),
            ColumnTypeTag::Symbol.into_type(),
            ColumnTypeTag::Varchar.into_type(),
            encode_array_type(ColumnTypeTag::Double, 1)?,
        ];
        for column_type in column_types {
            let field = column_type_to_parquet_type(1, "n", column_type, false, false)?;
            assert_eq!(
                field.get_field_info().repetition,
                super::Repetition::Optional
            );
            // one row, and more rows than one RLE run of definition levels holds
            for row_count in [1usize, 100_000] {
                assert_eq!(
                    null_chunk_statistics(&field, column_type, row_count, true)?,
                    Some(only_null_count(row_count)),
                    "{column_type:?} rows {row_count}"
                );
                assert_eq!(
                    null_chunk_statistics(&field, column_type, row_count, false)?,
                    None,
                    "{column_type:?} rows {row_count} without statistics"
                );
            }
        }

        // a Required BYTE field (files from versions that wrote the no-sentinel types as
        // Required) holds real zero values: no NULL to count
        let required_field = super::ParquetType::try_from_primitive(
            "n".to_string(),
            parquet2::schema::types::PhysicalType::Int32,
            super::Repetition::Required,
            None,
            None,
            Some(1),
        )?;
        let byte_type = ColumnTypeTag::Byte.into_type();
        assert_eq!(
            null_chunk_statistics(&required_field, byte_type, 10, true)?,
            None
        );

        // the encoder writes the same statistics for a row group inside a column top: the
        // BOOLEAN, BYTE, SHORT, CHAR and INT columns of a source with top 8, row groups of 4
        let (src, _) = write_topped_source([8; 5])?;
        let md = read_footer(&src)?;
        for (i, (_, _, tag)) in TOPPED_TAGS.iter().enumerate() {
            let col = i + 1;
            assert_eq!(
                null_chunk_statistics(&md.schema_descr.fields()[col], tag.into_type(), 4, true)?,
                Some(chunk_statistics(&md, 0, col)),
                "{tag:?}"
            );
        }
        Ok(())
    }

    /// Rewrites a 4-row [ts(id=0), val(id=1)] source into [ts, val, added(id=2)] with
    /// `copy_row_group_with_null_columns()` and returns the `_pm` column chunk of `added`.
    /// The limit keeps the top of `added`: the copy writes the null chunk.
    fn null_column_pm_chunk(
        added: ColumnType,
        write_statistics: bool,
    ) -> Result<qdb_parquet_meta::ColumnChunkRaw, Box<dyn Error>> {
        Ok(added_column_chunk(added, write_statistics, usize::MAX, 4)?.0)
    }

    /// Rewrites a file of `row_count` rows (ts, val) with the column `added`, id 2, that the
    /// file lacks, under the column top row limit; returns the `_pm` chunk of the added
    /// column in row group 0, its footer chunk and the output file.
    fn added_column_chunk(
        added: ColumnType,
        write_statistics: bool,
        limit: usize,
        row_count: usize,
    ) -> Result<
        (
            qdb_parquet_meta::ColumnChunkRaw,
            parquet2::metadata::ColumnChunkMetaData,
            NamedTempFile,
        ),
        Box<dyn Error>,
    > {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::reader::ParquetMetaReader;
        use std::io::Read as _;

        let ts: &'static [i64] = Box::leak(
            (1..=row_count as i64)
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        );
        let val: &'static [i32] = Box::leak(
            (1..=row_count as i32)
                .map(|v| v * 10)
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        );
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_statistics(write_statistics)
            .finish(Partition {
                table: "t".to_string(),
                columns: vec![
                    make_designated_ts_with_id(0, "ts", ts),
                    make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), val),
                ],
            })?;
        let src_len = src.as_file().metadata()?.len();

        let out = NamedTempFile::new()?;
        let pm = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            None,
            write_statistics,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            Some(pm.reopen()?),
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.set_column_top_row_limit(limit);
        updater.set_target_schema(&Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts[..1]),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val[..1]),
                make_column_with_id(2, "added", added, &[0u8]),
            ],
        })?;
        updater.copy_row_group_with_null_columns(0, &[(2, added)])?;
        updater.end(None)?;

        let pm_size = updater.result_parquet_meta_size();
        let mut pm_bytes = Vec::new();
        pm.reopen()?.read_to_end(&mut pm_bytes)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size as u64)?;
        let pm_chunk = *reader.row_group(0)?.column_chunk(2)?;
        let footer_chunk = read_footer(&out)?.row_groups[0].columns()[2].clone();
        Ok((pm_chunk, footer_chunk, out))
    }

    /// Decodes column `name` of `file` with the arrow reader, as INT64; None for NULL.
    fn read_column_as_i64(
        file: &NamedTempFile,
        name: &str,
    ) -> Result<Vec<Option<i64>>, Box<dyn Error>> {
        let bytes = std::fs::read(file.path())?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?.build()?;
        let mut out = Vec::new();
        for batch in reader {
            let batch = batch?;
            let column = batch.column_by_name(name).expect("column");
            let column = arrow::compute::cast(column, &arrow::datatypes::DataType::Int64)?;
            out.extend(
                column
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("Int64Array")
                    .iter(),
            );
        }
        Ok(out)
    }

    #[test]
    fn copy_row_group_with_null_columns_writes_zero_chunk_for_ended_top(
    ) -> Result<(), Box<dyn Error>> {
        // the added column's top, the 4 rows of the file, is not below the limit 2: a BOOLEAN,
        // BYTE, SHORT or CHAR column gets 0/false in every row, with no NULL, as the native merge
        // materializes an ended top. A type with a NULL sentinel keeps the null chunk
        use crate::parquet_metadata::types::StatFlags;
        for tag in [
            ColumnTypeTag::Boolean,
            ColumnTypeTag::Byte,
            ColumnTypeTag::Short,
            ColumnTypeTag::Char,
        ] {
            let (chunk, footer_chunk, out) = added_column_chunk(tag.into_type(), true, 2, 4)?;
            let flags = StatFlags(chunk.stat_flags);
            assert!(flags.has_null_count(), "{tag:?}");
            assert_eq!(chunk.num_values, 4, "{tag:?}");
            assert_eq!(chunk.null_count, 0, "{tag:?}");
            assert!(flags.has_min_stat() && flags.has_max_stat(), "{tag:?}");
            let statistics = footer_chunk
                .column_chunk()
                .meta_data
                .as_ref()
                .and_then(|m| m.statistics.clone())
                .expect("statistics");
            let zero = if tag == ColumnTypeTag::Boolean {
                vec![0u8]
            } else {
                0i32.to_le_bytes().to_vec()
            };
            assert_eq!(statistics.null_count, Some(0), "{tag:?}");
            assert_eq!(statistics.min_value, Some(zero.clone()), "{tag:?}");
            assert_eq!(statistics.max_value, Some(zero), "{tag:?}");
            assert_eq!(
                read_column_as_i64(&out, "added")?,
                vec![Some(0); 4],
                "{tag:?}"
            );
            assert_eq!(
                footer_column_tops(&read_footer(&out)?),
                vec![0, 0, 0],
                "{tag:?}"
            );

            // statistics off: no null count, the values read 0 all the same
            let (chunk, _, out) = added_column_chunk(tag.into_type(), false, 2, 4)?;
            assert!(!StatFlags(chunk.stat_flags).has_null_count(), "{tag:?}");
            assert_eq!(
                read_column_as_i64(&out, "added")?,
                vec![Some(0); 4],
                "{tag:?}"
            );
        }
        let (chunk, _, out) = added_column_chunk(ColumnTypeTag::Int.into_type(), true, 2, 4)?;
        assert_eq!(chunk.null_count, 4);
        assert_eq!(read_column_as_i64(&out, "added")?, vec![None; 4]);
        Ok(())
    }

    #[test]
    fn copy_row_group_with_null_columns_keeps_null_chunk_of_kept_top() -> Result<(), Box<dyn Error>>
    {
        // a limit past the 4 rows keeps the added column's top: NULL rows, footer top 4
        for tag in [ColumnTypeTag::Boolean, ColumnTypeTag::Byte] {
            let (chunk, _, out) = added_column_chunk(tag.into_type(), true, 5, 4)?;
            assert_eq!(chunk.null_count, 4, "{tag:?}");
            assert_eq!(read_column_as_i64(&out, "added")?, vec![None; 4], "{tag:?}");
            assert_eq!(
                footer_column_tops(&read_footer(&out)?),
                vec![0, 0, 4],
                "{tag:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn zero_chunk_size_does_not_grow_with_row_count() -> Result<(), Box<dyn Error>> {
        // a dictionary of one value with RLE indices, or one RLE run of booleans, and one
        // RLE run of definition levels: 100_000 rows take a few bytes more than 4 rows, the
        // varints of the run lengths
        for tag in [
            ColumnTypeTag::Boolean,
            ColumnTypeTag::Byte,
            ColumnTypeTag::Short,
        ] {
            let (_, small, _) = added_column_chunk(tag.into_type(), true, 0, 4)?;
            let (_, large, out) = added_column_chunk(tag.into_type(), true, 0, 100_000)?;
            let small_size = small.compressed_size();
            let large_size = large.compressed_size();
            assert!(
                large_size < 100,
                "{tag:?} zero chunk of 100_000 rows takes {large_size} bytes"
            );
            assert!(
                large_size - small_size <= 8,
                "{tag:?}: {small_size} -> {large_size}"
            );
            let values = read_column_as_i64(&out, "added")?;
            assert_eq!(values.len(), 100_000);
            assert!(values.iter().all(|v| *v == Some(0)), "{tag:?}");
        }
        Ok(())
    }

    #[test]
    fn generate_zero_column_chunk_bytes_rejects_types_with_null_sentinel() {
        use parquet2::schema::types::{ParquetType, PhysicalType, PrimitiveType};
        use parquet2::schema::Repetition;
        let optional_int = ParquetType::from_physical("i".to_string(), PhysicalType::Int32);
        let required_int = ParquetType::PrimitiveType(PrimitiveType {
            field_info: parquet2::schema::types::FieldInfo {
                name: "b".to_string(),
                repetition: Repetition::Required,
                id: Some(2),
            },
            logical_type: None,
            converted_type: None,
            physical_type: PhysicalType::Int32,
        });
        let repeated = ParquetType::PrimitiveType(PrimitiveType {
            field_info: parquet2::schema::types::FieldInfo {
                name: "element".to_string(),
                repetition: Repetition::Repeated,
                id: None,
            },
            logical_type: None,
            converted_type: None,
            physical_type: PhysicalType::Int32,
        });
        let nested = ParquetType::from_group(
            "b".to_string(),
            Repetition::Optional,
            None,
            None,
            vec![repeated],
            Some(2),
        );
        // a type with a NULL sentinel, a Required field (no definition levels) and a nested one
        for (field, column_type, levels) in [
            (
                &optional_int,
                ColumnTypeTag::Int.into_type(),
                "max rep level 0 and max def level 1",
            ),
            (
                &required_int,
                ColumnTypeTag::Byte.into_type(),
                "max rep level 0 and max def level 0",
            ),
            (
                &nested,
                ColumnTypeTag::Byte.into_type(),
                "max rep level 1 and max def level 2",
            ),
        ] {
            let err = super::generate_zero_column_chunk_bytes(field, column_type, 4, 0, true)
                .expect_err("an error");
            assert!(
                err.to_string().contains(&format!(
                    "cannot generate a zero chunk for column type {column_type:?} with {levels}"
                )),
                "{err}"
            );
        }
    }

    #[test]
    fn copy_row_group_with_null_columns_rejects_chunk_the_field_cannot_hold(
    ) -> Result<(), Box<dyn Error>> {
        // position 0 is the designated timestamp, Required: a BYTE whose top ends cannot get the
        // Optional zero chunk, an INT cannot get the Required zero page of the null chunk
        use crate::allocator::TestAllocatorState;
        let ts = [1i64, 2, 3, 4];
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?).finish(Partition {
            table: "t".to_string(),
            columns: vec![make_designated_ts_with_id(0, "ts", &ts)],
        })?;
        let src_len = src.as_file().metadata()?.len();
        let alloc = TestAllocatorState::new();
        for (column_type, expected) in [
            (
                ColumnTypeTag::Byte.into_type(),
                "cannot generate a zero chunk",
            ),
            (
                ColumnTypeTag::Int.into_type(),
                "cannot generate null chunk for Required column type",
            ),
        ] {
            let out = NamedTempFile::new()?;
            let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
            updater.set_target_schema(&Partition {
                table: "t".to_string(),
                columns: vec![make_designated_ts_with_id(0, "ts", &ts[..1])],
            })?;
            let err = updater
                .copy_row_group_with_null_columns(0, &[(0, column_type)])
                .expect_err("an error");
            assert!(err.to_string().contains(expected), "{column_type:?}: {err}");
        }
        Ok(())
    }

    #[test]
    fn copy_row_group_with_null_columns_writes_pm_null_count() -> Result<(), Box<dyn Error>> {
        // every row of the null chunk is a definition-level NULL: the _pm decoder reads the chunk
        // as all NULL (null_count == num_values) and its rows as the leading NULLs of a column top
        use crate::parquet_metadata::types::StatFlags;
        for tag in [
            ColumnTypeTag::Boolean,
            ColumnTypeTag::Byte,
            ColumnTypeTag::Short,
            ColumnTypeTag::Char,
            ColumnTypeTag::Int,
            ColumnTypeTag::Varchar,
        ] {
            let chunk = null_column_pm_chunk(tag.into_type(), true)?;
            assert!(
                StatFlags(chunk.stat_flags).has_null_count(),
                "{tag:?} null chunk has a null count"
            );
            assert_eq!(chunk.num_values, 4, "{tag:?}");
            assert_eq!(chunk.null_count, 4, "{tag:?}");
            assert!(!StatFlags(chunk.stat_flags).has_min_stat(), "{tag:?}");
            assert!(!StatFlags(chunk.stat_flags).has_max_stat(), "{tag:?}");

            // statistics off: no chunk of the file carries a null count
            let chunk = null_column_pm_chunk(tag.into_type(), false)?;
            assert!(
                !StatFlags(chunk.stat_flags).has_null_count(),
                "{tag:?} null chunk without statistics"
            );
        }
        Ok(())
    }

    #[test]
    fn append_replace_row_group() -> Result<(), Box<dyn Error>> {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1i32, 2, i32::MIN, 3];
        let _expected1 = [Some(1i32), Some(2), None, Some(3)];
        let col2 = [0.5f32, 0.001, f32::nan(), 3.15];
        let _expected2 = [Some(0.5f32), Some(0.001), None, Some(3.15)];

        let col1_w = make_column("col1", ColumnTypeTag::Int.into_type(), &col1);
        let col2_w = make_column("col2", ColumnTypeTag::Float.into_type(), &col2);

        let partition = Partition {
            table: "test_table".to_string(),
            columns: [col1_w, col2_w].to_vec(),
        };

        ParquetWriter::new(&mut buf)
            .finish(partition)
            .expect("parquet writer");

        let col1_extra = [4, 5, i32::MIN];
        let extra_expected1 = [Some(4i32), Some(5), None];
        let col2_extra = [f32::nan(), 3.13, std::f32::consts::PI];
        let extra_expected2 = [None, Some(3.13), Some(std::f32::consts::PI)];

        let col1_extra_w = make_column("col1", ColumnTypeTag::Int.into_type(), &col1_extra);
        let col2_extra_w = make_column("col2", ColumnTypeTag::Float.into_type(), &col2_extra);

        let new_partition = Partition {
            table: "test_table".to_string(),
            columns: [col1_extra_w, col2_extra_w].to_vec(),
        };

        let orig_offset = buf.position();
        let metadata = read_metadata_with_size(&mut buf, orig_offset)?;

        let (schema, _) = to_parquet_schema(&new_partition, false, -1, SeqTxn::UNSET)?;

        let foptions = WriteOptions {
            write_statistics: true,
            compression: CompressionOptions::Uncompressed,
            version: Version::V1,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: DEFAULT_BLOOM_FILTER_FPP,
            min_compression_ratio: 0.0,
        };
        let bloom_filter_columns = HashSet::new();

        let options = write::WriteOptions {
            write_statistics: true,
            version: Version::V1,
            bloom_filter_fpp: DEFAULT_BLOOM_FILTER_FPP,
        };

        let (row_group, bloom_hashes, _) = create_row_group(
            &new_partition,
            0,
            col1_extra.len(),
            metadata.schema_descr.fields(),
            &to_encodings(&new_partition),
            foptions,
            &to_compressions(&new_partition),
            &bloom_filter_columns,
            false,
            true,
        )?;

        let (replace_row_group, replace_bloom_hashes, _) = create_row_group(
            &new_partition,
            0,
            col1_extra.len(),
            metadata.schema_descr.fields(),
            &to_encodings(&new_partition),
            foptions,
            &to_compressions(&new_partition),
            &bloom_filter_columns,
            false,
            true,
        )?;

        let orig_offset = buf.position();
        let metadata = read_metadata_with_size(&mut buf, orig_offset)?;
        let created_by = metadata.created_by.clone();

        let mut parquet_file = ParquetFile::new_updater(
            &mut buf,
            orig_offset,
            schema,
            options,
            created_by,
            None,
            metadata.into_thrift(),
            None,
        );
        parquet_file.append(row_group, &bloom_hashes)?;
        parquet_file.replace(replace_row_group, Some(0), &replace_bloom_hashes)?;
        parquet_file.end(None)?;

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        save_to_file(&bytes);
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let i32array = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .expect("Failed to downcast");
            let collected: Vec<_> = i32array.iter().collect();
            assert_eq!(
                &collected,
                &extra_expected1
                    .iter()
                    .chain(extra_expected1.iter())
                    .cloned()
                    .collect::<Vec<_>>()
            );
            let f32array = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .expect("Failed to downcast");
            let collected: Vec<_> = f32array.iter().collect();
            assert_eq!(
                &collected,
                &extra_expected2
                    .iter()
                    .chain(extra_expected2.iter())
                    .cloned()
                    .collect::<Vec<_>>()
            );
        }
        Ok(())
    }

    /// Write an initial compressed parquet file to a temp file and return it.
    fn write_initial_zstd_file() -> Result<(NamedTempFile, Partition), Box<dyn Error>> {
        let col1 = [1i32, 2, i32::MIN, 3];
        let col2 = [0.5f32, 0.001, f32::nan(), 3.15];
        let col1_w = make_column("col1", ColumnTypeTag::Int.into_type(), &col1);
        let col2_w = make_column("col2", ColumnTypeTag::Float.into_type(), &col2);
        let partition = Partition {
            table: "test_table".to_string(),
            columns: [col1_w, col2_w].to_vec(),
        };

        let tmp = NamedTempFile::new()?;
        let file = tmp.reopen()?;
        ParquetWriter::new(file)
            .with_compression(CompressionOptions::Zstd(None))
            .finish(partition)?;

        // Build the partition for appending (same schema, fresh data).
        let col1_extra = [4, 5, i32::MIN];
        let col2_extra = [f32::nan(), 3.13, std::f32::consts::PI];
        let col1_extra_w = make_column("col1", ColumnTypeTag::Int.into_type(), &col1_extra);
        let col2_extra_w = make_column("col2", ColumnTypeTag::Float.into_type(), &col2_extra);
        let new_partition = Partition {
            table: "test_table".to_string(),
            columns: [col1_extra_w, col2_extra_w].to_vec(),
        };

        Ok((tmp, new_partition))
    }

    #[test]
    fn test_updater_with_min_compression_ratio() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;

        // --- Case 1: very high min_compression_ratio forces fallback to uncompressed ---
        {
            let (tmp, new_partition) = write_initial_zstd_file()?;
            let file_len = tmp.as_file().metadata()?.len();
            let reader = tmp.reopen()?;
            let alloc_state = TestAllocatorState::new();

            let writer = tmp.reopen()?;
            let mut updater = super::ParquetUpdater::new(
                alloc_state.allocator(),
                reader,
                file_len,
                writer,
                file_len,                       // write_file_size: update (append) mode
                None,                           // sorting_columns
                true,                           // write_statistics
                false,                          // raw_array_encoding
                CompressionOptions::Zstd(None), // compression
                None,                           // row_group_size
                None,                           // data_page_size
                DEFAULT_BLOOM_FILTER_FPP,       // bloom_filter_fpp
                100.0,                          // min_compression_ratio (impossibly high)
                None,                           // parquet_meta_fd
                0,                              // parquet_meta_file_size
                0,                              // append_base
                -1,                             // existing_parquet_file_size
                SeqTxn::UNSET,                  // seq_txn
            )?;

            updater.insert_row_group(&new_partition, 1, 0)?;
            updater.end(None)?;

            // Read back metadata and check the appended row group (index 1).
            let verify_file = tmp.reopen()?;
            let verify_len = verify_file.metadata()?.len();
            let metadata = read_metadata_with_size(&mut &verify_file, verify_len)?;
            assert_eq!(metadata.row_groups.len(), 2, "expected 2 row groups");

            // The appended row group should have fallen back to Uncompressed
            // because the ratio threshold (100.0) is impossibly high.
            let appended_rg = &metadata.row_groups[1];
            for col in appended_rg.columns() {
                assert_eq!(
                    col.compression(),
                    Compression::Uncompressed,
                    "expected uncompressed fallback for column {:?}",
                    col.descriptor().path_in_schema,
                );
            }

            // Original row group should still be Zstd (it was written before
            // the updater applied its ratio check).
            let original_rg = &metadata.row_groups[0];
            for col in original_rg.columns() {
                assert_eq!(
                    col.compression(),
                    Compression::Zstd,
                    "original row group column should remain Zstd",
                );
            }
        }

        // --- Case 2: low min_compression_ratio keeps compressed output ---
        {
            let (tmp, new_partition) = write_initial_zstd_file()?;
            let file_len = tmp.as_file().metadata()?.len();
            let reader = tmp.reopen()?;
            let alloc_state = TestAllocatorState::new();

            let writer = tmp.reopen()?;
            let mut updater = super::ParquetUpdater::new(
                alloc_state.allocator(),
                reader,
                file_len,
                writer,
                file_len, // write_file_size: update (append) mode
                None,
                true,
                false,
                CompressionOptions::Zstd(None),
                None,
                None,
                DEFAULT_BLOOM_FILTER_FPP,
                0.5,  // min_compression_ratio: ratio check active but easily met
                None, // parquet_meta_fd
                0,    // parquet_meta_file_size
                0,    // append_base
                -1,   // existing_parquet_file_size
                SeqTxn::UNSET,
            )?;

            updater.insert_row_group(&new_partition, 1, 0)?;
            updater.end(None)?;

            let verify_file = tmp.reopen()?;
            let verify_len = verify_file.metadata()?.len();
            let metadata = read_metadata_with_size(&mut &verify_file, verify_len)?;
            assert_eq!(metadata.row_groups.len(), 2);

            // The appended row group should keep Zstd because the ratio
            // threshold (0.5) is trivially satisfied — it only requires
            // uncompressed/compressed >= 0.5.
            let appended_rg = &metadata.row_groups[1];
            for col in appended_rg.columns() {
                assert_eq!(
                    col.compression(),
                    Compression::Zstd,
                    "expected Zstd compression to be kept for column {:?}",
                    col.descriptor().path_in_schema,
                );
            }
        }

        Ok(())
    }

    /// Regression guard for the O3 update/append path. The updater seeds the new
    /// footer from the existing file via `FileMetaData::into_thrift()`, then merges
    /// row groups and writes it back unchanged through `end_file_incremental`. If
    /// `into_thrift()` drops `column_orders`, a partition loses its file-level
    /// column-order declaration on the first merge, and every spec-conformant
    /// reader (pyarrow, Spark, DuckDB, Trino, Iceberg) then treats the per-row-group
    /// min/max as undefined. Reads back with the independent Arrow reader, the way
    /// external tools observe the footer.
    #[test]
    fn appended_file_preserves_column_orders() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use std::io::Read as _;

        let (tmp, new_partition) = write_initial_zstd_file()?;
        let file_len = tmp.as_file().metadata()?.len();
        let reader = tmp.reopen()?;
        let writer = tmp.reopen()?;
        let alloc_state = TestAllocatorState::new();

        let mut updater = super::ParquetUpdater::new(
            alloc_state.allocator(),
            reader,
            file_len,
            writer,
            file_len, // write_file_size: update (append) mode
            None,     // sorting_columns
            true,     // write_statistics
            false,    // raw_array_encoding
            CompressionOptions::Zstd(None),
            None, // row_group_size
            None, // data_page_size
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,  // min_compression_ratio
            None, // parquet_meta_fd
            0,    // parquet_meta_file_size
            0,
            -1, // existing_parquet_file_size
            SeqTxn::UNSET,
        )?;

        // Append a second row group, then re-read the footer.
        updater.insert_row_group(&new_partition, 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        tmp.reopen()?.read_to_end(&mut bytes)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?;
        let file_meta = builder.metadata().file_metadata();
        let leaf_count = file_meta.schema_descr().num_columns();
        assert_eq!(leaf_count, 2, "expected 2 leaf columns after append");

        let orders = file_meta.column_orders().unwrap_or_else(|| {
            panic!(
                "appended file dropped column_orders; into_thrift() must regenerate them \
                 or external readers ignore min/max after the first O3 merge"
            )
        });
        assert_eq!(
            orders.len(),
            leaf_count,
            "column_orders must have one entry per leaf column"
        );
        for (i, order) in orders.iter().enumerate() {
            assert!(
                matches!(order, parquet::basic::ColumnOrder::TYPE_DEFINED_ORDER(_)),
                "leaf column {i} must declare TypeDefinedOrder, got {order:?}"
            );
        }
        Ok(())
    }

    /// Companion guard for the updater's rewrite mode (write_file_size == 0 -> a
    /// fresh output file), the path the O3 parquet merge uses. Rewrite mode
    /// finalizes through `ParquetFile::end` in `Mode::Write`, a different footer
    /// builder than both the plain writer and the append path, so it needs its own
    /// guard that `column_orders` is emitted. Reads back with the independent Arrow
    /// reader.
    #[test]
    fn rewritten_file_preserves_column_orders() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);

        // Source file: designated timestamp at column 0, plus an int value column.
        let ts = [1i64, 2, 3, 4];
        let val = [10i32, 20, 30, 40];
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column("val", ColumnTypeTag::Int.into_type(), &val),
            ],
        };
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(sorting())
            .finish(partition)?;
        let src_len = src.as_file().metadata()?.len();

        // Rewrite into a fresh file: copy the existing row group, append a fresh one.
        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?, // reader: old file
            src_len,
            out.reopen()?, // writer: fresh file
            0,             // write_file_size == 0 -> rewrite
            sorting(),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        let o3_ts = [5i64, 6, 7];
        let o3_val = [50i32, 60, 70];
        let o3 = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &o3_ts),
                make_column("val", ColumnTypeTag::Int.into_type(), &o3_val),
            ],
        };
        updater.copy_row_group(0)?;
        updater.insert_row_group(&o3, 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        out.reopen()?.read_to_end(&mut bytes)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?;
        let file_meta = builder.metadata().file_metadata();
        let leaf_count = file_meta.schema_descr().num_columns();
        assert_eq!(leaf_count, 2, "expected 2 leaf columns after rewrite");

        let orders = file_meta.column_orders().unwrap_or_else(|| {
            panic!("rewritten file dropped column_orders; the Mode::Write footer must declare them")
        });
        assert_eq!(
            orders.len(),
            leaf_count,
            "column_orders must have one entry per leaf column"
        );
        for (i, order) in orders.iter().enumerate() {
            assert!(
                matches!(order, parquet::basic::ColumnOrder::TYPE_DEFINED_ORDER(_)),
                "leaf column {i} must declare TypeDefinedOrder, got {order:?}"
            );
        }
        Ok(())
    }

    /// Three-column partition (designated TIMESTAMP id 0, INT `a` id 1, INT `b` id 2)
    /// with the columns in the given id order.
    fn ts_a_b_partition(order: [i32; 3], ts: &[i64], a: &[i32], b: &[i32]) -> Partition {
        let int = ColumnTypeTag::Int.into_type();
        Partition {
            table: "t".to_string(),
            columns: order
                .iter()
                .map(|&id| match id {
                    0 => make_designated_ts_with_id(0, "ts", ts),
                    1 => make_column_with_id(1, "a", int, a),
                    _ => make_column_with_id(2, "b", int, b),
                })
                .collect(),
        }
    }

    fn read_int_column_by_name(bytes: &[u8], name: &str) -> Vec<Option<i32>> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.to_vec()))
            .unwrap()
            .build()
            .unwrap();
        let mut out = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            out.extend(
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .unwrap()
                    .iter(),
            );
        }
        out
    }

    /// The O3 in-place update supplies columns in table writer order, which can
    /// differ from the file's column order (e.g. after a VARCHAR -> STRING ->
    /// VARCHAR round trip moves a column to the end of the writer metadata).
    /// `replace_row_group` and `insert_row_group` must match columns to the file
    /// schema by column id, not by position.
    #[test]
    fn update_aligns_permuted_columns_by_column_id() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use std::io::Read as _;

        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?).finish(ts_a_b_partition(
            [0, 1, 2],
            &[1, 2, 3, 4],
            &[10, 20, 30, 40],
            &[100, 200, 300, 400],
        ))?;
        let src_len = src.as_file().metadata()?.len();

        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            src.reopen()?,
            src_len, // write_file_size: update (in-place) mode
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;

        let (ts, a, b) = ([1i64, 2, 3], [11i32, 21, 31], [101i32, 201, 301]);
        let replaced = ts_a_b_partition([2, 0, 1], &ts, &a, &b);
        assert!(updater.align_columns_to_schema(&replaced)?.is_some());
        updater.replace_row_group(&replaced, 0, 0)?;

        let (ts, a, b) = ([5i64, 6], [50i32, 60], [500i32, 600]);
        updater.insert_row_group(&ts_a_b_partition([1, 2, 0], &ts, &a, &b), 1, 3)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        src.reopen()?.read_to_end(&mut bytes)?;
        assert_eq!(
            read_int_column_by_name(&bytes, "a"),
            vec![Some(11), Some(21), Some(31), Some(50), Some(60)]
        );
        assert_eq!(
            read_int_column_by_name(&bytes, "b"),
            vec![Some(101), Some(201), Some(301), Some(500), Some(600)]
        );
        Ok(())
    }

    #[test]
    fn align_columns_to_schema_rejects_unmatched_and_duplicate_ids() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;

        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?).finish(ts_a_b_partition(
            [0, 1, 2],
            &[1, 2],
            &[10, 20],
            &[100, 200],
        ))?;
        let src_len = src.as_file().metadata()?.len();
        let alloc = TestAllocatorState::new();
        let updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            src.reopen()?,
            src_len,
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;

        let (ts, v) = ([1i64, 2], [1i32, 2]);
        let int = ColumnTypeTag::Int.into_type();
        assert!(updater
            .align_columns_to_schema(&ts_a_b_partition([0, 1, 2], &ts, &v, &v))?
            .is_none());

        let unmatched = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(1, "a", int, &v),
                make_column_with_id(7, "b", int, &v),
            ],
        };
        let Err(err) = updater.align_columns_to_schema(&unmatched) else {
            panic!("expected an error");
        };
        assert!(
            err.to_string().contains("no column matches parquet field"),
            "unexpected error: {err}"
        );

        let duplicate = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(2, "a", int, &v),
                make_column_with_id(2, "b", int, &v),
            ],
        };
        let Err(err) = updater.align_columns_to_schema(&duplicate) else {
            panic!("expected an error");
        };
        assert!(
            err.to_string().contains("duplicate column id"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    /// Two-column (designated TIMESTAMP + INT) partition with the given values.
    fn ts_val_partition(ts: &[i64], val: &[i32]) -> Partition {
        Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", ts),
                make_column("val", ColumnTypeTag::Int.into_type(), val),
            ],
        }
    }

    /// Like `ts_val_partition` but the designated timestamp is descending, so the
    /// derived sorting column (and the timestamp ColumnIndex boundary order) are
    /// DESCENDING.
    fn ts_val_partition_desc(ts: &[i64], val: &[i32]) -> Partition {
        Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_order(0, "ts", ts, false),
                make_column("val", ColumnTypeTag::Int.into_type(), val),
            ],
        }
    }

    /// Asserts every column carries both indexes, each OffsetIndex points at the
    /// column's data page, and the timestamp ColumnIndex matches `ts_bounds` with
    /// ASCENDING order. Loads with the page index Required (a mixed file rejects).
    fn assert_fully_indexed(bytes: &[u8], ts_bounds: &[(i64, i64)]) {
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet::file::page_index::index::Index;
        use parquet::format::BoundaryOrder;

        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(bytes.to_vec()),
            ArrowReaderOptions::new().with_page_index(true),
        )
        .expect("a fully indexed file must load under the Required page-index policy");
        let md = builder.metadata();
        assert_eq!(md.num_row_groups(), ts_bounds.len());

        for rg in md.row_groups() {
            for col in rg.columns() {
                assert!(col.offset_index_offset().is_some(), "offset index offset");
                assert!(col.offset_index_length().is_some(), "offset index length");
                assert!(col.column_index_offset().is_some(), "column index offset");
                assert!(col.column_index_length().is_some(), "column index length");
            }
        }

        let column_index = md.column_index().expect("parsed column index");
        let offset_index = md.offset_index().expect("parsed offset index");
        assert_eq!(column_index.len(), md.num_row_groups());
        assert_eq!(offset_index.len(), md.num_row_groups());

        for (rg_i, rg) in md.row_groups().iter().enumerate() {
            for (col_i, col_oi) in offset_index[rg_i].iter().enumerate() {
                let locations = col_oi.page_locations();
                assert!(
                    !locations.is_empty(),
                    "rg{rg_i} col{col_i}: no page locations"
                );
                assert_eq!(
                    locations[0].offset,
                    rg.column(col_i).data_page_offset(),
                    "rg{rg_i} col{col_i}: offset index must point at the rebased data page",
                );
            }
            let (min, max) = ts_bounds[rg_i];
            match &column_index[rg_i][0] {
                Index::INT64(native) => {
                    assert_eq!(
                        native.boundary_order,
                        BoundaryOrder::ASCENDING,
                        "rg{rg_i}: sorted timestamp must declare ASCENDING"
                    );
                    assert_eq!(native.indexes[0].min, Some(min), "rg{rg_i} ts min");
                    assert_eq!(native.indexes[0].max, Some(max), "rg{rg_i} ts max");
                }
                other => panic!("rg{rg_i}: expected INT64 timestamp index, got {other:?}"),
            }
        }
    }

    /// Asserts no column carries a page index. Loads with the page index Required,
    /// which still succeeds since a fully unindexed file short-circuits cleanly.
    fn assert_unindexed(bytes: &[u8]) {
        use parquet::arrow::arrow_reader::ArrowReaderOptions;

        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(bytes.to_vec()),
            ArrowReaderOptions::new().with_page_index(true),
        )
        .expect("an unindexed file must still load under the Required page-index policy");
        let md = builder.metadata();
        for rg in md.row_groups() {
            for col in rg.columns() {
                assert!(
                    col.offset_index_offset().is_none(),
                    "expected no offset index"
                );
                assert!(
                    col.column_index_offset().is_none(),
                    "expected no column index"
                );
            }
        }
    }

    /// Reads the int `val` column (leaf 1) across all row groups, proving the
    /// data is reachable from the (rebased) column offsets.
    fn read_val_column(bytes: &[u8]) -> Vec<Option<i32>> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.to_vec()))
            .unwrap()
            .build()
            .unwrap();
        let mut out = Vec::new();
        for batch in reader {
            let arr = batch
                .unwrap()
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>();
            out.extend(arr);
        }
        out
    }

    /// Clears every column's page-index pointer, modelling a legacy file. The old
    /// index bytes stay as dead space, no longer referenced by the footer.
    fn strip_page_index(bytes: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
        let len = bytes.len();
        let meta_len = i32::from_le_bytes(bytes[len - 8..len - 4].try_into()?) as usize;
        let meta_start = len - 8 - meta_len;
        let mut cur = Cursor::new(bytes);
        let metadata = read_metadata_with_size(&mut cur, len as u64)?;
        let mut thrift = metadata.into_thrift();
        for rg in &mut thrift.row_groups {
            for col in &mut rg.columns {
                col.column_index_offset = None;
                col.column_index_length = None;
                col.offset_index_offset = None;
                col.offset_index_length = None;
            }
        }
        let mut out = bytes[..meta_start].to_vec();
        parquet2::write::end_file(&mut out, &thrift)?;
        Ok(out)
    }

    /// Rewrite (copy one group, freshly encode another): the output is fully
    /// page-indexed, copied groups replaying their rebased source index.
    #[test]
    fn rewritten_file_writes_full_page_index() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(sorting())
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let src_len = src.as_file().metadata()?.len();

        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // write_file_size == 0 -> rewrite
            sorting(),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.copy_row_group(0)?; // raw-copied: source index rebased
        updater.insert_row_group(&ts_val_partition(&[5, 6, 7], &[50, 60, 70]), 1, 0)?; // fresh
        updater.end(None)?;

        let mut bytes = Vec::new();
        out.reopen()?.read_to_end(&mut bytes)?;

        assert_fully_indexed(&bytes, &[(1, 4), (5, 7)]);
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
                Some(50),
                Some(60),
                Some(70)
            ],
        );
        Ok(())
    }

    /// A copied row group replays its source ColumnIndex bytes verbatim, so a
    /// DESCENDING source boundary order must survive a rewrite. Guards against the
    /// fresh-encode path (boundary order from sorting_columns) and the copy path
    /// disagreeing on direction.
    #[test]
    fn rewrite_preserves_descending_boundary_order_in_copied_group() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet::file::page_index::index::Index;
        use parquet::format::BoundaryOrder;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        // Source: a descending designated timestamp -> ColumnIndex declares DESCENDING.
        let sorting = || Some(vec![SortingColumn::new(0, true, false)]); // descending
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(sorting())
            .finish(ts_val_partition_desc(&[40, 30, 20, 10], &[4, 3, 2, 1]))?;
        let src_len = src.as_file().metadata()?.len();

        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // write_file_size == 0 -> rewrite
            sorting(),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.copy_row_group(0)?; // raw-copied: source DESCENDING index rebased verbatim
        updater.end(None)?;

        let mut bytes = Vec::new();
        out.reopen()?.read_to_end(&mut bytes)?;

        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(bytes.clone()),
            ArrowReaderOptions::new().with_page_index(true),
        )?;
        let md = builder.metadata();
        let column_index = md.column_index().expect("parsed column index");
        match &column_index[0][0] {
            Index::INT64(native) => assert_eq!(
                native.boundary_order,
                BoundaryOrder::DESCENDING,
                "copied group must preserve the source DESCENDING boundary order"
            ),
            other => panic!("expected INT64 timestamp index, got {other:?}"),
        }
        Ok(())
    }

    /// Append: the new group is indexed to match the cached group's kept index,
    /// so the file stays uniformly indexed.
    #[test]
    fn appended_file_writes_full_page_index() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let tmp = NamedTempFile::new()?;
        ParquetWriter::new(tmp.reopen()?)
            .with_sorting_columns(sorting())
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let file_len = tmp.as_file().metadata()?.len();

        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            tmp.reopen()?,
            file_len,
            tmp.reopen()?,
            file_len, // update (append) mode
            sorting(),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.insert_row_group(&ts_val_partition(&[5, 6, 7], &[50, 60, 70]), 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        tmp.reopen()?.read_to_end(&mut bytes)?;

        assert_fully_indexed(&bytes, &[(1, 4), (5, 7)]);
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
                Some(50),
                Some(60),
                Some(70)
            ],
        );
        Ok(())
    }

    /// Rewriting a source with no page index (a legacy file) leaves the whole
    /// output unindexed rather than mixed, since copied groups can't be indexed.
    #[test]
    fn rewrite_of_unindexed_source_stays_unindexed() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::metadata::SortingColumn;
        use std::io::{Read as _, Write as _};

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let indexed = NamedTempFile::new()?;
        ParquetWriter::new(indexed.reopen()?)
            .with_sorting_columns(sorting())
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let mut indexed_bytes = Vec::new();
        indexed.reopen()?.read_to_end(&mut indexed_bytes)?;

        // Model a legacy, page-index-less source file.
        let stripped_bytes = strip_page_index(&indexed_bytes)?;
        assert_unindexed(&stripped_bytes);
        let src = NamedTempFile::new()?;
        src.reopen()?.write_all(&stripped_bytes)?;
        let src_len = stripped_bytes.len() as u64;

        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            sorting(),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.copy_row_group(0)?; // source has no index -> not indexable
        updater.insert_row_group(&ts_val_partition(&[5, 6, 7], &[50, 60, 70]), 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        out.reopen()?.read_to_end(&mut bytes)?;

        // Unindexed: the copied group can't be indexed, so neither is the fresh one.
        assert_unindexed(&bytes);
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
                Some(50),
                Some(60),
                Some(70)
            ],
        );
        Ok(())
    }

    /// Appending to a source with no page index leaves the appended group
    /// unindexed too, so the file does not become mixed.
    #[test]
    fn append_to_unindexed_source_stays_unindexed() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::metadata::SortingColumn;
        use std::io::{Read as _, Write as _};

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let indexed = NamedTempFile::new()?;
        ParquetWriter::new(indexed.reopen()?)
            .with_sorting_columns(sorting())
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let mut indexed_bytes = Vec::new();
        indexed.reopen()?.read_to_end(&mut indexed_bytes)?;

        // Model a legacy, page-index-less source and append to it in place.
        let stripped_bytes = strip_page_index(&indexed_bytes)?;
        let tmp = NamedTempFile::new()?;
        tmp.reopen()?.write_all(&stripped_bytes)?;
        let file_len = stripped_bytes.len() as u64;

        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            tmp.reopen()?,
            file_len,
            tmp.reopen()?,
            file_len, // update (append) mode
            sorting(),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.insert_row_group(&ts_val_partition(&[5, 6, 7], &[50, 60, 70]), 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        tmp.reopen()?.read_to_end(&mut bytes)?;

        assert_unindexed(&bytes);
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
                Some(50),
                Some(60),
                Some(70)
            ],
        );
        Ok(())
    }

    /// With statistics off the writer emits an OffsetIndex but no ColumnIndex; a
    /// rewrite keeps the output uniformly offset-indexed (the copied-OffsetIndex-
    /// without-ColumnIndex path).
    #[test]
    fn rewrite_preserves_offset_only_index_when_statistics_disabled() -> Result<(), Box<dyn Error>>
    {
        use crate::allocator::TestAllocatorState;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(sorting())
            .with_statistics(false)
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let src_len = src.as_file().metadata()?.len();

        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            sorting(),
            false, // statistics disabled
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.copy_row_group(0)?; // source has an OffsetIndex but no ColumnIndex
        updater.insert_row_group(&ts_val_partition(&[5, 6, 7], &[50, 60, 70]), 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        out.reopen()?.read_to_end(&mut bytes)?;

        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(bytes.clone()),
            ArrowReaderOptions::new().with_page_index(true),
        )?;
        let md = builder.metadata();
        assert_eq!(md.num_row_groups(), 2);
        for rg in md.row_groups() {
            for col in rg.columns() {
                assert!(col.offset_index_offset().is_some(), "offset index present");
                assert!(
                    col.column_index_offset().is_none(),
                    "no column index when statistics are disabled"
                );
            }
        }
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
                Some(50),
                Some(60),
                Some(70)
            ],
        );
        Ok(())
    }

    /// Rewriting a source written without a ColumnIndex (OffsetIndex only) while
    /// runtime statistics are ON: the copied group cannot supply a ColumnIndex, so
    /// write_page_index drops it from the freshly encoded group too, keeping the
    /// output uniformly offset-only. Without that gate the copied group would lack a
    /// ColumnIndex while the fresh group carried one -- a mixed page index.
    #[test]
    fn rewrite_with_statistics_on_matches_offset_only_source() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(sorting())
            .with_statistics(false) // source: OffsetIndex but no ColumnIndex
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let src_len = src.as_file().metadata()?.len();

        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            sorting(),
            true, // runtime statistics on: the fresh group must still match the source
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.copy_row_group(0)?; // copied group has an OffsetIndex but no ColumnIndex
        updater.insert_row_group(&ts_val_partition(&[5, 6, 7], &[50, 60, 70]), 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        out.reopen()?.read_to_end(&mut bytes)?;

        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(bytes.clone()),
            ArrowReaderOptions::new().with_page_index(true),
        )?;
        let md = builder.metadata();
        assert_eq!(md.num_row_groups(), 2);
        for rg in md.row_groups() {
            for col in rg.columns() {
                assert!(
                    col.offset_index_offset().is_some(),
                    "offset index present on every row group"
                );
                assert!(
                    col.column_index_offset().is_none(),
                    "no column index on any row group: the offset-only copied group \
                     forces the fresh group to drop its ColumnIndex"
                );
            }
        }
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
                Some(50),
                Some(60),
                Some(70)
            ],
        );
        Ok(())
    }

    /// Appending with statistics disabled to a source written with a ColumnIndex:
    /// the appended group adopts the source's ColumnIndex choice instead of the
    /// runtime flag, so the output is uniformly indexed rather than mixed.
    #[test]
    fn append_with_statistics_off_matches_indexed_source() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let tmp = NamedTempFile::new()?;
        ParquetWriter::new(tmp.reopen()?)
            .with_sorting_columns(sorting())
            .with_statistics(true) // source carries a ColumnIndex
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let file_len = tmp.as_file().metadata()?.len();

        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            tmp.reopen()?,
            file_len,
            tmp.reopen()?,
            file_len, // update (append) mode
            sorting(),
            false, // runtime statistics off: must be overridden to match the source
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.insert_row_group(&ts_val_partition(&[5, 6, 7], &[50, 60, 70]), 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        tmp.reopen()?.read_to_end(&mut bytes)?;

        assert_fully_indexed(&bytes, &[(1, 4), (5, 7)]);
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
                Some(50),
                Some(60),
                Some(70)
            ],
        );
        Ok(())
    }

    /// Appending with statistics enabled to a source written without a ColumnIndex
    /// (OffsetIndex only): the appended group drops its ColumnIndex to match the
    /// source, so the file stays uniformly offset-only rather than mixed.
    #[test]
    fn append_with_statistics_on_matches_offset_only_source() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let tmp = NamedTempFile::new()?;
        ParquetWriter::new(tmp.reopen()?)
            .with_sorting_columns(sorting())
            .with_statistics(false) // source: OffsetIndex but no ColumnIndex
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let file_len = tmp.as_file().metadata()?.len();

        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            tmp.reopen()?,
            file_len,
            tmp.reopen()?,
            file_len, // update (append) mode
            sorting(),
            true, // runtime statistics on: must be overridden to match the source
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.insert_row_group(&ts_val_partition(&[5, 6, 7], &[50, 60, 70]), 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        tmp.reopen()?.read_to_end(&mut bytes)?;

        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(bytes.clone()),
            ArrowReaderOptions::new().with_page_index(true),
        )?;
        let md = builder.metadata();
        assert_eq!(md.num_row_groups(), 2);
        for rg in md.row_groups() {
            for col in rg.columns() {
                assert!(
                    col.offset_index_offset().is_some(),
                    "offset index present on every row group"
                );
                assert!(
                    col.column_index_offset().is_none(),
                    "no column index on any row group"
                );
            }
        }
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(10),
                Some(20),
                Some(30),
                Some(40),
                Some(50),
                Some(60),
                Some(70)
            ],
        );
        Ok(())
    }

    /// Appending an opaque-Binary row group whose page carries an unbounded
    /// (max-less) max to a fully ColumnIndexed source. The appended group cannot
    /// supply a ColumnIndex, so the writer must strip the cached source group's
    /// ColumnIndex too, leaving the file uniformly offset-only rather than
    /// advertising a ColumnIndex on the cached group but not the appended one.
    #[test]
    fn append_unbounded_max_binary_strips_cached_column_index() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        use std::io::Read as _;
        use std::ptr::null;

        // QuestDB opaque-Binary column layout: a [len i64][bytes] primary buffer and
        // one i64 offset per value.
        fn qdb_binary(values: &[&[u8]]) -> (Vec<u8>, Vec<i64>) {
            let mut primary = Vec::new();
            let mut offsets = Vec::with_capacity(values.len());
            for &value in values {
                offsets.push(primary.len() as i64);
                primary.extend_from_slice(&(value.len() as i64).to_le_bytes());
                primary.extend_from_slice(value);
            }
            (primary, offsets)
        }

        let binary_code = ColumnType::new(ColumnTypeTag::Binary, 0).code();

        // Source: designated ts + a short-valued opaque-Binary column, statistics on,
        // so every column carries a ColumnIndex (fully indexed).
        let src_ts = [1i64, 2, 3];
        let src_values: Vec<&[u8]> = vec![&[0x01], &[0x02], &[0x03]];
        let (src_primary, src_offsets) = qdb_binary(&src_values);
        let src_blob = Column::from_raw_data(
            1,
            "b",
            binary_code,
            0,
            src_values.len(),
            src_primary.as_ptr(),
            src_primary.len(),
            src_offsets.as_ptr() as *const u8,
            std::mem::size_of_val(src_offsets.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )?;
        let src_partition = Partition {
            table: "t".to_string(),
            columns: vec![make_designated_ts_with_id(0, "ts", &src_ts), src_blob],
        };

        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_statistics(true)
            .finish(src_partition)?;
        let src_len = src.as_file().metadata()?.len();

        // Appended group: a value whose clamped 9-byte prefix is all 0xFF and exceeds
        // 9 bytes has no short upper bound, so its page emits no max (unbounded) and the
        // new group cannot carry a ColumnIndex.
        let app_ts = [4i64, 5];
        let unbounded = vec![0xFFu8; 12];
        let app_values: Vec<&[u8]> = vec![&[0x04], &unbounded];
        let (app_primary, app_offsets) = qdb_binary(&app_values);
        let app_blob = Column::from_raw_data(
            1,
            "b",
            binary_code,
            0,
            app_values.len(),
            app_primary.as_ptr(),
            app_primary.len(),
            app_offsets.as_ptr() as *const u8,
            std::mem::size_of_val(app_offsets.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )?;
        let app_partition = Partition {
            table: "t".to_string(),
            columns: vec![make_designated_ts_with_id(0, "ts", &app_ts), app_blob],
        };

        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            src.reopen()?,
            src_len, // update (append) mode
            None,
            true, // runtime statistics on; the source is indexed regardless
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,  // parquet_meta_file_size
            0,  // append_base
            -1, // existing_parquet_file_size
            SeqTxn::UNSET,
        )?;
        updater.insert_row_group(&app_partition, 1, 0)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        src.reopen()?.read_to_end(&mut bytes)?;

        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(bytes.clone()),
            ArrowReaderOptions::new().with_page_index(true),
        )?;
        let md = builder.metadata();
        assert_eq!(md.num_row_groups(), 2);
        assert_eq!(md.file_metadata().num_rows(), 5);
        for rg in md.row_groups() {
            for col in rg.columns() {
                assert!(
                    col.offset_index_offset().is_some(),
                    "offset index present on every row group"
                );
                assert!(
                    col.column_index_offset().is_none(),
                    "no column index on any row group: the appended unbounded-max Binary \
                     group forces the cached source group to drop its ColumnIndex"
                );
            }
        }
        Ok(())
    }

    /// Append after ADD COLUMN must keep footer statistics. ADD COLUMN raw-copies
    /// the existing row group (stats kept) and backfills a stats-less null column,
    /// emitting no page index. A later append in update mode must still read the
    /// source as statistics-bearing (from the copied columns) and keep computing
    /// footer min/max, not infer statistics-off from the missing page index.
    #[test]
    fn append_after_add_column_keeps_footer_statistics() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;

        // 1. Source with statistics on: [ts(id=0), val(id=1)].
        let ts = [1i64, 2, 3, 4];
        let val = [10i32, 20, 30, 40];
        let src_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val),
            ],
        };
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_statistics(true)
            .finish(src_partition)?;
        let src_len = src.as_file().metadata()?.len();

        // 2. ADD COLUMN rewrite to [ts, val, added]: raw-copies the source row
        //    group (stats kept, no page index) and backfills `added` with nulls.
        let added = ColumnTypeTag::Int.into_type();
        let added_file = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut rewriter = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            added_file.reopen()?,
            0, // rewrite
            None,
            true, // statistics on
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        let target = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val),
                make_column_with_id(2, "added", added, &val),
            ],
        };
        rewriter.set_target_schema(&target)?;
        rewriter.copy_row_group_with_null_columns(0, &[(2, added)])?;
        rewriter.end(None)?;

        // The rewrite must establish the F1 precondition: stats present on the
        // copied data columns, but no ColumnIndex anywhere.
        let added_len = added_file.as_file().metadata()?.len();
        {
            let f = added_file.reopen()?;
            let md = read_metadata_with_size(&mut &f, added_len)?;
            assert_eq!(md.row_groups.len(), 1);
            let cols = md.row_groups[0].columns();
            assert!(cols[0].statistics().is_some(), "ts keeps stats after copy");
            assert!(cols[1].statistics().is_some(), "val keeps stats after copy");
            assert!(
                cols.iter().all(|c| c.column_index_offset().is_none()),
                "ADD COLUMN output carries no ColumnIndex"
            );
        }

        // 3. O3 append into the rewritten file (update mode).
        let app_ts = [5i64, 6, 7];
        let app_val = [50i32, 60, 70];
        let app_added = [1i32, 2, 3];
        let app = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &app_ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &app_val),
                make_column_with_id(2, "added", added, &app_added),
            ],
        };
        let alloc2 = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc2.allocator(),
            added_file.reopen()?,
            added_len,
            added_file.reopen()?,
            added_len, // update (append) mode
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.insert_row_group(&app, 1, 0)?;
        updater.end(None)?;

        // 4. The appended group must carry footer chunk statistics: the writer
        //    kept computing min/max because the source's copied columns still
        //    bear stats, rather than dropping them over the absent page index.
        let final_len = added_file.as_file().metadata()?.len();
        let f = added_file.reopen()?;
        let md = read_metadata_with_size(&mut &f, final_len)?;
        assert_eq!(md.row_groups.len(), 2);
        let appended = md.row_groups[1].columns();
        assert!(
            appended.iter().all(|c| c.statistics().is_some()),
            "every appended column must keep footer min/max after append-to-ADD-COLUMN"
        );
        Ok(())
    }

    /// After copy_row_group with a non-zero offset shift, the bloom filter
    /// on the last column must still be readable and contain the original
    /// values. This requires either copying the bloom bytes into the new
    /// file or clearing the offset to None.
    #[test]
    fn copy_row_group_preserves_last_col_bloom_filter() -> Result<(), Box<dyn Error>> {
        use std::io::{Read as _, Seek, SeekFrom};

        // Create a parquet file with 2 row groups.
        // Bloom filter on col1 (index 1) -- the LAST column.
        let col0_rg0 = [1i32, 2, 3, 4];
        let col1_rg0 = [0.5f32, 0.001, 3.15, 2.72];
        let col0_rg1 = [5i32, 6, 7, 8];
        let col1_rg1 = [1.1f32, 2.2, 3.3, 4.4];

        let partition_rg0 = Partition {
            table: "test_table".to_string(),
            columns: vec![
                make_column("col0", ColumnTypeTag::Int.into_type(), &col0_rg0),
                make_column("col1", ColumnTypeTag::Float.into_type(), &col1_rg0),
            ],
        };
        let partition_rg1 = Partition {
            table: "test_table".to_string(),
            columns: vec![
                make_column("col0", ColumnTypeTag::Int.into_type(), &col0_rg1),
                make_column("col1", ColumnTypeTag::Float.into_type(), &col1_rg1),
            ],
        };

        let (schema, _) = crate::parquet_write::schema::to_parquet_schema(
            &partition_rg0,
            false,
            -1,
            SeqTxn::UNSET,
        )?;
        let encodings = to_encodings(&partition_rg0);

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(1usize); // bloom filter on last column

        let foptions = WriteOptions {
            write_statistics: true,
            compression: CompressionOptions::Uncompressed,
            version: Version::V1,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: DEFAULT_BLOOM_FILTER_FPP,
            min_compression_ratio: 0.0,
        };

        let options = write::WriteOptions {
            write_statistics: true,
            version: Version::V1,
            bloom_filter_fpp: DEFAULT_BLOOM_FILTER_FPP,
        };

        let compressions_rg0 = to_compressions(&partition_rg0);
        let (rg0, bloom0, _) = create_row_group(
            &partition_rg0,
            0,
            col0_rg0.len(),
            schema.fields(),
            &encodings,
            foptions,
            &compressions_rg0,
            &bloom_cols,
            false,
            true,
        )?;
        let compressions_rg1 = to_compressions(&partition_rg1);
        let (rg1, bloom1, _) = create_row_group(
            &partition_rg1,
            0,
            col0_rg1.len(),
            schema.fields(),
            &encodings,
            foptions,
            &compressions_rg1,
            &bloom_cols,
            false,
            true,
        )?;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let mut pf = ParquetFile::with_sorting_columns(
            &mut buf,
            schema.clone(),
            options,
            Some("test".to_string()),
            None,
        );
        pf.write(rg0, &bloom0)?;
        pf.write(rg1, &bloom1)?;

        let mut qdb_meta = crate::parquet::qdb_metadata::QdbMeta::new(2);
        qdb_meta
            .schema
            .push(crate::parquet::qdb_metadata::QdbMetaCol {
                column_type: ColumnTypeTag::Int.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            });
        qdb_meta
            .schema
            .push(crate::parquet::qdb_metadata::QdbMetaCol {
                column_type: ColumnTypeTag::Float.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            });
        let qdb_json = qdb_meta.serialize().expect("serialize qdb meta");
        let kv = parquet2::metadata::KeyValue {
            key: crate::parquet::qdb_metadata::QDB_META_KEY.to_string(),
            value: Some(qdb_json),
        };
        pf.end(Some(vec![kv]))?;

        let orig_data = buf.into_inner();
        let orig_len = orig_data.len() as u64;

        // Read metadata, verify bloom filter exists on col1 (last column).
        let mut reader_cursor = Cursor::new(&orig_data[..]);
        let metadata = read_metadata_with_size(&mut reader_cursor, orig_len)?;
        assert_eq!(metadata.row_groups.len(), 2);

        let old_rg1 = &metadata.row_groups[1];
        assert!(
            old_rg1.columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_none(),
            "col0 should NOT have bloom filter"
        );
        assert!(
            old_rg1.columns()[1]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "col1 (last col) should have bloom filter"
        );

        // Verify the bloom filter is readable and correct in the original file.
        let orig_bf_bitset =
            parquet2::bloom_filter::read_from_slice(&old_rg1.columns()[1], &orig_data)?;
        assert!(
            !orig_bf_bitset.is_empty(),
            "original bloom filter should be non-empty"
        );
        for &val in &col1_rg1 {
            let hash = parquet2::bloom_filter::hash_native(val);
            assert!(
                parquet2::bloom_filter::is_in_set(orig_bf_bitset, hash),
                "original bloom filter should contain {val}"
            );
        }

        // Simulate copy_row_group with offset shift.
        // Write a differently-sized row group first to create a non-zero offset_delta.
        let col0_new = [100i32, 200, 300, 400, 500]; // 5 values, different size
        let col1_new = [9.9f32, 8.8, 7.7, 6.6, 5.5];
        let partition_new = Partition {
            table: "test_table".to_string(),
            columns: vec![
                make_column("col0", ColumnTypeTag::Int.into_type(), &col0_new),
                make_column("col1", ColumnTypeTag::Float.into_type(), &col1_new),
            ],
        };
        let compressions_new = to_compressions(&partition_new);
        let (rg_new, bloom_new, _) = create_row_group(
            &partition_new,
            0,
            col0_new.len(),
            schema.fields(),
            &to_encodings(&partition_new),
            foptions,
            &compressions_new,
            &bloom_cols,
            false,
            true,
        )?;

        let mut new_buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let mut new_pf = ParquetFile::with_sorting_columns(
            &mut new_buf,
            schema.clone(),
            options,
            Some("test".to_string()),
            None,
        );
        new_pf.write(rg_new, &bloom_new)?;

        // Replicate the production copy_row_group logic (from update.rs:307-374).
        new_pf.ensure_started()?;
        let columns_meta = old_rg1.columns();

        let mut rg_start = u64::MAX;
        let mut rg_end = 0u64;
        let mut last_col_idx = 0usize;
        for (i, col) in columns_meta.iter().enumerate() {
            let (start, len) = col.byte_range();
            rg_start = rg_start.min(start);
            let end = start + len;
            if end >= rg_end {
                rg_end = end;
                last_col_idx = i;
            }
        }

        // Extend rg_end to cover the last column's bloom filter (mirrors production code).
        if columns_meta[last_col_idx]
            .metadata()
            .bloom_filter_offset
            .is_some()
        {
            let mut bf_reader = Cursor::new(&orig_data[..]);
            let bf_total =
                parquet2::bloom_filter::total_size(&columns_meta[last_col_idx], &mut bf_reader)
                    .expect("read bloom filter total size");
            if bf_total > 0 {
                let bf_offset = columns_meta[last_col_idx]
                    .metadata()
                    .bloom_filter_offset
                    .unwrap() as u64;
                rg_end = rg_end.max(bf_offset + bf_total);
            }
        }

        let raw_len = (rg_end - rg_start) as usize;
        let mut raw_bytes = vec![0u8; raw_len];
        let mut reader_cursor2 = Cursor::new(&orig_data[..]);
        reader_cursor2.seek(SeekFrom::Start(rg_start))?;
        reader_cursor2.read_exact(&mut raw_bytes)?;

        let new_offset = new_pf.current_offset();
        let offset_delta = new_offset as i64 - rg_start as i64;
        assert_ne!(
            offset_delta, 0,
            "offset_delta must be non-zero for this test"
        );

        // Apply the SAME offset adjustments as the production code.
        let mut thrift_rg = old_rg1.clone().into_thrift();
        for col_chunk in &mut thrift_rg.columns {
            adjust_column_chunk_offsets(col_chunk, offset_delta);
        }

        new_pf.write_raw_row_group(&raw_bytes, thrift_rg)?;
        new_pf.end(None)?;

        // Verify the copied bloom filter is still correct in the new file.
        let new_data = new_buf.into_inner();
        let new_len = new_data.len() as u64;
        let mut new_reader = Cursor::new(&new_data[..]);
        let new_metadata = read_metadata_with_size(&mut new_reader, new_len)?;

        let copied_rg = &new_metadata.row_groups[1];
        assert!(
            copied_rg.columns()[1]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "copied column should preserve bloom filter offset"
        );

        // The bloom filter must be readable and contain the original values.
        let new_bf_bitset =
            parquet2::bloom_filter::read_from_slice(&copied_rg.columns()[1], &new_data)
                .expect("bloom filter at adjusted offset should be readable");
        assert!(
            !new_bf_bitset.is_empty(),
            "copied bloom filter should be non-empty"
        );
        for &val in &col1_rg1 {
            let hash = parquet2::bloom_filter::hash_native(val);
            assert!(
                parquet2::bloom_filter::is_in_set(new_bf_bitset, hash),
                "copied bloom filter should contain {val}"
            );
        }

        Ok(())
    }

    /// Files written before commit 247cb447cd carry `Repetition::Required` for
    /// BYTE/SHORT/CHAR. That commit and follow-up c65b523964 flipped both the
    /// schema and the encoder dispatch to Optional for new files. In update
    /// mode the legacy schema is preserved (`ensure_schema_matches_columns`
    /// returns early when `!is_rewrite`), so without a repetition-aware
    /// dispatch the encoder would assert Optional against a Required schema
    /// and abort the JVM. The dispatch in `encode.rs` now picks
    /// `encode_int_notnull` when the schema field is Required and
    /// `encode_int_nullable` when it is Optional, for all three encodings
    /// (Plain, DeltaBinaryPacked, RleDictionary).
    ///
    /// This test exercises the success path of both branches by calling
    /// `create_row_group` (the same function `insert_row_group` /
    /// `replace_row_group` delegate to) with a hand-built schema field that
    /// pins repetition. The Required arm verifies the legacy-file fix; the
    /// Optional arm verifies the modern-file behaviour is untouched.
    #[test]
    fn create_row_group_handles_both_repetitions_for_byte_short_char() {
        use parquet2::encoding::Encoding;
        use parquet2::schema::types::{
            IntegerType, ParquetType, PhysicalType, PrimitiveConvertedType, PrimitiveLogicalType,
        };
        use parquet2::schema::Repetition;
        use parquet2::write::Version;

        fn build_field(tag: ColumnTypeTag, repetition: Repetition, id: i32) -> ParquetType {
            // Mirrors the field definitions schema.rs builds for these tags
            // (Byte=Int8, Short=Int16, Char=Uint16); only the repetition is
            // a parameter so the test can pin both legacy and modern shapes.
            let (converted, logical) = match tag {
                ColumnTypeTag::Byte => (
                    PrimitiveConvertedType::Int8,
                    PrimitiveLogicalType::Integer(IntegerType::Int8),
                ),
                ColumnTypeTag::Short => (
                    PrimitiveConvertedType::Int16,
                    PrimitiveLogicalType::Integer(IntegerType::Int16),
                ),
                ColumnTypeTag::Char => (
                    PrimitiveConvertedType::Uint16,
                    PrimitiveLogicalType::Integer(IntegerType::UInt16),
                ),
                _ => unreachable!(),
            };
            ParquetType::try_from_primitive(
                "col".to_string(),
                PhysicalType::Int32,
                repetition,
                Some(converted),
                Some(logical),
                Some(id),
            )
            .unwrap()
        }

        let options = WriteOptions {
            write_statistics: true,
            compression: CompressionOptions::Uncompressed,
            version: Version::V1,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: DEFAULT_BLOOM_FILTER_FPP,
            min_compression_ratio: 0.0,
        };
        let bloom_filter_columns: HashSet<usize> = HashSet::new();
        let compressions: Vec<Option<WriterCompression>> = vec![None];

        // Helper: run create_row_group for the given partition+field+encoding
        // under panic-catch (the bug pre-fix manifested as panic, not Err).
        fn run_one(
            partition: &Partition,
            field: &ParquetType,
            encoding: Encoding,
            row_count: usize,
            options: WriteOptions,
            compressions: &[Option<WriterCompression>],
            bloom_filter_columns: &HashSet<usize>,
        ) -> Result<crate::parquet::error::ParquetResult<()>, Box<dyn std::any::Any + Send>>
        {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                create_row_group(
                    partition,
                    0,
                    row_count,
                    std::slice::from_ref(field),
                    &[encoding],
                    options,
                    compressions,
                    bloom_filter_columns,
                    false,
                    true,
                )
                .map(|_| ())
            }))
        }

        for &encoding in &[
            Encoding::Plain,
            Encoding::DeltaBinaryPacked,
            Encoding::RleDictionary,
        ] {
            for &repetition in &[Repetition::Required, Repetition::Optional] {
                // Each tag has distinct backing storage; build the Partition
                // inline so the slice borrow lives across the call.
                let byte_data: [i8; 4] = [1, 2, 3, 4];
                let short_data: [i16; 4] = [-1, 0, 1, 2];
                let char_data: [u16; 4] = [b'a' as u16, b'b' as u16, b'c' as u16, b'd' as u16];

                let cases: [(ColumnTypeTag, Partition, usize); 3] = [
                    (
                        ColumnTypeTag::Byte,
                        Partition {
                            table: "test".to_string(),
                            columns: vec![make_column(
                                "col",
                                ColumnTypeTag::Byte.into_type(),
                                &byte_data,
                            )],
                        },
                        byte_data.len(),
                    ),
                    (
                        ColumnTypeTag::Short,
                        Partition {
                            table: "test".to_string(),
                            columns: vec![make_column(
                                "col",
                                ColumnTypeTag::Short.into_type(),
                                &short_data,
                            )],
                        },
                        short_data.len(),
                    ),
                    (
                        ColumnTypeTag::Char,
                        Partition {
                            table: "test".to_string(),
                            columns: vec![make_column(
                                "col",
                                ColumnTypeTag::Char.into_type(),
                                &char_data,
                            )],
                        },
                        char_data.len(),
                    ),
                ];

                for (tag, partition, row_count) in cases {
                    let field = build_field(tag, repetition, 0);
                    let result = run_one(
                        &partition,
                        &field,
                        encoding,
                        row_count,
                        options,
                        &compressions,
                        &bloom_filter_columns,
                    );
                    let inner = result.unwrap_or_else(|_| {
                        panic!(
                            "encoder panicked for tag {:?} encoding {:?} repetition {:?}; \
                             the repetition-aware dispatch in encode.rs must route Required \
                             schemas to encode_int_notnull and Optional to encode_int_nullable",
                            tag, encoding, repetition
                        )
                    });
                    inner.unwrap_or_else(|e| {
                        panic!(
                            "create_row_group failed for tag {:?} encoding {:?} repetition {:?}: {:?}",
                            tag, encoding, repetition, e
                        )
                    });
                }
            }
        }
    }

    /// Round-trip: build a legacy-shaped file with Required BYTE in the schema,
    /// open it via ParquetUpdater in rewrite mode, append a row group, and
    /// verify the resulting file's schema has been migrated to Optional.
    /// Update mode is not covered here because, by design, it preserves the
    /// legacy schema (validated by the success of the dispatch test above).
    #[test]
    fn rewrite_mode_migrates_legacy_required_byte_to_optional() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::to_parquet_schema;
        use parquet2::schema::Repetition;

        let initial = [1i8, 2, 3, 4];
        let initial_col = make_column("b", ColumnTypeTag::Byte.into_type(), &initial);
        let initial_partition = Partition { table: "t".to_string(), columns: vec![initial_col] };

        // Build the modern schema, then patch BYTE -> Required so the written
        // file matches the pre-247cb447cd layout. The repetition-aware
        // dispatch in encode.rs picks encode_int_notnull for this field, so
        // the pages on disk are also in the legacy shape (no def-levels).
        let (modern_schema, additional_meta) =
            to_parquet_schema(&initial_partition, false, -1, SeqTxn::UNSET)?;
        let mut legacy_fields = modern_schema.fields().to_vec();
        for field in legacy_fields.iter_mut() {
            if let parquet2::schema::types::ParquetType::PrimitiveType(ref mut pt) = field {
                pt.field_info.repetition = Repetition::Required;
            }
        }
        let legacy_schema = parquet2::metadata::SchemaDescriptor::new(
            modern_schema.name().to_string(),
            legacy_fields,
        );

        let tmp = NamedTempFile::new()?;
        {
            let writer = tmp.reopen()?;
            let mut chunked = ParquetWriter::new(writer)
                .chunked(legacy_schema.clone(), to_encodings(&initial_partition))?;
            chunked.write_chunk(&initial_partition)?;
            chunked.finish(additional_meta)?;
        }

        // Sanity: the legacy file really did write BYTE as Required.
        {
            let mut reader = tmp.reopen()?;
            let len = reader.metadata()?.len();
            let metadata = read_metadata_with_size(&mut reader, len)?;
            assert_eq!(
                metadata.schema_descr.fields()[0]
                    .get_field_info()
                    .repetition,
                Repetition::Required,
                "legacy file must carry Required BYTE so the migration is exercised"
            );
        }

        // Rewrite-mode updater: write_file_size = 0 routes through the
        // rewrite path; the new file goes to a fresh temp.
        let out_tmp = NamedTempFile::new()?;
        let alloc_state = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc_state.allocator(),
            tmp.reopen()?,
            tmp.as_file().metadata()?.len(),
            out_tmp.reopen()?,
            0, // write_file_size = 0 => rewrite mode
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,  // parquet_meta_file_size
            0,  // append_base
            -1, // existing_parquet_file_size
            SeqTxn::UNSET,
        )?;

        let extra = [5i8, 6, 7, 8];
        let extra_col = make_column("b", ColumnTypeTag::Byte.into_type(), &extra);
        let extra_partition = Partition { table: "t".to_string(), columns: vec![extra_col] };
        updater.insert_row_group(&extra_partition, 0, 0)?;
        updater.end(None)?;

        // The rewritten file's schema must be Optional for BYTE, regardless
        // of what the input file declared.
        let mut verify = out_tmp.reopen()?;
        let verify_len = verify.metadata()?.len();
        let new_metadata = read_metadata_with_size(&mut verify, verify_len)?;
        assert_eq!(
            new_metadata.schema_descr.fields()[0]
                .get_field_info()
                .repetition,
            Repetition::Optional,
            "ensure_schema_matches_columns must migrate legacy Required BYTE to Optional in rewrite mode"
        );

        Ok(())
    }

    fn make_column_chunk(
        data_page_offset: i64,
        dictionary_page_offset: Option<i64>,
    ) -> super::ColumnChunk {
        super::ColumnChunk {
            file_path: None,
            file_offset: 0,
            meta_data: Some(super::ColumnMetaData {
                type_: super::Type::INT64,
                encodings: vec![],
                path_in_schema: vec!["c".to_string()],
                codec: super::CompressionCodec::UNCOMPRESSED,
                num_values: 0,
                total_uncompressed_size: 500,
                total_compressed_size: 250,
                key_value_metadata: None,
                data_page_offset,
                index_page_offset: None,
                dictionary_page_offset,
                statistics: None,
                encoding_stats: None,
                bloom_filter_offset: None,
                bloom_filter_length: None,
            }),
            offset_index_offset: None,
            offset_index_length: None,
            column_index_offset: None,
            column_index_length: None,
            crypto_metadata: None,
            encrypted_column_metadata: None,
        }
    }

    #[test]
    fn build_raw_row_group_uses_dict_offset_when_first_column_has_dict() {
        // Regression: build_raw_row_group used to read only data_page_offset
        // for RowGroup.file_offset. With the new (spec-correct) page offsets,
        // a dict-encoded first column has data_page_offset past the dict
        // page; using it would overshoot the row group's start byte by
        // dict_bytes_written.
        let dict_offset: i64 = 1000;
        let data_offset: i64 = 1090;
        let columns = vec![
            make_column_chunk(data_offset, Some(dict_offset)),
            make_column_chunk(2000, None),
        ];

        let rg = super::build_raw_row_group(columns, 10, None).unwrap();
        assert_eq!(
            rg.file_offset,
            Some(dict_offset),
            "row group file_offset must point at the dict page, not the data page"
        );
    }

    #[test]
    fn build_raw_row_group_uses_data_offset_when_first_column_has_no_dict() {
        let data_offset: i64 = 1000;
        let columns = vec![make_column_chunk(data_offset, None)];

        let rg = super::build_raw_row_group(columns, 10, None).unwrap();
        assert_eq!(rg.file_offset, Some(data_offset));
    }

    #[test]
    fn build_raw_row_group_falls_back_to_data_offset_when_dict_offset_is_zero() {
        // calc_row_group_file_offset filters dict_offset > 0; a sentinel 0
        // should be ignored and the data_page_offset used instead.
        let data_offset: i64 = 1000;
        let columns = vec![make_column_chunk(data_offset, Some(0))];

        let rg = super::build_raw_row_group(columns, 10, None).unwrap();
        assert_eq!(rg.file_offset, Some(data_offset));
    }

    #[test]
    fn build_raw_row_group_uses_minimum_physical_column_offset() {
        let columns = vec![
            make_column_chunk(3000, None),
            make_column_chunk(1000, Some(900)),
            make_column_chunk(2000, None),
        ];

        let rg = super::build_raw_row_group(columns, 10, None).unwrap();
        assert_eq!(
            rg.file_offset,
            Some(900),
            "schema order may differ from streamed physical order"
        );
    }

    /// Regression for the no-sorting-columns case (a table with no designated
    /// timestamp): when the file declares no sort order, copy_row_group must
    /// leave the copied group without sorting columns and the freshly written
    /// group must agree, so the footer stays internally consistent and
    /// extract_sorting_columns returns an empty set rather than erroring. The
    /// other copy_row_group tests only cover the WITH-sorting-column path.
    #[test]
    fn copy_row_group_preserves_absent_sorting_columns() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::convert::extract_sorting_columns;

        // 1. Initial single-row-group file WITHOUT sorting columns.
        let k = [1i32, 2, 3, 4];
        let val = [10i32, 20, 30, 40];
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_column("k", ColumnTypeTag::Int.into_type(), &k),
                make_column("val", ColumnTypeTag::Int.into_type(), &val),
            ],
        };
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(None)
            .finish(partition)?;
        let src_len = src.as_file().metadata()?.len();

        // 2. Rewrite-mode updater with NO target sorting columns.
        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0,    // write_file_size == 0 -> rewrite
            None, // target sorting columns: none
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;

        // 3. Copy the existing row group, then append a fresh O3 row group.
        let o3_k = [5i32, 6, 7];
        let o3_val = [50i32, 60, 70];
        let o3 = Partition {
            table: "t".to_string(),
            columns: vec![
                make_column("k", ColumnTypeTag::Int.into_type(), &o3_k),
                make_column("val", ColumnTypeTag::Int.into_type(), &o3_val),
            ],
        };
        updater.copy_row_group(0)?; // copied group: must stay without sorting cols
        updater.insert_row_group(&o3, 1, 0)?; // fresh group: also without sorting cols
        updater.end(None)?;

        // 4. Neither row group declares sorting columns, and they agree.
        let f = out.reopen()?;
        let len = f.metadata()?.len();
        let md = read_metadata_with_size(&mut &f, len)?;
        assert_eq!(md.row_groups.len(), 2);
        assert!(
            md.row_groups[0].sorting_columns().is_none(),
            "copied group of a no-sort file must declare no sorting columns",
        );
        assert_eq!(
            md.row_groups[0].sorting_columns(),
            md.row_groups[1].sorting_columns(),
            "copied and appended row groups must agree (both: no sorting columns)",
        );
        // The native call Mig941 makes must accept it and return an empty set.
        let cols = extract_sorting_columns(&md).expect("a file without sorting columns is valid");
        assert!(
            cols.is_empty(),
            "no row group declares sorting columns -> empty result",
        );
        Ok(())
    }

    /// Regression for the O3-merge sorting-columns inconsistency: copy_row_group
    /// must stamp the file-level target sorting columns onto the copied group
    /// rather than leaving it None. The rewrite flow copies the unchanged row
    /// group and then appends a fresh O3 group; before the fix the copied group
    /// declared 0 sorting columns while the fresh group declared the timestamp
    /// sort column, producing a footer the strict _pm validator (Mig941 path)
    /// rejects with "rg 0 has 0 but rg 1 has 1". After the fix every row group
    /// declares identical sorting columns.
    #[test]
    fn copy_row_group_preserves_sorting_columns() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::convert::extract_sorting_columns;
        use parquet2::metadata::SortingColumn;

        // Designated timestamp at column 0, ascending.
        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);

        // 1. Initial single-row-group file WITH sorting columns -> a freshly
        //    converted parquet partition. The timestamp is designated, so the
        //    encoder records the designated flag in qdb_meta at column 0.
        let ts = [1i64, 2, 3, 4];
        let val = [10i32, 20, 30, 40];
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column("val", ColumnTypeTag::Int.into_type(), &val),
            ],
        };
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(sorting())
            .finish(partition)?;
        let src_len = src.as_file().metadata()?.len();

        // 2. Rewrite-mode updater (write_file_size == 0 -> fresh output file),
        //    the same mode the O3 parquet merge uses.
        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?, // reader: old file
            src_len,
            out.reopen()?, // writer: fresh file
            0,             // write_file_size == 0 -> rewrite
            sorting(),     // target sorting columns
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;

        // 3. Copy the existing row group, then append a fresh O3 row group.
        let o3_ts = [5i64, 6, 7];
        let o3_val = [50i32, 60, 70];
        let o3 = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &o3_ts),
                make_column("val", ColumnTypeTag::Int.into_type(), &o3_val),
            ],
        };
        updater.copy_row_group(0)?; // copied group: must keep sorting cols
        updater.insert_row_group(&o3, 1, 0)?; // fresh group: written with sorting cols
        updater.end(None)?;

        // 4. Every row group must declare identical sorting columns, so Mig941 /
        //    convert_from_parquet accepts the file, AND the declared index is the
        //    dense designated-timestamp position (0).
        let f = out.reopen()?;
        let len = f.metadata()?.len();
        let md = read_metadata_with_size(&mut &f, len)?;
        assert_eq!(md.row_groups.len(), 2);
        assert_eq!(
            md.row_groups[0].sorting_columns(),
            md.row_groups[1].sorting_columns(),
            "copied and appended row groups must agree on sorting columns",
        );
        assert_eq!(
            md.row_groups[0].sorting_columns(),
            &sorting(),
            "every row group must declare the dense designated-timestamp index (0)",
        );
        // Sanity check: the native call Mig941 makes still accepts the file.
        extract_sorting_columns(&md).expect("sorting columns must be consistent across row groups");
        Ok(())
    }

    /// The ADD/DROP COLUMN variant of copy_row_group_preserves_sorting_columns,
    /// exercising a timestamp-index shift: old schema
    /// `[drop_me(id=5), ts(id=0), val(id=1)]` (ts at index 1) becomes target
    /// `[ts(id=0), val(id=1), added(id=2)]` (ts at index 0). set_target_schema
    /// must re-stamp the dense target index (0), derived from the target schema's
    /// designated flag, on every row group.
    #[test]
    fn copy_row_group_with_null_columns_preserves_sorting_columns() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::convert::extract_sorting_columns;
        use parquet2::metadata::SortingColumn;

        // 1. Initial file with the OLD schema [drop_me(id=5), ts(id=0),
        //    val(id=1)]. The designated timestamp sits at column index 1, so the
        //    OLD footer's sort column points at index 1.
        let old_sorting = || Some(vec![SortingColumn::new(1, false, false)]);
        let drop_me = [100i32, 200, 300, 400];
        let ts = [1i64, 2, 3, 4];
        let val = [10i32, 20, 30, 40];
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_column_with_id(5, "drop_me", ColumnTypeTag::Int.into_type(), &drop_me),
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val),
            ],
        };
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(old_sorting())
            .finish(partition)?;
        let src_len = src.as_file().metadata()?.len();

        // Rewrite-mode updater. The constructor already reduces the caller's index
        // to the source's designated position (1) via designated_ts_sorting_columns;
        // the test's job is to prove set_target_schema then recomputes it to the
        // dense target position (0) rather than keeping the source's 1.
        let target_sorting = || Some(vec![SortingColumn::new(0, false, false)]);
        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            Some(vec![SortingColumn::new(7, false, false)]),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;

        // 3. Target schema drops the leading column and adds a trailing one:
        //    [ts(id=0), val(id=1), added(id=2)]. This shifts the timestamp from
        //    old index 1 to target index 0.
        let added = ColumnTypeTag::Int.into_type();
        let target = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val),
                make_column_with_id(2, "added", added, &val),
            ],
        };
        updater.set_target_schema(&target)?;

        // 4. Copy the old row group: drop_me (id=5) is dropped, ts and val are
        //    remapped, and added (target pos 2) is backfilled with nulls. Then
        //    append a fresh O3 group in the new 3-column schema.
        updater.copy_row_group_with_null_columns(0, &[(2, added)])?;
        let o3_ts = [5i64, 6, 7];
        let o3_val = [50i32, 60, 70];
        let o3_added = [1i32, 2, 3];
        let o3 = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &o3_ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &o3_val),
                make_column_with_id(2, "added", added, &o3_added),
            ],
        };
        updater.insert_row_group(&o3, 1, 0)?;
        updater.end(None)?;

        // Both row groups must declare the dense TARGET timestamp position (0),
        // proving set_target_schema re-derived it rather than keeping the source's 1.
        let f = out.reopen()?;
        let len = f.metadata()?.len();
        let md = read_metadata_with_size(&mut &f, len)?;
        assert_eq!(md.row_groups.len(), 2);
        assert_eq!(
            md.row_groups[0].sorting_columns(),
            md.row_groups[1].sorting_columns(),
            "copied (with null column) and appended row groups must agree on sorting columns",
        );
        assert_eq!(
            md.row_groups[0].sorting_columns(),
            &target_sorting(),
            "copied group must stamp the dense TARGET sort index (0), not the source's 1",
        );
        extract_sorting_columns(&md).expect("sorting columns must be consistent across row groups");
        Ok(())
    }

    /// Regression for the stale raw-slot bug in the no-schema-change rewrite
    /// path. A leading column was dropped BEFORE the partition was converted to
    /// parquet, so the file is already dense `[ts(0), val(1)]` with its footer
    /// correctly sorted on column 0. The table's raw timestamp slot, however, is
    /// still 1 (the dropped column keeps a tombstone), and the caller passes
    /// that stale slot into the updater. With no schema change set_target_schema
    /// is never called, so the construction-time derivation is the only line of
    /// defense: it must ignore the stale slot and re-derive the dense index (0)
    /// from the source qdb_meta's designated flag. Before the fix every row
    /// group would have been stamped with the out-of-range index 1.
    #[test]
    fn rewrite_ignores_stale_raw_timestamp_slot() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::convert::extract_sorting_columns;
        use parquet2::metadata::SortingColumn;

        // 1. Already-dense file [ts(id=0), val(id=1)]: the designated timestamp
        //    is at column 0, and the encoder writes the footer sort column at 0.
        let ts = [1i64, 2, 3, 4];
        let val = [10i32, 20, 30, 40];
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val),
            ],
        };
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(Some(vec![SortingColumn::new(0, false, false)]))
            .finish(partition)?;
        let src_len = src.as_file().metadata()?.len();

        // 2. Rewrite-mode updater fed the STALE raw timestamp slot (1), as
        //    O3PartitionJob would after a pre-conversion DROP COLUMN left a
        //    tombstone in the raw layout. No set_target_schema call follows.
        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            Some(vec![SortingColumn::new(1, false, false)]),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;

        // 3. Copy the existing row group and append a fresh O3 group, same schema.
        let o3_ts = [5i64, 6, 7];
        let o3_val = [50i32, 60, 70];
        let o3 = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &o3_ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &o3_val),
            ],
        };
        updater.copy_row_group(0)?;
        updater.insert_row_group(&o3, 1, 0)?;
        updater.end(None)?;

        // 4. Every row group must declare the dense designated-timestamp index
        //    (0), NOT the stale raw slot (1) the caller passed in.
        let f = out.reopen()?;
        let len = f.metadata()?.len();
        let md = read_metadata_with_size(&mut &f, len)?;
        assert_eq!(md.row_groups.len(), 2);
        assert_eq!(
            md.row_groups[0].sorting_columns(),
            md.row_groups[1].sorting_columns(),
            "copied and appended row groups must agree on sorting columns",
        );
        assert_eq!(
            md.row_groups[0].sorting_columns(),
            &Some(vec![SortingColumn::new(0, false, false)]),
            "rewrite must declare the dense designated-timestamp index (0), not the stale raw slot (1)",
        );
        extract_sorting_columns(&md).expect("sorting columns must be consistent across row groups");
        Ok(())
    }

    /// regression through a real update-mode merge (the rewrite-mode tests
    /// above don't cover it). The cached legacy group keeps its stale footer index
    /// (1) while the appended group gets the corrected dense index (0), so the
    /// footer conflicts -- yet the migration must tolerate it via qdb_meta.
    #[test]
    fn update_mode_append_tolerated_by_migration_via_qdb_meta() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet::qdb_metadata::{QdbMeta, QDB_META_KEY};
        use crate::parquet_metadata::convert::{convert_from_parquet, extract_sorting_columns};
        use crate::parquet_metadata::reader::ParquetMetaReader;
        use parquet2::metadata::SortingColumn;

        // Legacy file: qdb_meta designates ts at dense column 0, but the footer's
        // row group carries the stale raw-slot index 1 (as a pre-fix binary wrote).
        let ts = [1i64, 2, 3, 4];
        let val = [10i32, 20, 30, 40];
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val),
            ],
        };
        let tmp = NamedTempFile::new()?;
        ParquetWriter::new(tmp.reopen()?)
            .with_sorting_columns(Some(vec![SortingColumn::new(1, false, false)]))
            .finish(partition)?;
        let file_len = tmp.as_file().metadata()?.len();

        // In-place update mode (write_file_size == file_len). The caller passes the
        // stale slot 1; the constructor re-derives the dense index 0 from qdb_meta.
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            tmp.reopen()?,
            file_len,
            tmp.reopen()?,
            file_len, // update (append) mode
            Some(vec![SortingColumn::new(1, false, false)]),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;

        // Append a fresh O3 row group, then finish.
        let o3_ts = [5i64, 6, 7];
        let o3_val = [50i32, 60, 70];
        let o3 = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &o3_ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &o3_val),
            ],
        };
        updater.insert_row_group(&o3, 1, 0)?;
        updater.end(None)?;

        // The footer now conflicts: cached group keeps 1, appended group carries 0.
        let f = tmp.reopen()?;
        let len = f.metadata()?.len();
        let md = read_metadata_with_size(&mut &f, len)?;
        assert_eq!(md.row_groups.len(), 2);
        assert_eq!(
            md.row_groups[0].sorting_columns(),
            &Some(vec![SortingColumn::new(1, false, false)]),
        );
        assert_eq!(
            md.row_groups[1].sorting_columns(),
            &Some(vec![SortingColumn::new(0, false, false)]),
        );
        assert!(extract_sorting_columns(&md).is_err());

        // The migration must still succeed via qdb_meta, recording dense position 0.
        let qdb_raw = md
            .key_value_metadata
            .as_ref()
            .and_then(|kvs| kvs.iter().find(|kv| kv.key == QDB_META_KEY))
            .and_then(|kv| kv.value.as_ref())
            .expect("updated file must carry qdb_meta");
        let qdb_meta = QdbMeta::deserialize(qdb_raw)?;
        let (pm_bytes, pm_size) =
            convert_from_parquet(&md, Some(&qdb_meta), 0, 0, &NoBloomFilterSource, None)
                .expect("migration must tolerate the update-mode footer via qdb_meta");
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size).unwrap();
        assert_eq!(reader.designated_timestamp(), Some(0));
        assert_eq!(reader.sorting_column_count(), 1);
        assert_eq!(reader.sorting_column(0).unwrap(), 0);
        Ok(())
    }

    /// Rewrite copying TWO source row groups. Fresh groups of differing sizes
    /// precede each copy, so the copied groups land at distinct, non-zero
    /// offset_deltas -- exercising the per-group page-index rebase that a
    /// single-group copy can't. assert_fully_indexed verifies each copied
    /// group's OffsetIndex points at its own rebased data page.
    #[test]
    fn rewrite_copies_multiple_row_groups_with_distinct_offset_deltas() -> Result<(), Box<dyn Error>>
    {
        use crate::allocator::TestAllocatorState;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        let sorting = || Some(vec![SortingColumn::new(0, false, false)]);

        // Source with two row groups (row_group_size 2 over 4 rows).
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(sorting())
            .with_row_group_size(Some(2))
            .finish(ts_val_partition(&[10, 20, 30, 40], &[100, 200, 300, 400]))?;
        let src_len = src.as_file().metadata()?.len();
        {
            // Sanity: the source really has two groups to copy.
            let md = read_metadata_with_size(&mut src.reopen()?, src_len)?;
            assert_eq!(md.row_groups.len(), 2);
        }

        let out = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            sorting(),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;

        // Physical output order (rewrite ignores the insert position):
        //   freshA | copied rg0 | freshB | copied rg1
        // freshA has 3 rows vs rg0's 2, so the two copied groups land at
        // different shifts -> distinct, non-zero offset_delta per copied group.
        updater.insert_row_group(&ts_val_partition(&[1, 2, 3], &[1, 2, 3]), 0, 0)?;
        updater.copy_row_group(0)?;
        updater.insert_row_group(&ts_val_partition(&[25, 26], &[250, 260]), 2, 0)?;
        updater.copy_row_group(1)?;
        updater.end(None)?;

        let mut bytes = Vec::new();
        out.reopen()?.read_to_end(&mut bytes)?;

        assert_fully_indexed(&bytes, &[(1, 3), (10, 20), (25, 26), (30, 40)]);
        assert_eq!(
            read_val_column(&bytes),
            vec![
                Some(1),
                Some(2),
                Some(3),
                Some(100),
                Some(200),
                Some(250),
                Some(260),
                Some(300),
                Some(400),
            ],
        );
        Ok(())
    }

    /// Opens an updater over `src` that writes `_pm` into `pm`: a rewrite into `out` with a fresh
    /// `_pm`, or an in-place update that appends to the `_pm` snapshot of `pm_size` bytes.
    fn open_updater_with_pm(
        alloc: &crate::allocator::TestAllocatorState,
        src: &NamedTempFile,
        out: Option<&NamedTempFile>,
        pm: &NamedTempFile,
        pm_size: u64,
    ) -> Result<super::ParquetUpdater, Box<dyn Error>> {
        let src_len = src.as_file().metadata()?.len();
        let (writer, write_file_size, existing_parquet_file_size) = match out {
            Some(out) => (out.reopen()?, 0, -1),
            None => (src.reopen()?, src_len, src_len as i64),
        };
        Ok(super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            writer,
            write_file_size,
            Some(vec![parquet2::metadata::SortingColumn::new(
                0, false, false,
            )]),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            Some(pm.reopen()?),
            pm_size,
            pm_size,
            existing_parquet_file_size,
            SeqTxn::UNSET,
        )?)
    }

    fn claim(version: i64) -> super::RowGroupDedupSort {
        super::RowGroupDedupSort { version, keys: None }
    }

    /// The keys of the first and last rows of a row group.
    type RowGroupKeys = Option<(Vec<u8>, Vec<u8>)>;

    /// The dedup sort keys of the row groups of the `_pm` snapshot of `pm_size` bytes.
    fn pm_dedup_sort_keys(
        pm: &NamedTempFile,
        pm_size: i64,
    ) -> Result<Vec<RowGroupKeys>, Box<dyn Error>> {
        use crate::parquet_metadata::reader::ParquetMetaReader;
        use std::io::Read as _;

        let mut pm_bytes = Vec::new();
        pm.reopen()?.read_to_end(&mut pm_bytes)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size as u64).unwrap();
        Ok((0..reader.row_group_count() as usize)
            .map(|i| {
                reader
                    .row_group_dedup_sort_keys(i)
                    .unwrap()
                    .map(|(first, last)| (first.to_vec(), last.to_vec()))
            })
            .collect())
    }

    /// The dedup sort versions of the row groups of the `_pm` snapshot of `pm_size` bytes.
    fn pm_dedup_sort_versions(
        pm: &NamedTempFile,
        pm_size: i64,
    ) -> Result<Vec<i64>, Box<dyn Error>> {
        use crate::parquet_metadata::reader::ParquetMetaReader;
        use std::io::Read as _;

        let mut pm_bytes = Vec::new();
        pm.reopen()?.read_to_end(&mut pm_bytes)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size as u64).unwrap();
        assert!(reader.verify_checksum().is_ok());
        Ok((0..reader.row_group_count() as usize)
            .map(|i| reader.footer().row_group_dedup_sort_version(i).unwrap())
            .collect())
    }

    #[test]
    fn dedup_sort_version_goes_to_pm_with_the_row_group_it_was_set_for(
    ) -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::types::DEDUP_SORT_VERSION_UNSET;
        use std::io::Read as _;

        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_row_group_size(Some(4))
            .with_sorting_columns(Some(vec![parquet2::metadata::SortingColumn::new(
                0, false, false,
            )]))
            .finish(ts_val_partition(
                &[1, 2, 3, 4, 5, 6, 7, 8],
                &[10, 20, 30, 40, 50, 60, 70, 80],
            ))?;
        let alloc = TestAllocatorState::new();

        // A rewrite: the first row group is written with version 7, the second one copied, a third
        // one written with version 7 and a fourth one with no version.
        let out = NamedTempFile::new()?;
        let pm = NamedTempFile::new()?;
        let mut updater = open_updater_with_pm(&alloc, &src, Some(&out), &pm, 0)?;
        // The first column with id 0, the timestamp, stands in for a dedup key.
        updater.set_dedup_key_ids(vec![0]);
        let first = ts_val_partition(&[1, 2], &[11, 21]);
        updater.replace_row_group(&first, 0, 0)?;
        let sort = updater.row_group_dedup_sort(7, &first, 2)?;
        updater.set_last_row_group_dedup_sort(sort)?;
        updater.copy_row_group(1)?;
        let third = ts_val_partition(&[9, 10], &[90, 100]);
        updater.insert_row_group(&third, 2, 6)?;
        let sort = updater.row_group_dedup_sort(7, &third, 2)?;
        updater.set_last_row_group_dedup_sort(sort)?;
        updater.insert_row_group(&ts_val_partition(&[11, 12], &[110, 120]), 3, 8)?;
        updater.set_last_row_group_dedup_sort(claim(DEDUP_SORT_VERSION_UNSET))?;
        updater.end(None)?;
        updater.commit_parquet_meta(false)?;
        let rewrite_pm_size = updater.result_parquet_meta_size();
        drop(updater);
        assert_eq!(
            pm_dedup_sort_versions(&pm, rewrite_pm_size)?,
            vec![7, DEDUP_SORT_VERSION_UNSET, 7, DEDUP_SORT_VERSION_UNSET]
        );
        let timestamp_key = |ts: i64| {
            let mut key = Vec::new();
            qdb_core::dedup_key::append_key_from(
                &mut key,
                ColumnTypeTag::Timestamp.into_type(),
                &ts.to_le_bytes(),
                None,
                0,
            )
            .unwrap();
            key
        };
        let rewrite_keys = vec![
            Some((timestamp_key(1), timestamp_key(2))),
            None,
            Some((timestamp_key(9), timestamp_key(10))),
            None,
        ];
        assert_eq!(pm_dedup_sort_keys(&pm, rewrite_pm_size)?, rewrite_keys);

        // An in-place update of the rewritten file: the first row group is written again with no
        // version and loses its claim, a row group inserted after it and the last row group are
        // written with version 8. The two row groups the update leaves in place keep what they had.
        let mut updater = open_updater_with_pm(&alloc, &out, None, &pm, rewrite_pm_size as u64)?;
        updater.replace_row_group(&ts_val_partition(&[1, 2], &[12, 22]), 0, 0)?;
        updater.insert_row_group(&ts_val_partition(&[3, 4], &[30, 40]), 1, 2)?;
        updater.set_last_row_group_dedup_sort(claim(8))?;
        updater.replace_row_group(&ts_val_partition(&[11, 12, 13], &[111, 121, 131]), 3, 10)?;
        updater.set_last_row_group_dedup_sort(claim(8))?;
        updater.end(None)?;
        updater.commit_parquet_meta(false)?;
        let update_pm_size = updater.result_parquet_meta_size();
        drop(updater);
        assert_eq!(
            pm_dedup_sort_versions(&pm, update_pm_size)?,
            vec![DEDUP_SORT_VERSION_UNSET, 8, DEDUP_SORT_VERSION_UNSET, 7, 8]
        );
        // the snapshot of the rewrite still reads its own versions
        assert_eq!(
            pm_dedup_sort_versions(&pm, rewrite_pm_size)?,
            vec![7, DEDUP_SORT_VERSION_UNSET, 7, DEDUP_SORT_VERSION_UNSET]
        );
        // the row group the update kept in place keeps its keys
        assert_eq!(
            pm_dedup_sort_keys(&pm, update_pm_size)?,
            vec![
                None,
                None,
                None,
                Some((timestamp_key(9), timestamp_key(10))),
                None
            ]
        );

        // the versions follow the row groups whose rows the file holds in this order
        let mut bytes = Vec::new();
        out.reopen()?.read_to_end(&mut bytes)?;
        assert_eq!(
            read_val_column(&bytes),
            [12, 22, 30, 40, 50, 60, 70, 80, 90, 100, 111, 121, 131]
                .into_iter()
                .map(Some)
                .collect::<Vec<_>>()
        );
        Ok(())
    }

    #[test]
    fn dedup_sort_version_needs_a_written_row_group() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::types::DEDUP_SORT_VERSION_UNSET;

        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .finish(ts_val_partition(&[1, 2, 3, 4], &[10, 20, 30, 40]))?;
        let alloc = TestAllocatorState::new();
        let out = NamedTempFile::new()?;
        let pm = NamedTempFile::new()?;
        for out in [Some(&out), None] {
            let mut updater = open_updater_with_pm(&alloc, &src, out, &pm, 0)?;
            // no claim asks for no row group
            updater.set_last_row_group_dedup_sort(claim(DEDUP_SORT_VERSION_UNSET))?;
            let err = updater.set_last_row_group_dedup_sort(claim(5)).unwrap_err();
            assert!(
                err.to_string()
                    .contains("no written row group to claim dedup sort version 5 for"),
                "unexpected error: {err}"
            );
        }
        Ok(())
    }

    /// The rewrite _pm generation path resolves column ids via
    /// build_column_infos_from_qdb_meta -> resolve_column_id. Every other
    /// update.rs test passes None for parquet_meta_fd, so this drives a real
    /// _pm file and asserts the resolved (QuestDB) ids land in the metadata.
    #[test]
    fn rewrite_generates_pm_with_resolved_column_ids() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::reader::ParquetMetaReader;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        // Source columns carry explicit, distinct QuestDB ids (10, 20). The
        // writer embeds them in qdb_meta; resolve_column_id must surface them.
        let ts = [1i64, 2, 3, 4];
        let val = [10i32, 20, 30, 40];
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(10, "ts", &ts),
                make_column_with_id(20, "val", ColumnTypeTag::Int.into_type(), &val),
            ],
        };
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_sorting_columns(Some(vec![SortingColumn::new(0, false, false)]))
            .finish(partition)?;
        let src_len = src.as_file().metadata()?.len();

        let out = NamedTempFile::new()?;
        let pm = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            Some(vec![SortingColumn::new(0, false, false)]),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            Some(pm.reopen()?), // real _pm fd exercises the id-resolution path
            0,
            0,
            -1, // no existing _pm -> full-create branch
            SeqTxn::UNSET,
        )?;
        updater.copy_row_group(0)?;
        updater.end(None)?;

        let pm_size = updater.result_parquet_meta_size();
        assert!(pm_size > 0, "rewrite must produce a _pm file");

        let mut pm_bytes = Vec::new();
        pm.reopen()?.read_to_end(&mut pm_bytes)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size as u64).unwrap();
        assert_eq!(reader.column_count(), 2);
        assert_eq!(reader.column_descriptor(0).unwrap().id, 10);
        assert_eq!(reader.column_descriptor(1).unwrap().id, 20);
        Ok(())
    }

    /// A VARCHAR column of inlined values (9 bytes at most), each flagged ASCII as its bytes are.
    fn make_varchar_column(id: i32, name: &'static str, values: &[&str]) -> Column {
        let aux: Vec<[u8; 16]> = values
            .iter()
            .map(|value| {
                let bytes = value.as_bytes();
                assert!(bytes.len() <= 9);
                let mut entry = [0u8; 16];
                // inlined, plus the ASCII bit
                entry[0] = ((bytes.len() as u8) << 4) | 0b01 | ((value.is_ascii() as u8) << 1);
                entry[1..1 + bytes.len()].copy_from_slice(bytes);
                entry
            })
            .collect();
        let aux: &'static [[u8; 16]] = Box::leak(aux.into_boxed_slice());
        Column::from_raw_data(
            id,
            name,
            ColumnTypeTag::Varchar.into_type().code(),
            0,
            aux.len(),
            aux.as_ptr() as *const u8,
            0,
            aux.as_ptr() as *const u8,
            aux.len() * 16,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap()
    }

    /// [`make_varchar_column`] whose aux marks every value ASCII, whatever its bytes are, as a
    /// SQL copy of a value a scan flagged wrong does.
    fn make_varchar_column_marked_ascii(
        id: i32,
        name: &'static str,
        values: &[&str],
        encoding_config: ParquetEncodingConfig,
    ) -> Column {
        let mut column = make_varchar_column(id, name, values);
        let aux: Vec<[u8; 16]> = unsafe { transmute_slice::<[u8; 16]>(column.secondary_data) }
            .iter()
            .map(|entry| {
                let mut entry = *entry;
                entry[0] |= 0b10;
                entry
            })
            .collect();
        let aux: &'static [u8] = Box::leak(aux.into_flattened().into_boxed_slice());
        column.secondary_data = aux;
        column.primary_data = aux;
        column.parquet_encoding_config = encoding_config;
        column
    }

    fn make_varchar_partition(ts: &[i64], a: &[&str], b: &[&str]) -> Partition {
        let ts: &'static [i64] = Box::leak(ts.to_vec().into_boxed_slice());
        Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", ts),
                make_varchar_column(1, "a", a),
                make_varchar_column(2, "b", b),
            ],
        }
    }

    /// A Parquet file of one row group (ts 1..4, `a` and `b` ASCII by default) with the `_pm` a
    /// rewrite that writes the row group builds for it: the chunks of `a` and `b` are flagged by
    /// their values, the header flags no column.
    struct VarcharAsciiFile {
        parquet: NamedTempFile,
        pm: NamedTempFile,
        pm_size: u64,
    }

    impl VarcharAsciiFile {
        fn new() -> Result<Self, Box<dyn Error>> {
            Self::with_values(&["a1", "a2", "a3", "a4"], &["b1", "b2", "b3", "b4"])
        }

        fn with_values(a: &[&str], b: &[&str]) -> Result<Self, Box<dyn Error>> {
            use crate::allocator::TestAllocatorState;
            use parquet2::metadata::SortingColumn;

            let src = NamedTempFile::new()?;
            ParquetWriter::new(src.reopen()?)
                .with_sorting_columns(Some(vec![SortingColumn::new(0, false, false)]))
                .finish(make_varchar_partition(&[1, 2, 3, 4], a, b))?;
            let src_len = src.as_file().metadata()?.len();

            let parquet = NamedTempFile::new()?;
            let pm = NamedTempFile::new()?;
            let alloc = TestAllocatorState::new();
            let mut updater = super::ParquetUpdater::new(
                alloc.allocator(),
                src.reopen()?,
                src_len,
                parquet.reopen()?,
                0, // rewrite
                Some(vec![SortingColumn::new(0, false, false)]),
                true,
                false,
                CompressionOptions::Uncompressed,
                None,
                None,
                DEFAULT_BLOOM_FILTER_FPP,
                0.0,
                Some(pm.reopen()?),
                0,
                0,
                -1,
                SeqTxn::UNSET,
            )?;
            updater.replace_row_group(&make_varchar_partition(&[1, 2, 3, 4], a, b), 0, 0)?;
            updater.end(None)?;
            let pm_size = updater.result_parquet_meta_size() as u64;
            Ok(Self { parquet, pm, pm_size })
        }

        /// A file of one row group whose Parquet footer says `a` and `b` are ASCII whatever they
        /// hold, as 9.3.4 and 9.3.5 left a footer after an in-place merge of non-ASCII rows, with
        /// the `_pm` an upgrade builds from the footer: one snapshot, no flag.
        fn with_footer_claiming_ascii(a: &[&str], b: &[&str]) -> Result<Self, Box<dyn Error>> {
            use crate::parquet_metadata::convert::convert_from_parquet;
            use parquet2::metadata::SortingColumn;

            let parquet = NamedTempFile::new()?;
            let config = ParquetEncodingConfig::default();
            ParquetWriter::new(parquet.reopen()?)
                .with_sorting_columns(Some(vec![SortingColumn::new(0, false, false)]))
                .finish(Partition {
                    table: "t".to_string(),
                    columns: vec![
                        make_designated_ts_with_id(0, "ts", &[1, 2, 3, 4]),
                        make_varchar_column_marked_ascii(1, "a", a, config),
                        make_varchar_column_marked_ascii(2, "b", b, config),
                    ],
                })?;
            let bytes = std::fs::read(parquet.path())?;
            let footer_length =
                u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into()?);
            let footer_offset = bytes.len() as u64 - 8 - footer_length as u64;
            let metadata = read_metadata_with_size(&mut Cursor::new(&bytes), bytes.len() as u64)?;
            let qdb_meta = Self::qdb_meta_of(&metadata);
            assert_eq!(qdb_meta.schema[2].ascii, Some(true));
            let (pm_bytes, pm_size) = convert_from_parquet(
                &metadata,
                Some(&qdb_meta),
                footer_offset,
                footer_length,
                &NoBloomFilterSource,
                None,
            )?;
            let pm = NamedTempFile::new()?;
            std::fs::write(pm.path(), &pm_bytes)?;
            Ok(Self { parquet, pm, pm_size })
        }

        fn qdb_meta_of(metadata: &FileMetaData) -> QdbMeta {
            metadata
                .key_value_metadata
                .as_ref()
                .and_then(|kvs| kvs.iter().find(|kv| kv.key == QDB_META_KEY))
                .and_then(|kv| kv.value.as_deref())
                .map(|json| QdbMeta::deserialize(json).unwrap())
                .unwrap()
        }

        /// The `ascii` of each column in the Parquet footer.
        fn footer_ascii(&self) -> Result<Vec<Option<bool>>, Box<dyn Error>> {
            let mut file = self.parquet.reopen()?;
            let size = file.metadata()?.len();
            let metadata = read_metadata_with_size(&mut file, size)?;
            Ok(Self::qdb_meta_of(&metadata)
                .schema
                .iter()
                .map(|col| col.ascii)
                .collect())
        }

        /// Appends a row group of four rows in place, as an O3 commit into the partition does.
        fn append_in_place(&mut self, a: &[&str], b: &[&str]) -> Result<(), Box<dyn Error>> {
            self.append_row_groups_in_place(&[(a, b)])
        }

        /// Appends row groups of four rows each in place, all in one update.
        fn append_row_groups_in_place(
            &mut self,
            row_groups: &[(&[&str], &[&str])],
        ) -> Result<(), Box<dyn Error>> {
            let mut row_count = read_footer(&self.parquet)?.num_rows;
            self.update_in_place(|updater| {
                for (a, b) in row_groups {
                    updater.insert_row_group(
                        &Self::next_rows(row_count, a, b),
                        (row_count / 4) as i32,
                        row_count,
                    )?;
                    row_count += 4;
                }
                Ok(())
            })
        }

        /// Updates the file in place, as an O3 commit into the partition does.
        fn update_in_place(
            &mut self,
            update: impl FnOnce(&mut super::ParquetUpdater) -> crate::parquet::error::ParquetResult<()>,
        ) -> Result<(), Box<dyn Error>> {
            use crate::allocator::TestAllocatorState;
            use parquet2::metadata::SortingColumn;

            let parquet_len = self.parquet.as_file().metadata()?.len();
            let alloc = TestAllocatorState::new();
            let mut updater = super::ParquetUpdater::new(
                alloc.allocator(),
                self.parquet.reopen()?,
                parquet_len,
                self.parquet.reopen()?,
                parquet_len, // update in place
                Some(vec![SortingColumn::new(0, false, false)]),
                true,
                false,
                CompressionOptions::Uncompressed,
                None,
                None,
                DEFAULT_BLOOM_FILTER_FPP,
                0.0,
                Some(self.pm.reopen()?),
                self.pm_size,
                self.pm_size,
                parquet_len as i64,
                SeqTxn::UNSET,
            )?;
            update(&mut updater)?;
            updater.end(None)?;
            updater.commit_parquet_meta(false)?;
            self.pm_size = updater.result_parquet_meta_size() as u64;
            Ok(())
        }

        fn next_rows(row_count: usize, a: &[&str], b: &[&str]) -> Partition {
            let ts: Vec<i64> = (1..=4).map(|i| (row_count + i) as i64).collect();
            make_varchar_partition(&ts, a, b)
        }

        /// Rewrites the file into a new one with a new `_pm`, as an O3 commit that cannot update
        /// the partition in place does. `rewrite` tells the updater what the new file holds; the
        /// updater gets the `_pm` of the file it reads when `is_source_pm_given`.
        fn rewrite(
            &mut self,
            is_source_pm_given: bool,
            rewrite: impl FnOnce(&mut super::ParquetUpdater) -> crate::parquet::error::ParquetResult<()>,
        ) -> Result<(), Box<dyn Error>> {
            use crate::allocator::TestAllocatorState;
            use parquet2::metadata::SortingColumn;

            let parquet_len = self.parquet.as_file().metadata()?.len();
            let parquet = NamedTempFile::new()?;
            let pm = NamedTempFile::new()?;
            let alloc = TestAllocatorState::new();
            let mut updater = super::ParquetUpdater::new(
                alloc.allocator(),
                self.parquet.reopen()?,
                parquet_len,
                parquet.reopen()?,
                0, // rewrite
                Some(vec![SortingColumn::new(0, false, false)]),
                true,
                false,
                CompressionOptions::Uncompressed,
                None,
                None,
                DEFAULT_BLOOM_FILTER_FPP,
                0.0,
                Some(pm.reopen()?),
                0,
                0,
                -1,
                SeqTxn::UNSET,
            )?;
            if is_source_pm_given {
                updater.set_source_parquet_meta(&self.pm_bytes()?, self.pm_size)?;
            }
            rewrite(&mut updater)?;
            updater.end(None)?;
            self.pm_size = updater.result_parquet_meta_size() as u64;
            self.parquet = parquet;
            self.pm = pm;
            Ok(())
        }

        fn row_group_count(&self) -> Result<i32, Box<dyn Error>> {
            Ok(read_footer(&self.parquet)?.row_groups.len() as i32)
        }

        fn pm_bytes(&self) -> Result<Vec<u8>, Box<dyn Error>> {
            Ok(std::fs::read(self.pm.path())?)
        }

        /// Rewrites `_pm` the way QuestDB 10.2.0 and older left it: the header flags `a` and `b`
        /// ASCII, as the rewrite of 10.2.0 did for a file created with ASCII values in both, no
        /// chunk carries a flag and no footer says whether the header flags hold.
        fn rewrite_pm_as_old_format(&mut self) -> Result<(), Box<dyn Error>> {
            use crate::parquet_metadata::reader::ParquetMetaReader;
            use crate::parquet_metadata::types::{
                ColumnFlags, FooterFeatureFlags, COLUMN_CHUNK_SIZE, COLUMN_DESCRIPTOR_SIZE,
                FOOTER_CHECKSUM_SIZE, FOOTER_FEATURE_FLAGS_OFF, HEADER_CRC_AREA_OFF,
                HEADER_FIXED_SIZE,
            };

            let mut bytes = self.pm_bytes()?;
            // the flags field of a column descriptor follows name_offset, id and col_type
            for col in [1, 2] {
                let offset = HEADER_FIXED_SIZE + col * COLUMN_DESCRIPTOR_SIZE + 16;
                let flags = i32::from_le_bytes(bytes[offset..offset + 4].try_into()?);
                let flags = ColumnFlags(flags).with_ascii().0;
                bytes[offset..offset + 4].copy_from_slice(&flags.to_le_bytes());
            }
            // (footer flags offset, checksum offset) of every snapshot, newest first
            let mut footers = Vec::new();
            let mut chunk_flag_offsets = Vec::new();
            let mut size = self.pm_size;
            while size != 0 {
                let reader = ParquetMetaReader::from_file_size(&bytes, size).unwrap();
                let footer_offset = reader.footer_offset() as usize;
                footers.push((
                    footer_offset + FOOTER_FEATURE_FLAGS_OFF,
                    size as usize - 4 - FOOTER_CHECKSUM_SIZE,
                ));
                for rg in 0..reader.row_group_count() as usize {
                    let block = reader.footer().row_group_block_offset(rg).unwrap() as usize;
                    for col in 0..reader.column_count() as usize {
                        chunk_flag_offsets.push(block + 8 + col * COLUMN_CHUNK_SIZE + 4);
                    }
                }
                size = reader.prev_parquet_meta_file_size();
            }
            for offset in chunk_flag_offsets {
                bytes[offset..offset + 4].fill(0);
            }
            // oldest first: every checksum covers the footers before it
            for &(flags_offset, checksum_offset) in footers.iter().rev() {
                let flags = u64::from_le_bytes(bytes[flags_offset..flags_offset + 8].try_into()?)
                    & !FooterFeatureFlags::HEADER_ASCII_VALID_BIT;
                bytes[flags_offset..flags_offset + 8].copy_from_slice(&flags.to_le_bytes());
                let crc = crc32fast::hash(&bytes[HEADER_CRC_AREA_OFF..checksum_offset]);
                bytes[checksum_offset..checksum_offset + 4].copy_from_slice(&crc.to_le_bytes());
            }
            ParquetMetaReader::from_file_size(&bytes, self.pm_size)
                .unwrap()
                .verify_checksum()
                .unwrap();
            std::fs::write(self.pm.path(), &bytes)?;
            Ok(())
        }

        /// Checks both `_pm` metadata ASCII flags and decode-time `VarcharSlice` per-value ASCII
        /// flags, row group by row group. Returns the effective `_pm` metadata ASCII flags per row
        /// group (`[pm_ascii; 4]`) while asserting that every decoded `VarcharSlice` entry carries
        /// `pm_ascii || value.is_ascii()` across both single-row-group and range decodes.
        fn decoded_ascii_flags(&self, column: i32) -> Result<Vec<Vec<bool>>, Box<dyn Error>> {
            self.decoded_ascii_flags_at(self.pm_size, column)
        }

        fn decoded_ascii_flags_at(
            &self,
            pm_size: u64,
            column: i32,
        ) -> Result<Vec<Vec<bool>>, Box<dyn Error>> {
            use crate::allocator::TestAllocatorState;
            use crate::parquet_metadata::reader::ParquetMetaReader;
            use crate::parquet_read::parquet_meta_decode::{
                decode_row_group, decode_row_group_range, ColumnChunkSource,
            };
            use crate::parquet_read::{DecodeContext, RowGroupBuffers};

            let parquet = std::fs::read(self.parquet.path())?;
            let pm = self.pm_bytes()?;
            let reader = ParquetMetaReader::from_file_size(&pm, pm_size).unwrap();
            let header_ascii = reader.is_header_ascii_valid()
                && reader
                    .column_descriptor(column as usize)
                    .unwrap()
                    .flags()
                    .is_ascii();
            let alloc = TestAllocatorState::new();
            let mut pm_flags = Vec::new();
            let mut decoded_flags = Vec::new();
            for rg in 0..reader.row_group_count() as usize {
                let chunk_ascii = header_ascii
                    || reader
                        .row_group(rg)
                        .unwrap()
                        .column_chunk(column as usize)
                        .unwrap()
                        .flags()
                        .is_ascii();
                pm_flags.push(vec![chunk_ascii; 4]);

                let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
                let mut bufs = RowGroupBuffers::new(alloc.allocator());
                let rows = decode_row_group(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&parquet),
                    &reader,
                    &[(column, ColumnTypeTag::VarcharSlice.into_type())],
                    rg,
                    0,
                    4,
                )?;
                assert_eq!(rows, 4);
                let row_flags: Vec<bool> = bufs.column_buffers()[0]
                    .aux_vec
                    .as_chunks::<16>()
                    .0
                    .iter()
                    .map(|entry| {
                        let header = u32::from_le_bytes(entry[0..4].try_into().unwrap());
                        let is_ascii_flag = header & 0b10 != 0;
                        let is_null = header & 0b100 != 0;
                        let len = (header >> 4) as usize;
                        let is_bytes_ascii = if is_null || len == 0 {
                            true
                        } else {
                            let ptr =
                                u64::from_le_bytes(entry[8..16].try_into().unwrap()) as *const u8;
                            // SAFETY: decoded VarcharSlice entry points into live parquet/data_vec bytes.
                            unsafe { std::slice::from_raw_parts(ptr, len) }.is_ascii()
                        };
                        assert_eq!(
                            is_ascii_flag,
                            chunk_ascii || is_bytes_ascii,
                            "rg {rg} col {column}: chunk_ascii={chunk_ascii}, is_bytes_ascii={is_bytes_ascii}"
                        );
                        is_ascii_flag
                    })
                    .collect();
                decoded_flags.push(row_flags);
            }
            // the decode of all row groups at once, as an O3 merge reads them, flags alike
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut bufs = RowGroupBuffers::new(alloc.allocator());
            let row_group_count = reader.row_group_count() as usize;
            let rows = decode_row_group_range(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&parquet),
                &reader,
                &[(column, ColumnTypeTag::VarcharSlice.into_type())],
                0,
                row_group_count - 1,
            )?;
            assert_eq!(rows, 4 * row_group_count);
            let range_flags: Vec<bool> = bufs.column_buffers()[0]
                .aux_vec
                .as_chunks::<16>()
                .0
                .iter()
                .map(|entry| entry[0] & 0b10 != 0)
                .collect();
            assert_eq!(range_flags, decoded_flags.concat());
            Ok(pm_flags)
        }

        fn is_header_ascii_valid(&self) -> Result<bool, Box<dyn Error>> {
            use crate::parquet_metadata::reader::ParquetMetaReader;
            let pm = self.pm_bytes()?;
            let reader = ParquetMetaReader::from_file_size(&pm, self.pm_size).unwrap();
            Ok(reader.is_header_ascii_valid())
        }
    }

    const ASCII: [bool; 4] = [true; 4];
    const NOT_ASCII: [bool; 4] = [false; 4];

    #[test]
    fn rewrite_flags_ascii_chunks_and_no_column_in_pm_header() -> Result<(), Box<dyn Error>> {
        use crate::parquet_metadata::reader::ParquetMetaReader;

        let file = VarcharAsciiFile::new()?;
        let pm = file.pm_bytes()?;
        let reader = ParquetMetaReader::from_file_size(&pm, file.pm_size).unwrap();
        let chunks = reader.row_group(0).unwrap();
        for (col, is_ascii) in [(0, false), (1, true), (2, true)] {
            assert!(!reader.column_descriptor(col).unwrap().flags().is_ascii());
            assert_eq!(
                chunks.column_chunk(col).unwrap().flags().is_ascii(),
                is_ascii
            );
        }
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII]);
        Ok(())
    }

    #[test]
    fn in_place_append_of_ascii_values_keeps_pm_ascii_flags() -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, ASCII]);
        Ok(())
    }

    #[test]
    fn in_place_append_of_non_ascii_value_clears_ascii_flag_of_its_chunk_only(
    ) -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        let pm_size_before = file.pm_size;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "\u{fc}6", "b7", "b8"])?;
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, NOT_ASCII]);
        // a reader of the snapshot before the append sees its one row group, flagged
        assert_eq!(file.decoded_ascii_flags_at(pm_size_before, 2)?, [ASCII]);

        // The parquet footer now calls b non-ASCII. A later append still flags its own chunk of
        // b: its values are ASCII.
        file.append_in_place(&["a9", "a10", "a11", "a12"], &["b9", "b10", "b11", "b12"])?;
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII, ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, NOT_ASCII, ASCII]);
        Ok(())
    }

    #[test]
    fn in_place_append_flags_each_row_group_by_its_own_values() -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        // one update, three row groups: a turns non-ASCII in the last, b in the middle one
        file.append_row_groups_in_place(&[
            (&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"]),
            (
                &["a9", "a10", "a11", "a12"],
                &["b9", "b10", "b11", "\u{fc}12"],
            ),
            (
                &["\u{fc}13", "a14", "a15", "a16"],
                &["b13", "b14", "b15", "b16"],
            ),
        ])?;
        assert_eq!(
            file.decoded_ascii_flags(1)?,
            [ASCII, ASCII, ASCII, NOT_ASCII]
        );
        assert_eq!(
            file.decoded_ascii_flags(2)?,
            [ASCII, ASCII, NOT_ASCII, ASCII]
        );
        Ok(())
    }

    #[test]
    fn rewrite_keeps_ascii_flags_of_copied_row_groups() -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "\u{fc}6", "b7", "b8"])?;
        file.append_in_place(&["a9", "a10", "a11", "a12"], &["b9", "b10", "b11", "b12"])?;
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, NOT_ASCII, ASCII]);

        let row_group_count = file.row_group_count()?;
        file.rewrite(true, |updater| {
            (0..row_group_count).try_for_each(|rg| updater.copy_row_group(rg))
        })?;
        // the copied chunks keep the flags they had
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII, ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, NOT_ASCII, ASCII]);

        // and keep them through an update in place and a second rewrite, which also writes two
        // row groups of its own
        file.append_in_place(
            &["a13", "a14", "a15", "a16"],
            &["b13", "b14", "b15", "\u{fc}16"],
        )?;
        assert_eq!(
            file.decoded_ascii_flags(2)?,
            [ASCII, NOT_ASCII, ASCII, NOT_ASCII]
        );
        let row_group_count = file.row_group_count()?;
        file.rewrite(true, |updater| {
            (0..row_group_count).try_for_each(|rg| updater.copy_row_group(rg))?;
            updater.insert_row_group(
                &VarcharAsciiFile::next_rows(16, &["a17", "a18", "a19", "a20"], &["b17"; 4]),
                4,
                16,
            )?;
            updater.replace_row_group(
                &VarcharAsciiFile::next_rows(20, &["a21", "\u{fc}22", "a23", "a24"], &["b21"; 4]),
                5,
                20,
            )
        })?;
        assert_eq!(
            file.decoded_ascii_flags(1)?,
            [ASCII, ASCII, ASCII, ASCII, ASCII, NOT_ASCII]
        );
        assert_eq!(
            file.decoded_ascii_flags(2)?,
            [ASCII, NOT_ASCII, ASCII, NOT_ASCII, ASCII, ASCII]
        );
        Ok(())
    }

    #[test]
    fn rewrite_without_source_pm_flags_no_copied_row_group() -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "\u{fc}6", "b7", "b8"])?;
        let row_group_count = file.row_group_count()?;
        file.rewrite(false, |updater| {
            (0..row_group_count).try_for_each(|rg| updater.copy_row_group(rg))
        })?;
        // the parquet footer calls a ASCII, but no copied chunk of a was checked by this rewrite
        assert_eq!(file.decoded_ascii_flags(1)?, [NOT_ASCII, NOT_ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [NOT_ASCII, NOT_ASCII]);
        Ok(())
    }

    #[test]
    fn rewrite_carries_no_ascii_flag_from_pm_updated_in_place_by_old_version(
    ) -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "\u{fc}6", "b7", "b8"])?;
        file.rewrite_pm_as_old_format()?;
        let row_group_count = file.row_group_count()?;
        file.rewrite(true, |updater| {
            (0..row_group_count).try_for_each(|rg| updater.copy_row_group(rg))
        })?;
        // the header of the old _pm flags a and b ASCII and nothing vouches for it; a column
        // flag flags no copied chunk either way
        assert_eq!(file.decoded_ascii_flags(1)?, [NOT_ASCII, NOT_ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [NOT_ASCII, NOT_ASCII]);
        Ok(())
    }

    #[test]
    fn rewrite_takes_no_ascii_flag_from_header_of_old_pm() -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        file.rewrite_pm_as_old_format()?;
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII]);
        // the header of the first snapshot holds, yet it describes the column, not the chunk the
        // rewrite copies; the row group the rewrite writes is flagged by its values
        file.rewrite(true, |updater| {
            updater.copy_row_group(0)?;
            updater.insert_row_group(
                &VarcharAsciiFile::next_rows(4, &["a5"; 4], &["b5", "\u{fc}6", "b7", "b8"]),
                1,
                4,
            )
        })?;
        assert_eq!(file.decoded_ascii_flags(1)?, [NOT_ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [NOT_ASCII, NOT_ASCII]);
        Ok(())
    }

    #[test]
    fn rewrite_drops_stale_ascii_flag_of_old_pm_header() -> Result<(), Box<dyn Error>> {
        // 9.3.4 and 9.3.5 kept the footer flag of b true after merging a non-ASCII value in
        // place, and the _pm built from that footer on upgrade flags b ASCII in its header
        let mut file = VarcharAsciiFile::with_values(
            &["a1", "a2", "a3", "a4"],
            &["b1", "\u{e9}2", "b3", "b4"],
        )?;
        file.rewrite_pm_as_old_format()?;
        // a single snapshot: the reader trusts the stale header, as every release did
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII]);

        // a rewrite that copies the row group and writes another one with a non-ASCII value of b
        file.rewrite(true, |updater| {
            updater.copy_row_group(0)?;
            updater.insert_row_group(
                &VarcharAsciiFile::next_rows(4, &["a5"; 4], &["b5", "\u{fc}6", "b7", "b8"]),
                1,
                4,
            )
        })?;
        assert_eq!(file.decoded_ascii_flags(2)?, [NOT_ASCII, NOT_ASCII]);

        // and the next rewrite, which copies both, finds no flag to carry either
        let row_group_count = file.row_group_count()?;
        file.rewrite(true, |updater| {
            (0..row_group_count).try_for_each(|rg| updater.copy_row_group(rg))
        })?;
        assert_eq!(file.decoded_ascii_flags(2)?, [NOT_ASCII, NOT_ASCII]);
        Ok(())
    }

    #[test]
    fn rewrite_to_target_schema_moves_ascii_flags_with_their_columns() -> Result<(), Box<dyn Error>>
    {
        let mut file = VarcharAsciiFile::new()?;
        file.append_in_place(&["\u{fc}5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
        file.append_in_place(
            &["a9", "a10", "a11", "a12"],
            &["b9", "\u{fc}10", "b11", "b12"],
        )?;
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII, NOT_ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, ASCII, NOT_ASCII]);

        // the target schema reorders the columns and adds one: b, the new c, a, ts
        let row_group_count = file.row_group_count()?;
        file.rewrite(true, |updater| {
            updater.set_target_schema(&Partition {
                table: "t".to_string(),
                columns: vec![
                    make_varchar_column(2, "b", &[]),
                    make_varchar_column(3, "c", &[]),
                    make_varchar_column(1, "a", &[]),
                    make_designated_ts_with_id(0, "ts", &[]),
                ],
            })?;
            (0..row_group_count).try_for_each(|rg| {
                updater.copy_row_group_with_null_columns(
                    rg,
                    &[(1, ColumnTypeTag::Varchar.into_type())],
                )
            })
        })?;
        assert_eq!(file.decoded_ascii_flags(0)?, [ASCII, ASCII, NOT_ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, NOT_ASCII, ASCII]);
        Ok(())
    }

    #[test]
    fn rewrite_of_some_columns_keeps_ascii_flags_of_the_columns_it_copies(
    ) -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "\u{fc}6", "b7", "b8"])?;
        // a is re-encoded with new values, non-ASCII in the first row group; b and ts are copied
        // to other positions: the target schema is b, a, ts
        file.rewrite(true, |updater| {
            updater.set_target_schema(&Partition {
                table: "t".to_string(),
                columns: vec![
                    make_varchar_column(2, "b", &[]),
                    make_varchar_column(1, "a", &[]),
                    make_designated_ts_with_id(0, "ts", &[]),
                ],
            })?;
            updater.rewrite_row_group_columns(
                0,
                &Partition {
                    table: "t".to_string(),
                    columns: vec![make_varchar_column(1, "a", &["x1", "\u{fc}2", "x3", "x4"])],
                },
            )?;
            updater.rewrite_row_group_columns(
                1,
                &Partition {
                    table: "t".to_string(),
                    columns: vec![make_varchar_column(1, "a", &["x5", "x6", "x7", "x8"])],
                },
            )
        })?;
        assert_eq!(file.decoded_ascii_flags(0)?, [ASCII, NOT_ASCII]);
        assert_eq!(file.decoded_ascii_flags(1)?, [NOT_ASCII, ASCII]);
        Ok(())
    }

    #[test]
    fn source_pm_of_another_file_is_rejected() -> Result<(), Box<dyn Error>> {
        // one row group of the three columns ts, a, b
        let mut file = VarcharAsciiFile::new()?;
        let (pm, pm_size) = (file.pm_bytes()?, file.pm_size);

        // the same row group with a fourth column
        let mut four_columns = VarcharAsciiFile::new()?;
        four_columns.rewrite(true, |updater| {
            updater.set_target_schema(&Partition {
                table: "t".to_string(),
                columns: vec![
                    make_designated_ts_with_id(0, "ts", &[]),
                    make_varchar_column(1, "a", &[]),
                    make_varchar_column(2, "b", &[]),
                    make_varchar_column(3, "c", &[]),
                ],
            })?;
            updater.copy_row_group_with_null_columns(0, &[(3, ColumnTypeTag::Varchar.into_type())])
        })?;
        let err = four_columns
            .rewrite(false, |updater| {
                updater.set_source_parquet_meta(&pm, pm_size)
            })
            .unwrap_err();
        assert!(
            err.to_string().contains(
                "source _pm describes 1 row groups of 3 columns, the parquet file holds 1 of 4"
            ),
            "unexpected error: {err}"
        );

        // two row groups of the three columns
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
        let err = file
            .rewrite(false, |updater| {
                updater.set_source_parquet_meta(&pm, pm_size)
            })
            .unwrap_err();
        assert!(
            err.to_string().contains(
                "source _pm describes 1 row groups of 3 columns, the parquet file holds 2 of 3"
            ),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn in_place_append_of_column_without_values_flags_its_chunk() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::reader::ParquetMetaReader;
        use parquet2::metadata::SortingColumn;

        // the appended row group lies under the column top of a: the caller passes no aux for it.
        // The header of the old _pm flags a and b ASCII.
        let mut file = VarcharAsciiFile::new()?;
        file.rewrite_pm_as_old_format()?;
        let parquet_len = file.parquet.as_file().metadata()?.len();
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            file.parquet.reopen()?,
            parquet_len,
            file.parquet.reopen()?,
            parquet_len,
            Some(vec![SortingColumn::new(0, false, false)]),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            Some(file.pm.reopen()?),
            file.pm_size,
            file.pm_size,
            parquet_len as i64,
            SeqTxn::UNSET,
        )?;
        let mut rows = VarcharAsciiFile::next_rows(4, &[], &["b5", "b6", "b7", "b8"]);
        rows.columns[1] = Column::from_raw_data(
            1,
            "a",
            ColumnTypeTag::Varchar.into_type().code(),
            4,
            4,
            null(),
            0,
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )?;
        updater.insert_row_group(&rows, 1, 4)?;
        updater.end(None)?;
        updater.commit_parquet_meta(false)?;
        file.pm_size = updater.result_parquet_meta_size() as u64;

        // a chunk without values holds no non-ASCII byte: the encoder flags it, and the footer
        // still vouches for the header
        assert!(file.is_header_ascii_valid()?);
        let pm = file.pm_bytes()?;
        let reader = ParquetMetaReader::from_file_size(&pm, file.pm_size).unwrap();
        let chunks = reader.row_group(1).unwrap();
        assert!(chunks.column_chunk(1).unwrap().flags().is_ascii());
        assert!(chunks.column_chunk(2).unwrap().flags().is_ascii());
        Ok(())
    }

    #[test]
    fn pm_of_old_version_keeps_header_ascii_flags_until_updated_in_place(
    ) -> Result<(), Box<dyn Error>> {
        let mut file = VarcharAsciiFile::new()?;
        file.rewrite_pm_as_old_format()?;
        // one snapshot: the header was written for it
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII]);

        // this version appends ASCII values: the header flags hold, and the footer says so
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
        assert!(file.is_header_ascii_valid()?);
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, ASCII]);

        // a non-ASCII value in b: the header vouches for no column any more, the chunks this
        // version wrote keep their own flags
        file.append_in_place(
            &["a9", "a10", "a11", "a12"],
            &["b9", "\u{fc}10", "b11", "b12"],
        )?;
        assert!(!file.is_header_ascii_valid()?);
        assert_eq!(file.decoded_ascii_flags(1)?, [NOT_ASCII, ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [NOT_ASCII, ASCII, NOT_ASCII]);
        Ok(())
    }

    #[test]
    fn pm_updated_in_place_by_old_version_reads_no_stale_ascii_flag() -> Result<(), Box<dyn Error>>
    {
        // the bug of 10.2.0 and older: the footer of the append says nothing, the header keeps
        // flagging b ASCII
        let mut file = VarcharAsciiFile::new()?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "\u{fc}6", "b7", "b8"])?;
        file.rewrite_pm_as_old_format()?;
        assert!(!file.is_header_ascii_valid()?);
        assert_eq!(file.decoded_ascii_flags(1)?, [NOT_ASCII, NOT_ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [NOT_ASCII, NOT_ASCII]);

        // an append by this version cannot prove the old chunks ASCII; it flags its own
        file.append_in_place(&["a9", "a10", "a11", "a12"], &["b9", "b10", "b11", "b12"])?;
        assert!(!file.is_header_ascii_valid()?);
        assert_eq!(file.decoded_ascii_flags(1)?, [NOT_ASCII, NOT_ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [NOT_ASCII, NOT_ASCII, ASCII]);
        Ok(())
    }

    #[test]
    fn pm_updated_in_place_by_old_version_gets_header_ascii_flags_back_when_they_hold(
    ) -> Result<(), Box<dyn Error>> {
        // an old version appended ASCII values only: nothing in _pm tells that from the bug
        let mut file = VarcharAsciiFile::new()?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
        file.rewrite_pm_as_old_format()?;
        assert!(!file.is_header_ascii_valid()?);
        assert_eq!(file.decoded_ascii_flags(1)?, [NOT_ASCII, NOT_ASCII]);

        // the next append checks the old values of both columns and vouches for the header flags
        file.append_in_place(&["a9", "a10", "a11", "a12"], &["b9", "b10", "b11", "b12"])?;
        assert!(file.is_header_ascii_valid()?);
        assert_eq!(file.decoded_ascii_flags(1)?, [ASCII, ASCII, ASCII]);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, ASCII, ASCII]);
        Ok(())
    }

    #[test]
    fn pm_updated_in_place_by_old_version_keeps_no_stale_footer_flag() -> Result<(), Box<dyn Error>>
    {
        for (b, is_valid) in [
            (["b1", "\u{fc}2", "b3", "b4"], false),
            (["b1", "b2", "b3", "b4"], true),
        ] {
            // the footer says b is ASCII; an old version built _pm from it, flagged a and b in the
            // header and appended ASCII rows in place, without saying whether the flags hold
            let mut file =
                VarcharAsciiFile::with_footer_claiming_ascii(&["a1", "a2", "a3", "a4"], &b)?;
            file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
            file.rewrite_pm_as_old_format()?;
            assert!(!file.is_header_ascii_valid()?);
            assert_eq!(file.footer_ascii()?, [None, Some(true), Some(true)]);

            // an ASCII append: the footer alone vouches for nothing, the old values decide
            file.append_in_place(&["a9", "a10", "a11", "a12"], &["b9", "b10", "b11", "b12"])?;
            assert_eq!(file.is_header_ascii_valid()?, is_valid, "{b:?}");
            let old = if is_valid { ASCII } else { NOT_ASCII };
            assert_eq!(file.decoded_ascii_flags(1)?, [old, old, ASCII], "{b:?}");
            assert_eq!(file.decoded_ascii_flags(2)?, [old, old, ASCII], "{b:?}");
            // a check that fails clears the footer flag of the column, so no later append decodes
            // the old values again
            assert_eq!(
                file.footer_ascii()?,
                [None, Some(true), Some(is_valid)],
                "{b:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn header_ascii_check_runs_once_per_partition() -> Result<(), Box<dyn Error>> {
        use crate::parquet_write::varchar::ARE_BYTES_ASCII_CALLS;

        // DeltaLengthByteArray, the default VARCHAR encoding: the encoder checks each page it
        // writes with are_bytes_ascii, and so does the check of the old values
        fn append_counting_byte_checks(
            file: &mut VarcharAsciiFile,
            a: &[&str],
            b: &[&str],
        ) -> Result<usize, Box<dyn Error>> {
            let calls = || ARE_BYTES_ASCII_CALLS.with(|calls| calls.get());
            let before = calls();
            file.append_in_place(a, b)?;
            Ok(calls() - before)
        }
        let a = ["a9", "a10", "a11", "a12"];
        let b = ["b9", "b10", "b11", "b12"];
        // the header of a _pm this version creates flags no column: the append checks only the
        // chunks it writes
        let encoder_checks = append_counting_byte_checks(&mut VarcharAsciiFile::new()?, &a, &b)?;

        for (old_b, is_valid) in [
            (["b1", "b2", "b3", "b4"], true),
            (["b1", "\u{fc}2", "b3", "b4"], false),
        ] {
            // an old version flagged a and b in the header and appended in place, without saying
            // whether the flags hold; the Parquet footer claims both ASCII
            let mut file =
                VarcharAsciiFile::with_footer_claiming_ascii(&["a1", "a2", "a3", "a4"], &old_b)?;
            file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
            file.rewrite_pm_as_old_format()?;

            // the first append decodes the old values: it vouches for the header, or finds b
            // non-ASCII and clears its footer flag
            let checks = append_counting_byte_checks(&mut file, &a, &b)?;
            assert!(checks > encoder_checks, "{old_b:?}: {checks}");
            assert_eq!(file.is_header_ascii_valid()?, is_valid, "{old_b:?}");

            // the next append decodes nothing: its snapshot vouches for the header, or the footer
            // flag of b says the header cannot hold
            let checks = append_counting_byte_checks(&mut file, &a, &b)?;
            assert_eq!(checks, encoder_checks, "{old_b:?}");
            assert_eq!(file.is_header_ascii_valid()?, is_valid, "{old_b:?}");
            assert_eq!(
                file.footer_ascii()?,
                [None, Some(true), Some(is_valid)],
                "{old_b:?}"
            );
            let old = if is_valid { ASCII } else { NOT_ASCII };
            assert_eq!(
                file.decoded_ascii_flags(1)?,
                [old, old, ASCII, ASCII],
                "{old_b:?}"
            );
            assert_eq!(
                file.decoded_ascii_flags(2)?,
                [old, old, ASCII, ASCII],
                "{old_b:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn in_place_update_without_pm_writes_no_pm() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::metadata::SortingColumn;

        let file = VarcharAsciiFile::new()?;
        let parquet_len = file.parquet.as_file().metadata()?.len();
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            file.parquet.reopen()?,
            parquet_len,
            file.parquet.reopen()?,
            parquet_len,
            Some(vec![SortingColumn::new(0, false, false)]),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            parquet_len as i64,
            SeqTxn::UNSET,
        )?;
        let rows =
            VarcharAsciiFile::next_rows(4, &["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"]);
        updater.insert_row_group(&rows, 1, 4)?;
        updater.end(None)?;
        assert_eq!(updater.result_parquet_meta_size(), -1);
        assert_eq!(read_footer(&file.parquet)?.num_rows, 8);
        Ok(())
    }

    #[test]
    fn header_ascii_check_skips_row_groups_the_update_replaced() -> Result<(), Box<dyn Error>> {
        // as above, the footer claims b ASCII over the non-ASCII value of row group 0
        let mut file = VarcharAsciiFile::with_footer_claiming_ascii(
            &["a1", "a2", "a3", "a4"],
            &["b1", "\u{fc}2", "b3", "b4"],
        )?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
        file.rewrite_pm_as_old_format()?;
        assert!(!file.is_header_ascii_valid()?);

        // the update replaces row group 0 with ASCII values; the old bytes stay in the file, dead
        file.update_in_place(|updater| {
            updater.replace_row_group(
                &make_varchar_partition(
                    &[1, 2, 3, 4],
                    &["c1", "c2", "c3", "c4"],
                    &["d1", "d2", "d3", "d4"],
                ),
                0,
                0,
            )
        })?;
        assert!(file.is_header_ascii_valid()?);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII, ASCII]);
        Ok(())
    }

    #[test]
    fn header_ascii_check_skips_row_groups_the_update_removed() -> Result<(), Box<dyn Error>> {
        // as above, the footer claims b ASCII over the non-ASCII value of row group 0
        let mut file = VarcharAsciiFile::with_footer_claiming_ascii(
            &["a1", "a2", "a3", "a4"],
            &["b1", "\u{fc}2", "b3", "b4"],
        )?;
        file.append_in_place(&["a5", "a6", "a7", "a8"], &["b5", "b6", "b7", "b8"])?;
        file.rewrite_pm_as_old_format()?;
        assert!(!file.is_header_ascii_valid()?);

        // the update removes row group 0; its bytes stay in the file, dead
        file.update_in_place(|updater| updater.remove_row_group(0))?;
        assert!(file.is_header_ascii_valid()?);
        assert_eq!(file.decoded_ascii_flags(2)?, [ASCII]);
        Ok(())
    }

    #[test]
    fn byte_array_chunk_ascii_check_reads_every_encoding() -> Result<(), Box<dyn Error>> {
        use parquet2::encoding::Encoding;
        use parquet2::write::Version;

        // the aux marks every value ASCII; the writer gets the encodings as given
        let cases: [(Encoding, [&str; 4], bool); 6] = [
            (Encoding::Plain, ["a", "b", "c", "d"], true),
            (Encoding::Plain, ["a", "b", "\u{e9}", "d"], false),
            (Encoding::RleDictionary, ["a", "b", "a", "b"], true),
            (Encoding::RleDictionary, ["a", "\u{e9}", "a", "b"], false),
            (Encoding::DeltaLengthByteArray, ["a", "b", "c", "d"], true),
            (
                Encoding::DeltaLengthByteArray,
                ["a", "b", "c", "\u{e9}"],
                false,
            ),
        ];
        for version in [Version::V1, Version::V2] {
            for compression in [CompressionOptions::Uncompressed, CompressionOptions::Snappy] {
                for (encoding, values, expected) in cases {
                    let partition = Partition {
                        table: "t".to_string(),
                        columns: vec![
                            make_designated_ts_with_id(0, "ts", &[1, 2, 3, 4]),
                            make_varchar_column_marked_ascii(
                                1,
                                "v",
                                &values,
                                ParquetEncodingConfig::default(),
                            ),
                        ],
                    };
                    let (schema, additional_meta) =
                        to_parquet_schema(&partition, false, -1, SeqTxn::UNSET)?;
                    let parquet = NamedTempFile::new()?;
                    let mut chunked = ParquetWriter::new(parquet.reopen()?)
                        .with_version(version)
                        .with_compression(compression)
                        .chunked_with_compressions(
                            schema,
                            vec![Encoding::DeltaBinaryPacked, encoding],
                            to_compressions(&partition),
                        )?;
                    chunked.write_chunk(&partition)?;
                    chunked.finish(additional_meta)?;

                    let mut file = parquet.reopen()?;
                    let size = file.metadata()?.len();
                    let metadata = read_metadata_with_size(&mut file, size)?;
                    let column = &metadata.row_groups[0].columns()[1];
                    let label = format!("{version:?} {compression:?} {encoding:?} {values:?}");
                    let encodings = &column.column_chunk().meta_data.as_ref().unwrap().encodings;
                    assert!(
                        encodings.contains(&encoding.into()),
                        "{label}: {encodings:?}"
                    );
                    assert_eq!(
                        super::is_byte_array_chunk_ascii(&mut file, size, column)?,
                        expected,
                        "{label}"
                    );
                    // a column of another physical type proves nothing
                    let ts = &metadata.row_groups[0].columns()[0];
                    assert!(
                        !super::is_byte_array_chunk_ascii(&mut file, size, ts)?,
                        "{label}"
                    );
                    // a chunk past the end of the file is an error, not a panic
                    assert!(
                        super::is_byte_array_chunk_ascii(&mut file, 10, column).is_err(),
                        "{label}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn byte_array_chunk_ascii_check_does_not_prove_an_unknown_encoding(
    ) -> Result<(), Box<dyn Error>> {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Encoding;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        // a foreign writer's DELTA_BYTE_ARRAY page of ASCII values
        let values: ArrayRef = Arc::new(StringArray::from(vec!["abc", "abd", "abe"]));
        let batch = RecordBatch::try_from_iter([("v", values)])?;
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::DELTA_BYTE_ARRAY)
            .build();
        let parquet = NamedTempFile::new()?;
        let mut writer = ArrowWriter::try_new(parquet.reopen()?, batch.schema(), Some(properties))?;
        writer.write(&batch)?;
        writer.close()?;

        let mut file = parquet.reopen()?;
        let size = file.metadata()?.len();
        let metadata = read_metadata_with_size(&mut file, size)?;
        let column = &metadata.row_groups[0].columns()[0];
        assert!(!super::is_byte_array_chunk_ascii(&mut file, size, column)?);
        Ok(())
    }

    #[test]
    fn plain_and_delta_length_byte_arrays_ascii_reject_truncated_values() {
        assert!(super::are_plain_byte_arrays_ascii(&[]));
        assert!(super::are_plain_byte_arrays_ascii(&[1, 0, 0, 0, b'a']));
        assert!(!super::are_plain_byte_arrays_ascii(&[2, 0, 0, 0, b'a']));
        assert!(!super::are_plain_byte_arrays_ascii(&[1, 0, 0]));
        assert!(!super::are_plain_byte_arrays_ascii(&[1, 0, 0, 0, 0xc3]));
        // an unterminated length header
        assert!(!matches!(
            super::are_delta_length_byte_arrays_ascii(&[0x80]),
            Ok(true)
        ));
    }

    /// Regression: after a DROP COLUMN shifts the surviving columns,
    /// copy_row_group_with_null_columns must inline each survivor's OWN bloom
    /// filter into the _pm sidecar, not its source-order predecessor's. The
    /// bitsets are extracted in source order but the columns are rewritten in
    /// target order; without the remap the _pm writer's positional indexing
    /// attached column a's bloom to b, b's to c, and c's to the bloom-less
    /// timestamp, so an equality filter probed the wrong column's bloom and
    /// could silently skip a matching row group. Source [a,b,c,ts] with blooms
    /// on a/b/c, drop a, then assert the _pm carries b's and c's own blooms at
    /// their new positions and no bloom on ts.
    #[test]
    fn copy_row_group_with_null_columns_remaps_bloom_to_target_order() -> Result<(), Box<dyn Error>>
    {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::reader::ParquetMetaReader;
        use parquet2::metadata::SortingColumn;
        use std::io::Read as _;

        // Distinct value ranges make the three blooms distinct, so a
        // misattributed bloom is caught by an exact byte comparison.
        let a: Vec<i32> = (1000..1016).collect();
        let b: Vec<i32> = (2000..2016).collect();
        let c: Vec<i32> = (3000..3016).collect();
        let ts: Vec<i64> = (1..17).collect();
        let src_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_column_with_id(10, "a", ColumnTypeTag::Int.into_type(), &a),
                make_column_with_id(11, "b", ColumnTypeTag::Int.into_type(), &b),
                make_column_with_id(12, "c", ColumnTypeTag::Int.into_type(), &c),
                make_designated_ts_with_id(0, "ts", &ts),
            ],
        };
        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);
        bloom_cols.insert(1);
        bloom_cols.insert(2);
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_statistics(true)
            .with_sorting_columns(Some(vec![SortingColumn::new(3, false, false)]))
            .with_bloom_filter_columns(bloom_cols)
            .finish(src_partition)?;
        let src_len = src.as_file().metadata()?.len();

        // The raw copy preserves each column's bloom bytes verbatim, so the
        // source data-file blooms are the expected _pm blooms for the survivors.
        let mut src_bytes = Vec::new();
        src.reopen()?.read_to_end(&mut src_bytes)?;
        let src_md =
            read_metadata_with_size(&mut Cursor::new(&src_bytes[..]), src_bytes.len() as u64)?;
        let src_rg = &src_md.row_groups[0];
        assert!(
            src_rg.columns()[3].metadata().bloom_filter_offset.is_none(),
            "ts must carry no source bloom"
        );
        let bloom_a =
            parquet2::bloom_filter::read_from_slice(&src_rg.columns()[0], &src_bytes)?.to_vec();
        let bloom_b =
            parquet2::bloom_filter::read_from_slice(&src_rg.columns()[1], &src_bytes)?.to_vec();
        let bloom_c =
            parquet2::bloom_filter::read_from_slice(&src_rg.columns()[2], &src_bytes)?.to_vec();
        assert_ne!(
            bloom_a, bloom_b,
            "distinct values must yield distinct blooms"
        );
        assert_ne!(
            bloom_b, bloom_c,
            "distinct values must yield distinct blooms"
        );

        // Rewrite dropping `a`: survivors b, c, ts each shift down one position.
        let out = NamedTempFile::new()?;
        let pm = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            Some(vec![SortingColumn::new(3, false, false)]),
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            Some(pm.reopen()?),
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        let target = Partition {
            table: "t".to_string(),
            columns: vec![
                make_column_with_id(11, "b", ColumnTypeTag::Int.into_type(), &b),
                make_column_with_id(12, "c", ColumnTypeTag::Int.into_type(), &c),
                make_designated_ts_with_id(0, "ts", &ts),
            ],
        };
        updater.set_target_schema(&target)?;
        updater.copy_row_group_with_null_columns(0, &[])?;
        updater.end(None)?;

        // Post-fix only b (target 0) and c (target 1) carry blooms; pre-fix the
        // shift also inlined a stray bloom onto ts (target 2).
        let pm_size = updater.result_parquet_meta_size();
        let mut pm_bytes = Vec::new();
        pm.reopen()?.read_to_end(&mut pm_bytes)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size as u64).unwrap();
        assert_eq!(
            reader.bloom_filter_columns(),
            vec![0, 1],
            "only the two surviving bloomed columns may carry a _pm bloom"
        );
        assert_eq!(
            reader.bloom_filter_position(2),
            None,
            "ts must carry no bloom"
        );

        let read_inlined = |col_idx: u32| -> Vec<u8> {
            let pos = reader
                .bloom_filter_position(col_idx)
                .expect("surviving column has a _pm bloom");
            let off = reader
                .bloom_filter_offset_in_pm(0, pos)
                .expect("bloom offset") as usize;
            let len = i32::from_le_bytes(pm_bytes[off..off + 4].try_into().unwrap()) as usize;
            pm_bytes[off + 4..off + 4 + len].to_vec()
        };

        // b moved 1 -> 0 and c moved 2 -> 1; each must carry its own source
        // bloom, not the source-order neighbor the pre-fix code attached.
        assert_eq!(
            read_inlined(0),
            bloom_b,
            "target col 0 must carry b's bloom"
        );
        assert_ne!(
            read_inlined(0),
            bloom_a,
            "target col 0 must not carry dropped a's bloom"
        );
        assert_eq!(
            read_inlined(1),
            bloom_c,
            "target col 1 must carry c's bloom"
        );
        assert_ne!(
            read_inlined(1),
            bloom_b,
            "target col 1 must not carry b's bloom"
        );
        Ok(())
    }

    /// One in-place update op against a bloom fixture: replace or remove the
    /// original group at an ordinal, or insert a new group at a final position.
    #[derive(Debug)]
    enum ShiftOp {
        Replace(i32, i32),
        Insert(i32, i32),
        Remove(i32),
    }

    fn bloom_partition(values: &[i32]) -> Partition {
        Partition {
            table: "bloom_shift".to_string(),
            columns: vec![make_column("v", ColumnTypeTag::Int.into_type(), values)],
        }
    }

    /// Four values per group, `base..base + 4`.
    fn bloom_values(base: i32) -> Vec<i32> {
        (base..base + 4).collect()
    }

    /// Builds a 3-row-group parquet file (bloom filter on INT `v`, values
    /// 1000s/2000s/3000s) plus its `_pm`, applies `ops` in update mode, commits
    /// the `_pm`, and asserts every final row group's `_pm` bloom bitset equals
    /// the parquet file's own bloom bitset for that group and contains the
    /// group's values. `expected_bases` lists each final group's value base.
    struct BloomFixture {
        source: NamedTempFile,
        source_bytes: Vec<u8>,
        pm: NamedTempFile,
        pm_size: u64,
    }

    impl BloomFixture {
        fn source_len(&self) -> u64 {
            self.source_bytes.len() as u64
        }

        /// Update-mode updater over the fixture's file and `_pm`.
        fn updater(
            &self,
            allocator: &crate::allocator::TestAllocatorState,
        ) -> Result<super::ParquetUpdater, Box<dyn Error>> {
            self.updater_at(allocator, self.source_len(), self.pm_size)
        }

        /// Update-mode updater over the fixture's file and `_pm` as committed
        /// at parquet size `pq_size` and `_pm` size `pm_size`.
        fn updater_at(
            &self,
            allocator: &crate::allocator::TestAllocatorState,
            pq_size: u64,
            pm_size: u64,
        ) -> Result<super::ParquetUpdater, Box<dyn Error>> {
            Ok(super::ParquetUpdater::new(
                allocator.allocator(),
                self.source.reopen()?,
                pq_size,
                self.source.reopen()?,
                pq_size,
                None,
                true,
                false,
                CompressionOptions::Uncompressed,
                None,
                None,
                DEFAULT_BLOOM_FILTER_FPP,
                0.0,
                Some(self.pm.reopen()?),
                pm_size,
                pm_size,
                pq_size as i64,
                SeqTxn::UNSET,
            )?)
        }
    }

    /// A 3-row-group parquet file (bloom filter on INT `v`, values
    /// 1000s/2000s/3000s, 4 rows each) plus its `_pm`.
    fn bloom_fixture() -> Result<BloomFixture, Box<dyn Error>> {
        bloom_fixture_with_bases(&[1000, 2000, 3000])
    }

    /// A parquet file with one 4-row group per `bases` entry (bloom filter on
    /// INT `v`, values `base..base + 4`) plus its `_pm`.
    fn bloom_fixture_with_bases(bases: &[i32]) -> Result<BloomFixture, Box<dyn Error>> {
        use qdb_parquet_meta::convert::{convert_from_parquet, SliceBloomFilterSource};

        let initial: Vec<i32> = bases.iter().flat_map(|&b| bloom_values(b)).collect();
        let source = NamedTempFile::new()?;
        ParquetWriter::new(source.reopen()?)
            .with_statistics(true)
            .with_compression(CompressionOptions::Uncompressed)
            .with_bloom_filter_columns([0usize].into_iter().collect())
            .with_row_group_size(Some(4))
            .finish(bloom_partition(&initial))?;

        let mut source_bytes = Vec::new();
        source.reopen()?.read_to_end(&mut source_bytes)?;
        let source_len = source_bytes.len() as u64;
        let source_meta = read_metadata_with_size(&mut Cursor::new(&source_bytes), source_len)?;
        assert_eq!(source_meta.row_groups.len(), bases.len());
        assert!(source_meta.row_groups[0].columns()[0]
            .metadata()
            .bloom_filter_offset
            .is_some());
        let footer_len = u32::from_le_bytes(
            source_bytes[source_bytes.len() - 8..source_bytes.len() - 4].try_into()?,
        );
        let footer_offset = source_len - 8 - footer_len as u64;
        let (pm_bytes, pm_size) = convert_from_parquet(
            &source_meta,
            None,
            footer_offset,
            footer_len,
            &SliceBloomFilterSource::new(&source_bytes),
            None,
        )?;
        let pm = NamedTempFile::new()?;
        pm.reopen()?.write_all(&pm_bytes)?;
        Ok(BloomFixture { source, source_bytes, pm, pm_size })
    }

    /// Asserts that `_pm` snapshot `pm_size` lists one row group per
    /// `expected_bases` entry and that each one's `_pm` bloom bitset equals
    /// the parquet bloom bitset of the same group in `parquet_bytes` and
    /// contains the group's values.
    fn assert_pm_bloom_snapshot(
        pm_bytes: &[u8],
        pm_size: u64,
        parquet_bytes: &[u8],
        expected_bases: &[i32],
    ) -> Result<(), Box<dyn Error>> {
        use qdb_parquet_meta::reader::ParquetMetaReader;

        let meta =
            read_metadata_with_size(&mut Cursor::new(parquet_bytes), parquet_bytes.len() as u64)?;
        assert_eq!(meta.row_groups.len(), expected_bases.len());
        assert_eq!(meta.num_rows, 4 * expected_bases.len());
        let reader = ParquetMetaReader::from_file_size(pm_bytes, pm_size)?;
        assert_eq!(reader.row_group_count() as usize, expected_bases.len());
        let pos = reader
            .bloom_filter_position(0)
            .ok_or("bloom column missing from _pm")?;

        for (rg, &base) in expected_bases.iter().enumerate() {
            let pq_offset = meta.row_groups[rg].columns()[0]
                .metadata()
                .bloom_filter_offset
                .ok_or("parquet bloom filter missing")?;
            let pq_bitset =
                parquet2::bloom_filter::read_from_slice_at_offset(pq_offset as u64, parquet_bytes)?;

            let pm_offset = reader.bloom_filter_offset_in_pm(rg, pos)? as usize;
            assert_ne!(
                pm_offset, 0,
                "rg {rg} (base {base}) lost its _pm bloom filter"
            );
            let pm_len =
                i32::from_le_bytes(pm_bytes[pm_offset..pm_offset + 4].try_into()?) as usize;
            let pm_bitset = &pm_bytes[pm_offset + 4..pm_offset + 4 + pm_len];

            for v in bloom_values(base) {
                assert!(
                    parquet2::bloom_filter::is_in_set(
                        pm_bitset,
                        parquet2::bloom_filter::hash_native(v)
                    ),
                    "rg {rg}: _pm bloom must contain its own value {v}"
                );
            }
            assert_eq!(
                pm_bitset, pq_bitset,
                "rg {rg} (base {base}): _pm bloom differs from the parquet bloom"
            );
        }
        Ok(())
    }

    /// Reads column 0 (`v`) of every row through an independent reader.
    fn read_v_column(bytes: &[u8]) -> Vec<Option<i32>> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.to_vec()))
            .unwrap()
            .build()
            .unwrap();
        let mut out = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            out.extend(arr.iter());
        }
        out
    }

    /// Builds the 3-row-group fixture, applies `ops` in update mode, commits
    /// the `_pm`, and asserts that:
    /// - every final row group's `_pm` bloom bitset equals the parquet file's
    ///   own bloom bitset for that group and contains the group's values;
    /// - the rows read back in `expected_bases` order;
    /// - the committed parquet and `_pm` bytes are untouched, and the old
    ///   `_pm` snapshot still resolves the original 3 groups with their own
    ///   blooms (MVCC for a reader pinned at the old sizes).
    ///
    /// `expected_bases` lists each final group's value base.
    fn assert_pm_bloom_follows_row_group(
        ops: &[ShiftOp],
        expected_bases: &[i32],
    ) -> Result<(), Box<dyn Error>> {
        let fixture = bloom_fixture()?;
        let old_pm_bytes = {
            let mut bytes = Vec::new();
            fixture.pm.reopen()?.read_to_end(&mut bytes)?;
            bytes
        };

        let allocator = crate::allocator::TestAllocatorState::new();
        let mut updater = fixture.updater(&allocator)?;
        // Keep every op's values alive until end(): Column borrows them.
        let op_values: Vec<Vec<i32>> = ops
            .iter()
            .map(|op| match op {
                ShiftOp::Replace(_, base) | ShiftOp::Insert(_, base) => bloom_values(*base),
                ShiftOp::Remove(_) => vec![],
            })
            .collect();
        for (op, values) in ops.iter().zip(&op_values) {
            match op {
                ShiftOp::Replace(ordinal, _) => {
                    updater.replace_row_group(&bloom_partition(values), *ordinal, 0)?
                }
                ShiftOp::Insert(position, _) => {
                    updater.insert_row_group(&bloom_partition(values), *position, 0)?
                }
                ShiftOp::Remove(ordinal) => updater.remove_row_group(*ordinal)?,
            }
        }
        updater.end(None)?;
        updater.commit_parquet_meta(false)?;
        drop(updater);

        let mut final_bytes = Vec::new();
        fixture.source.reopen()?.read_to_end(&mut final_bytes)?;
        let pm_size = read_pm_header(&fixture.pm)?;
        let mut pm_bytes = Vec::new();
        fixture.pm.reopen()?.read_to_end(&mut pm_bytes)?;
        assert_pm_bloom_snapshot(&pm_bytes, pm_size, &final_bytes, expected_bases)?;

        let expected_values: Vec<Option<i32>> = expected_bases
            .iter()
            .flat_map(|&b| bloom_values(b))
            .map(Some)
            .collect();
        assert_eq!(read_v_column(&final_bytes), expected_values);

        // Append-only: committed bytes are untouched (the `_pm` header at
        // offset 0 is the only patched word), and the old snapshot resolves.
        let source_len = fixture.source_bytes.len();
        assert!(final_bytes.len() > source_len);
        assert_eq!(&final_bytes[..source_len], &fixture.source_bytes[..]);
        let old_pm_len = fixture.pm_size as usize;
        assert_eq!(&pm_bytes[8..old_pm_len], &old_pm_bytes[8..old_pm_len]);
        assert_pm_bloom_snapshot(
            &pm_bytes,
            fixture.pm_size,
            &fixture.source_bytes,
            &[1000, 2000, 3000],
        )?;
        Ok(())
    }

    #[test]
    fn pm_bloom_follows_split_merge() -> Result<(), Box<dyn Error>> {
        // MERGE into rg1 splits into two outputs: chunk0 replaces rg1, chunk1
        // is inserted at final position 2. Final: [rg0, c0, c1, rg2].
        assert_pm_bloom_follows_row_group(
            &[ShiftOp::Replace(1, 5000), ShiftOp::Insert(2, 6000)],
            &[1000, 5000, 6000, 3000],
        )
    }

    #[test]
    fn pm_bloom_follows_two_mid_file_inserts() -> Result<(), Box<dyn Error>> {
        // Final: [rg0, n1, rg1, n2, rg2].
        assert_pm_bloom_follows_row_group(
            &[ShiftOp::Insert(1, 7000), ShiftOp::Insert(3, 8000)],
            &[1000, 7000, 2000, 8000, 3000],
        )
    }

    #[test]
    fn pm_bloom_follows_shifted_existing_group() -> Result<(), Box<dyn Error>> {
        // Final: [a, n, rg1, b]. The untouched rg1 shifts to position 2.
        assert_pm_bloom_follows_row_group(
            &[
                ShiftOp::Replace(0, 5000),
                ShiftOp::Insert(1, 7000),
                ShiftOp::Replace(2, 6000),
            ],
            &[5000, 7000, 2000, 6000],
        )
    }

    #[test]
    fn pm_bloom_follows_one_gap_two_new_groups() -> Result<(), Box<dyn Error>> {
        // One gap split into two groups. Final: [rg0, n1, n2, rg1, rg2].
        assert_pm_bloom_follows_row_group(
            &[ShiftOp::Insert(1, 7000), ShiftOp::Insert(2, 8000)],
            &[1000, 7000, 8000, 2000, 3000],
        )
    }

    #[test]
    fn pm_bloom_follows_split_rg0_plus_late_insert() -> Result<(), Box<dyn Error>> {
        // rg0 splits into two, then a group lands after rg2.
        // Final: [c0, c1, rg1, rg2, n].
        assert_pm_bloom_follows_row_group(
            &[
                ShiftOp::Replace(0, 5000),
                ShiftOp::Insert(1, 6000),
                ShiftOp::Insert(4, 7000),
            ],
            &[5000, 6000, 2000, 3000, 7000],
        )
    }

    #[test]
    fn pm_bloom_follows_single_mid_file_insert() -> Result<(), Box<dyn Error>> {
        // Control: Final: [rg0, n, rg1, rg2].
        assert_pm_bloom_follows_row_group(&[ShiftOp::Insert(1, 7000)], &[1000, 7000, 2000, 3000])
    }

    #[test]
    fn pm_bloom_follows_append_and_replace() -> Result<(), Box<dyn Error>> {
        // Control: no shift. Final: [rg0, a, rg2, n].
        assert_pm_bloom_follows_row_group(
            &[ShiftOp::Replace(1, 5000), ShiftOp::Insert(3, 7000)],
            &[1000, 5000, 3000, 7000],
        )
    }

    #[test]
    fn pm_bloom_follows_remove_middle() -> Result<(), Box<dyn Error>> {
        // DROP(rg1). Final: [rg0, rg2]; rg2 shifts down to position 1.
        assert_pm_bloom_follows_row_group(&[ShiftOp::Remove(1)], &[1000, 3000])
    }

    #[test]
    fn pm_bloom_follows_remove_first() -> Result<(), Box<dyn Error>> {
        // DROP(rg0). Every survivor shifts down.
        assert_pm_bloom_follows_row_group(&[ShiftOp::Remove(0)], &[2000, 3000])
    }

    #[test]
    fn pm_bloom_follows_remove_last() -> Result<(), Box<dyn Error>> {
        assert_pm_bloom_follows_row_group(&[ShiftOp::Remove(2)], &[1000, 2000])
    }

    #[test]
    fn pm_bloom_follows_remove_first_and_last() -> Result<(), Box<dyn Error>> {
        assert_pm_bloom_follows_row_group(&[ShiftOp::Remove(0), ShiftOp::Remove(2)], &[2000])
    }

    #[test]
    fn pm_bloom_follows_remove_then_insert_in_its_place() -> Result<(), Box<dyn Error>> {
        // DROP(rg1) then COPY_O3 at final position 1. Final: [rg0, n, rg2].
        assert_pm_bloom_follows_row_group(
            &[ShiftOp::Remove(1), ShiftOp::Insert(1, 7000)],
            &[1000, 7000, 3000],
        )
    }

    #[test]
    fn pm_bloom_follows_split_merge_remove_insert_replace() -> Result<(), Box<dyn Error>> {
        // Design 3.2 worked example: MERGE(rg0) splits into two, DROP(rg1),
        // COPY_O3 N, MERGE(rg2). Final: [a1, a2, n, c].
        assert_pm_bloom_follows_row_group(
            &[
                ShiftOp::Replace(0, 5000),
                ShiftOp::Insert(1, 6000),
                ShiftOp::Remove(1),
                ShiftOp::Insert(2, 7000),
                ShiftOp::Replace(2, 8000),
            ],
            &[5000, 6000, 7000, 8000],
        )
    }

    #[test]
    fn pm_bloom_follows_remove_first_and_split_merge() -> Result<(), Box<dyn Error>> {
        // DROP(rg0), MERGE(rg1) split in two, COPY(rg2). Final: [b1, b2, rg2].
        assert_pm_bloom_follows_row_group(
            &[
                ShiftOp::Remove(0),
                ShiftOp::Replace(1, 5000),
                ShiftOp::Insert(1, 6000),
            ],
            &[5000, 6000, 3000],
        )
    }

    #[test]
    fn pm_bloom_follows_remove_with_tail_append() -> Result<(), Box<dyn Error>> {
        // DROP(rg0), COPY(rg1), COPY(rg2), COPY_O3 after the last group.
        assert_pm_bloom_follows_row_group(
            &[ShiftOp::Remove(0), ShiftOp::Insert(2, 7000)],
            &[2000, 3000, 7000],
        )
    }

    #[test]
    fn pm_bloom_follows_remove_all_but_insert() -> Result<(), Box<dyn Error>> {
        assert_pm_bloom_follows_row_group(
            &[
                ShiftOp::Remove(0),
                ShiftOp::Remove(1),
                ShiftOp::Remove(2),
                ShiftOp::Insert(0, 7000),
            ],
            &[7000],
        )
    }

    /// Runs `op` on a fresh fixture updater and returns
    /// (result_unused_bytes, new parquet size, old parquet size).
    fn unused_after(
        op: impl FnOnce(&mut super::ParquetUpdater) -> Result<(), Box<dyn Error>>,
    ) -> Result<(u64, u64, u64), Box<dyn Error>> {
        let fixture = bloom_fixture()?;
        let allocator = crate::allocator::TestAllocatorState::new();
        let mut updater = fixture.updater(&allocator)?;
        op(&mut updater)?;
        let new_size = updater.end(None)?;
        updater.commit_parquet_meta(false)?;
        Ok((
            updater.result_unused_bytes(),
            new_size,
            fixture.source_len(),
        ))
    }

    #[test]
    fn remove_row_group_accounts_unused_bytes_like_replace() -> Result<(), Box<dyn Error>> {
        let values = bloom_values(5000);
        let (replaced, _, _) =
            unused_after(|u| Ok(u.replace_row_group(&bloom_partition(&values), 1, 0)?))?;
        let (removed, new_size, old_size) = unused_after(|u| Ok(u.remove_row_group(1)?))?;
        let (nothing, _, _) = unused_after(|_| Ok(()))?;
        // Both displace exactly rg1's bytes; `nothing` is the old footer alone.
        assert_eq!(removed, replaced);
        assert!(removed > nothing, "{removed} <= {nothing}");

        // Expected: rg1's data range (incl. bloom) + its page-index lengths
        // + the superseded footer.
        let fixture = bloom_fixture()?;
        let mut reader = fixture.source.reopen()?;
        let meta = read_metadata_with_size(&mut reader, fixture.source_len())?;
        let rg = &meta.row_groups[1];
        let (lo, hi) = super::RowGroupByteRange::data_byte_range(rg, &mut reader)?;
        let index_bytes: u64 = rg
            .columns()
            .iter()
            .map(|c| {
                c.column_index_length().unwrap_or(0) as u64
                    + c.offset_index_length().unwrap_or(0) as u64
            })
            .sum();
        assert_eq!(removed - nothing, hi - lo + index_bytes);

        // A removal-only update appends only a new footer, right at the old
        // EOF: the growth is the footer plus its 8-byte trailer.
        let footer_len = new_size - old_size - 8;
        let fixture = bloom_fixture()?;
        let allocator = crate::allocator::TestAllocatorState::new();
        let mut updater = fixture.updater(&allocator)?;
        updater.remove_row_group(1)?;
        updater.end(None)?;
        let mut bytes = Vec::new();
        fixture.source.reopen()?.read_to_end(&mut bytes)?;
        let written_footer_len =
            u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into()?) as u64;
        assert_eq!(written_footer_len, footer_len);
        Ok(())
    }

    #[test]
    fn remove_row_group_rejects_invalid_calls() -> Result<(), Box<dyn Error>> {
        let (single, _, _) = unused_after(|u| Ok(u.remove_row_group(1)?))?;
        let values = bloom_values(5000);
        let (rejected, _, _) = unused_after(|u| {
            u.remove_row_group(1)?;
            assert!(u.remove_row_group(-1).is_err(), "negative");
            assert!(u.remove_row_group(3).is_err(), "out of range");
            assert!(u.remove_row_group(1).is_err(), "double remove");
            assert!(
                u.replace_row_group(&bloom_partition(&values), 1, 0)
                    .is_err(),
                "replace after remove"
            );
            Ok(())
        })?;
        // Rejected calls leave the accounting untouched.
        assert_eq!(rejected, single);

        let (_, _, _) = unused_after(|u| {
            u.replace_row_group(&bloom_partition(&values), 0, 0)?;
            let err = u.remove_row_group(0).unwrap_err();
            assert!(format!("{err}").contains("replaced"), "{err}");
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn remove_row_group_errors_in_rewrite_mode() -> Result<(), Box<dyn Error>> {
        let fixture = bloom_fixture()?;
        let output = NamedTempFile::new()?;
        let allocator = crate::allocator::TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            allocator.allocator(),
            fixture.source.reopen()?,
            fixture.source_len(),
            output.reopen()?,
            0,
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            0,
            SeqTxn::UNSET,
        )?;
        let err = updater.remove_row_group(0).unwrap_err();
        assert!(format!("{err}").contains("rewrite mode"), "{err}");
        Ok(())
    }

    /// Checks the snapshot a reader pinned at parquet size `pq_size` and `_pm`
    /// size `pm_size` sees, given the latest file bytes `pq_all` and `pm_all`:
    /// - `_pm` resolution by parquet size (the chain walk from the latest
    ///   footer) lands on the footer at `pm_size`, and that footer points at
    ///   the parquet footer ending at `pq_size`;
    /// - per row group: row count, `byte_range_start` against the parquet
    ///   chunk start, min/max stats, and the bloom (via
    ///   `assert_pm_bloom_snapshot`);
    /// - the values read back through arrow-rs, in `bases` order.
    fn assert_random_update_snapshot(
        pq_all: &[u8],
        pm_all: &[u8],
        pq_size: u64,
        pm_size: u64,
        bases: &[i32],
    ) -> Result<(), Box<dyn Error>> {
        use qdb_parquet_meta::reader::ParquetMetaReader;

        let pq = &pq_all[..usize::try_from(pq_size)?];
        let latest_pm_size = u64::from_le_bytes(pm_all[..8].try_into()?);
        let latest_pm = &pm_all[..usize::try_from(latest_pm_size)?];
        let (resolved_offset, _) =
            ParquetMetaReader::find_footer_for_parquet_size(latest_pm, latest_pm_size, pq_size)?;
        let reader = ParquetMetaReader::from_file_size(pm_all, pm_size)?;
        assert_eq!(
            reader.footer_offset(),
            resolved_offset,
            "parquet size {pq_size} resolves to another footer"
        );
        assert_eq!(
            reader.parquet_footer_offset() + reader.parquet_footer_length() as u64 + 8,
            pq_size
        );

        assert_pm_bloom_snapshot(pm_all, pm_size, pq, bases)?;
        let meta = read_metadata_with_size(&mut Cursor::new(pq), pq_size)?;
        for (rg, &base) in bases.iter().enumerate() {
            let pq_group = &meta.row_groups[rg];
            let pm_group = reader.row_group(rg)?;
            assert_eq!(
                pm_group.num_rows(),
                pq_group.num_rows() as u64,
                "rg {rg} rows"
            );
            let chunk = pm_group.column_chunk(0)?;
            let pq_chunk = pq_group.columns()[0].metadata();
            let chunk_start = pq_chunk
                .dictionary_page_offset
                .unwrap_or(pq_chunk.data_page_offset) as u64;
            assert_eq!(
                chunk.byte_range_start, chunk_start,
                "rg {rg} byte_range_start"
            );
            assert_eq!(chunk.min_stat as i32, base, "rg {rg} min_stat");
            assert_eq!(chunk.max_stat as i32, base + 3, "rg {rg} max_stat");
        }

        let expected: Vec<Option<i32>> = bases
            .iter()
            .flat_map(|&b| bloom_values(b))
            .map(Some)
            .collect();
        assert_eq!(read_v_column(pq), expected, "values");
        Ok(())
    }

    /// Generates one commit's updater calls over `current` (one base per
    /// row group) the way the O3 job issues them, and returns them with the
    /// resulting group bases. Per original group, in order: optionally 1-2
    /// COPY_O3 gap inserts, then COPY (kept), DROP (`remove`), or a MERGE
    /// split into 1-3 chunks (`replace` of chunk 0, `insert` at the chunk's
    /// final position for the rest); then optionally a tail insert. Every
    /// commit changes at least one group and keeps at least one.
    fn random_update_calls(
        rng: &mut rand::rngs::StdRng,
        current: &[i32],
        next_base: &mut i32,
    ) -> (Vec<ShiftOp>, Vec<i32>) {
        use rand::RngExt;
        loop {
            let mut calls = Vec::new();
            let mut bases = Vec::new();
            let mut position = 0i32;
            for (ordinal, &base) in current.iter().enumerate() {
                let ordinal = ordinal as i32;
                if rng.random_range(0..5) == 0 {
                    for _ in 0..rng.random_range(1..3) {
                        *next_base += 10;
                        calls.push(ShiftOp::Insert(position, *next_base));
                        bases.push(*next_base);
                        position += 1;
                    }
                }
                match rng.random_range(0..10) {
                    0..=3 => {
                        bases.push(base);
                        position += 1;
                    }
                    4..=6 => calls.push(ShiftOp::Remove(ordinal)),
                    _ => {
                        let chunks = rng.random_range(1..4);
                        for chunk in 0..chunks {
                            *next_base += 10;
                            if chunk == 0 {
                                calls.push(ShiftOp::Replace(ordinal, *next_base));
                            } else {
                                calls.push(ShiftOp::Insert(position + chunk, *next_base));
                            }
                            bases.push(*next_base);
                        }
                        position += chunks;
                    }
                }
            }
            if rng.random_range(0..4) == 0 {
                *next_base += 10;
                calls.push(ShiftOp::Insert(position, *next_base));
                bases.push(*next_base);
            }
            if !calls.is_empty() && !bases.is_empty() {
                if rng.random_bool(0.5) {
                    // the final layout must not depend on the call order
                    for i in (1..calls.len()).rev() {
                        calls.swap(i, rng.random_range(0..=i));
                    }
                }
                return (calls, bases);
            }
        }
    }

    /// Runs 1-3 random in-place commits over a random 2-6 group file and,
    /// after each, checks every snapshot committed so far. Returns the
    /// number of `remove_row_group` calls made.
    fn random_update_iteration(seed: u64) -> Result<usize, Box<dyn Error>> {
        use rand::{RngExt, SeedableRng};

        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let group_count = rng.random_range(2..7);
        let mut current: Vec<i32> = (1..=group_count).map(|i| i * 1000).collect();
        let fixture = bloom_fixture_with_bases(&current)?;
        let mut snapshots = vec![(fixture.source_len(), fixture.pm_size, current.clone())];
        let mut next_base = 100_000;
        let mut removes = 0;
        for commit in 0..rng.random_range(1..4) {
            let (calls, bases) = random_update_calls(&mut rng, &current, &mut next_base);
            removes += calls
                .iter()
                .filter(|c| matches!(c, ShiftOp::Remove(_)))
                .count();
            // Keep every call's values alive until end(): Column borrows them.
            let values: Vec<Vec<i32>> = calls
                .iter()
                .map(|c| match c {
                    ShiftOp::Replace(_, base) | ShiftOp::Insert(_, base) => bloom_values(*base),
                    ShiftOp::Remove(_) => vec![],
                })
                .collect();
            let (pq_size, pm_size, _) = snapshots[snapshots.len() - 1];
            let mut old_pq = Vec::new();
            fixture.source.reopen()?.read_to_end(&mut old_pq)?;
            let mut old_pm = Vec::new();
            fixture.pm.reopen()?.read_to_end(&mut old_pm)?;

            let allocator = crate::allocator::TestAllocatorState::new();
            let mut updater = fixture.updater_at(&allocator, pq_size, pm_size)?;
            for (call, v) in calls.iter().zip(&values) {
                match call {
                    ShiftOp::Replace(ordinal, _) => {
                        updater.replace_row_group(&bloom_partition(v), *ordinal, 0)?
                    }
                    ShiftOp::Insert(position, _) => {
                        updater.insert_row_group(&bloom_partition(v), *position, 0)?
                    }
                    ShiftOp::Remove(ordinal) => updater.remove_row_group(*ordinal)?,
                }
            }
            let new_pq_size = updater.end(None)?;
            updater.commit_parquet_meta(false)?;
            drop(updater);

            let mut pq = Vec::new();
            fixture.source.reopen()?.read_to_end(&mut pq)?;
            let mut pm = Vec::new();
            fixture.pm.reopen()?.read_to_end(&mut pm)?;
            let new_pm_size = read_pm_header(&fixture.pm)?;
            let ctx = format!("seed {seed} commit {commit} calls {calls:?} over {current:?}");
            assert_eq!(pq.len() as u64, new_pq_size, "{ctx}");
            assert!(new_pq_size > pq_size, "{ctx}: parquet size must grow");
            assert!(new_pm_size > pm_size, "{ctx}: _pm size must grow");
            // append-only: no committed byte changes, bar the `_pm` header word
            let pq_len = usize::try_from(pq_size)?;
            assert_eq!(&pq[..pq_len], &old_pq[..pq_len], "{ctx}: parquet rewritten");
            let pm_len = usize::try_from(pm_size)?;
            assert_eq!(&pm[8..pm_len], &old_pm[8..pm_len], "{ctx}: _pm rewritten");

            snapshots.push((new_pq_size, new_pm_size, bases.clone()));
            for (k, (snap_pq, snap_pm, snap_bases)) in snapshots.iter().enumerate() {
                if let Err(e) =
                    assert_random_update_snapshot(&pq, &pm, *snap_pq, *snap_pm, snap_bases)
                {
                    return Err(format!("{ctx}, snapshot {k}: {e}").into());
                }
            }
            current = bases;
        }
        Ok(removes)
    }

    /// Randomized cross-check of in-place updates that mix remove, replace
    /// (including MERGE splits) and insert over successive commits, through
    /// the production `ParquetUpdater` and `commit_parquet_meta`. Seeds are
    /// fixed (one per iteration), so a failure names a reproducible seed.
    #[test]
    fn random_remove_replace_insert_keeps_every_snapshot() -> Result<(), Box<dyn Error>> {
        const ITERATIONS: u64 = 300;
        let mut removes = 0;
        for seed in 0..ITERATIONS {
            removes += random_update_iteration(seed)?;
        }
        // guard against a generator that stops exercising remove
        assert!(removes > ITERATIONS as usize, "only {removes} removes");
        Ok(())
    }

    /// A value of the kept-column-top tests for a row below a top: INT NULL in the INT column, and
    /// 0, the value of a NULL, in the narrower BOOLEAN, BYTE, SHORT and CHAR columns.
    const NULL_BELOW_TOP: i64 = i32::MIN as i64;

    /// Columns of the kept-column-top tests: the designated timestamp (id 0), then
    /// BOOLEAN, BYTE, SHORT, CHAR (ids 1..4) and INT (id 5), a type with a NULL sentinel.
    const TOPPED_TAGS: [(i32, &str, ColumnTypeTag); 5] = [
        (1, "o", ColumnTypeTag::Boolean),
        (2, "b", ColumnTypeTag::Byte),
        (3, "s", ColumnTypeTag::Short),
        (4, "c", ColumnTypeTag::Char),
        (5, "i", ColumnTypeTag::Int),
    ];

    /// A column of `row_count` rows whose first `top` rows are its column top; row `r`
    /// past the top holds `value_of(r)` in the width of the type.
    fn topped_column(
        id: i32,
        name: &'static str,
        tag: ColumnTypeTag,
        top: usize,
        row_count: usize,
        value_of: impl Fn(usize) -> i64,
    ) -> Column {
        let size = match tag {
            ColumnTypeTag::Boolean | ColumnTypeTag::Byte => 1,
            ColumnTypeTag::Short | ColumnTypeTag::Char => 2,
            _ => 4,
        };
        let mut data = Vec::with_capacity((row_count - top) * size);
        for row in top..row_count {
            data.extend_from_slice(&value_of(row).to_le_bytes()[..size]);
        }
        let data: &'static [u8] = Box::leak(data.into_boxed_slice());
        Column::from_raw_data(
            id,
            name,
            tag.into_type().code(),
            top as i64,
            row_count,
            data.as_ptr(),
            data.len(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap()
    }

    /// Timestamps `ts` and the five TOPPED_TAGS columns, each with column top `tops[i]`;
    /// row `r` past a top holds `value_of(r)`.
    fn topped_partition(ts: &[i64], tops: [usize; 5], value_of: fn(usize) -> i64) -> Partition {
        let ts: &'static [i64] = Box::leak(ts.to_vec().into_boxed_slice());
        let mut columns = vec![make_designated_ts_with_id(0, "ts", ts)];
        for (i, (id, name, tag)) in TOPPED_TAGS.iter().enumerate() {
            columns.push(topped_column(*id, name, *tag, tops[i], ts.len(), value_of));
        }
        Partition { table: "t".to_string(), columns }
    }

    /// Writes 8 rows (ts 10..80) in row groups of 4 with the given column tops.
    fn write_topped_source(tops: [usize; 5]) -> Result<(NamedTempFile, u64), Box<dyn Error>> {
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_row_group_size(Some(4))
            .finish(topped_partition(
                &[10, 20, 30, 40, 50, 60, 70, 80],
                tops,
                |row| row as i64 + 1,
            ))?;
        let len = src.as_file().metadata()?.len();
        Ok((src, len))
    }

    /// Sets the QDB metadata column tops of the footer to `tops`, as an O3 merge of QuestDB 9.3.3
    /// or older left a file it updated in place: the row groups hold the rows the merge wrote,
    /// the footer the tops of the file before the merge.
    fn with_footer_column_tops(bytes: &[u8], tops: &[usize]) -> Result<Vec<u8>, Box<dyn Error>> {
        use crate::parquet::qdb_metadata::{QdbMeta, QDB_META_KEY};
        let len = bytes.len();
        let meta_len = i32::from_le_bytes(bytes[len - 8..len - 4].try_into()?) as usize;
        let meta_start = len - 8 - meta_len;
        let mut thrift =
            read_metadata_with_size(&mut Cursor::new(bytes), len as u64)?.into_thrift();
        let kv = thrift
            .key_value_metadata
            .as_mut()
            .and_then(|kvs| kvs.iter_mut().find(|kv| kv.key == QDB_META_KEY))
            .expect("qdb meta");
        let mut qdb_meta = QdbMeta::deserialize(kv.value.as_deref().expect("qdb meta value"))?;
        assert_eq!(qdb_meta.schema.len(), tops.len());
        for (col, &top) in qdb_meta.schema.iter_mut().zip(tops) {
            col.column_top = top;
        }
        kv.value = Some(qdb_meta.serialize()?);
        let mut out = bytes[..meta_start].to_vec();
        parquet2::write::end_file(&mut out, &thrift)?;
        Ok(out)
    }

    /// write_topped_source() without chunk statistics: no null count can verify the tops.
    fn write_topped_source_without_statistics(
        tops: [usize; 5],
    ) -> Result<(NamedTempFile, u64), Box<dyn Error>> {
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_row_group_size(Some(4))
            .with_statistics(false)
            .finish(topped_partition(
                &[10, 20, 30, 40, 50, 60, 70, 80],
                tops,
                |row| row as i64 + 1,
            ))?;
        let len = src.as_file().metadata()?.len();
        Ok((src, len))
    }

    /// Rewrites the 8 rows of a source without statistics and with top 6, which runs into
    /// row group 1, and returns the output footer: rows 4, 5 of the BYTE column hold
    /// `byte_rows_4_5`, every other no-sentinel row below the top holds 0.
    fn rewrite_unverified_top(
        byte_rows_4_5: [i64; 2],
    ) -> Result<parquet2::metadata::FileMetaData, Box<dyn Error>> {
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source_without_statistics([6; 5])?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        updater.set_column_top_row_limit(7);
        updater.insert_row_group(
            &topped_partition(&[10, 20, 30, 40], [0; 5], |_| NULL_BELOW_TOP),
            0,
            0,
        )?;
        let mut row_group_1 = topped_partition(&[50, 60, 70, 80], [0; 5], |row| {
            if row < 2 {
                NULL_BELOW_TOP
            } else {
                3
            }
        });
        row_group_1.columns[2] =
            topped_column(2, "b", ColumnTypeTag::Byte, 0, 4, move |row| match row {
                0 | 1 => byte_rows_4_5[row],
                _ => 3,
            });
        updater.insert_row_group(&row_group_1, 1, 4)?;
        updater.end(None)?;
        read_footer(&out)
    }

    /// Opens an updater over `src`: in place when `out` is None, a rewrite into `out` otherwise.
    fn open_topped_updater(
        alloc: &crate::allocator::TestAllocatorState,
        src: &NamedTempFile,
        src_len: u64,
        out: Option<&NamedTempFile>,
    ) -> Result<super::ParquetUpdater, Box<dyn Error>> {
        let (writer, write_file_size) = match out {
            Some(out) => (out.reopen()?, 0),
            None => (src.reopen()?, src_len),
        };
        Ok(super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            writer,
            write_file_size,
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?)
    }

    /// Opens an updater that rewrites `src` into `out` with statistics off, as a rewrite does when
    /// the configuration turns them off: its row groups carry no null count.
    fn open_rewrite_without_statistics(
        alloc: &crate::allocator::TestAllocatorState,
        src: &NamedTempFile,
        src_len: u64,
        out: &NamedTempFile,
    ) -> Result<super::ParquetUpdater, Box<dyn Error>> {
        Ok(super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0,
            None,
            false,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?)
    }

    fn read_footer(
        file: &NamedTempFile,
    ) -> Result<parquet2::metadata::FileMetaData, Box<dyn Error>> {
        let f = file.reopen()?;
        let len = f.metadata()?.len();
        Ok(read_metadata_with_size(&mut &f, len)?)
    }

    /// The column tops of the footer's QDB metadata, in schema order.
    fn footer_column_tops(md: &parquet2::metadata::FileMetaData) -> Vec<usize> {
        use crate::parquet::qdb_metadata::{QdbMeta, QDB_META_KEY};
        let raw = md
            .key_value_metadata
            .as_ref()
            .and_then(|kvs| kvs.iter().find(|kv| kv.key == QDB_META_KEY))
            .and_then(|kv| kv.value.as_ref())
            .expect("qdb meta");
        QdbMeta::deserialize(raw)
            .unwrap()
            .schema
            .iter()
            .map(|c| c.column_top)
            .collect()
    }

    fn chunk_statistics(
        md: &parquet2::metadata::FileMetaData,
        rg: usize,
        col: usize,
    ) -> parquet_format_safe::Statistics {
        md.row_groups[rg].columns()[col]
            .column_chunk()
            .meta_data
            .as_ref()
            .and_then(|m| m.statistics.clone())
            .expect("chunk statistics")
    }

    /// null_count of the BOOLEAN, BYTE, SHORT, CHAR and INT chunks of row group `rg`.
    fn topped_null_counts(md: &parquet2::metadata::FileMetaData, rg: usize) -> Vec<i64> {
        (1..=5)
            .map(|col| chunk_statistics(md, rg, col).null_count.unwrap())
            .collect()
    }

    /// Appends one row group after the 8 rows of a source with top 2 and returns the
    /// footer tops; `limit` None leaves the updater's default.
    fn append_with_limit(limit: Option<usize>) -> Result<Vec<usize>, Box<dyn Error>> {
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([2; 5])?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, None)?;
        if let Some(limit) = limit {
            updater.set_column_top_row_limit(limit);
        }
        updater.insert_row_group(&topped_partition(&[90], [0; 5], |_| 9), 2, 8)?;
        updater.end(None)?;
        let md = read_footer(&src)?;
        // the appended row group starts past the limit: no NULLs
        assert_eq!(topped_null_counts(&md, 2), vec![0; 5]);
        Ok(footer_column_tops(&md))
    }

    #[test]
    fn end_keeps_column_top_below_limit() -> Result<(), Box<dyn Error>> {
        assert_eq!(append_with_limit(Some(3))?, vec![0, 2, 2, 2, 2, 2]);
        Ok(())
    }

    #[test]
    fn end_zeroes_column_top_at_limit() -> Result<(), Box<dyn Error>> {
        assert_eq!(append_with_limit(Some(2))?, vec![0; 6]);
        Ok(())
    }

    #[test]
    fn end_keeps_all_tops_with_max_limit() -> Result<(), Box<dyn Error>> {
        assert_eq!(append_with_limit(Some(usize::MAX))?, vec![0, 2, 2, 2, 2, 2]);
        Ok(())
    }

    #[test]
    fn default_limit_zeroes_tops() -> Result<(), Box<dyn Error>> {
        assert_eq!(append_with_limit(None)?, vec![0; 6]);
        Ok(())
    }

    #[test]
    fn target_schema_tops_follow_old_tops_by_column_id() -> Result<(), Box<dyn Error>> {
        // the target schema moves INT (id 5, top 4) first and adds INT id 9, absent from
        // the old file: its top is the old row count
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([2, 2, 2, 2, 4])?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        updater.set_column_top_row_limit(usize::MAX);
        let source = topped_partition(&[0], [0; 5], |_| 0);
        let mut target_columns = vec![source.columns[0], source.columns[5]];
        target_columns.extend_from_slice(&source.columns[1..5]);
        target_columns.push(make_column_with_id(
            9,
            "n",
            ColumnTypeTag::Int.into_type(),
            &[0i32],
        ));
        updater
            .set_target_schema(&Partition { table: "t".to_string(), columns: target_columns })?;
        let null_columns = [(6, ColumnTypeTag::Int.into_type())];
        updater.copy_row_group_with_null_columns(0, &null_columns)?;
        updater.copy_row_group_with_null_columns(1, &null_columns)?;
        updater.end(None)?;
        assert_eq!(
            footer_column_tops(&read_footer(&out)?),
            vec![0, 4, 2, 2, 2, 2, 8]
        );
        Ok(())
    }

    #[test]
    fn target_schema_absent_column_top_is_old_row_count() -> Result<(), Box<dyn Error>> {
        // a limit at the old row count keeps the tops below it, not the absent column's
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([2; 5])?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        updater.set_column_top_row_limit(8);
        let mut target = topped_partition(&[0], [0; 5], |_| 0);
        target.columns.push(make_column_with_id(
            9,
            "n",
            ColumnTypeTag::Byte.into_type(),
            &[0i8],
        ));
        updater.set_target_schema(&target)?;
        let null_columns = [(6, ColumnTypeTag::Byte.into_type())];
        updater.copy_row_group_with_null_columns(0, &null_columns)?;
        updater.copy_row_group_with_null_columns(1, &null_columns)?;
        updater.end(None)?;
        assert_eq!(
            footer_column_tops(&read_footer(&out)?),
            vec![0, 2, 2, 2, 2, 2, 0]
        );
        Ok(())
    }

    #[test]
    fn replace_row_group_encodes_kept_top_as_nulls() -> Result<(), Box<dyn Error>> {
        // a merge after the top in row group 0: rows 0..2 keep their place (limit 3). The
        // merged rows 0, 1 of BOOLEAN, BYTE, SHORT and CHAR hold 0, of INT a real 100.
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([2; 5])?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, None)?;
        updater.set_column_top_row_limit(3);
        let merged = topped_partition(&[10, 20, 30, 35, 40], [0; 5], |row| match row {
            0 | 1 => 100,
            row => 5 + row as i64,
        });
        let mut merged = merged;
        for col in merged.columns.iter_mut().skip(1).take(4) {
            // the no-sentinel columns of the merged rows below the top hold 0
            let mut data = col.primary_data.to_vec();
            let size = data.len() / 5;
            data[..2 * size].fill(0);
            col.primary_data = Box::leak(data.into_boxed_slice());
        }
        updater.replace_row_group(&merged, 0, 0)?;
        updater.end(None)?;
        let md = read_footer(&src)?;
        // INT counts no NULL below its top: the value shows the top stale, and it ends
        assert_eq!(footer_column_tops(&md), vec![0, 2, 2, 2, 2, 0]);
        // replace() appends the new row group and puts it first in the footer
        assert_eq!(md.row_groups[0].num_rows(), 5);
        assert_eq!(topped_null_counts(&md, 0), vec![2, 2, 2, 2, 0]);
        // the BYTE values after the top are unchanged: 7, 8, 9
        let byte_stats = chunk_statistics(&md, 0, 2);
        assert_eq!(byte_stats.min_value, Some(7i32.to_le_bytes().to_vec()));
        assert_eq!(byte_stats.max_value, Some(9i32.to_le_bytes().to_vec()));
        // INT keeps its real values: the top applies to no-sentinel types only
        let int_stats = chunk_statistics(&md, 0, 5);
        assert_eq!(int_stats.max_value, Some(100i32.to_le_bytes().to_vec()));
        Ok(())
    }

    /// Updates in place, under limit `limit`, the 8 rows of a source whose columns hold NULLs below
    /// `null_tops` and whose footer gives the tops `footer_tops` (see with_footer_column_tops()).
    /// With `rg`, re-encodes that row group from the rows it holds, as a merge that replaces them
    /// with identical rows passes them: 0 below a top in a BOOLEAN, BYTE, SHORT or CHAR column,
    /// INT NULL in the INT column. Returns what is_row_group_rewrite_unchanged() answers for `rg`
    /// before the write, true without `rg`, then the footer tops and the null counts of the
    /// BOOLEAN, BYTE, SHORT and INT chunks of both row groups, by row group. CHAR reads a NULL and
    /// a 0 alike, and the re-encode writes the rows below an ended top as 0.
    #[allow(clippy::type_complexity)]
    fn update_topped_source(
        null_tops: [usize; 5],
        footer_tops: [usize; 5],
        limit: usize,
        rg: Option<usize>,
    ) -> Result<(bool, Vec<usize>, Vec<Vec<i64>>), Box<dyn Error>> {
        let alloc = crate::allocator::TestAllocatorState::new();
        let (written, _) = write_topped_source(null_tops)?;
        let mut tops = vec![0];
        tops.extend_from_slice(&footer_tops);
        let bytes = with_footer_column_tops(&std::fs::read(written.path())?, &tops)?;
        let src = NamedTempFile::new()?;
        std::fs::write(src.path(), &bytes)?;
        let mut updater = open_topped_updater(&alloc, &src, bytes.len() as u64, None)?;
        updater.set_column_top_row_limit(limit);
        let mut is_unchanged = true;
        if let Some(rg) = rg {
            let row_lo = rg * 4;
            is_unchanged = updater.is_row_group_rewrite_unchanged(rg, rg, row_lo)?;
            let ts: Vec<i64> = (row_lo..row_lo + 4)
                .map(|row| (row as i64 + 1) * 10)
                .collect();
            let mut columns = vec![make_designated_ts_with_id(
                0,
                "ts",
                Box::leak(ts.into_boxed_slice()),
            )];
            for (i, &(id, name, tag)) in TOPPED_TAGS.iter().enumerate() {
                let null_top = null_tops[i];
                columns.push(topped_column(id, name, tag, 0, 4, move |row| {
                    if row_lo + row < null_top {
                        NULL_BELOW_TOP
                    } else {
                        (row_lo + row) as i64 + 1
                    }
                }));
            }
            let rows = Partition { table: "t".to_string(), columns };
            updater.replace_row_group(&rows, rg as i32, row_lo)?;
        }
        updater.end(None)?;
        let md = read_footer(&src)?;
        let null_counts = (0..2)
            .map(|rg| {
                let mut counts = topped_null_counts(&md, rg);
                // CHAR
                counts.remove(3);
                counts
            })
            .collect();
        Ok((is_unchanged, footer_column_tops(&md), null_counts))
    }

    #[test]
    fn row_group_rewrite_unchanged_iff_rewrite_keeps_nulls_and_tops() -> Result<(), Box<dyn Error>>
    {
        // Every top and limit of the 8 rows in row groups of 4: a top that the footer gives and the
        // NULLs hold, one footer top that QuestDB 9.3.3 left stale over values (see
        // top_contradicted_by_null_counts_ends) or below NULLs, and tops that differ by column.
        // The answer matches what the re-encode does to the null counts and the footer tops.
        let mut unchanged_count = 0;
        let mut changed_count = 0;
        for top in 0..=8 {
            let cases = [
                ([top; 5], [top; 5]),
                ([0; 5], [top; 5]),
                ([top; 5], [top / 2; 5]),
                (
                    [top, 8 - top, top / 2, top, 8 - top],
                    [top, 8 - top, top / 2, top, 8 - top],
                ),
            ];
            for (null_tops, footer_tops) in cases {
                for limit in 0..=8 {
                    let (_, stored_tops, stored_null_counts) =
                        update_topped_source(null_tops, footer_tops, limit, None)?;
                    for rg in 0..2 {
                        let (is_unchanged, tops, null_counts) =
                            update_topped_source(null_tops, footer_tops, limit, Some(rg))?;
                        let is_rewrite_unchanged =
                            tops == stored_tops && null_counts == stored_null_counts;
                        assert_eq!(
                            is_unchanged, is_rewrite_unchanged,
                            "null tops {null_tops:?}, footer tops {footer_tops:?}, limit {limit}, rg {rg}"
                        );
                        if is_unchanged {
                            unchanged_count += 1;
                        } else {
                            changed_count += 1;
                        }
                    }
                }
            }
        }
        // both answers occur
        assert!(unchanged_count > 0 && changed_count > 0);
        Ok(())
    }

    #[test]
    fn row_group_rewrite_unchanged_keeps_null_rows_of_kept_top() -> Result<(), Box<dyn Error>> {
        // top 2, the merge after row 2 (limit 3): the rows 0, 1 of row group 0 stay NULL in a
        // re-encode, the INT NULLs count as many rows as its top covers
        let (is_unchanged, _, _) = update_topped_source([2; 5], [2; 5], 3, Some(0))?;
        assert!(is_unchanged);
        // the limit at the top ends it: the re-encode writes 0 over rows 0, 1
        let (is_unchanged, tops, null_counts) = update_topped_source([2; 5], [2; 5], 2, Some(0))?;
        assert!(!is_unchanged);
        assert_eq!(tops, vec![0; 6]);
        assert_eq!(null_counts[0], vec![0, 0, 0, 2]);
        // top 6 runs into row group 1 and stays (limit 7): its rows 4, 5 stay NULL
        let (is_unchanged, _, _) = update_topped_source([6; 5], [6; 5], 7, Some(1))?;
        assert!(is_unchanged);
        Ok(())
    }

    #[test]
    fn row_group_rewrite_unchanged_rejects_unverified_top() -> Result<(), Box<dyn Error>> {
        // without statistics no null count verifies the top: with_kept_column_tops() keeps it
        // only over the rows that the re-encode finds 0
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source_without_statistics([2; 5])?;
        let updater = {
            let mut updater = open_topped_updater(&alloc, &src, src_len, None)?;
            updater.set_column_top_row_limit(3);
            updater
        };
        assert!(!updater.is_row_group_rewrite_unchanged(0, 0, 0)?);
        // row group 1 has no top rows, but no null count shows that it holds no NULL either
        assert!(!updater.is_row_group_rewrite_unchanged(1, 1, 4)?);
        Ok(())
    }

    #[test]
    fn row_group_rewrite_unchanged_skips_columns_the_output_drops() -> Result<(), Box<dyn Error>> {
        // BYTE has top 6, which limit 3 ends: a re-encode writes 0 over the NULLs of row group 0. A rewrite whose
        // target schema drops BYTE writes no chunk of it
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([2, 6, 2, 2, 2])?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        updater.set_column_top_row_limit(3);
        assert!(!updater.is_row_group_rewrite_unchanged(0, 0, 0)?);
        let mut columns = vec![make_designated_ts_with_id(0, "ts", &[10])];
        for &(id, name, tag) in TOPPED_TAGS.iter().filter(|(id, _, _)| *id != 2) {
            columns.push(topped_column(id, name, tag, 0, 1, |_| 0));
        }
        updater.set_target_schema(&Partition { table: "t".to_string(), columns })?;
        assert!(updater.is_row_group_rewrite_unchanged(0, 0, 0)?);
        Ok(())
    }

    #[test]
    fn row_group_rewrite_unchanged_rejects_column_without_column_id() -> Result<(), Box<dyn Error>>
    {
        // a file whose BYTE column carries no column id: no top of the update describes it
        let alloc = crate::allocator::TestAllocatorState::new();
        let (written, _) = write_topped_source([0; 5])?;
        let bytes = std::fs::read(written.path())?;
        let len = bytes.len();
        let meta_len = i32::from_le_bytes(bytes[len - 8..len - 4].try_into()?) as usize;
        let mut thrift =
            read_metadata_with_size(&mut Cursor::new(&bytes), len as u64)?.into_thrift();
        let byte_idx = thrift
            .schema
            .iter()
            .skip(1)
            .position(|element| element.name == "b")
            .expect("BYTE column");
        thrift.schema[byte_idx + 1].field_id = None;
        if let Some(kvs) = thrift.key_value_metadata.as_mut() {
            if let Some(kv) = kvs.iter_mut().find(|kv| kv.key == QDB_META_KEY) {
                if let Some(val) = kv.value.as_ref() {
                    let mut qdb_meta = QdbMeta::deserialize(val)?;
                    qdb_meta.schema[byte_idx].id = None;
                    kv.value = Some(qdb_meta.serialize()?);
                }
            }
        }
        let mut stripped = bytes[..len - 8 - meta_len].to_vec();
        parquet2::write::end_file(&mut stripped, &thrift)?;
        let src = NamedTempFile::new()?;
        std::fs::write(src.path(), &stripped)?;
        let mut updater = open_topped_updater(&alloc, &src, stripped.len() as u64, None)?;
        updater.set_column_top_row_limit(3);
        assert!(!updater.is_row_group_rewrite_unchanged(0, 0, 0)?);
        Ok(())
    }

    #[test]
    fn row_group_rewrite_unchanged_rejects_row_groups_out_of_range() -> Result<(), Box<dyn Error>> {
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([2; 5])?;
        let updater = open_topped_updater(&alloc, &src, src_len, None)?;
        for (rg_lo, rg_hi) in [(2, 2), (1, 0), (0, 2)] {
            let err = updater
                .is_row_group_rewrite_unchanged(rg_lo, rg_hi, 0)
                .expect_err("out of range");
            assert!(err.to_string().contains("out of range"), "{err}");
        }
        // a run of both row groups, from row 0: top 2 is kept below limit 3
        let mut updater = updater;
        updater.set_column_top_row_limit(3);
        assert!(updater.is_row_group_rewrite_unchanged(0, 1, 0)?);
        Ok(())
    }

    #[test]
    fn insert_row_group_in_place_encodes_kept_top_as_nulls() -> Result<(), Box<dyn Error>> {
        // top 6 runs into row group 1; the merge splits rows 0..6 into a replaced row group
        // of 4 rows and an inserted one from row 4: the inserted chunk starts with 2 NULLs
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([6; 5])?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, None)?;
        updater.set_column_top_row_limit(7);
        updater.replace_row_group(
            &topped_partition(&[10, 20, 30, 40], [0; 5], |_| NULL_BELOW_TOP),
            0,
            0,
        )?;
        updater.insert_row_group(
            &topped_partition(&[50, 60, 70], [0; 5], |row| {
                if row < 2 {
                    NULL_BELOW_TOP
                } else {
                    3
                }
            }),
            1,
            4,
        )?;
        updater.end(None)?;
        let md = read_footer(&src)?;
        assert_eq!(footer_column_tops(&md), vec![0, 6, 6, 6, 6, 6]);
        assert_eq!(topped_null_counts(&md, 0), vec![4, 4, 4, 4, 4]);
        assert_eq!(topped_null_counts(&md, 1), vec![2, 2, 2, 2, 2]);
        Ok(())
    }

    #[test]
    fn insert_row_group_rewrite_uses_row_offset() -> Result<(), Box<dyn Error>> {
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([2; 5])?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        updater.set_column_top_row_limit(3);
        updater.insert_row_group(
            &topped_partition(&[10, 20, 30, 35], [0; 5], |row| {
                if row < 2 {
                    NULL_BELOW_TOP
                } else {
                    1
                }
            }),
            0,
            0,
        )?;
        updater.copy_row_group(1)?;
        updater.insert_row_group(&topped_partition(&[90, 95], [0; 5], |_| 1), 2, 8)?;
        updater.end(None)?;
        let md = read_footer(&out)?;
        assert_eq!(footer_column_tops(&md), vec![0, 2, 2, 2, 2, 2]);
        assert_eq!(topped_null_counts(&md, 0), vec![2, 2, 2, 2, 2]);
        assert_eq!(topped_null_counts(&md, 2), vec![0; 5]);
        Ok(())
    }

    #[test]
    fn top_contradicted_by_null_counts_ends() -> Result<(), Box<dyn Error>> {
        // a QuestDB 9.3.3 merge wrote both row groups from row 0 and kept the old footer tops of 2:
        // the chunks count no NULL below them. Every top ends: those of the no-sentinel columns by
        // the null counts of the source, INT's by the count of the row group the rewrite encodes.
        // The values the merge gave rows 0 and 1 stay.
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, _) = write_topped_source([0; 5])?;
        let stale = with_footer_column_tops(&std::fs::read(src.path())?, &[0, 2, 2, 2, 2, 2])?;
        let src = NamedTempFile::new()?;
        std::fs::write(src.path(), &stale)?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, stale.len() as u64, Some(&out))?;
        updater.set_column_top_row_limit(3);
        updater.insert_row_group(
            &topped_partition(&[10, 20, 30, 40], [0; 5], |row| row as i64 + 1),
            0,
            0,
        )?;
        updater.copy_row_group(1)?;
        updater.end(None)?;
        let md = read_footer(&out)?;
        assert_eq!(footer_column_tops(&md), vec![0; 6]);
        assert_eq!(topped_null_counts(&md, 0), vec![0; 5]);
        let byte_stats = chunk_statistics(&md, 0, 2);
        assert_eq!(byte_stats.min_value, Some(1i32.to_le_bytes().to_vec()));
        Ok(())
    }

    /// The rows of the stale INT top tests: as QuestDB 9.3.3 left a merge into a top of 4, rows
    /// 0, 1, 3 and 4 are NULL and row 2 holds the value the merge wrote, 4 NULLs that the counts
    /// cannot tell from the top. The no-sentinel columns hold the same values, with no top.
    fn stale_int_top_value(row: usize) -> i64 {
        match row {
            0 | 1 | 3 | 4 => NULL_BELOW_TOP,
            2 => 555,
            row => row as i64 + 1,
        }
    }

    /// Writes the 8 rows of stale_int_top_value() in one row group, with footer INT top 4.
    fn write_stale_int_top_source(
        is_statistics: bool,
    ) -> Result<(NamedTempFile, u64), Box<dyn Error>> {
        let written = NamedTempFile::new()?;
        ParquetWriter::new(written.reopen()?)
            .with_row_group_size(Some(8))
            .with_statistics(is_statistics)
            .finish(topped_partition(
                &[10, 20, 30, 40, 50, 60, 70, 80],
                [0; 5],
                stale_int_top_value,
            ))?;
        let stale = with_footer_column_tops(&std::fs::read(written.path())?, &[0, 0, 0, 0, 0, 4])?;
        let src = NamedTempFile::new()?;
        std::fs::write(src.path(), &stale)?;
        Ok((src, stale.len() as u64))
    }

    #[test]
    fn kept_top_of_type_with_null_sentinel_ends_at_row_group_holding_a_value(
    ) -> Result<(), Box<dyn Error>> {
        // the merge keeps rows 0..6 in place and splits them at row 4: row group 0 lies wholly
        // below the stale top, counts 3 NULLs in 4 rows, and so shows the value below the top.
        // The top ends, as the footer decoder would otherwise skip row group 0 whole.
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_stale_int_top_source(true)?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        updater.set_column_top_row_limit(6);
        updater.insert_row_group(
            &topped_partition(&[10, 20, 30, 40], [0; 5], stale_int_top_value),
            0,
            0,
        )?;
        updater.insert_row_group(
            &topped_partition(&[50, 60, 65, 70, 80], [0; 5], |row| {
                stale_int_top_value(row + 4)
            }),
            1,
            4,
        )?;
        updater.end(None)?;
        let md = read_footer(&out)?;
        assert_eq!(footer_column_tops(&md), vec![0; 6]);
        assert_eq!(topped_null_counts(&md, 0)[4], 3);
        let int_stats = chunk_statistics(&md, 0, 5);
        assert_eq!(int_stats.max_value, Some(555i32.to_le_bytes().to_vec()));
        Ok(())
    }

    #[test]
    fn kept_top_of_type_with_null_sentinel_holds_over_row_group_it_ends_in(
    ) -> Result<(), Box<dyn Error>> {
        // the merge keeps the row group whole: its 4 NULLs cover the 4 rows below the top, which
        // the counts cannot verify. The top stays; the decoder reads the row group through its
        // definition levels, and a reader that turns the top into one of a type without a NULL
        // sentinel checks its rows.
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_stale_int_top_source(true)?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        updater.set_column_top_row_limit(6);
        updater.insert_row_group(
            &topped_partition(&[10, 20, 30, 40, 50, 60, 65, 70, 80], [0; 5], |row| {
                if row < 6 {
                    stale_int_top_value(row)
                } else {
                    stale_int_top_value(row - 1)
                }
            }),
            0,
            0,
        )?;
        updater.end(None)?;
        let md = read_footer(&out)?;
        assert_eq!(footer_column_tops(&md), vec![0, 0, 0, 0, 0, 4]);
        assert_eq!(topped_null_counts(&md, 0)[4], 4);
        Ok(())
    }

    #[test]
    fn kept_top_of_type_with_null_sentinel_keeps_no_row_group_it_cannot_count(
    ) -> Result<(), Box<dyn Error>> {
        // a rewrite with statistics off writes no null count: row group 0, wholly below the top,
        // cannot show its rows NULL, and the top keeps none of its rows. An in-place update
        // writes statistics: the designated timestamp of the source has them.
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_stale_int_top_source(false)?;
        let out = NamedTempFile::new()?;
        let mut updater = open_rewrite_without_statistics(&alloc, &src, src_len, &out)?;
        updater.set_column_top_row_limit(6);
        updater.insert_row_group(
            &topped_partition(&[10, 20, 30, 40], [0; 5], |row| match row {
                2 => NULL_BELOW_TOP,
                row => stale_int_top_value(row),
            }),
            0,
            0,
        )?;
        updater.insert_row_group(
            &topped_partition(&[50, 60, 65, 70, 80], [0; 5], |row| {
                stale_int_top_value(row + 4)
            }),
            1,
            4,
        )?;
        updater.end(None)?;
        let md = read_footer(&out)?;
        assert!(md.row_groups[0].columns()[5]
            .metadata()
            .statistics
            .is_none());
        // even a row group of NULLs: nothing tells them from values
        assert_eq!(footer_column_tops(&md), vec![0; 6]);
        Ok(())
    }

    #[test]
    fn kept_top_of_type_with_null_sentinel_holds_without_count_over_row_group_it_ends_in(
    ) -> Result<(), Box<dyn Error>> {
        // statistics off and the row group kept whole: the top ends in it, and the decoder reads
        // its rows through their definition levels, so the top stays
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_stale_int_top_source(false)?;
        let out = NamedTempFile::new()?;
        let mut updater = open_rewrite_without_statistics(&alloc, &src, src_len, &out)?;
        updater.set_column_top_row_limit(6);
        updater.insert_row_group(
            &topped_partition(&[10, 20, 30, 40, 50, 60, 65, 70, 80], [0; 5], |row| {
                if row < 6 {
                    stale_int_top_value(row)
                } else {
                    stale_int_top_value(row - 1)
                }
            }),
            0,
            0,
        )?;
        updater.end(None)?;
        let md = read_footer(&out)?;
        assert!(md.row_groups[0].columns()[5]
            .metadata()
            .statistics
            .is_none());
        assert_eq!(footer_column_tops(&md), vec![0, 0, 0, 0, 0, 4]);
        Ok(())
    }

    #[test]
    fn kept_top_of_type_with_null_sentinel_holds_over_row_groups_counting_nulls(
    ) -> Result<(), Box<dyn Error>> {
        // a top that holds, over rows 0..4 of a row group of 8, which the counts cannot verify.
        // The split at row 4 leaves row group 0 wholly below the top, and its null count shows
        // all its rows NULL
        let alloc = crate::allocator::TestAllocatorState::new();
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_row_group_size(Some(8))
            .finish(topped_partition(
                &[10, 20, 30, 40, 50, 60, 70, 80],
                [0, 0, 0, 0, 4],
                |row| row as i64 + 1,
            ))?;
        let src_len = src.as_file().metadata()?.len();
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        assert!(updater.unverified_column_tops.contains(&5));
        updater.set_column_top_row_limit(6);
        updater.insert_row_group(
            &topped_partition(&[10, 20, 30, 40], [0; 5], |_| NULL_BELOW_TOP),
            0,
            0,
        )?;
        updater.insert_row_group(
            &topped_partition(&[50, 60, 65, 70, 80], [0; 5], |row| row as i64 + 5),
            1,
            4,
        )?;
        updater.end(None)?;
        let md = read_footer(&out)?;
        assert_eq!(footer_column_tops(&md), vec![0, 0, 0, 0, 0, 4]);
        assert_eq!(topped_null_counts(&md, 0)[4], 4);
        Ok(())
    }

    #[test]
    fn unverified_top_holds_over_rows_of_zero() -> Result<(), Box<dyn Error>> {
        // no null count verifies the tops, the rows below them hold 0: every top holds
        let md = rewrite_unverified_top([0, 0])?;
        assert_eq!(footer_column_tops(&md), vec![0, 6, 6, 6, 6, 6]);
        assert_eq!(topped_null_counts(&md, 0), vec![4, 4, 4, 4, 4]);
        assert_eq!(topped_null_counts(&md, 1), vec![2, 2, 2, 2, 2]);
        Ok(())
    }

    #[test]
    fn unverified_top_ends_at_row_group_with_value_below_it() -> Result<(), Box<dyn Error>> {
        // BYTE row 5 holds 9 below the top of 6, as a QuestDB 9.3.3 merge leaves it: the
        // BYTE column keeps its top up to row group 1, which holds its rows as values
        let md = rewrite_unverified_top([0, 9])?;
        assert_eq!(footer_column_tops(&md), vec![0, 6, 4, 6, 6, 6]);
        assert_eq!(topped_null_counts(&md, 0), vec![4, 4, 4, 4, 4]);
        assert_eq!(topped_null_counts(&md, 1), vec![2, 0, 2, 2, 2]);
        let byte_stats = chunk_statistics(&md, 1, 2);
        assert_eq!(byte_stats.min_value, Some(0i32.to_le_bytes().to_vec()));
        assert_eq!(byte_stats.max_value, Some(9i32.to_le_bytes().to_vec()));
        Ok(())
    }

    #[test]
    fn rewrite_row_group_columns_keeps_top_of_retyped_column() -> Result<(), Box<dyn Error>> {
        // the hybrid rewrite re-encodes BYTE only; its row groups start where the source
        // ones do, so the top (6) covers row group 0 and rows 4, 5 of row group 1
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([6; 5])?;
        let out = NamedTempFile::new()?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, Some(&out))?;
        updater.set_column_top_row_limit(usize::MAX);
        updater.set_target_schema(&topped_partition(&[0], [0; 5], |_| 0))?;
        for (rg, values) in [[0i8, 0, 0, 0], [0, 0, 7, 8]].iter().enumerate() {
            let byte = make_column_with_id(2, "b", ColumnTypeTag::Byte.into_type(), values);
            updater.rewrite_row_group_columns(
                rg as i32,
                &Partition { table: "t".to_string(), columns: vec![byte] },
            )?;
        }
        // the kept top adds no encoded chunk
        assert_eq!(updater.hybrid_encoded_column_chunks, 2);
        updater.end(None)?;
        let md = read_footer(&out)?;
        assert_eq!(footer_column_tops(&md), vec![0, 6, 6, 6, 6, 6]);
        assert_eq!(chunk_statistics(&md, 0, 2).null_count, Some(4));
        assert_eq!(chunk_statistics(&md, 1, 2).null_count, Some(2));
        assert_eq!(
            chunk_statistics(&md, 1, 2).min_value,
            Some(7i32.to_le_bytes().to_vec())
        );
        Ok(())
    }

    #[test]
    fn with_kept_column_tops_borrows_when_no_column_needs_a_top() -> Result<(), Box<dyn Error>> {
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([6; 5])?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, None)?;
        updater.set_column_top_row_limit(7);
        let partition = topped_partition(&[10, 20, 30, 40], [0; 5], |row| row as i64);
        // at or past the limit, or past the kept top: no copy
        assert!(updater.with_kept_column_tops(&partition, 7)?.is_none());
        assert!(updater.with_kept_column_tops(&partition, 6)?.is_none());
        // a type with a NULL sentinel: no copy
        let int_only = Partition {
            table: "t".to_string(),
            columns: vec![partition.columns[5]],
        };
        assert!(updater.with_kept_column_tops(&int_only, 0)?.is_none());

        // row group from row 4: rows 4, 5 of the top; a column that already has a top of
        // 1 skips one more value
        let mut partition = partition;
        partition.columns[2] = topped_column(2, "b", ColumnTypeTag::Byte, 1, 4, |row| row as i64);
        let topped = updater
            .with_kept_column_tops(&partition, 4)?
            .expect("a copy");
        for (i, col) in topped.columns.iter().enumerate() {
            let expected_top = if (1..=4).contains(&i) { 2 } else { 0 };
            assert_eq!(col.column_top, expected_top, "column {i}");
        }
        assert_eq!(topped.columns[2].primary_data, &[2u8, 3]);
        assert_eq!(topped.columns[3].primary_data, &[2u8, 0, 3, 0]);
        assert_eq!(topped.columns[5].primary_data.len(), 16);
        Ok(())
    }

    #[test]
    fn with_kept_column_tops_rejects_short_data() -> Result<(), Box<dyn Error>> {
        let alloc = crate::allocator::TestAllocatorState::new();
        let (src, src_len) = write_topped_source([6; 5])?;
        let mut updater = open_topped_updater(&alloc, &src, src_len, None)?;
        updater.set_column_top_row_limit(7);
        let mut byte = make_column_with_id(2, "b", ColumnTypeTag::Byte.into_type(), &[1i8]);
        byte.row_count = 4;
        let Err(err) = updater.with_kept_column_tops(
            &Partition { table: "t".to_string(), columns: vec![byte] },
            0,
        ) else {
            panic!("expected an error");
        };
        assert!(
            err.to_string()
                .contains("column b has 1 bytes, fewer than its top of 4 rows"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    /// The schema of the QDB metadata tests: ts (id 0), VARCHAR ids 3, 5, 7 and INT id 9.
    fn qdb_meta_source_schema() -> Result<super::SchemaDescriptor, Box<dyn Error>> {
        let empty_column = |id: i32, name: &'static str, tag: ColumnTypeTag| {
            Column::from_raw_data(
                id,
                name,
                tag.into_type().code(),
                0,
                0,
                null(),
                0,
                null(),
                0,
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap()
        };
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &[]),
                empty_column(3, "ascii_vc", ColumnTypeTag::Varchar),
                empty_column(5, "utf8_vc", ColumnTypeTag::Varchar),
                empty_column(7, "unknown_vc", ColumnTypeTag::Varchar),
                empty_column(9, "i", ColumnTypeTag::Int),
            ],
        };
        Ok(to_parquet_schema(&partition, false, -1, SeqTxn::UNSET)?.0)
    }

    /// Writes a zero-row file of `schema` whose footer carries `qdb_meta_value` under the
    /// QDB metadata key, or no key-value metadata when it is None.
    fn write_qdb_meta_source(
        schema: super::SchemaDescriptor,
        qdb_meta_value: Option<String>,
    ) -> Result<(NamedTempFile, u64), Box<dyn Error>> {
        use crate::parquet::qdb_metadata::QDB_META_KEY;

        let src = NamedTempFile::new()?;
        let mut pf = ParquetFile::with_sorting_columns(
            src.reopen()?,
            schema,
            write::WriteOptions {
                write_statistics: true,
                version: Version::V1,
                bloom_filter_fpp: DEFAULT_BLOOM_FILTER_FPP,
            },
            Some("test".to_string()),
            None,
        );
        pf.end(qdb_meta_value.map(|value| {
            vec![parquet2::metadata::KeyValue { key: QDB_META_KEY.to_string(), value: Some(value) }]
        }))?;
        let src_len = src.as_file().metadata()?.len();
        Ok((src, src_len))
    }

    /// The updater seeds its per-column state of the old file from the QDB metadata
    /// of the source footer, keyed by column id.
    #[test]
    fn new_seeds_old_column_state_from_source_qdb_meta() -> Result<(), Box<dyn Error>> {
        use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol};
        use std::collections::HashMap;

        let meta_col = |id: Option<i32>,
                        tag: ColumnTypeTag,
                        column_top: usize,
                        ascii: Option<bool>| QdbMetaCol {
            column_type: tag.into_type(),
            column_top,
            format: None,
            ascii,
            id,
        };
        let mut qdb_meta = QdbMeta::new(5);
        qdb_meta.unused_bytes = 1_234;
        qdb_meta
            .schema
            .push(meta_col(Some(0), ColumnTypeTag::Timestamp, 0, None));
        qdb_meta
            .schema
            .push(meta_col(Some(3), ColumnTypeTag::Varchar, 2, Some(true)));
        qdb_meta
            .schema
            .push(meta_col(Some(5), ColumnTypeTag::Varchar, 0, Some(false)));
        qdb_meta
            .schema
            .push(meta_col(Some(7), ColumnTypeTag::Varchar, 4, None));
        qdb_meta
            .schema
            .push(meta_col(Some(9), ColumnTypeTag::Int, 6, None));
        let (src, src_len) =
            write_qdb_meta_source(qdb_meta_source_schema()?, Some(qdb_meta.serialize()?))?;

        let alloc = crate::allocator::TestAllocatorState::new();
        let rewrite_out = NamedTempFile::new()?;
        // in place the updater continues the footer's unused bytes; a rewrite starts a new file
        for (out, expected_unused_bytes) in [(None, 1_234u64), (Some(&rewrite_out), 0)] {
            let updater = open_topped_updater(&alloc, &src, src_len, out)?;
            // VARCHAR only: Some(true) is all ASCII, Some(false) and None are not
            assert_eq!(
                updater
                    .varchar_all_ascii
                    .into_iter()
                    .collect::<HashMap<_, _>>(),
                HashMap::from([(3, true), (5, false), (7, false)])
            );
            assert_eq!(
                updater
                    .old_column_tops
                    .into_iter()
                    .collect::<HashMap<_, _>>(),
                HashMap::from([(0, 0), (3, 2), (5, 0), (7, 4), (9, 6)])
            );
            assert_eq!(updater.accumulated_unused_bytes, expected_unused_bytes);
        }

        // a parquet schema without field ids (not written by QuestDB): the maps are keyed by
        // field_id, so no column is seeded
        let no_id_field = |name: &str, physical_type, repetition| {
            super::ParquetType::try_from_primitive(
                name.to_string(),
                physical_type,
                repetition,
                None,
                None,
                None,
            )
        };
        let no_id_schema = super::SchemaDescriptor::new(
            "t".to_string(),
            vec![
                no_id_field(
                    "ts",
                    parquet2::schema::types::PhysicalType::Int64,
                    super::Repetition::Required,
                )?,
                no_id_field(
                    "vc",
                    parquet2::schema::types::PhysicalType::ByteArray,
                    super::Repetition::Optional,
                )?,
            ],
        );
        let mut no_id_meta = QdbMeta::new(2);
        no_id_meta.unused_bytes = 77;
        no_id_meta
            .schema
            .push(meta_col(None, ColumnTypeTag::Timestamp, 0, None));
        no_id_meta
            .schema
            .push(meta_col(None, ColumnTypeTag::Varchar, 3, Some(true)));
        let (src, src_len) = write_qdb_meta_source(no_id_schema, Some(no_id_meta.serialize()?))?;
        for (out, expected_unused_bytes) in [(None, 77u64), (Some(&rewrite_out), 0)] {
            let updater = open_topped_updater(&alloc, &src, src_len, out)?;
            assert!(updater.varchar_all_ascii.is_empty());
            assert!(updater.old_column_tops.is_empty());
            assert_eq!(updater.accumulated_unused_bytes, expected_unused_bytes);
        }
        Ok(())
    }

    /// `ParquetUpdater::new` rejects a source footer whose QDB metadata is missing, does not
    /// parse, or describes a different number of columns than the parquet schema.
    #[test]
    fn new_rejects_source_without_valid_qdb_meta() -> Result<(), Box<dyn Error>> {
        use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol};

        let mut four_columns = QdbMeta::new(4);
        for tag in [
            ColumnTypeTag::Timestamp,
            ColumnTypeTag::Varchar,
            ColumnTypeTag::Varchar,
            ColumnTypeTag::Varchar,
        ] {
            four_columns.schema.push(QdbMetaCol {
                column_type: tag.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            });
        }
        let cases = [
            (
                None,
                "parquet file lacks 'questdb' metadata key; O3 merge requires files written by QuestDB",
            ),
            (
                Some(r#"{"version":1"#.to_string()),
                "could not parse questdb metadata: EOF while parsing an object at line 1 column 12",
            ),
            (
                Some(r#"{"version":2,"schema":[]}"#.to_string()),
                "unsupported questdb metadata version: 2",
            ),
            (
                Some(four_columns.serialize()?),
                "QuestDB metadata schema has 4 columns but parquet schema has 5",
            ),
        ];
        let alloc = crate::allocator::TestAllocatorState::new();
        let rewrite_out = NamedTempFile::new()?;
        for (qdb_meta_value, expected) in cases {
            let (src, src_len) = write_qdb_meta_source(qdb_meta_source_schema()?, qdb_meta_value)?;
            for out in [None, Some(&rewrite_out)] {
                let Err(err) = open_topped_updater(&alloc, &src, src_len, out) else {
                    panic!("expected an error: {expected}");
                };
                assert_eq!(err.to_string(), expected);
            }
        }
        Ok(())
    }

    /// Builds a parquet file and its `_pm` with row groups of 4 rows: [ts(id=0), val(id=1),
    /// added(id=2)]. `added` is a column the source file lacks; `tops` gives the column top of
    /// each row group in it, the leading rows that hold NULL. A row group with a top of 4 gets
    /// the backfilled NULL chunk of `copy_row_group_with_null_columns()`, as an O3 merge copies
    /// it; one with a smaller top is re-encoded, as an O3 merge re-encodes it, with the top
    /// followed by `values[top..]`.
    #[allow(clippy::type_complexity)]
    fn build_added_column_layout<T: Copy>(
        added: ColumnType,
        values: &[T; 4],
        tops: &[usize],
    ) -> Result<(Vec<u8>, Vec<u8>, u64), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use std::io::Read as _;

        let rows = tops.len() * 4;
        let ts: Vec<i64> = (1..=rows as i64).collect();
        let val: Vec<i32> = (1..=rows as i32).map(|v| v * 10).collect();
        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_statistics(true)
            .with_row_group_size(Some(4))
            .finish(Partition {
                table: "t".to_string(),
                columns: vec![
                    make_designated_ts_with_id(0, "ts", &ts),
                    make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val),
                ],
            })?;
        let src_len = src.as_file().metadata()?.len();
        let out = NamedTempFile::new()?;
        let pm = NamedTempFile::new()?;
        let alloc = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            out.reopen()?,
            0, // rewrite
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            Some(pm.reopen()?),
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.set_target_schema(&Partition {
            table: "t".to_string(),
            columns: vec![
                make_designated_ts_with_id(0, "ts", &ts),
                make_column_with_id(1, "val", ColumnTypeTag::Int.into_type(), &val),
                make_column_with_id(2, "added", added, &values[..1]),
            ],
        })?;
        for (rg, &top) in tops.iter().enumerate() {
            assert!(top <= 4, "top {top} exceeds the row group size 4");
            if top == 4 {
                // the null chunk of a top the output keeps: under the default limit 0 the copy
                // ends the top and writes 0/false
                updater.set_column_top_row_limit(usize::MAX);
                updater.copy_row_group_with_null_columns(rg as i32, &[(2, added)])?;
                updater.set_column_top_row_limit(0);
            } else {
                let lo = rg * 4;
                let added_values = &values[top..];
                updater.replace_row_group(
                    &Partition {
                        table: "t".to_string(),
                        columns: vec![
                            make_designated_ts_with_id(0, "ts", &ts[lo..lo + 4]),
                            make_column_with_id(
                                1,
                                "val",
                                ColumnTypeTag::Int.into_type(),
                                &val[lo..lo + 4],
                            ),
                            Column::from_raw_data(
                                2,
                                "added",
                                added.code(),
                                top as i64,
                                4,
                                added_values.as_ptr() as *const u8,
                                std::mem::size_of_val(added_values),
                                null(),
                                0,
                                null(),
                                0,
                                false,
                                false,
                                0,
                            )?,
                        ],
                    },
                    rg as i32,
                    lo,
                )?;
            }
        }
        updater.end(None)?;
        let pm_size = updater.result_parquet_meta_size() as u64;
        let mut pm_bytes = Vec::new();
        pm.reopen()?.read_to_end(&mut pm_bytes)?;
        let mut parquet_bytes = Vec::new();
        out.reopen()?.read_to_end(&mut parquet_bytes)?;
        Ok((parquet_bytes, pm_bytes, pm_size))
    }

    /// Decodes row groups `0..tops.len()` of `added` (the file of
    /// [`build_added_column_layout`]) as `target` in one range decode, and asserts that the
    /// buffer equals the row groups decoded one by one and laid end to end, and that the
    /// surfaced column-top rows are the top of each row group from its first row in the
    /// buffer. A decode straight to a target with a NULL (BYTE/SHORT to INT, LONG or
    /// TIMESTAMP) reads the top rows as that NULL and surfaces none. An all-NULL row group
    /// that decode_row_group returns empty (the fast path) stands for `null_bytes` per row, as
    /// the O3 merge fills it.
    fn assert_range_decode_equals_per_group_decodes(
        added: ColumnType,
        parquet_bytes: &[u8],
        pm_bytes: &[u8],
        pm_size: u64,
        tops: &[usize],
        target: ColumnType,
        null_bytes: &[u8],
    ) -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_metadata::reader::ParquetMetaReader;
        use crate::parquet_read::parquet_meta_decode::{
            decode_row_group, decode_row_group_range, ColumnChunkSource,
        };
        use crate::parquet_read::{DecodeContext, RowGroupBuffers};

        let alloc = TestAllocatorState::new();
        let reader = ParquetMetaReader::from_file_size(pm_bytes, pm_size)?;
        let col_pairs = [(2i32, target)];
        let mut expected = Vec::new();
        for rg in 0..tops.len() {
            let mut ctx = DecodeContext::new(parquet_bytes.as_ptr(), parquet_bytes.len() as u64);
            let mut bufs = RowGroupBuffers::new(alloc.allocator());
            decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(parquet_bytes),
                &reader,
                &col_pairs,
                rg,
                0,
                4,
            )?;
            let data = bufs.column_buffers()[0].data_vec.as_slice();
            if data.is_empty() {
                for _ in 0..4 {
                    expected.extend_from_slice(null_bytes);
                }
            } else {
                expected.extend_from_slice(data);
            }
        }
        let mut ctx = DecodeContext::new(parquet_bytes.as_ptr(), parquet_bytes.len() as u64);
        let mut bufs = RowGroupBuffers::new(alloc.allocator());
        let decoded = decode_row_group_range(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(parquet_bytes),
            &reader,
            &col_pairs,
            0,
            tops.len() - 1,
        )?;
        assert_eq!(decoded, tops.len() * 4);
        let chunk = &bufs.column_buffers()[0];
        assert_eq!(
            chunk.data_vec.as_slice(),
            expected.as_slice(),
            "{added:?} -> {target:?}, tops {tops:?}"
        );
        let is_decoded_as_target = matches!(
            (added.tag(), target.tag()),
            (
                ColumnTypeTag::Byte | ColumnTypeTag::Short,
                ColumnTypeTag::Int | ColumnTypeTag::Long | ColumnTypeTag::Timestamp
            )
        );
        let mut expected_top_rows: Vec<[u64; 2]> = Vec::new();
        if !is_decoded_as_target {
            for (rg, &top) in tops.iter().enumerate() {
                let lo = (rg * 4) as u64;
                match expected_top_rows.last_mut() {
                    Some(last) if last[1] == lo => last[1] = lo + top as u64,
                    _ if top > 0 => expected_top_rows.push([lo, lo + top as u64]),
                    _ => {}
                }
            }
        }
        assert_eq!(
            chunk.top_rows(),
            expected_top_rows.as_slice(),
            "{added:?} -> {target:?}, tops {tops:?}"
        );
        Ok(())
    }

    /// The targets of a lazy conversion of `source`, a type without a NULL sentinel, with the
    /// bytes of the target NULL. SHORT and BYTE have no NULL either: the O3 merge fills 0, and
    /// nothing stamps.
    fn no_sentinel_targets(source: ColumnTypeTag) -> Vec<(ColumnType, Vec<u8>)> {
        use qdb_core::col_type::{nulls, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG};
        let int_null = nulls::INT.to_le_bytes().to_vec();
        let long_null = nulls::LONG.to_le_bytes().to_vec();
        let mut targets = vec![
            (ColumnTypeTag::Int.into_type(), int_null),
            (ColumnTypeTag::Long.into_type(), long_null.clone()),
            (ColumnTypeTag::Date.into_type(), long_null.clone()),
            (ColumnTypeTag::Timestamp.into_type(), long_null.clone()),
            (
                ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG),
                long_null,
            ),
            (
                ColumnTypeTag::Float.into_type(),
                nulls::FLOAT.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Double.into_type(),
                nulls::DOUBLE.to_le_bytes().to_vec(),
            ),
        ];
        if source != ColumnTypeTag::Boolean {
            let mut decimal256_null = nulls::DECIMAL256[0].to_le_bytes().to_vec();
            decimal256_null.extend_from_slice(&nulls::DECIMAL256[1].to_le_bytes());
            for (precision, scale, null_bytes) in [
                (2, 0, nulls::DECIMAL8.to_le_bytes().to_vec()),
                (4, 1, nulls::DECIMAL16.to_le_bytes().to_vec()),
                (9, 2, nulls::DECIMAL32.to_le_bytes().to_vec()),
                (18, 2, nulls::DECIMAL64.to_le_bytes().to_vec()),
                (38, 4, nulls::DECIMAL128.to_le_bytes().to_vec()),
                (76, 4, decimal256_null),
            ] {
                targets.push((
                    ColumnType::new_decimal(precision, scale).unwrap(),
                    null_bytes,
                ));
            }
            targets.push((ColumnTypeTag::Short.into_type(), vec![0u8; 2]));
            targets.push((ColumnTypeTag::Byte.into_type(), vec![0u8]));
        }
        targets
    }

    /// Builds the file of [`build_added_column_layout`] for `source` with the values that
    /// [`no_sentinel_targets`] decode: 0, a positive value and the extremes of the type.
    #[allow(clippy::type_complexity)]
    fn build_no_sentinel_layout(
        source: ColumnTypeTag,
        tops: &[usize],
    ) -> Result<(Vec<u8>, Vec<u8>, u64), Box<dyn Error>> {
        match source {
            ColumnTypeTag::Byte => {
                build_added_column_layout(source.into_type(), &[0i8, 5, i8::MIN, i8::MAX], tops)
            }
            ColumnTypeTag::Short => {
                build_added_column_layout(source.into_type(), &[0i16, 5, i16::MIN, i16::MAX], tops)
            }
            _ => build_added_column_layout(source.into_type(), &[1u8, 0, 1, 1], tops),
        }
    }

    /// A run of row groups decoded into one buffer must equal the row groups decoded one by
    /// one and laid end to end, for a column added after the file was written and lazily
    /// converted from a type without a NULL sentinel. Java reads the surfaced column-top rows,
    /// the top of each row group from its first row in the buffer, as NULL.
    #[test]
    fn decode_row_group_range_equals_per_group_decodes() -> Result<(), Box<dyn Error>> {
        // the tops of the row groups
        let layouts: [&[usize]; 10] = [
            &[0, 4],
            &[4, 0],
            &[4, 4],
            &[0, 0],
            &[0, 4, 4],
            &[4, 0, 4],
            &[0, 3, 4],
            &[2, 4],
            &[4, 2, 0],
            &[1, 0, 2, 4],
        ];
        for source in [
            ColumnTypeTag::Byte,
            ColumnTypeTag::Short,
            ColumnTypeTag::Boolean,
        ] {
            for tops in layouts {
                let (pq, pm, pm_size) = build_no_sentinel_layout(source, tops)?;
                for (target, null_bytes) in no_sentinel_targets(source) {
                    assert_range_decode_equals_per_group_decodes(
                        source.into_type(),
                        &pq,
                        &pm,
                        pm_size,
                        tops,
                        target,
                        &null_bytes,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// [`decode_row_group_range_equals_per_group_decodes`] over random runs of 2 to 6 row
    /// groups, each holding values, a partial top or only its top, with a random source and
    /// target. The seed is printed.
    #[test]
    fn decode_row_group_range_matches_per_group_decodes_fuzz() -> Result<(), Box<dyn Error>> {
        use rand::rngs::StdRng;
        use rand::{RngExt, SeedableRng};

        let seed: u64 = rand::rng().random();
        println!("decode_row_group_range_matches_per_group_decodes_fuzz seed: {seed}");
        let mut rng = StdRng::seed_from_u64(seed);
        let sources = [
            ColumnTypeTag::Byte,
            ColumnTypeTag::Short,
            ColumnTypeTag::Boolean,
        ];
        for _ in 0..40 {
            let source = sources[rng.random_range(0..sources.len())];
            let tops: Vec<usize> = (0..rng.random_range(2..=6))
                .map(|_| match rng.random_range(0..3) {
                    0 => 0,
                    1 => rng.random_range(1..4),
                    _ => 4,
                })
                .collect();
            let (pq, pm, pm_size) = build_no_sentinel_layout(source, &tops)?;
            let targets = no_sentinel_targets(source);
            let (target, null_bytes) = &targets[rng.random_range(0..targets.len())];
            assert_range_decode_equals_per_group_decodes(
                source.into_type(),
                &pq,
                &pm,
                pm_size,
                &tops,
                *target,
                null_bytes,
            )
            .map_err(|e| format!("seed {seed}: {e}"))?;
        }
        Ok(())
    }

    #[test]
    fn copy_row_group_with_null_columns_rejects_array_encoding_mismatch(
    ) -> Result<(), Box<dyn Error>> {
        use super::{ParquetErrorReason, ParquetUpdater};
        use qdb_core::col_type::encode_array_type;

        let alloc = crate::allocator::TestAllocatorState::new();
        let arr_type = encode_array_type(ColumnTypeTag::Double, 1)?;

        // Build a 1-row partition with a 1D array [1.5] encoded as raw BYTE_ARRAY.
        let ts: [i64; 1] = [1_000_000];
        let mut arr_data = Vec::new();
        arr_data.extend_from_slice(&1u32.to_le_bytes()); // shape[0] = 1
        arr_data.extend_from_slice(&0u32.to_le_bytes()); // padding
        arr_data.extend_from_slice(&1.5f64.to_le_bytes());
        let mut aux_bytes = [0u8; 16];
        aux_bytes[0..8].copy_from_slice(&0u64.to_le_bytes());
        aux_bytes[8..16].copy_from_slice(&(arr_data.len() as u64).to_le_bytes());

        let src_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    1,
                    ts.as_ptr() as *const u8,
                    std::mem::size_of_val(&ts),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    true,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    1,
                    "arr",
                    arr_type.code(),
                    0,
                    1,
                    arr_data.as_ptr(),
                    arr_data.len(),
                    aux_bytes.as_ptr(),
                    aux_bytes.len(),
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
            ],
        };

        let src = NamedTempFile::new()?;
        ParquetWriter::new(src.reopen()?)
            .with_raw_array_encoding(true)
            .finish(src_partition)?;
        let src_len = src.as_file().metadata()?.len();

        // Open updater with raw_array_encoding = false and install a target schema
        // with an added INT column (so arr's target schema is nested LIST, not raw BYTE_ARRAY).
        let dst = NamedTempFile::new()?;
        let mut updater = ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            src_len,
            dst.reopen()?,
            0,
            None,
            true,
            false, // raw_array_encoding = false -> LIST target schema
            CompressionOptions::Uncompressed,
            None,
            None,
            0.01,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        let target_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    true,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    1,
                    "arr",
                    arr_type.code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    2,
                    "extra",
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
            ],
        };
        updater.set_target_schema(&target_partition)?;

        let err = updater
            .copy_row_group_with_null_columns(0, &[(2, ColumnTypeTag::Int.into_type())])
            .expect_err("copying raw BYTE_ARRAY chunk under LIST target schema must fail");
        assert!(
            matches!(err.reason(), ParquetErrorReason::InvalidLayout),
            "expected InvalidLayout, got: {err:?}"
        );
        Ok(())
    }

    #[test]
    fn copy_row_group_with_null_columns_allows_legacy_ipv4_without_converted_type(
    ) -> Result<(), Box<dyn Error>> {
        use super::ParquetUpdater;

        let alloc = crate::allocator::TestAllocatorState::new();
        let ts: [i64; 2] = [1_000_000, 2_000_000];
        let ip: [i32; 2] = [0x0A00_0001, 0x0A00_0002];

        let src_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    2,
                    ts.as_ptr() as *const u8,
                    std::mem::size_of_val(&ts),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    true,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    1,
                    "ip",
                    ColumnTypeTag::IPv4.into_type().code(),
                    0,
                    2,
                    ip.as_ptr() as *const u8,
                    std::mem::size_of_val(&ip),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
            ],
        };

        let raw_src = NamedTempFile::new()?;
        ParquetWriter::new(raw_src.reopen()?).finish(src_partition)?;
        let bytes = std::fs::read(raw_src.path())?;
        let len = bytes.len();
        let meta_len = i32::from_le_bytes(bytes[len - 8..len - 4].try_into()?) as usize;
        let mut thrift =
            read_metadata_with_size(&mut Cursor::new(&bytes), len as u64)?.into_thrift();
        // Simulate pre-10.0 (9.4.3) IPv4 schema: INT32 physical type with converted_type = None.
        let ip_elem = thrift
            .schema
            .iter_mut()
            .find(|e| e.name == "ip")
            .expect("ip column");
        ip_elem.converted_type = None;
        ip_elem.logical_type = None;
        let mut legacy_bytes = bytes[..len - 8 - meta_len].to_vec();
        parquet2::write::end_file(&mut legacy_bytes, &thrift)?;

        let src = NamedTempFile::new()?;
        std::fs::write(src.path(), &legacy_bytes)?;

        let dst = NamedTempFile::new()?;
        let mut updater = ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            legacy_bytes.len() as u64,
            dst.reopen()?,
            0,
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            0.01,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        let target_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    true,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    1,
                    "ip",
                    ColumnTypeTag::IPv4.into_type().code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    2,
                    "extra",
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
            ],
        };
        updater.set_target_schema(&target_partition)?;
        updater.copy_row_group_with_null_columns(0, &[(2, ColumnTypeTag::Int.into_type())])?;
        updater.end(None)?;

        // Read back the rewritten file and verify the copied IPv4 values decoded intact.
        use crate::parquet_read::{DecodeContext, ParquetDecoder, RowGroupBuffers};
        let dst_bytes = std::fs::read(dst.path())?;
        let mut cursor = Cursor::new(dst_bytes.as_slice());
        let decoder = ParquetDecoder::read(alloc.allocator(), &mut cursor, dst_bytes.len() as u64)?;
        let mut ctx = DecodeContext::new(dst_bytes.as_ptr(), dst_bytes.len() as u64);
        let mut bufs = RowGroupBuffers::new(alloc.allocator());
        decoder.decode_row_group(
            &mut ctx,
            &mut bufs,
            &[(1, ColumnTypeTag::IPv4.into_type())],
            0,
            0,
            2,
        )?;
        let decoded_ips: Vec<i32> = bufs.column_buffers()[0]
            .data_vec
            .as_chunks::<4>()
            .0
            .iter()
            .copied()
            .map(i32::from_le_bytes)
            .collect();
        assert_eq!(decoded_ips, vec![0x0A00_0001, 0x0A00_0002]);
        Ok(())
    }

    #[test]
    fn copy_row_group_with_null_columns_rejects_def_and_rep_level_mismatch(
    ) -> Result<(), Box<dyn Error>> {
        use super::{ParquetErrorReason, ParquetUpdater};
        use qdb_core::col_type::encode_array_type;

        let alloc = crate::allocator::TestAllocatorState::new();

        // Case 1: same physical_type (BOOLEAN), different max_def_level (Required=0 vs Optional=1).
        {
            let ts: [i64; 2] = [1_000_000, 2_000_000];
            let flag: [u8; 2] = [1, 0];
            let src_partition = Partition {
                table: "t".to_string(),
                columns: vec![
                    Column::from_raw_data(
                        0,
                        "ts",
                        ColumnTypeTag::Timestamp.into_type().code(),
                        0,
                        2,
                        ts.as_ptr() as *const u8,
                        std::mem::size_of_val(&ts),
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        true,
                        false,
                        0,
                    )?,
                    Column::from_raw_data(
                        1,
                        "flag",
                        ColumnTypeTag::Boolean.into_type().code(),
                        0,
                        2,
                        flag.as_ptr(),
                        flag.len(),
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        false,
                        false,
                        0,
                    )?,
                ],
            };
            let raw_src = NamedTempFile::new()?;
            ParquetWriter::new(raw_src.reopen()?).finish(src_partition)?;
            let bytes = std::fs::read(raw_src.path())?;
            let len = bytes.len();
            let meta_len = i32::from_le_bytes(bytes[len - 8..len - 4].try_into()?) as usize;
            let mut thrift =
                read_metadata_with_size(&mut Cursor::new(&bytes), len as u64)?.into_thrift();
            let flag_elem = thrift
                .schema
                .iter_mut()
                .find(|e| e.name == "flag")
                .expect("flag column");
            flag_elem.repetition_type = Some(parquet_format_safe::FieldRepetitionType::REQUIRED);
            let mut patched = bytes[..len - 8 - meta_len].to_vec();
            parquet2::write::end_file(&mut patched, &thrift)?;
            let src = NamedTempFile::new()?;
            std::fs::write(src.path(), &patched)?;

            let dst = NamedTempFile::new()?;
            let mut updater = ParquetUpdater::new(
                alloc.allocator(),
                src.reopen()?,
                patched.len() as u64,
                dst.reopen()?,
                0,
                None,
                true,
                false,
                CompressionOptions::Uncompressed,
                None,
                None,
                0.01,
                0.0,
                None,
                0,
                0,
                -1,
                SeqTxn::UNSET,
            )?;
            let target_partition = Partition {
                table: "t".to_string(),
                columns: vec![
                    Column::from_raw_data(
                        0,
                        "ts",
                        ColumnTypeTag::Timestamp.into_type().code(),
                        0,
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        true,
                        false,
                        0,
                    )?,
                    Column::from_raw_data(
                        1,
                        "flag",
                        ColumnTypeTag::Boolean.into_type().code(),
                        0,
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        false,
                        false,
                        0,
                    )?,
                    Column::from_raw_data(
                        2,
                        "extra",
                        ColumnTypeTag::Int.into_type().code(),
                        0,
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        false,
                        false,
                        0,
                    )?,
                ],
            };
            updater.set_target_schema(&target_partition)?;
            let err = updater
                .copy_row_group_with_null_columns(0, &[(2, ColumnTypeTag::Int.into_type())])
                .expect_err("Required BOOLEAN copied under Optional BOOLEAN must fail");
            assert!(matches!(err.reason(), ParquetErrorReason::InvalidLayout));
        }

        // Case 2: same physical_type (DOUBLE), different max_rep_level (1D LIST vs 2D LIST).
        {
            let arr_1d = encode_array_type(ColumnTypeTag::Double, 1)?;
            let arr_2d = encode_array_type(ColumnTypeTag::Double, 2)?;
            let ts: [i64; 1] = [1_000_000];
            let mut arr_data = Vec::new();
            arr_data.extend_from_slice(&1u32.to_le_bytes());
            arr_data.extend_from_slice(&0u32.to_le_bytes());
            arr_data.extend_from_slice(&1.5f64.to_le_bytes());
            let mut aux_bytes = [0u8; 16];
            aux_bytes[0..8].copy_from_slice(&0u64.to_le_bytes());
            aux_bytes[8..16].copy_from_slice(&(arr_data.len() as u64).to_le_bytes());

            let src_partition = Partition {
                table: "t".to_string(),
                columns: vec![
                    Column::from_raw_data(
                        0,
                        "ts",
                        ColumnTypeTag::Timestamp.into_type().code(),
                        0,
                        1,
                        ts.as_ptr() as *const u8,
                        std::mem::size_of_val(&ts),
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        true,
                        false,
                        0,
                    )?,
                    Column::from_raw_data(
                        1,
                        "arr",
                        arr_1d.code(),
                        0,
                        1,
                        arr_data.as_ptr(),
                        arr_data.len(),
                        aux_bytes.as_ptr(),
                        aux_bytes.len(),
                        std::ptr::null(),
                        0,
                        false,
                        false,
                        0,
                    )?,
                ],
            };
            let src = NamedTempFile::new()?;
            ParquetWriter::new(src.reopen()?)
                .with_raw_array_encoding(false)
                .finish(src_partition)?;
            let src_len = src.as_file().metadata()?.len();

            let dst = NamedTempFile::new()?;
            let mut updater = ParquetUpdater::new(
                alloc.allocator(),
                src.reopen()?,
                src_len,
                dst.reopen()?,
                0,
                None,
                true,
                false,
                CompressionOptions::Uncompressed,
                None,
                None,
                0.01,
                0.0,
                None,
                0,
                0,
                -1,
                SeqTxn::UNSET,
            )?;
            let target_partition = Partition {
                table: "t".to_string(),
                columns: vec![
                    Column::from_raw_data(
                        0,
                        "ts",
                        ColumnTypeTag::Timestamp.into_type().code(),
                        0,
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        true,
                        false,
                        0,
                    )?,
                    Column::from_raw_data(
                        1,
                        "arr",
                        arr_2d.code(),
                        0,
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        false,
                        false,
                        0,
                    )?,
                    Column::from_raw_data(
                        2,
                        "extra",
                        ColumnTypeTag::Int.into_type().code(),
                        0,
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        std::ptr::null(),
                        0,
                        false,
                        false,
                        0,
                    )?,
                ],
            };
            updater.set_target_schema(&target_partition)?;
            let err = updater
                .copy_row_group_with_null_columns(0, &[(2, ColumnTypeTag::Int.into_type())])
                .expect_err("1D DOUBLE LIST copied under 2D DOUBLE LIST must fail");
            assert!(matches!(err.reason(), ParquetErrorReason::InvalidLayout));
        }

        Ok(())
    }

    #[test]
    fn updater_resolves_column_ids_from_qdb_meta_when_field_id_is_absent(
    ) -> Result<(), Box<dyn Error>> {
        use super::ParquetUpdater;
        use crate::parquet_read::{DecodeContext, ParquetDecoder, RowGroupBuffers};

        let alloc = crate::allocator::TestAllocatorState::new();
        let ts: [i64; 2] = [1_000_000, 2_000_000];
        let vals: [i32; 2] = [11, 22];

        let src_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    2,
                    ts.as_ptr() as *const u8,
                    std::mem::size_of_val(&ts),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    true,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    5,
                    "v",
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    2,
                    vals.as_ptr() as *const u8,
                    std::mem::size_of_val(&vals),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
            ],
        };

        let raw_src = NamedTempFile::new()?;
        ParquetWriter::new(raw_src.reopen()?).finish(src_partition)?;
        let bytes = std::fs::read(raw_src.path())?;
        let len = bytes.len();
        let meta_len = i32::from_le_bytes(bytes[len - 8..len - 4].try_into()?) as usize;
        let mut thrift =
            read_metadata_with_size(&mut Cursor::new(&bytes), len as u64)?.into_thrift();
        // Strip every parquet field_id while keeping QdbMeta column ids intact.
        for elem in &mut thrift.schema {
            elem.field_id = None;
        }
        let mut stripped = bytes[..len - 8 - meta_len].to_vec();
        parquet2::write::end_file(&mut stripped, &thrift)?;

        let src = NamedTempFile::new()?;
        std::fs::write(src.path(), &stripped)?;

        let dst = NamedTempFile::new()?;
        let mut updater = ParquetUpdater::new(
            alloc.allocator(),
            src.reopen()?,
            stripped.len() as u64,
            dst.reopen()?,
            0,
            None,
            true,
            false,
            CompressionOptions::Uncompressed,
            None,
            None,
            0.01,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        let target_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    true,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    5,
                    "v",
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
                Column::from_raw_data(
                    9,
                    "extra",
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )?,
            ],
        };
        updater.set_target_schema(&target_partition)?;
        updater.copy_row_group_with_null_columns(0, &[(2, ColumnTypeTag::Int.into_type())])?;
        updater.end(None)?;

        let dst_bytes = std::fs::read(dst.path())?;
        let mut cursor = Cursor::new(dst_bytes.as_slice());
        let decoder = ParquetDecoder::read(alloc.allocator(), &mut cursor, dst_bytes.len() as u64)?;
        let mut ctx = DecodeContext::new(dst_bytes.as_ptr(), dst_bytes.len() as u64);
        let mut bufs = RowGroupBuffers::new(alloc.allocator());
        decoder.decode_row_group(
            &mut ctx,
            &mut bufs,
            &[(1, ColumnTypeTag::Int.into_type())],
            0,
            0,
            2,
        )?;
        let decoded: Vec<i32> = bufs.column_buffers()[0]
            .data_vec
            .as_chunks::<4>()
            .0
            .iter()
            .copied()
            .map(i32::from_le_bytes)
            .collect();
        assert_eq!(decoded, vec![11, 22]);
        Ok(())
    }

    #[test]
    fn test_updater_auto_compression_o3_append() -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::compression::{Compression as Pq2Compression, ZstdLevel};

        fn encode_varchar_buffers(values: &[&str]) -> (Vec<u8>, Vec<[u8; 16]>) {
            let mut data = Vec::new();
            let mut aux = Vec::with_capacity(values.len());
            for s in values {
                let bytes = s.as_bytes();
                let mut entry = [0u8; 16];
                let ascii_bit = u8::from(s.is_ascii()) << 1;
                if bytes.len() <= 9 {
                    entry[0] = ((bytes.len() as u8) << 4) | 0b01 | ascii_bit;
                    entry[1..1 + bytes.len()].copy_from_slice(bytes);
                } else {
                    let offset = data.len() as u64;
                    data.extend_from_slice(bytes);
                    let header = ((bytes.len() as u32) << 4) | u32::from(ascii_bit);
                    entry[0..4].copy_from_slice(&header.to_le_bytes());
                    entry[4..10].copy_from_slice(&bytes[..6]);
                    entry[10..16].copy_from_slice(&offset.to_le_bytes()[..6]);
                }
                aux.push(entry);
            }
            (data, aux)
        }

        fn build_partition(
            ts: &[i64],
            wide_data: &[u8],
            wide_aux: &[[u8; 16]],
            small_data: &[u8],
            small_aux: &[[u8; 16]],
        ) -> Partition {
            let n = ts.len();
            Partition {
                table: "t".to_string(),
                columns: vec![
                    Column::from_raw_data(
                        0,
                        "ts",
                        ColumnTypeTag::Timestamp.into_type().code(),
                        0,
                        n,
                        ts.as_ptr() as *const u8,
                        std::mem::size_of_val(ts),
                        null(),
                        0,
                        null(),
                        0,
                        true,
                        true,
                        0,
                    )
                    .unwrap(),
                    Column::from_raw_data(
                        1,
                        "wide",
                        ColumnTypeTag::Varchar.into_type().code(),
                        0,
                        n,
                        wide_data.as_ptr(),
                        wide_data.len(),
                        wide_aux.as_ptr() as *const u8,
                        wide_aux.len() * 16,
                        null(),
                        0,
                        false,
                        false,
                        0,
                    )
                    .unwrap(),
                    Column::from_raw_data(
                        2,
                        "small",
                        ColumnTypeTag::Varchar.into_type().code(),
                        0,
                        n,
                        small_data.as_ptr(),
                        small_data.len(),
                        small_aux.as_ptr() as *const u8,
                        small_aux.len() * 16,
                        null(),
                        0,
                        false,
                        false,
                        0,
                    )
                    .unwrap(),
                ],
            }
        }

        let n = 1_000usize;
        let ts0: Vec<i64> = (0..n).map(|i| i as i64 * 1_000).collect();
        let ts1: Vec<i64> = (0..n).map(|i| (n + i) as i64 * 1_000).collect();
        let wide_owned: Vec<String> = (0..n)
            .map(|i| {
                format!("https://updater.example.com/o3/merge/row_{i:06}/payload?mode=auto&ver=1")
            })
            .collect();
        let wide_refs: Vec<&str> = wide_owned.iter().map(String::as_str).collect();
        let small_refs: Vec<&str> = vec!["ok"; n];

        let (wide_data, wide_aux) = encode_varchar_buffers(&wide_refs);
        let (small_data, small_aux) = encode_varchar_buffers(&small_refs);
        let p0 = build_partition(&ts0, &wide_data, &wide_aux, &small_data, &small_aux);
        let p1 = build_partition(&ts1, &wide_data, &wide_aux, &small_data, &small_aux);

        let mut tmp = tempfile::NamedTempFile::new()?;
        ParquetWriter::new(tmp.as_file_mut())
            .with_compression(WriterCompression::Auto(ZstdLevel::try_new(1)?))
            .finish(p0)?;

        let file_len = tmp.as_file().metadata()?.len();
        let reader = tmp.reopen()?;
        let writer = tmp.reopen()?;
        let alloc_state = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc_state.allocator(),
            reader,
            file_len,
            writer,
            file_len,
            None,
            true,
            false,
            WriterCompression::Auto(ZstdLevel::try_new(1)?),
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.insert_row_group(&p1, 1, 0)?;
        updater.end(None)?;

        let verify_file = tmp.reopen()?;
        let verify_len = verify_file.metadata()?.len();
        let metadata = read_metadata_with_size(&mut &verify_file, verify_len)?;
        assert_eq!(metadata.row_groups.len(), 2);
        for rg in &metadata.row_groups {
            let cols = rg.columns();
            assert_eq!(cols[0].compression(), Pq2Compression::Lz4Raw); // ts
            assert_eq!(cols[1].compression(), Pq2Compression::Zstd); // wide varchar >= 32 KiB
            assert_eq!(cols[2].compression(), Pq2Compression::Lz4Raw); // small dict varchar < 32 KiB
        }

        let bytes: Bytes = std::fs::read(tmp.path())?.into();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?
            .with_batch_size(4_096)
            .build()?;
        let total_rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(total_rows, n * 2);
        Ok(())
    }

    #[test]
    fn copy_row_group_with_null_columns_omits_dropped_column_bytes_and_detects_unreferenced_gaps(
    ) -> Result<(), Box<dyn Error>> {
        use crate::allocator::TestAllocatorState;
        use parquet2::compression::CompressionOptions;

        let n = 64usize;
        let ts: Vec<i64> = (0..n).map(|i| (i as i64 + 1) * 1_000_000).collect();
        let keep_vals: Vec<i32> = (0..n).map(|i| i as i32 * 7).collect();
        let removed_marker = "REMOVED_COL_PAYLOAD_MARKER_9876543210_ABCDEF";
        let mut removed_data = Vec::new();
        let mut removed_aux = Vec::with_capacity(n);
        for i in 0..n {
            let s = format!("{removed_marker}_{i:04}");
            let bytes = s.as_bytes();
            let offset = removed_data.len() as u64;
            removed_data.extend_from_slice(bytes);
            let mut entry = [0u8; 16];
            let header = ((bytes.len() as u32) << 4) | 0b10; // non-inlined ASCII
            entry[0..4].copy_from_slice(&header.to_le_bytes());
            entry[4..10].copy_from_slice(&bytes[..6]);
            entry[10..16].copy_from_slice(&offset.to_le_bytes()[..6]);
            removed_aux.push(entry);
        }

        let source_partition = Partition {
            table: "t_drop".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    n,
                    ts.as_ptr() as *const u8,
                    std::mem::size_of_val(ts.as_slice()),
                    null(),
                    0,
                    null(),
                    0,
                    true,
                    true,
                    0,
                )
                .unwrap(),
                Column::from_raw_data(
                    1,
                    "keep",
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    n,
                    keep_vals.as_ptr() as *const u8,
                    std::mem::size_of_val(keep_vals.as_slice()),
                    null(),
                    0,
                    null(),
                    0,
                    false,
                    false,
                    0,
                )
                .unwrap(),
                Column::from_raw_data(
                    2,
                    "removed_col",
                    ColumnTypeTag::Varchar.into_type().code(),
                    0,
                    n,
                    removed_data.as_ptr(),
                    removed_data.len(),
                    removed_aux.as_ptr() as *const u8,
                    removed_aux.len() * 16,
                    null(),
                    0,
                    false,
                    false,
                    0,
                )
                .unwrap(),
            ],
        };

        let mut src_file = tempfile::NamedTempFile::new()?;
        ParquetWriter::new(src_file.as_file_mut())
            .with_compression(WriterCompression::Explicit(
                CompressionOptions::Uncompressed,
            ))
            .finish(source_partition)?;

        let src_bytes = std::fs::read(src_file.path())?;
        assert!(
            src_bytes
                .windows(removed_marker.len())
                .any(|w| w == removed_marker.as_bytes()),
            "source uncompressed parquet file should contain removed column payload before rewrite"
        );
        assert!(
            !super::has_unreferenced_parquet_bytes(&src_bytes),
            "freshly written parquet file must have no unreferenced bytes"
        );

        let target_partition = Partition {
            table: "t_drop".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    n,
                    ts.as_ptr() as *const u8,
                    std::mem::size_of_val(ts.as_slice()),
                    null(),
                    0,
                    null(),
                    0,
                    true,
                    true,
                    0,
                )
                .unwrap(),
                Column::from_raw_data(
                    1,
                    "keep",
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    n,
                    keep_vals.as_ptr() as *const u8,
                    std::mem::size_of_val(keep_vals.as_slice()),
                    null(),
                    0,
                    null(),
                    0,
                    false,
                    false,
                    0,
                )
                .unwrap(),
            ],
        };

        let dst_file = tempfile::NamedTempFile::new()?;
        let src_len = src_file.as_file().metadata()?.len();
        let alloc_state = TestAllocatorState::new();
        let mut updater = super::ParquetUpdater::new(
            alloc_state.allocator(),
            src_file.reopen()?,
            src_len,
            dst_file.reopen()?,
            0,
            None,
            true,
            false,
            WriterCompression::Explicit(CompressionOptions::Uncompressed),
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater.set_target_schema(&target_partition)?;
        updater.copy_row_group_with_null_columns(0, &[])?;
        updater.end(None)?;

        let rewritten_bytes = std::fs::read(dst_file.path())?;
        assert!(
            !rewritten_bytes
                .windows(removed_marker.len())
                .any(|w| w == removed_marker.as_bytes()),
            "rewritten parquet file must omit bytes of dropped column"
        );
        assert!(
            !super::has_unreferenced_parquet_bytes(&rewritten_bytes),
            "rewritten parquet file after column drop must have no unreferenced bytes"
        );

        let decoded_batches: Vec<_> =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(rewritten_bytes.clone()))?
                .build()?
                .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(decoded_batches.len(), 1);
        assert_eq!(decoded_batches[0].num_columns(), 2);
        assert_eq!(decoded_batches[0].num_rows(), n);

        // Replacing row group 0 in-place leaves the superseded row group bytes unreferenced
        // before the new row group; has_unreferenced_parquet_bytes must detect them.
        let replaced_file = tempfile::NamedTempFile::new()?;
        std::fs::write(replaced_file.path(), &rewritten_bytes)?;
        let replaced_len = replaced_file.as_file().metadata()?.len();
        let mut in_place = super::ParquetUpdater::new(
            alloc_state.allocator(),
            replaced_file.reopen()?,
            replaced_len,
            replaced_file.reopen()?,
            replaced_len,
            None,
            true,
            false,
            WriterCompression::Explicit(CompressionOptions::Uncompressed),
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        in_place.replace_row_group(&target_partition, 0, 0)?;
        in_place.end(None)?;
        let replaced_bytes = std::fs::read(replaced_file.path())?;
        assert!(
            super::has_unreferenced_parquet_bytes(&replaced_bytes),
            "in-place replaced parquet file must report unreferenced bytes"
        );

        Ok(())
    }

    #[test]
    fn schema_evolution_remaps_bloom_columns_and_updates_renamed_path_in_schema(
    ) -> Result<(), Box<dyn Error>> {
        let alloc_state = crate::allocator::TestAllocatorState::new();
        let n = 32usize;
        let ts: Vec<i64> = (0..n as i64).map(|i| 1_000_000 + i * 1_000).collect();
        let col_a: Vec<i32> = (0..n as i32).collect();
        let col_b: Vec<i32> = (0..n as i32).map(|i| i * 10).collect();

        let make_col = |id: i32,
                        name: &'static str,
                        data_type: ColumnType,
                        primary_data: &'static [u8],
                        designated_timestamp: bool,
                        encoding_cfg: i32| {
            Column {
                id,
                name,
                data_type,
                row_count: n,
                column_top: 0,
                primary_data,
                secondary_data: &[],
                symbol_offsets: &[],
                designated_timestamp,
                not_null_hint: false,
                strided_timestamp_16: false,
                designated_timestamp_ascending: designated_timestamp,
                parquet_encoding_config:
                    crate::parquet_write::schema::ParquetEncodingConfig::from_raw(encoding_cfg),
                dense_symbol_dictionary: false,
            }
        };

        let ts_bytes: &'static [u8] = Box::leak(
            ts.iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<u8>>()
                .into_boxed_slice(),
        );
        let a_bytes: &'static [u8] = Box::leak(
            col_a
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<u8>>()
                .into_boxed_slice(),
        );
        let b_bytes: &'static [u8] = Box::leak(
            col_b
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<u8>>()
                .into_boxed_slice(),
        );

        let ts_type = ColumnType::new(ColumnTypeTag::Timestamp, 0);
        let int_type = ColumnType::new(ColumnTypeTag::Int, 0);

        // Source file: [ts(id=0), drop_me(id=1), keep_b(id=2)] with bloom filter on col idx 2.
        let src_partition = Partition {
            table: "t".to_string(),
            columns: vec![
                make_col(0, "ts", ts_type, ts_bytes, true, 0),
                make_col(1, "drop_me", int_type, a_bytes, false, 0),
                make_col(2, "keep_b", int_type, b_bytes, false, 0),
            ],
        };
        let src_file = tempfile::NamedTempFile::new()?;
        ParquetWriter::new(src_file.reopen()?)
            .with_compression(WriterCompression::Explicit(
                CompressionOptions::Uncompressed,
            ))
            .with_bloom_filter_columns([2usize].into_iter().collect())
            .finish(src_partition)?;
        let src_len = src_file.as_file().metadata()?.len();

        // Case 1: DROP col id=1, rename keep_b -> keep_b_renamed (shifts 2 -> 1), ADD col id=3 with bloom bit 25.
        let target_drop_add = Partition {
            table: "t".to_string(),
            columns: vec![
                make_col(0, "ts", ts_type, ts_bytes, true, 0),
                make_col(2, "keep_b_renamed", int_type, b_bytes, false, 0),
                make_col(3, "added_bloom", int_type, a_bytes, false, 1 << 25),
            ],
        };
        let dst1 = tempfile::NamedTempFile::new()?;
        let mut updater1 = super::ParquetUpdater::new(
            alloc_state.allocator(),
            src_file.reopen()?,
            src_len,
            dst1.reopen()?,
            0,
            None,
            true,
            false,
            WriterCompression::Explicit(CompressionOptions::Uncompressed),
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater1.set_target_schema(&target_drop_add)?;
        assert!(updater1.bloom_filter_columns.contains(&1));
        assert!(updater1.bloom_filter_columns.contains(&2));
        assert!(!updater1.bloom_filter_columns.contains(&0));
        updater1.copy_row_group_with_null_columns(0, &[(2, int_type)])?;
        updater1.insert_row_group(&target_drop_add, 1, n)?;
        updater1.end(None)?;

        let mut dst1_reader = dst1.reopen()?;
        let meta1 = parquet2::read::read_metadata(&mut dst1_reader)?;
        assert_eq!(meta1.row_groups.len(), 2);
        // Appended RG 1 must have bloom filters at remapped position 1 AND new bloom position 2.
        assert!(meta1.row_groups[1].columns()[0]
            .metadata()
            .bloom_filter_offset
            .is_none());
        assert!(meta1.row_groups[1].columns()[1]
            .metadata()
            .bloom_filter_offset
            .is_some());
        assert!(meta1.row_groups[1].columns()[2]
            .metadata()
            .bloom_filter_offset
            .is_some());

        // Case 2: RENAME without DROP (`!has_dropped_columns` branch) must update `path_in_schema`.
        let target_rename_only = Partition {
            table: "t".to_string(),
            columns: vec![
                make_col(0, "ts", ts_type, ts_bytes, true, 0),
                make_col(1, "renamed_a", int_type, a_bytes, false, 0),
                make_col(2, "renamed_b", int_type, b_bytes, false, 0),
                make_col(3, "added_c", int_type, a_bytes, false, 0),
            ],
        };
        let dst2 = tempfile::NamedTempFile::new()?;
        let mut updater2 = super::ParquetUpdater::new(
            alloc_state.allocator(),
            src_file.reopen()?,
            src_len,
            dst2.reopen()?,
            0,
            None,
            true,
            false,
            WriterCompression::Explicit(CompressionOptions::Uncompressed),
            None,
            None,
            DEFAULT_BLOOM_FILTER_FPP,
            0.0,
            None,
            0,
            0,
            -1,
            SeqTxn::UNSET,
        )?;
        updater2.set_target_schema(&target_rename_only)?;
        updater2.copy_row_group_with_null_columns(0, &[(3, int_type)])?;
        updater2.end(None)?;

        let mut dst2_reader = dst2.reopen()?;
        let meta2 = parquet2::read::read_metadata(&mut dst2_reader)?;
        let cols = meta2.row_groups[0].columns();
        assert_eq!(cols[1].metadata().path_in_schema, vec!["renamed_a"]);
        assert_eq!(cols[2].metadata().path_in_schema, vec!["renamed_b"]);

        Ok(())
    }
}
