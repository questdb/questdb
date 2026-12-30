use std::collections::HashSet;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::parquet::error::fmt_err;
use parquet2::compression::{BrotliLevel, CompressionOptions, GzipLevel, ZstdLevel};
use parquet2::encoding::Encoding;
use parquet2::metadata::{KeyValue, SchemaDescriptor, SortingColumn};
use parquet2::page::Page;
use parquet2::schema::types::{ParquetType, PhysicalType};
use parquet2::write::{
    Compressor, DynIter, DynStreamingIterator, FileWriter, RowGroupIter, Version,
    WriteOptions as FileWriteOptions,
};
use qdb_core::col_type::ColumnTypeTag;
use qdb_parquet_meta::convert::QUESTDB_CREATED_BY;
use qdb_parquet_meta::SeqTxn;

use crate::parquet_write::encode::encode_column_chunk_adaptive_checking_ascii;
use crate::parquet_write::encoders::rle_dictionary;
use crate::parquet_write::schema::{
    encoding_map, to_compressions, to_encodings, to_parquet_schema, Column, Partition,
};

use crate::parquet::error::{ParquetError, ParquetResult};
use crate::POOL;
use rayon::prelude::*;

pub const DEFAULT_BLOOM_FILTER_FPP: f64 = 0.01;

pub const DEFAULT_ROW_GROUP_SIZE: usize = 100_000;

/// Minimum total uncompressed encoded bytes in a variable-width non-symbol `ByteArray`
/// (`VARCHAR`, `STRING`, `BINARY`) column chunk for [`WriterCompression::Auto`] to select
/// `Zstd` over `Lz4Raw`.
pub const AUTO_ZSTD_MIN_CHUNK_BYTES: usize = 32 * 1024;

/// Compression policy requested for a file or individual column before resolving
/// per-ColumnChunk adaptive codecs.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum WriterCompression {
    /// Explicit concrete Parquet codec — always honored verbatim (never overridden).
    Explicit(CompressionOptions),
    /// Per-ColumnChunk adaptive compression:
    /// - Variable-width non-symbol `ByteArray` chunks (`VARCHAR`, `STRING`, `BINARY`)
    ///   with at least [`AUTO_ZSTD_MIN_CHUNK_BYTES`] (32 KiB) of encoded page data
    ///   compress with `Zstd(level)` (default level 1).
    /// - Fixed-width, `SYMBOL`, `ARRAY`, and small chunks (< 32 KiB) compress with `Lz4Raw`.
    Auto(ZstdLevel),
}

impl From<CompressionOptions> for WriterCompression {
    #[inline]
    fn from(opts: CompressionOptions) -> Self {
        Self::Explicit(opts)
    }
}

/// Returns `true` if the column is a variable-width non-symbol byte column eligible
/// for `Zstd` under [`WriterCompression::Auto`].
#[inline]
fn is_auto_zstd_eligible_column(column_type: &ParquetType, column_tag: ColumnTypeTag) -> bool {
    matches!(
        column_type,
        ParquetType::PrimitiveType(pt) if pt.physical_type == PhysicalType::ByteArray
    ) && matches!(
        column_tag,
        ColumnTypeTag::Varchar
            | ColumnTypeTag::VarcharSlice
            | ColumnTypeTag::String
            | ColumnTypeTag::Binary
    )
}

/// Resolves the concrete pre-encoding [`CompressionOptions`] passed into column encoders
/// (used for `BYTE_STREAM_SPLIT` probing on `Float`/`Double` and V2 `DataPageHeaderV2.is_compressed`).
#[inline]
pub(crate) fn pre_encode_compression(policy: WriterCompression) -> CompressionOptions {
    match policy {
        WriterCompression::Explicit(opts) => opts,
        WriterCompression::Auto(_) => CompressionOptions::Lz4Raw,
    }
}

/// Resolves the final per-ColumnChunk [`CompressionOptions`] from `policy`, column type,
/// and the exact uncompressed byte size of the encoded pages.
#[inline]
pub(crate) fn resolve_column_chunk_compression(
    policy: WriterCompression,
    column_type: &ParquetType,
    column_tag: ColumnTypeTag,
    pages: &[Page],
) -> CompressionOptions {
    match policy {
        WriterCompression::Explicit(opts) => opts,
        WriterCompression::Auto(zstd_level) => {
            if !is_auto_zstd_eligible_column(column_type, column_tag) {
                return CompressionOptions::Lz4Raw;
            }
            let total_bytes: usize = pages
                .iter()
                .map(|p| match p {
                    Page::Data(dp) => dp.buffer.len(),
                    Page::Dict(dp) => dp.buffer.len(),
                })
                .sum();
            if total_bytes >= AUTO_ZSTD_MIN_CHUNK_BYTES {
                CompressionOptions::Zstd(Some(zstd_level))
            } else {
                CompressionOptions::Lz4Raw
            }
        }
    }
}

/// Returns the compression policy for a given column, using per-column override if available.
fn column_compression(
    per_column_compressions: &[Option<WriterCompression>],
    global_compression: WriterCompression,
    col_idx: usize,
) -> WriterCompression {
    per_column_compressions
        .get(col_idx)
        .and_then(|opt| *opt)
        .unwrap_or(global_compression)
}

#[derive(Debug, Copy, Clone, PartialEq)]
pub struct WriteOptions {
    /// Whether to write statistics
    pub write_statistics: bool,
    /// The page and file version to use
    pub version: Version,
    /// The compression to apply to every page
    pub compression: CompressionOptions,
    /// If `None` will be DEFAULT_ROW_GROUP_SIZE bytes
    pub row_group_size: Option<usize>,
    /// If `None` will be DEFAULT_PAGE_SIZE bytes
    pub data_page_size: Option<usize>,
    /// If true array columns will be encoded in native QDB format instead of nested lists
    pub raw_array_encoding: bool,
    /// False positive probability for bloom filters
    pub bloom_filter_fpp: f64,
    /// Minimum compression ratio (uncompressed/compressed) to keep compressed output.
    /// A value `<= 0.0` disables ratio checking and streams compressed pages directly;
    /// values `> 0.0` check the column chunk's aggregate ratio (and values `> 1.0` also
    /// enable Page-0 short-circuiting on high-entropy non-dictionary chunks >= 32 KiB),
    /// falling back to `Uncompressed` if the ratio is not met.
    pub min_compression_ratio: f64,
}

pub fn version_from_i32(value: i32) -> Result<Version, ParquetError> {
    match value {
        1 => Ok(Version::V1),
        2 => Ok(Version::V2),
        _ => Err(fmt_err!(Unsupported, "unsupported parquet version {value}")),
    }
}

/// The `i64` value is expected to encode two `i32` values:
/// - The higher 32 bits represent the `level_id`.
/// - The lower 32 bits represent the optional `codec_id`.
///   `let value: i64 = (3 << 32) | 2;` Gzip with level 3.
pub fn compression_from_i64(value: i64) -> Result<CompressionOptions, ParquetError> {
    let codec_id = value as i32;
    let level_id = (value >> 32) as i32;
    match codec_id {
        0 => Ok(CompressionOptions::Uncompressed),
        1 => Ok(CompressionOptions::Snappy),
        2 => Ok(CompressionOptions::Gzip(Some(GzipLevel::try_new(
            level_id as u8,
        )?))),
        3 => Ok(CompressionOptions::Lzo),
        4 => Ok(CompressionOptions::Brotli(Some(BrotliLevel::try_new(
            level_id as u32,
        )?))),
        5 => Ok(CompressionOptions::Lz4),
        6 => Ok(CompressionOptions::Zstd(Some(ZstdLevel::try_new(
            level_id,
        )?))),
        7 => Ok(CompressionOptions::Lz4Raw),
        _ => Err(fmt_err!(
            Unsupported,
            "unsupported compression codec id: {codec_id}"
        )),
    }
}

/// Decodes a packed `(level << 32) | codec_id` wire value into a [`WriterCompression`] policy.
///
/// Wire codec ids `0..=7` match Parquet concrete codecs (same as [`compression_from_i64`]);
/// codec id `8` (`ParquetCompression.WRITER_COMPRESSION_AUTO`) selects per-ColumnChunk
/// adaptive compression, using `level_id` as the ZSTD level (defaulting `0` to level `1`).
pub fn writer_compression_from_i64(value: i64) -> Result<WriterCompression, ParquetError> {
    let codec_id = value as i32;
    let level_id = (value >> 32) as i32;
    match codec_id {
        0..=7 => Ok(WriterCompression::Explicit(compression_from_i64(value)?)),
        8 => {
            let zstd_level = if level_id == 0 {
                ZstdLevel::try_new(1)?
            } else {
                ZstdLevel::try_new(level_id)?
            };
            Ok(WriterCompression::Auto(zstd_level))
        }
        _ => Err(fmt_err!(
            Unsupported,
            "unsupported compression codec id: {codec_id}"
        )),
    }
}

pub struct ParquetWriter<W: Write> {
    writer: W,
    /// Data page compression policy (explicit concrete codec or per-ColumnChunk AUTO)
    compression: WriterCompression,
    /// Compute and write column statistics.
    statistics: bool,
    /// Encode arrays in native QDB format instead of nested lists.
    raw_array_encoding: bool,
    /// If `None` will be all written to a single row group.
    row_group_size: Option<usize>,
    /// if `None` will be DEFAULT_PAGE_SIZE bytes
    data_page_size: Option<usize>,
    version: Version,
    /// Sets sorting order of rows in the row group if any
    sorting_columns: Option<Vec<SortingColumn>>,
    /// Encode columns in parallel
    parallel: bool,
    /// Column indices that should have bloom filters
    bloom_filter_columns: HashSet<usize>,
    /// False positive probability for bloom filters
    bloom_filter_fpp: f64,
    /// Minimum compression ratio to keep compressed output
    min_compression_ratio: f64,
    /// Partition squash tracker value to embed in QdbMeta footer (-1 = not set)
    squash_tracker: i64,
    /// Apply-time `seqTxn` embedded in the `questdb` parquet footer KV's
    /// QdbMeta blob (-1 = not set). There is no separate `questdb.seqtxn` KV.
    seq_txn: SeqTxn,
    /// Enable whole-row-group adaptive encoding selection (RLE_DICTIONARY / DELTA_BINARY_PACKED /
    /// BYTE_STREAM_SPLIT) for DEFAULT-encoded columns. Enabled by default.
    adaptive_encoding: bool,
}

impl<W: Write> ParquetWriter<W> {
    /// Create a new writer
    pub fn new(writer: W) -> Self
    where
        W: Write,
    {
        ParquetWriter {
            writer,
            compression: WriterCompression::Explicit(CompressionOptions::Uncompressed),
            statistics: true,
            raw_array_encoding: false,
            row_group_size: None,
            data_page_size: None,
            sorting_columns: None,
            version: Version::V1,
            parallel: false,
            bloom_filter_columns: HashSet::new(),
            bloom_filter_fpp: DEFAULT_BLOOM_FILTER_FPP,
            min_compression_ratio: 0.0,
            squash_tracker: -1,
            seq_txn: SeqTxn::UNSET,
            adaptive_encoding: true,
        }
    }

    /// Set the compression used. Defaults to `Uncompressed`.
    pub fn with_compression(mut self, compression: impl Into<WriterCompression>) -> Self {
        self.compression = compression.into();
        self
    }

    /// Compute and write statistic
    pub fn with_statistics(mut self, statistics: bool) -> Self {
        self.statistics = statistics;
        self
    }

    /// Encode arrays in native QDB format instead of nested lists.
    pub fn with_raw_array_encoding(mut self, raw_array_encoding: bool) -> Self {
        self.raw_array_encoding = raw_array_encoding;
        self
    }

    /// Set the row group size (in number of rows) during writing. This can reduce memory pressure and improve
    /// writing performance.
    pub fn with_row_group_size(mut self, size: Option<usize>) -> Self {
        self.row_group_size = size;
        self
    }

    /// Sets the maximum bytes size of a data page. If `None` will be `DEFAULT_PAGE_SIZE` bytes.
    pub fn with_data_page_size(mut self, limit: Option<usize>) -> Self {
        self.data_page_size = limit;
        self
    }

    /// Sets the maximum bytes size of a data page. If `None` will be `DEFAULT_PAGE_SIZE` bytes.
    pub fn with_version(mut self, version: Version) -> Self {
        self.version = version;
        self
    }

    /// Sets sorting order of rows in the row group if any
    pub fn with_sorting_columns(mut self, sorting_columns: Option<Vec<SortingColumn>>) -> Self {
        self.sorting_columns = sorting_columns;
        self
    }

    /// Serialize columns in parallel
    pub fn with_parallel(mut self, parallel: bool) -> Self {
        self.parallel = parallel;
        self
    }

    /// Set which columns should have bloom filters written
    pub fn with_bloom_filter_columns(mut self, columns: HashSet<usize>) -> Self {
        self.bloom_filter_columns = columns;
        self
    }

    /// Set false positive probability for bloom filters.
    pub fn with_bloom_filter_fpp(mut self, fpp: f64) -> Self {
        debug_assert!(
            fpp > 0.0 && fpp < 1.0,
            "bloom filter fpp must be in (0.0, 1.0)"
        );
        self.bloom_filter_fpp = fpp;
        self
    }

    /// Set the minimum compression ratio to keep compressed output.
    /// A value of 0.0 means always keep compressed output.
    pub fn with_min_compression_ratio(mut self, min_compression_ratio: f64) -> Self {
        self.min_compression_ratio = min_compression_ratio;
        self
    }

    pub fn with_squash_tracker(mut self, squash_tracker: i64) -> Self {
        self.squash_tracker = squash_tracker;
        self
    }

    pub fn with_seq_txn(mut self, seq_txn: SeqTxn) -> Self {
        self.seq_txn = seq_txn;
        self
    }

    /// Enable or disable adaptive encoding selection for DEFAULT-encoded columns (default: `true`).
    pub fn with_adaptive_encoding(mut self, adaptive_encoding: bool) -> Self {
        self.adaptive_encoding = adaptive_encoding;
        self
    }

    fn write_options(&self) -> WriteOptions {
        WriteOptions {
            write_statistics: self.statistics,
            compression: pre_encode_compression(self.compression),
            version: self.version,
            row_group_size: self.row_group_size,
            data_page_size: self.data_page_size,
            raw_array_encoding: self.raw_array_encoding,
            bloom_filter_fpp: self.bloom_filter_fpp,
            min_compression_ratio: self.min_compression_ratio,
        }
    }

    pub fn chunked(
        self,
        parquet_schema: SchemaDescriptor,
        encodings: Vec<Encoding>,
    ) -> ParquetResult<ChunkedWriter<W>> {
        let compressions = encodings.iter().map(|_| None).collect();
        self.chunked_with_compressions(parquet_schema, encodings, compressions)
    }

    pub fn chunked_with_compressions(
        self,
        parquet_schema: SchemaDescriptor,
        encodings: Vec<Encoding>,
        per_column_compressions: Vec<Option<WriterCompression>>,
    ) -> ParquetResult<ChunkedWriter<W>> {
        let options = self.write_options();
        let global_compression = self.compression;
        let parallel = self.parallel;
        let file_write_options = FileWriteOptions {
            write_statistics: options.write_statistics,
            version: options.version,
            bloom_filter_fpp: options.bloom_filter_fpp,
        };

        let created_by = Some(QUESTDB_CREATED_BY.to_string());
        let writer = FileWriter::with_sorting_columns(
            self.writer,
            parquet_schema.clone(),
            file_write_options,
            created_by,
            self.sorting_columns,
        );
        Ok(ChunkedWriter {
            writer,
            parquet_schema,
            encodings,
            options,
            global_compression,
            per_column_compressions,
            bloom_filter_columns: self.bloom_filter_columns,
            parallel,
            adaptive_encoding: self.adaptive_encoding,
            chunk_ascii: None,
        })
    }

    /// Write the given `Partition` with the writer `W`. Returns the total size of the file.
    pub fn finish(self, partition: Partition) -> ParquetResult<u64> {
        let (schema, additional_meta) = to_parquet_schema(
            &partition,
            self.raw_array_encoding,
            self.squash_tracker,
            self.seq_txn,
        )?;
        let encodings = to_encodings(&partition);
        let compressions = to_compressions(&partition);
        let mut chunked = self.chunked_with_compressions(schema, encodings, compressions)?;
        chunked.write_chunk(&partition)?;
        chunked.finish(additional_meta)
    }
}

pub struct ChunkedWriter<W: Write> {
    writer: FileWriter<W>,
    parquet_schema: SchemaDescriptor,
    encodings: Vec<Encoding>,
    options: WriteOptions,
    global_compression: WriterCompression,
    per_column_compressions: Vec<Option<WriterCompression>>,
    bloom_filter_columns: HashSet<usize>,
    parallel: bool,
    adaptive_encoding: bool,
    // By row group written, then by column: whether every value of the column chunk is ASCII.
    // None unless track_chunk_ascii() asked for it.
    chunk_ascii: Option<Vec<Vec<bool>>>,
}

impl<W: Write> ChunkedWriter<W> {
    /// Makes the writer record, for each row group it writes from now on, which VARCHAR column
    /// chunks hold only ASCII values, by the bytes the encoder wrote. A writer that generates
    /// `_pm` passes them on, see [`Self::chunk_ascii`].
    pub fn track_chunk_ascii(&mut self) {
        self.chunk_ascii = Some(Vec::new());
    }

    /// By row group written since [`Self::track_chunk_ascii`], then by column: whether every
    /// value of the column chunk is ASCII. Empty when the writer does not track them.
    pub fn chunk_ascii(&self) -> &[Vec<bool>] {
        self.chunk_ascii.as_deref().unwrap_or(&[])
    }

    /// Write a chunk to the parquet writer.
    pub fn write_chunk(&mut self, partition: &Partition) -> ParquetResult<()> {
        self.write_chunk_cancellable(partition, None)
    }

    /// Write a chunk to the parquet writer, checking `cancel_flag` before each row group.
    pub fn write_chunk_cancellable(
        &mut self,
        partition: &Partition,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        let row_group_size = self
            .options
            .row_group_size
            .unwrap_or(DEFAULT_ROW_GROUP_SIZE);
        let partition_length = partition.columns[0].row_count;
        let row_group_range = (0..partition_length)
            .step_by(row_group_size)
            .map(move |offset| {
                let length = if offset + row_group_size > partition_length {
                    partition_length - offset
                } else {
                    row_group_size
                };
                (offset, length)
            });
        let schema = &self.parquet_schema;
        for (offset, length) in row_group_range {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "parquet write cancelled"));
                }
            }
            let (row_group, bloom_hashes, is_chunk_ascii) =
                create_row_group_from_partitions_with_adaptive(
                    &[partition],
                    offset,
                    offset + length,
                    schema.fields(),
                    &self.encodings,
                    self.options,
                    self.global_compression,
                    &self.per_column_compressions,
                    &self.bloom_filter_columns,
                    self.parallel,
                    self.chunk_ascii.is_some(),
                    self.adaptive_encoding,
                )?;
            self.writer.write(row_group, &bloom_hashes)?;
            if let Some(chunk_ascii) = self.chunk_ascii.as_mut() {
                chunk_ascii.push(is_chunk_ascii);
            }
        }
        Ok(())
    }

    pub fn write_row_group_from_partitions(
        &mut self,
        partitions: &[&Partition],
        first_partition_start: usize,
        last_partition_end: usize,
    ) -> ParquetResult<()> {
        let schema = &self.parquet_schema;
        let (row_group, bloom_hashes, is_chunk_ascii) =
            create_row_group_from_partitions_with_adaptive(
                partitions,
                first_partition_start,
                last_partition_end,
                schema.fields(),
                &self.encodings,
                self.options,
                self.global_compression,
                &self.per_column_compressions,
                &self.bloom_filter_columns,
                self.parallel,
                self.chunk_ascii.is_some(),
                self.adaptive_encoding,
            )?;
        self.writer.write(row_group, &bloom_hashes)?;
        if let Some(chunk_ascii) = self.chunk_ascii.as_mut() {
            chunk_ascii.push(is_chunk_ascii);
        }
        Ok(())
    }

    /// Write the footer of the parquet file. Returns the total size of the file.
    pub fn finish(&mut self, additional_meta: Vec<KeyValue>) -> ParquetResult<u64> {
        let size = self.writer.end(Some(additional_meta))?;
        Ok(size)
    }

    /// Returns the byte offset of the parquet footer within the file.
    /// Only valid after `finish()` has been called.
    pub fn parquet_footer_offset(&self) -> u64 {
        self.writer.parquet_footer_offset()
    }

    /// Returns the thrift row groups accumulated during writing.
    /// Page-index offsets are finalized by `finish()`.
    pub fn row_groups(&self) -> &[parquet2::thrift_format::RowGroup] {
        self.writer.row_groups()
    }

    /// Returns the parquet schema descriptor.
    pub fn schema(&self) -> &SchemaDescriptor {
        self.writer.schema()
    }

    /// Returns bloom filter bitsets captured during write, per row group per column.
    pub fn bloom_bitsets(&self) -> &[Vec<Option<Vec<u8>>>] {
        self.writer.bloom_bitsets()
    }

    /// Takes the bloom bitsets captured since the previous call.
    pub fn take_bloom_bitsets(&mut self) -> Vec<Vec<Option<Vec<u8>>>> {
        self.writer.take_bloom_bitsets()
    }
}

pub type BloomHashes = Vec<Option<Arc<Mutex<HashSet<u64>>>>>;

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn create_row_group(
    partition: &Partition,
    offset: usize,
    length: usize,
    column_types: &[ParquetType],
    encoding: &[Encoding],
    options: WriteOptions,
    per_column_compressions: &[Option<WriterCompression>],
    bloom_filter_columns: &HashSet<usize>,
    parallel: bool,
    check_ascii: bool,
) -> ParquetResult<(RowGroupIter<'static, ParquetError>, BloomHashes, Vec<bool>)> {
    create_row_group_with_compression(
        partition,
        offset,
        length,
        column_types,
        encoding,
        options,
        WriterCompression::Explicit(options.compression),
        per_column_compressions,
        bloom_filter_columns,
        parallel,
        check_ascii,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_row_group_with_compression(
    partition: &Partition,
    offset: usize,
    length: usize,
    column_types: &[ParquetType],
    encoding: &[Encoding],
    options: WriteOptions,
    global_compression: WriterCompression,
    per_column_compressions: &[Option<WriterCompression>],
    bloom_filter_columns: &HashSet<usize>,
    parallel: bool,
    check_ascii: bool,
) -> ParquetResult<(RowGroupIter<'static, ParquetError>, BloomHashes, Vec<bool>)> {
    // A single-partition row group is a degenerate multi-partition write with
    // one partition; the bounds collapse to (offset, offset + length).
    let partitions = [partition];
    create_row_group_from_partitions_with_adaptive(
        &partitions,
        offset,
        offset + length,
        column_types,
        encoding,
        options,
        global_compression,
        per_column_compressions,
        bloom_filter_columns,
        parallel,
        check_ascii,
        true,
    )
}

/// Creates a single RowGroup from multiple partitions.
///
/// This function merges data from multiple partitions into one RowGroup.
/// The first partition starts at `first_partition_start`, middle partitions
/// use all their data, and the last partition ends at `last_partition_end`.
///
/// # Arguments
/// * `partitions` - Slice of partition references to merge
/// * `first_partition_start` - Start offset in the first partition
/// * `last_partition_end` - End position (exclusive) in the last partition
/// * `column_types` - Parquet types for each column
/// * `encoding` - Encoding for each column
/// * `options` - Write options
/// * `parallel` - Whether to process columns in parallel
///
/// With `check_ascii`, also returns, by column, whether the column is VARCHAR and the bytes of
/// every value the row group holds are ASCII. Without it every flag is `false` and no byte is
/// checked.
#[allow(clippy::too_many_arguments)]
pub fn create_row_group_from_partitions(
    partitions: &[&Partition],
    first_partition_start: usize,
    last_partition_end: usize,
    column_types: &[ParquetType],
    encoding: &[Encoding],
    options: WriteOptions,
    per_column_compressions: &[Option<WriterCompression>],
    bloom_filter_columns: &HashSet<usize>,
    parallel: bool,
    check_ascii: bool,
) -> ParquetResult<(RowGroupIter<'static, ParquetError>, BloomHashes, Vec<bool>)> {
    create_row_group_from_partitions_with_adaptive(
        partitions,
        first_partition_start,
        last_partition_end,
        column_types,
        encoding,
        options,
        WriterCompression::Explicit(options.compression),
        per_column_compressions,
        bloom_filter_columns,
        parallel,
        check_ascii,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
fn create_row_group_from_partitions_with_adaptive(
    partitions: &[&Partition],
    first_partition_start: usize,
    last_partition_end: usize,
    column_types: &[ParquetType],
    encoding: &[Encoding],
    options: WriteOptions,
    global_compression: WriterCompression,
    per_column_compressions: &[Option<WriterCompression>],
    bloom_filter_columns: &HashSet<usize>,
    parallel: bool,
    check_ascii: bool,
    adaptive_encoding: bool,
) -> ParquetResult<(RowGroupIter<'static, ParquetError>, BloomHashes, Vec<bool>)> {
    if partitions.is_empty() {
        return Err(fmt_err!(
            InvalidLayout,
            "create_row_group_from_partitions: partitions cannot be empty"
        ));
    }
    let num_columns = partitions[0].columns.len();

    // Collect unique hash values for bloom filter construction.
    // See comment in create_row_group() for rationale on using HashSet vs direct bloom
    // filter writing. Memory: ~20 bytes per distinct value, ~20MB for 1M unique values.
    let bloom_hashes: BloomHashes = (0..num_columns)
        .map(|col_idx| {
            if bloom_filter_columns.contains(&col_idx) {
                Some(Arc::new(Mutex::new(HashSet::new())))
            } else {
                None
            }
        })
        .collect();

    // Per-column encoder closure. Calls into the new top-level dispatch in
    // `parquet_write::encode::encode_column_chunk`, which mirrors the decoder
    // side and handles single- and multi-partition writes uniformly.
    let col_to_iter = |col_idx: usize,
                       options: WriteOptions,
                       bloom_set: Option<Arc<Mutex<HashSet<u64>>>>|
     -> ParquetResult<(
        DynStreamingIterator<'static, parquet2::page::CompressedPage, ParquetError>,
        bool,
    )> {
        let column_type = &column_types[col_idx];
        let col_encoding = encoding[col_idx];
        let first_partition_column = partitions[0].columns[col_idx];
        let col_policy = column_compression(per_column_compressions, global_compression, col_idx);
        let pre_encode = pre_encode_compression(col_policy);

        // Designated timestamp columns force statistics on regardless of the
        // global write_statistics flag. Propagate concrete pre-encode compression
        // into `col_options` so V2 page headers and adaptive BYTE_STREAM_SPLIT
        // probing receive the exact concrete codec (e.g. Lz4Raw under AUTO).
        let col_options = if first_partition_column.designated_timestamp {
            WriteOptions {
                write_statistics: true,
                compression: pre_encode,
                ..options
            }
        } else {
            WriteOptions { compression: pre_encode, ..options }
        };

        // Build the per-partition Column slice for this column index.
        let mut columns: Vec<Column> = partitions
            .iter()
            .map(|partition| partition.columns[col_idx])
            .collect();

        // The strided designated-timestamp encoder iterates the whole merge
        // index (it takes no row-group bounds). When write_chunk splits a
        // partition into multiple row groups, narrow that single column to this
        // row group's window so it isn't re-emitted in full for every group.
        if columns.len() == 1 && columns[0].strided_timestamp_16 {
            columns[0] =
                columns[0].strided_row_group_slice(first_partition_start, last_partition_end)?;
        }

        // Whole-row-group adaptive RleDictionary applies only when the column uses
        // DEFAULT encoding (no explicit user override), is not a designated timestamp,
        // and uses its type's default baseline encoding.
        let is_adaptive = adaptive_encoding
            && first_partition_column
                .parquet_encoding_config
                .encoding()
                .is_none()
            && !first_partition_column.designated_timestamp
            && col_encoding == encoding_map(first_partition_column.data_type)
            && rle_dictionary::is_adaptive_dict_type(first_partition_column.data_type.tag());

        let (pages, is_ascii) = encode_column_chunk_adaptive_checking_ascii(
            col_encoding,
            column_type,
            &columns,
            first_partition_start,
            last_partition_end,
            col_options,
            bloom_set,
            check_ascii,
            is_adaptive,
        )?;

        let col_compression = resolve_column_chunk_compression(
            col_policy,
            column_type,
            first_partition_column.data_type.tag(),
            &pages,
        );
        let compressor = Compressor::new(
            pages.into_iter().map(Ok),
            col_compression,
            vec![],
            col_options.min_compression_ratio,
        );
        Ok((DynStreamingIterator::new(compressor), is_ascii))
    };

    let columns: Vec<_> = if parallel {
        POOL.install(|| {
            (0..num_columns)
                .into_par_iter()
                .zip(&bloom_hashes)
                .map(|(col_idx, bloom)| col_to_iter(col_idx, options, bloom.clone()))
                .collect::<ParquetResult<Vec<_>>>()
        })?
    } else {
        (0..num_columns)
            .zip(&bloom_hashes)
            .map(|(col_idx, bloom)| col_to_iter(col_idx, options, bloom.clone()))
            .collect::<ParquetResult<Vec<_>>>()?
    };

    let (columns, is_chunk_ascii): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    Ok((
        DynIter::new(columns.into_iter().map(Ok)),
        bloom_hashes,
        is_chunk_ascii,
    ))
}
