use std::cell::RefCell;
use std::collections::HashSet;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::parquet::error::fmt_err;
use parquet2::bloom_filter::BloomFilterBuilder;
use parquet2::compression::{
    compress as compress_page_bytes, BrotliLevel, CompressionOptions, GzipLevel, ZstdLevel,
};
use parquet2::encoding::Encoding;
use parquet2::metadata::{KeyValue, SchemaDescriptor, SortingColumn};
use parquet2::page::{CompressedPage, DataPage, DataPageHeader, Page};
use parquet2::schema::types::{ParquetType, PhysicalType};
use parquet2::write::{
    compress_all_pages, Compressor, DynIter, DynStreamingIterator, FileWriter, RowGroupIter,
    Version, WriteOptions as FileWriteOptions,
};
use qdb_core::col_type::ColumnTypeTag;
use qdb_parquet_meta::convert::QUESTDB_CREATED_BY;
use qdb_parquet_meta::SeqTxn;

use crate::parquet_write::encode::encode_column_chunk_adaptive_checking_ascii;
use crate::parquet_write::encoders::rle_dictionary;
use crate::parquet_write::schema::{
    encoding_map, to_compressions, to_encodings, to_parquet_schema, Column, Partition,
};
use crate::parquet_write::sizing::{next_row_group_end, normalize_max_bytes};
pub use crate::parquet_write::sizing::{DEFAULT_ROW_GROUP_MAX_BYTES, DEFAULT_ROW_GROUP_SIZE};

use crate::parquet::error::{ParquetError, ParquetResult};
use crate::POOL;
use rayon::prelude::*;

pub const DEFAULT_BLOOM_FILTER_FPP: f64 = 0.01;

/// Minimum total uncompressed encoded bytes in a column chunk for [`WriterCompression::Auto`]
/// to select `Zstd` over `Lz4Raw`.
pub const AUTO_ZSTD_MIN_CHUNK_BYTES: usize = 32 * 1024;

/// Minimum uncompressed payload size of the first `RLE_DICTIONARY` index data page before
/// [`WriterCompression::Auto`] probes `Zstd` when `Lz4Raw` fails to compress it.
const AUTO_DICT_ZSTD_MIN_PAGE_BYTES: usize = 4 * 1024;

/// Default `Lz4Raw` ratio floor below which an `RLE_DICTIONARY` index page is considered
/// incompressible by LZ77 alone (e.g. Zipf-skewed bit-packed dictionary codes).
const AUTO_DICT_LZ4_FALLBACK_RATIO: f64 = 1.10;

/// Minimum `Zstd` compression ratio (`>= 20%` byte savings) required for [`WriterCompression::Auto`]
/// to upgrade an `RLE_DICTIONARY` chunk whose `Lz4Raw` probe failed; protects hot-read latency
/// against paying ZSTD decompression for negligible space savings.
const AUTO_DICT_ZSTD_MIN_RATIO: f64 = 1.25;

/// Cap the probe prefix to 64 KiB so bit-packed dictionary entropy probing stays fast and
/// bounds per-thread `AUTO_PROBE_SCRATCH` memory on long-lived Rayon workers.
const AUTO_DICT_PROBE_MAX_BYTES: usize = 64 * 1024;
const AUTO_PROBE_SCRATCH_MAX_CAP: usize = 128 * 1024;

thread_local! {
    static AUTO_PROBE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Compression policy requested for a file or individual column before resolving
/// per-ColumnChunk adaptive codecs.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum WriterCompression {
    /// Explicit concrete Parquet codec — always honored verbatim (never overridden).
    Explicit(CompressionOptions),
    /// Per-ColumnChunk adaptive compression:
    /// - `RLE_DICTIONARY`-encoded chunks (`>= 32 KiB`, checked first) whose bit-packed
    ///   index stream cannot be compressed by `Lz4Raw` (Zipf-skewed codes where LZ77 fails)
    ///   upgrade to `Zstd(level)` only when `Zstd` achieves `>= 1.25x` savings (and meets
    ///   `min_compression_ratio`); well-compressible dictionary chunks stay on `Lz4Raw`
    ///   and high-entropy chunks fall back to `Uncompressed`.
    /// - Non-dictionary variable-width non-symbol `ByteArray` chunks (`VARCHAR`, `STRING`,
    ///   `BINARY`) with at least [`AUTO_ZSTD_MIN_CHUNK_BYTES`] (32 KiB) of encoded page
    ///   data probe Page-0 (up to 64 KiB) with both `Lz4Raw` and `Zstd(level)` and upgrade
    ///   to `Zstd(level)` only when `Zstd` is at least 40% smaller than `Lz4Raw`
    ///   (`zstd_len * 10 <= lz4_len * 6`); otherwise they stay on `Lz4Raw`.
    /// - All other fixed-width, `ARRAY`, and small chunks (`< 32 KiB`) use `Lz4Raw`.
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

/// Returns the uncompressed payload bytes that Parquet compresses for a data page
/// (the full buffer for V1, or the post-levels slice for V2).
#[inline]
fn data_page_compressible_slice(dp: &DataPage) -> &[u8] {
    match &dp.header {
        DataPageHeader::V1(_) => &dp.buffer,
        DataPageHeader::V2(header) => {
            let levels_len = (header.repetition_levels_byte_length
                + header.definition_levels_byte_length) as usize;
            if levels_len <= dp.buffer.len() {
                &dp.buffer[levels_len..]
            } else {
                &dp.buffer
            }
        }
    }
}

/// Probes whether a `RLE_DICTIONARY`-encoded column chunk whose bit-packed index stream
/// defeats `Lz4Raw` (LZ77-only) benefits substantially (`>= 1.25x`) from `Zstd` entropy coding.
fn should_upgrade_dict_chunk_to_zstd(
    pages: &[Page],
    zstd_level: ZstdLevel,
    min_compression_ratio: f64,
) -> bool {
    if !matches!(pages.first(), Some(Page::Dict(_))) {
        return false;
    }
    let Some(full_sample) = pages.iter().find_map(|p| match p {
        Page::Data(dp) => {
            let slice = data_page_compressible_slice(dp);
            (slice.len() >= AUTO_DICT_ZSTD_MIN_PAGE_BYTES).then_some(slice)
        }
        Page::Dict(_) => None,
    }) else {
        return false;
    };
    let sample = &full_sample[..full_sample.len().min(AUTO_DICT_PROBE_MAX_BYTES)];

    let lz4_floor = if min_compression_ratio > 1.0 {
        min_compression_ratio
    } else {
        AUTO_DICT_LZ4_FALLBACK_RATIO
    };
    let zstd_floor = AUTO_DICT_ZSTD_MIN_RATIO.max(min_compression_ratio);

    AUTO_PROBE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        scratch.clear();
        let upgrade = (|| {
            if compress_page_bytes(CompressionOptions::Lz4Raw, sample, &mut scratch).is_err() {
                return false;
            }
            let lz4_len = scratch.len();
            if lz4_len > 0 && (sample.len() as f64) >= (lz4_len as f64) * lz4_floor {
                // LZ4 already compresses this dictionary chunk well: keep LZ4_RAW for max read speed.
                return false;
            }

            scratch.clear();
            if compress_page_bytes(
                CompressionOptions::Zstd(Some(zstd_level)),
                sample,
                &mut scratch,
            )
            .is_err()
            {
                return false;
            }
            let zstd_len = scratch.len();
            zstd_len > 0 && (sample.len() as f64) >= (zstd_len as f64) * zstd_floor
        })();
        if scratch.capacity() > AUTO_PROBE_SCRATCH_MAX_CAP {
            scratch.clear();
            scratch.shrink_to(AUTO_PROBE_SCRATCH_MAX_CAP);
        }
        upgrade
    })
}

/// Probes whether a non-dictionary variable-width text/binary column chunk (`>= 32 KiB`)
/// gains substantially (`>= 40%` smaller compressed output than `Lz4Raw`) from `Zstd`
/// entropy coding on its Page-0 sample (up to 64 KiB). High-compressibility text (URLs,
/// JSON, logs) upgrades to `Zstd`; incompressible or already-LZ4-compact data stays on
/// `Lz4Raw` (with normal ratio fallback to `Uncompressed` if incompressible).
fn should_upgrade_text_chunk_to_zstd(pages: &[Page], zstd_level: ZstdLevel) -> bool {
    let sample_page = pages
        .iter()
        .find_map(|p| match p {
            Page::Data(dp) => {
                let slice = data_page_compressible_slice(dp);
                (slice.len() >= AUTO_DICT_ZSTD_MIN_PAGE_BYTES).then_some(slice)
            }
            Page::Dict(_) => None,
        })
        .or_else(|| {
            pages.iter().find_map(|p| match p {
                Page::Data(dp) => {
                    let slice = data_page_compressible_slice(dp);
                    (!slice.is_empty()).then_some(slice)
                }
                Page::Dict(_) => None,
            })
        });
    let Some(full_sample) = sample_page else {
        return false;
    };
    let sample = &full_sample[..full_sample.len().min(AUTO_DICT_PROBE_MAX_BYTES)];

    AUTO_PROBE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        scratch.clear();
        let upgrade = (|| {
            if compress_page_bytes(CompressionOptions::Lz4Raw, sample, &mut scratch).is_err() {
                return false;
            }
            let lz4_len = scratch.len();
            if lz4_len == 0 {
                return false;
            }

            scratch.clear();
            if compress_page_bytes(
                CompressionOptions::Zstd(Some(zstd_level)),
                sample,
                &mut scratch,
            )
            .is_err()
            {
                return false;
            }
            let zstd_len = scratch.len();
            // Upgrade to ZSTD only when ZSTD saves >= 40% over LZ4_RAW.
            zstd_len > 0 && zstd_len.saturating_mul(10) <= lz4_len.saturating_mul(6)
        })();
        if scratch.capacity() > AUTO_PROBE_SCRATCH_MAX_CAP {
            scratch.clear();
            scratch.shrink_to(AUTO_PROBE_SCRATCH_MAX_CAP);
        }
        upgrade
    })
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
/// and the exact uncompressed encoded pages.
#[inline]
pub(crate) fn resolve_column_chunk_compression(
    policy: WriterCompression,
    column_type: &ParquetType,
    column_tag: ColumnTypeTag,
    pages: &[Page],
    min_compression_ratio: f64,
) -> CompressionOptions {
    match policy {
        WriterCompression::Explicit(opts) => opts,
        WriterCompression::Auto(zstd_level) => {
            let total_bytes: usize = pages
                .iter()
                .map(|p| match p {
                    Page::Data(dp) => dp.buffer.len(),
                    Page::Dict(dp) => dp.buffer.len(),
                })
                .sum();
            if total_bytes < AUTO_ZSTD_MIN_CHUNK_BYTES {
                return CompressionOptions::Lz4Raw;
            }
            // Dictionary-encoded chunks (including VARCHAR/STRING/BINARY) only upgrade to
            // ZSTD when LZ4_RAW fails to compress the bit-packed index stream.
            if matches!(pages.first(), Some(Page::Dict(_))) {
                return if should_upgrade_dict_chunk_to_zstd(
                    pages,
                    zstd_level,
                    min_compression_ratio,
                ) {
                    CompressionOptions::Zstd(Some(zstd_level))
                } else {
                    CompressionOptions::Lz4Raw
                };
            }
            if is_auto_zstd_eligible_column(column_type, column_tag)
                && should_upgrade_text_chunk_to_zstd(pages, zstd_level)
            {
                return CompressionOptions::Zstd(Some(zstd_level));
            }
            CompressionOptions::Lz4Raw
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
    /// If `None`, defaults to [`DEFAULT_ROW_GROUP_SIZE`] rows.
    row_group_size: Option<usize>,
    /// Maximum uncompressed payload bytes per row group (`None` disables the byte ceiling).
    row_group_max_bytes: Option<usize>,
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
    /// Allow adaptive encoding selection to emit `BYTE_STREAM_SPLIT` on FLOAT/DOUBLE columns.
    /// Explicit per-column `PARQUET(BYTE_STREAM_SPLIT)` overrides are unaffected by this gate.
    adaptive_byte_stream_split: bool,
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
            row_group_max_bytes: Some(DEFAULT_ROW_GROUP_MAX_BYTES),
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
            adaptive_byte_stream_split: true,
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

    /// Set the maximum uncompressed payload bytes per row group (`None` or `Some(0)` disables the byte cap).
    pub fn with_row_group_max_bytes(mut self, limit: Option<usize>) -> Self {
        self.row_group_max_bytes = normalize_max_bytes(limit);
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

    /// Enable or disable adaptive `BYTE_STREAM_SPLIT` selection for DEFAULT-encoded FLOAT/DOUBLE
    /// columns. Explicit per-column `PARQUET(BYTE_STREAM_SPLIT)` overrides still apply.
    pub fn with_adaptive_byte_stream_split(mut self, adaptive_byte_stream_split: bool) -> Self {
        self.adaptive_byte_stream_split = adaptive_byte_stream_split;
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
            row_group_max_bytes: self.row_group_max_bytes,
            global_compression,
            per_column_compressions,
            bloom_filter_columns: self.bloom_filter_columns,
            parallel,
            adaptive_encoding: self.adaptive_encoding,
            adaptive_byte_stream_split: self.adaptive_byte_stream_split,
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
    row_group_max_bytes: Option<usize>,
    global_compression: WriterCompression,
    per_column_compressions: Vec<Option<WriterCompression>>,
    bloom_filter_columns: HashSet<usize>,
    parallel: bool,
    adaptive_encoding: bool,
    adaptive_byte_stream_split: bool,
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
            .unwrap_or(DEFAULT_ROW_GROUP_SIZE)
            .max(1);
        let partition_length = partition.columns[0].row_count;
        let schema = &self.parquet_schema;
        let mut offset = 0usize;
        while offset < partition_length {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "parquet write cancelled"));
                }
            }
            let end = next_row_group_end(
                partition,
                offset,
                partition_length,
                row_group_size,
                self.row_group_max_bytes,
            );
            let (row_group, bloom_hashes, is_chunk_ascii) =
                create_row_group_from_partitions_with_adaptive(
                    &[partition],
                    offset,
                    end,
                    schema.fields(),
                    &self.encodings,
                    self.options,
                    self.global_compression,
                    &self.per_column_compressions,
                    &self.bloom_filter_columns,
                    self.parallel,
                    self.chunk_ascii.is_some(),
                    self.adaptive_encoding,
                    self.adaptive_byte_stream_split,
                )?;
            self.writer.write(row_group, &bloom_hashes)?;
            if let Some(chunk_ascii) = self.chunk_ascii.as_mut() {
                chunk_ascii.push(is_chunk_ascii);
            }
            offset = end;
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
                self.adaptive_byte_stream_split,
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

    /// Extracts an immutable [`ColumnEncodeConfig`] matching this `ChunkedWriter`'s exact
    /// schema, encodings, compression policy, Bloom filter settings, adaptive encoding toggle,
    /// and ASCII tracking flag.
    pub fn column_encode_config(&self) -> ColumnEncodeConfig {
        ColumnEncodeConfig {
            parquet_schema: self.parquet_schema.clone(),
            encodings: self.encodings.clone(),
            global_compression: self.global_compression,
            per_column_compressions: self.per_column_compressions.clone(),
            write_options: self.options,
            bloom_filter_columns: self.bloom_filter_columns.clone(),
            adaptive_encoding: self.adaptive_encoding,
            adaptive_byte_stream_split: self.adaptive_byte_stream_split,
            check_ascii: self.chunk_ascii.is_some(),
        }
    }

    /// Sequentially writes ONE row group of pre-encoded, pre-compressed, Bloom-materialized
    /// [`EncodedColumnChunk`]s to the underlying writer, updates `chunk_ascii` if enabled, and
    /// immediately frees all compressed page buffers.
    ///
    /// `encoded` must contain one chunk per schema column in column index order
    /// (`encoded[i].column_index == i`).
    pub fn write_encoded_row_group(
        &mut self,
        encoded: Vec<EncodedColumnChunk>,
    ) -> ParquetResult<()> {
        let expected_cols = self.parquet_schema.fields().len();
        if encoded.len() != expected_cols {
            return Err(fmt_err!(
                InvalidLayout,
                "write_encoded_row_group: column count {} != schema column count {}",
                encoded.len(),
                expected_cols
            ));
        }

        let mut col_iters: Vec<DynStreamingIterator<'static, CompressedPage, ParquetError>> =
            Vec::with_capacity(expected_cols);
        let mut bloom_hashes: BloomHashes = Vec::with_capacity(expected_cols);
        let mut is_chunk_ascii: Vec<bool> = Vec::with_capacity(expected_cols);

        for (expected_idx, chunk) in encoded.into_iter().enumerate() {
            if chunk.column_index != expected_idx {
                return Err(fmt_err!(
                    InvalidLayout,
                    "write_encoded_row_group: chunk column_index {} != expected {}",
                    chunk.column_index,
                    expected_idx
                ));
            }
            col_iters.push(DynStreamingIterator::new(VecCompressedPageIter::new(
                chunk.pages,
            )));
            bloom_hashes.push(chunk.bloom.map(|b| Arc::new(Mutex::new(b))));
            is_chunk_ascii.push(chunk.is_ascii);
        }

        let row_group: RowGroupIter<'static, ParquetError> =
            DynIter::new(col_iters.into_iter().map(Ok));
        self.writer.write(row_group, &bloom_hashes)?;
        if let Some(chunk_ascii) = self.chunk_ascii.as_mut() {
            chunk_ascii.push(is_chunk_ascii);
        }
        Ok(())
    }
}

/// Pre-encoded, pre-compressed, Bloom-materialized output of ONE `(row_group, column)`.
///
/// Produced by [`encode_single_column_chunk`] on a single worker thread and consumed by
/// [`ChunkedWriter::write_encoded_row_group`].
pub struct EncodedColumnChunk {
    pub pages: Vec<CompressedPage>,
    pub bloom: Option<BloomFilterBuilder>,
    pub is_ascii: bool,
    pub column_index: usize,
}

/// Immutable per-column encoding configuration shared (`&ColumnEncodeConfig`) across
/// external worker threads with zero shared mutable state.
#[derive(Clone)]
pub struct ColumnEncodeConfig {
    pub parquet_schema: SchemaDescriptor,
    pub encodings: Vec<Encoding>,
    pub global_compression: WriterCompression,
    pub per_column_compressions: Vec<Option<WriterCompression>>,
    pub write_options: WriteOptions,
    pub bloom_filter_columns: HashSet<usize>,
    pub adaptive_encoding: bool,
    pub adaptive_byte_stream_split: bool,
    pub check_ascii: bool,
}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}
    let _ = assert_send_sync::<ColumnEncodeConfig>;
    let _ = assert_send::<EncodedColumnChunk>;
};

/// Computes the exact `[row_lo, row_hi)` row-group boundaries for `partition`, identical to
/// [`ChunkedWriter::write_chunk`].
pub fn compute_row_group_ranges(
    partition: &Partition,
    row_group_size: Option<usize>,
    row_group_max_bytes: Option<usize>,
) -> Vec<(usize, usize)> {
    if partition.columns.is_empty() {
        return Vec::new();
    }
    let rg_size = row_group_size.unwrap_or(DEFAULT_ROW_GROUP_SIZE).max(1);
    let max_bytes = normalize_max_bytes(row_group_max_bytes);
    let partition_length = partition.columns[0].row_count;
    let mut ranges = Vec::new();
    let mut offset = 0usize;
    while offset < partition_length {
        let end = next_row_group_end(partition, offset, partition_length, rg_size, max_bytes);
        ranges.push((offset, end));
        offset = end;
    }
    ranges
}

/// Pure single-threaded kernel: encodes, eagerly compresses (honoring [`WriterCompression::Auto`]
/// and `min_compression_ratio`), and eagerly materializes the Split-Block Bloom filter for ONE
/// column slice `[row_lo..row_hi)` of `partition`.
///
/// Uses ZERO `crate::POOL` / Rayon threads and mutates NO shared state, so external schedulers
/// (such as QuestDB's Java `WorkerPool`) can invoke it concurrently across distinct
/// `(row_group, col_idx)` pairs over the same immutable `&Partition` and `&ColumnEncodeConfig`.
pub fn encode_single_column_chunk(
    partition: &Partition,
    col_idx: usize,
    row_lo: usize,
    row_hi: usize,
    cfg: &ColumnEncodeConfig,
) -> ParquetResult<EncodedColumnChunk> {
    if col_idx >= partition.columns.len()
        || col_idx >= cfg.parquet_schema.fields().len()
        || col_idx >= cfg.encodings.len()
    {
        return Err(fmt_err!(
            InvalidLayout,
            "encode_single_column_chunk: col_idx {col_idx} out of bounds (cols={}, fields={}, encodings={})",
            partition.columns.len(),
            cfg.parquet_schema.fields().len(),
            cfg.encodings.len()
        ));
    }

    let column_type = &cfg.parquet_schema.fields()[col_idx];
    let col_encoding = cfg.encodings[col_idx];
    let first_partition_column = partition.columns[col_idx];
    if row_lo > row_hi || row_hi > first_partition_column.row_count {
        return Err(fmt_err!(
            InvalidLayout,
            "encode_single_column_chunk: invalid row range [{}..{}) for column '{}' with {} rows",
            row_lo,
            row_hi,
            first_partition_column.name,
            first_partition_column.row_count
        ));
    }
    let col_policy = column_compression(
        &cfg.per_column_compressions,
        cfg.global_compression,
        col_idx,
    );
    let pre_encode = pre_encode_compression(col_policy);

    let col_options = if first_partition_column.designated_timestamp {
        WriteOptions {
            write_statistics: true,
            compression: pre_encode,
            ..cfg.write_options
        }
    } else {
        WriteOptions { compression: pre_encode, ..cfg.write_options }
    };

    let mut col = first_partition_column;
    if col.strided_timestamp_16 {
        col = col.strided_row_group_slice(row_lo, row_hi)?;
    }

    let is_adaptive = cfg.adaptive_encoding
        && first_partition_column
            .parquet_encoding_config
            .encoding()
            .is_none()
        && !first_partition_column.designated_timestamp
        && col_encoding == encoding_map(first_partition_column.data_type)
        && rle_dictionary::is_adaptive_dict_type(first_partition_column.data_type.tag());

    let bloom_arc = cfg
        .bloom_filter_columns
        .contains(&col_idx)
        .then(|| Arc::new(Mutex::new(BloomFilterBuilder::new())));

    let (pages, is_ascii) = encode_column_chunk_adaptive_checking_ascii(
        col_encoding,
        column_type,
        &[col],
        row_lo,
        row_hi,
        col_options,
        bloom_arc.clone(),
        cfg.check_ascii,
        is_adaptive,
        cfg.adaptive_byte_stream_split,
    )?;

    let col_compression = resolve_column_chunk_compression(
        col_policy,
        column_type,
        first_partition_column.data_type.tag(),
        &pages,
        col_options.min_compression_ratio,
    );
    let compressed_pages =
        compress_all_pages(pages, col_compression, col_options.min_compression_ratio)?;

    let bloom = bloom_arc.map(|arc| {
        let mut builder = Arc::try_unwrap(arc)
            .ok()
            .expect("sole owner of column BloomFilterBuilder")
            .into_inner()
            .expect("unpoisoned column BloomFilterBuilder mutex");
        builder.materialize_in_place(col_options.bloom_filter_fpp);
        builder
    });

    Ok(EncodedColumnChunk {
        pages: compressed_pages,
        bloom,
        is_ascii,
        column_index: col_idx,
    })
}

/// Tiny zero-copy `FallibleStreamingIterator` owning a `Vec<CompressedPage>`.
struct VecCompressedPageIter {
    pages: std::vec::IntoIter<CompressedPage>,
    current: Option<CompressedPage>,
}

impl VecCompressedPageIter {
    #[inline]
    fn new(pages: Vec<CompressedPage>) -> Self {
        Self { pages: pages.into_iter(), current: None }
    }
}

impl parquet2::FallibleStreamingIterator for VecCompressedPageIter {
    type Item = CompressedPage;
    type Error = ParquetError;

    #[inline]
    fn advance(&mut self) -> ParquetResult<()> {
        self.current = self.pages.next();
        Ok(())
    }

    #[inline]
    fn get(&self) -> Option<&Self::Item> {
        self.current.as_ref()
    }
}

pub type BloomHashes = Vec<Option<Arc<Mutex<parquet2::bloom_filter::BloomFilterBuilder>>>>;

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
        true,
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
    adaptive_byte_stream_split: bool,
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
        adaptive_byte_stream_split,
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
    adaptive_byte_stream_split: bool,
) -> ParquetResult<(RowGroupIter<'static, ParquetError>, BloomHashes, Vec<bool>)> {
    if partitions.is_empty() {
        return Err(fmt_err!(
            InvalidLayout,
            "create_row_group_from_partitions: partitions cannot be empty"
        ));
    }
    let num_columns = partitions[0].columns.len();

    // Zero-HashSet Split-Block bloom filter builders: dictionary encoders populate the
    // exact Split-Block bitset directly from unique dictionary entries; non-dictionary
    // encoders buffer hashes linearly with an L1-resident HyperLogLog NDV estimator.
    let bloom_hashes: BloomHashes = (0..num_columns)
        .map(|col_idx| {
            if bloom_filter_columns.contains(&col_idx) {
                Some(Arc::new(Mutex::new(
                    parquet2::bloom_filter::BloomFilterBuilder::new(),
                )))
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
                       bloom_set: Option<
        Arc<Mutex<parquet2::bloom_filter::BloomFilterBuilder>>,
    >|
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
            adaptive_byte_stream_split,
        )?;

        let col_compression = resolve_column_chunk_compression(
            col_policy,
            column_type,
            first_partition_column.data_type.tag(),
            &pages,
            col_options.min_compression_ratio,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::schema::{Column, ParquetEncodingConfig, Partition};
    use parquet2::compression::Compression;
    use parquet2::read::read_metadata;
    use qdb_core::col_type::ColumnType;
    use std::io::Cursor;

    fn make_long_col(name: &'static str, vals: &[i64]) -> Column {
        let bytes: &[u8] = unsafe {
            std::slice::from_raw_parts(vals.as_ptr() as *const u8, std::mem::size_of_val(vals))
        };
        Column {
            id: 0,
            name,
            data_type: ColumnType::new(ColumnTypeTag::Long, 0),
            row_count: vals.len(),
            column_top: 0,
            primary_data: unsafe { std::mem::transmute::<&[u8], &'static [u8]>(bytes) },
            secondary_data: &[],
            symbol_offsets: &[],
            designated_timestamp: false,
            not_null_hint: true,
            strided_timestamp_16: false,
            designated_timestamp_ascending: true,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
            dense_symbol_dictionary: false,
        }
    }

    #[test]
    fn test_auto_compression_dict_zipf_vs_uniform_vs_compressible_and_explicit() {
        // 80_000 rows:
        // - col 0 (`zipf_id`): 2_000 distinct 64-bit hashes with steep Zipf skew (~11-bit packed
        //   dictionary codes; LZ4 cannot match byte-aligned repeats, ZSTD FSE/Huffman crushes it
        //   >= 1.25x -> AUTO upgrades to ZSTD!).
        // - col 1 (`uniform_id`): 4_000 distinct 64-bit hashes sampled uniformly (~12-bit packed
        //   codes with near-maximal entropy; neither LZ4 nor ZSTD compresses -> AUTO leaves
        //   UNCOMPRESSED!).
        // - col 2 (`low_card`): 4 distinct values in runs -> LZ4 compresses easily -> AUTO keeps
        //   LZ4_RAW for maximum hot-read speed!
        let n = 80_000usize;
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let zipf_pool: Vec<i64> = (0..2_000)
            .map(|_| (next_u64() as i64).max(i64::MIN + 1))
            .collect();
        let unif_pool: Vec<i64> = (0..4_000)
            .map(|_| (next_u64() as i64).max(i64::MIN + 1))
            .collect();

        let mut zipf_vals = Vec::with_capacity(n);
        let mut unif_vals = Vec::with_capacity(n);
        let mut low_vals = Vec::with_capacity(n);
        for i in 0..n {
            let r = (next_u64() % 1000) as usize;
            let z_idx = if r < 600 {
                // 60% of traffic hits top 8 hot keys (classic Zipf power-law head)
                (next_u64() % 8) as usize
            } else if r < 850 {
                8 + (next_u64() % 64) as usize
            } else {
                72 + (next_u64() as usize) % (zipf_pool.len() - 72)
            };
            zipf_vals.push(zipf_pool[z_idx]);
            unif_vals.push(unif_pool[(next_u64() as usize) % unif_pool.len()]);
            low_vals.push((i / 64 % 4) as i64);
        }

        let make_part = || Partition {
            table: "dict_auto".to_string(),
            columns: vec![
                make_long_col("zipf_id", &zipf_vals),
                make_long_col("uniform_id", &unif_vals),
                make_long_col("low_card", &low_vals),
            ],
        };

        // 1. AUTO policy with default min_compression_ratio = 1.2
        let mut buf_auto = Vec::new();
        ParquetWriter::new(&mut buf_auto)
            .with_compression(WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()))
            .with_row_group_size(Some(n))
            .with_row_group_max_bytes(None)
            .with_min_compression_ratio(1.2)
            .finish(make_part())
            .unwrap();
        let meta_auto = read_metadata(&mut Cursor::new(&buf_auto)).unwrap();
        let cols_auto = meta_auto.row_groups[0].columns();
        assert_eq!(
            cols_auto[0].compression(),
            Compression::Zstd,
            "Zipf-skewed RLE_DICTIONARY chunk where LZ4 fails must upgrade to ZSTD under AUTO"
        );
        assert_eq!(
            cols_auto[1].compression(),
            Compression::Uncompressed,
            "Uniform high-entropy RLE_DICTIONARY chunk must fall back to UNCOMPRESSED"
        );
        assert_eq!(
            cols_auto[2].compression(),
            Compression::Lz4Raw,
            "Well-compressible RLE_DICTIONARY chunk must stay on LZ4_RAW for max hot-read speed"
        );

        // 2. Explicit LZ4_RAW policy must NEVER be overridden to ZSTD even on the Zipf column.
        let mut buf_lz4 = Vec::new();
        ParquetWriter::new(&mut buf_lz4)
            .with_compression(WriterCompression::Explicit(CompressionOptions::Lz4Raw))
            .with_row_group_size(Some(n))
            .with_row_group_max_bytes(None)
            .with_min_compression_ratio(1.2)
            .finish(make_part())
            .unwrap();
        let meta_lz4 = read_metadata(&mut Cursor::new(&buf_lz4)).unwrap();
        assert_ne!(
            meta_lz4.row_groups[0].columns()[0].compression(),
            Compression::Zstd
        );
        // Verify ZSTD actually saved substantial space on the Zipf column (dict page + data page combined).
        assert!(
            cols_auto[0].compressed_size() * 100
                <= meta_lz4.row_groups[0].columns()[0].compressed_size() * 85,
            "ZSTD upgrade should save >= 15% total bytes on Zipf dict column (auto={} vs lz4={})",
            cols_auto[0].compressed_size(),
            meta_lz4.row_groups[0].columns()[0].compressed_size()
        );
    }

    #[test]
    fn test_parquet_writer_dual_threshold_row_group_max_bytes() {
        let n = 1_000usize;
        let vals: Vec<i64> = (0..n as i64).collect();
        // 10 LONG columns = 80 bytes/row -> 1_000 rows = 80_000 bytes.
        // Set row_group_size = 10_000 rows, row_group_max_bytes = 20_000 bytes (250 rows/RG -> 4 RGs).
        let cols: Vec<Column> = (0..10).map(|_| make_long_col("c", &vals)).collect();
        let part = Partition { table: "wide_rg".to_string(), columns: cols };

        let mut buf = Vec::new();
        ParquetWriter::new(&mut buf)
            .with_row_group_size(Some(10_000))
            .with_row_group_max_bytes(Some(20_000))
            .finish(part)
            .unwrap();
        let meta = read_metadata(&mut Cursor::new(&buf)).unwrap();
        let sizes: Vec<usize> = meta.row_groups.iter().map(|rg| rg.num_rows()).collect();
        assert_eq!(sizes, vec![250, 250, 250, 250]);
    }

    fn make_varchar_col(
        name: &'static str,
        id: i32,
        values: &[Option<&[u8]>],
    ) -> (Vec<u8>, Vec<u8>, Column) {
        use crate::parquet_write::varchar::{
            HEADER_FLAGS_WIDTH, HEADER_FLAG_ASCII, HEADER_FLAG_INLINED, HEADER_FLAG_NULL,
            VARCHAR_MAX_BYTES_FULLY_INLINED,
        };
        let mut aux = Vec::with_capacity(values.len() * 16);
        let mut data = Vec::new();
        for val in values {
            let mut entry = [0u8; 16];
            let offset = data.len() as u64;
            match val {
                None => {
                    entry[0] = HEADER_FLAG_NULL;
                    entry[10..16].copy_from_slice(&offset.to_le_bytes()[0..6]);
                }
                Some(bytes) => {
                    let is_ascii = bytes.iter().all(u8::is_ascii);
                    if bytes.len() <= VARCHAR_MAX_BYTES_FULLY_INLINED {
                        let mut flags = HEADER_FLAG_INLINED;
                        if is_ascii || bytes.is_empty() {
                            flags |= HEADER_FLAG_ASCII;
                        }
                        entry[0] = ((bytes.len() as u8) << HEADER_FLAGS_WIDTH) | flags;
                        entry[1..1 + bytes.len()].copy_from_slice(bytes);
                        entry[10..16].copy_from_slice(&offset.to_le_bytes()[0..6]);
                    } else {
                        data.extend_from_slice(bytes);
                        let mut flags = 0u32;
                        if is_ascii {
                            flags |= HEADER_FLAG_ASCII as u32;
                        }
                        let header = ((bytes.len() as u32) << HEADER_FLAGS_WIDTH) | flags;
                        entry[0..4].copy_from_slice(&header.to_le_bytes());
                        entry[4..10].copy_from_slice(&bytes[..6]);
                        entry[10..16].copy_from_slice(&offset.to_le_bytes()[0..6]);
                    }
                }
            }
            aux.extend_from_slice(&entry);
        }
        let col = Column {
            id,
            name,
            data_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            row_count: values.len(),
            column_top: 0,
            primary_data: unsafe { std::mem::transmute::<&[u8], &'static [u8]>(data.as_slice()) },
            secondary_data: unsafe { std::mem::transmute::<&[u8], &'static [u8]>(aux.as_slice()) },
            symbol_offsets: &[],
            designated_timestamp: false,
            not_null_hint: false,
            strided_timestamp_16: false,
            designated_timestamp_ascending: true,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
            dense_symbol_dictionary: false,
        };
        (data, aux, col)
    }

    #[test]
    fn test_encode_single_column_chunk_bit_identical_to_chunked_writer() {
        // Multi-RG dataset covering:
        // - col 0: designated TIMESTAMP (forces statistics on, ascending)
        // - col 1: Zipf LONG (AUTO -> ZSTD upgrade + dict bloom filter)
        // - col 2: uniform high-entropy LONG (AUTO + min_compression_ratio -> UNCOMPRESSED + buffered bloom filter)
        // - col 3: low-cardinality LONG (AUTO -> LZ4_RAW)
        // - col 4: VARCHAR (RG 0 pure ASCII, RG 1 non-ASCII UTF-8 -> verifies chunk_ascii tracking + AUTO ZSTD + bloom filter)
        let n = 40_000usize;
        let rg_size = 20_000usize;
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let ts_vals: Vec<i64> = (0..n as i64)
            .map(|i| 1_700_000_000_000_000 + i * 1000)
            .collect();
        let zipf_pool: Vec<i64> = (0..1_000)
            .map(|_| (next_u64() as i64).max(i64::MIN + 1))
            .collect();
        let mut zipf_vals = Vec::with_capacity(n);
        let mut high_ent_vals = Vec::with_capacity(n);
        let mut low_vals = Vec::with_capacity(n);
        let mut vc_storage: Vec<Vec<u8>> = Vec::with_capacity(n);
        for i in 0..n {
            let r = (next_u64() % 1000) as usize;
            let z_idx = if r < 650 {
                (next_u64() % 8) as usize
            } else if r < 850 {
                8 + (next_u64() % 64) as usize
            } else {
                72 + (next_u64() as usize) % (zipf_pool.len() - 72)
            };
            zipf_vals.push(zipf_pool[z_idx]);
            high_ent_vals.push((next_u64() as i64).max(i64::MIN + 1));
            low_vals.push((i / 32 % 4) as i64);
            if i < rg_size {
                vc_storage.push(format!("ascii_val_{:05}_payload_padding", i % 500).into_bytes());
            } else {
                vc_storage.push(format!("utf8_val_é_{:05}_payload_padding", i % 500).into_bytes());
            }
        }
        let vc_refs: Vec<Option<&[u8]>> = vc_storage
            .iter()
            .enumerate()
            .map(|(i, s)| {
                if i % 97 == 0 {
                    None
                } else {
                    Some(s.as_slice())
                }
            })
            .collect();
        let (_vc_data, _vc_aux, vc_col) = make_varchar_col("vc", 4, &vc_refs);

        let mut ts_col = make_long_col("ts", &ts_vals);
        ts_col.id = 0;
        ts_col.data_type = ColumnType::new(ColumnTypeTag::Timestamp, 0);
        ts_col.designated_timestamp = true;

        let mut zipf_col = make_long_col("zipf_id", &zipf_vals);
        zipf_col.id = 1;
        let mut ent_col = make_long_col("high_ent", &high_ent_vals);
        ent_col.id = 2;
        let mut low_col = make_long_col("low_card", &low_vals);
        low_col.id = 3;

        let partition = Partition {
            table: "bit_identical_test".to_string(),
            columns: vec![ts_col, zipf_col, ent_col, low_col, vc_col],
        };

        let bloom_cols: HashSet<usize> = [1, 2, 4].into_iter().collect();
        let configs = [
            (
                Version::V1,
                WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()),
                1.2,
            ),
            (
                Version::V2,
                WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()),
                1.2,
            ),
            (
                Version::V1,
                WriterCompression::Explicit(CompressionOptions::Zstd(Some(
                    ZstdLevel::try_new(1).unwrap(),
                ))),
                0.0,
            ),
            (
                Version::V2,
                WriterCompression::Explicit(CompressionOptions::Uncompressed),
                0.0,
            ),
        ];

        for (version, compression, min_ratio) in configs {
            let (schema, additional_meta) =
                to_parquet_schema(&partition, false, -1, SeqTxn::new(42)).unwrap();
            let encodings = to_encodings(&partition);
            let compressions = to_compressions(&partition);

            // Reference path: existing ChunkedWriter::write_chunk.
            let mut buf_ref = Vec::new();
            let mut chunked_ref = ParquetWriter::new(&mut buf_ref)
                .with_version(version)
                .with_compression(compression)
                .with_statistics(true)
                .with_row_group_size(Some(rg_size))
                .with_row_group_max_bytes(None)
                .with_bloom_filter_columns(bloom_cols.clone())
                .with_bloom_filter_fpp(0.01)
                .with_min_compression_ratio(min_ratio)
                .with_seq_txn(SeqTxn::new(42))
                .chunked_with_compressions(schema.clone(), encodings.clone(), compressions.clone())
                .unwrap();
            chunked_ref.track_chunk_ascii();
            chunked_ref.write_chunk(&partition).unwrap();
            let size_ref = chunked_ref.finish(additional_meta.clone()).unwrap();

            // New single-threaded eager path: encode_single_column_chunk + write_encoded_row_group.
            let mut buf_new = Vec::new();
            let mut chunked_new = ParquetWriter::new(&mut buf_new)
                .with_version(version)
                .with_compression(compression)
                .with_statistics(true)
                .with_row_group_size(Some(rg_size))
                .with_row_group_max_bytes(None)
                .with_bloom_filter_columns(bloom_cols.clone())
                .with_bloom_filter_fpp(0.01)
                .with_min_compression_ratio(min_ratio)
                .with_seq_txn(SeqTxn::new(42))
                .chunked_with_compressions(schema, encodings, compressions)
                .unwrap();
            chunked_new.track_chunk_ascii();
            let cfg = chunked_new.column_encode_config();
            let ranges = compute_row_group_ranges(&partition, Some(rg_size), None);
            assert_eq!(ranges, vec![(0, rg_size), (rg_size, n)]);
            for (lo, hi) in ranges {
                let encoded: Vec<EncodedColumnChunk> = (0..partition.columns.len())
                    .map(|c| encode_single_column_chunk(&partition, c, lo, hi, &cfg).unwrap())
                    .collect();
                chunked_new.write_encoded_row_group(encoded).unwrap();
            }
            let size_new = chunked_new.finish(additional_meta).unwrap();

            assert_eq!(size_new, size_ref);
            assert_eq!(
                chunked_new.parquet_footer_offset(),
                chunked_ref.parquet_footer_offset()
            );
            assert_eq!(chunked_new.chunk_ascii(), chunked_ref.chunk_ascii());
            // RG 0 VARCHAR is pure ASCII; RG 1 VARCHAR contains non-ASCII UTF-8.
            assert!(chunked_new.chunk_ascii()[0][4]);
            assert!(!chunked_new.chunk_ascii()[1][4]);
            assert_eq!(chunked_new.bloom_bitsets(), chunked_ref.bloom_bitsets());
            assert!(chunked_new.bloom_bitsets()[0][1].is_some());
            assert!(chunked_new.bloom_bitsets()[0][2].is_some());
            assert!(chunked_new.bloom_bitsets()[0][4].is_some());
            assert_eq!(
                buf_new, buf_ref,
                "Parquet bytes must be bit-identical for version={version:?}, compression={compression:?}, min_ratio={min_ratio}"
            );
        }
    }

    #[test]
    fn test_bloom_materialize_in_place_and_compress_all_pages_parity() {
        use parquet2::bloom_filter::{hash_native, is_in_set};
        use parquet2::metadata::Descriptor;
        use parquet2::page::{DataPageHeaderV1, DataPageHeaderV2, DictPage};
        use parquet2::schema::types::PrimitiveType;
        // 1. BloomFilterBuilder::materialize_in_place matches finish(fpp) bit-for-bit across
        //    small buffered, large HLL buffered, high-duplication buffered, reserved-empty, empty,
        //    and already-prebuilt states.
        let fpp = 0.01;
        let small: Vec<u64> = (0..500i64).chain(0..250i64).map(hash_native).collect();
        let mut ref_b = BloomFilterBuilder::new();
        let mut mat_b = BloomFilterBuilder::new();
        ref_b.extend(small.iter().copied());
        mat_b.extend(small.iter().copied());
        mat_b.materialize_in_place(fpp);
        mat_b.materialize_in_place(fpp);
        assert_eq!(mat_b.len(), 500);
        let expected = ref_b.finish(fpp).unwrap();
        let actual = mat_b.finish(fpp).unwrap();
        assert_eq!(actual, expected);
        for &h in &small {
            assert!(is_in_set(&actual, h));
        }

        let large: Vec<u64> = (0..20_000i64).map(hash_native).collect();
        let mut ref_l = BloomFilterBuilder::new();
        let mut mat_l = BloomFilterBuilder::new();
        ref_l.extend(large.iter().copied());
        mat_l.extend(large.iter().copied());
        mat_l.materialize_in_place(fpp);
        assert_eq!(mat_l.finish(fpp), ref_l.finish(fpp));

        let mut res_empty = BloomFilterBuilder::new();
        res_empty.reserve(4096);
        res_empty.materialize_in_place(fpp);
        assert!(res_empty.is_empty());
        assert_eq!(res_empty.finish(fpp), None);

        // 2. compress_all_pages matches Compressor bit-for-bit across codecs, ratios, V1/V2,
        //    Page-0 short-circuit, small-page aggregate keep/fallback, and DictPage + DataPage.
        assert!(compress_all_pages(vec![], CompressionOptions::Lz4Raw, 1.2)
            .unwrap()
            .is_empty());
        let prim_type = PrimitiveType::from_physical("c".to_string(), PhysicalType::Int32);
        let desc = Descriptor {
            primitive_type: prim_type.clone(),
            max_def_level: 0,
            max_rep_level: 0,
        };
        let high_ent = |seed: u64, len: usize| -> Vec<u8> {
            let mut s = seed;
            let mut out = Vec::with_capacity(len);
            while out.len() < len {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                out.extend_from_slice(&s.to_le_bytes());
            }
            out.truncate(len);
            out
        };
        let make_page = |buf: Vec<u8>, is_v2: bool| -> Page {
            let nvals = (buf.len() / 4) as i32;
            let header = if is_v2 {
                DataPageHeader::V2(DataPageHeaderV2 {
                    num_values: nvals,
                    num_nulls: 0,
                    num_rows: nvals,
                    encoding: Encoding::Plain.into(),
                    definition_levels_byte_length: 0,
                    repetition_levels_byte_length: 0,
                    is_compressed: Some(true),
                    statistics: None,
                })
            } else {
                DataPageHeader::V1(DataPageHeaderV1 {
                    num_values: nvals,
                    encoding: Encoding::Plain.into(),
                    definition_level_encoding: Encoding::Rle.into(),
                    repetition_level_encoding: Encoding::Rle.into(),
                    statistics: None,
                })
            };
            Page::Data(DataPage::new(
                header,
                buf,
                desc.clone(),
                Some(nvals as usize),
            ))
        };

        let write_single_col_parquet = |pages: Vec<CompressedPage>, is_v2: bool| -> Vec<u8> {
            let schema = SchemaDescriptor::new(
                "t".to_string(),
                vec![ParquetType::PrimitiveType(prim_type.clone())],
            );
            let options = FileWriteOptions {
                write_statistics: false,
                version: if is_v2 { Version::V2 } else { Version::V1 },
                bloom_filter_fpp: 0.01,
            };
            let mut out = Cursor::new(Vec::new());
            let mut writer = FileWriter::new(&mut out, schema, options, None);
            let dyn_iter: DynStreamingIterator<'static, CompressedPage, ParquetError> =
                DynStreamingIterator::new(VecCompressedPageIter::new(pages));
            let rg_iter: RowGroupIter<'static, ParquetError> =
                DynIter::new(std::iter::once(Ok(dyn_iter)));
            writer.write(rg_iter, &[None]).unwrap();
            writer.end(None).unwrap();
            out.into_inner()
        };

        let write_with_compressor = |pages: Vec<Page>,
                                     codec: CompressionOptions,
                                     ratio: f64,
                                     is_v2: bool|
         -> Vec<u8> {
            let schema = SchemaDescriptor::new(
                "t".to_string(),
                vec![ParquetType::PrimitiveType(prim_type.clone())],
            );
            let options = FileWriteOptions {
                write_statistics: false,
                version: if is_v2 { Version::V2 } else { Version::V1 },
                bloom_filter_fpp: 0.01,
            };
            let mut out = Cursor::new(Vec::new());
            let mut writer = FileWriter::new(&mut out, schema, options, None);
            let comp =
                Compressor::<ParquetError, _>::new(pages.into_iter().map(Ok), codec, vec![], ratio);
            let dyn_iter: DynStreamingIterator<'static, CompressedPage, ParquetError> =
                DynStreamingIterator::new(comp);
            let rg_iter: RowGroupIter<'static, ParquetError> =
                DynIter::new(std::iter::once(Ok(dyn_iter)));
            writer.write(rg_iter, &[None]).unwrap();
            writer.end(None).unwrap();
            out.into_inner()
        };

        let codecs = [
            CompressionOptions::Uncompressed,
            CompressionOptions::Lz4Raw,
            CompressionOptions::Snappy,
            CompressionOptions::Zstd(Some(ZstdLevel::try_new(1).unwrap())),
        ];
        for codec in codecs {
            for ratio in [0.0, 1.2] {
                for is_v2 in [false, true] {
                    // Page-0 short-circuit (>= 32 KiB high-entropy).
                    let bufs: Vec<Vec<u8>> =
                        (0..3).map(|i| high_ent(10 + i as u64, 48 * 1024)).collect();
                    let p_ref: Vec<Page> =
                        bufs.iter().cloned().map(|b| make_page(b, is_v2)).collect();
                    let p_new: Vec<Page> =
                        bufs.iter().cloned().map(|b| make_page(b, is_v2)).collect();
                    let bytes_ref = write_with_compressor(p_ref, codec, ratio, is_v2);
                    let eager = compress_all_pages(p_new, codec, ratio).unwrap();
                    assert_eq!(eager.len(), 3);
                    let bytes_new = write_single_col_parquet(eager, is_v2);
                    assert_eq!(
                        bytes_new, bytes_ref,
                        "page-0 short-circuit mismatch for codec={codec:?}, ratio={ratio}, v2={is_v2}"
                    );

                    // Small Page 0 (16 KiB) + compressible pages -> aggregate keep.
                    let mix_bufs = [
                        high_ent(77, 16 * 1024),
                        vec![0u8; 48 * 1024],
                        vec![7u8; 48 * 1024],
                    ];
                    let m_ref: Vec<Page> = mix_bufs
                        .iter()
                        .cloned()
                        .map(|b| make_page(b, is_v2))
                        .collect();
                    let m_new: Vec<Page> = mix_bufs
                        .iter()
                        .cloned()
                        .map(|b| make_page(b, is_v2))
                        .collect();
                    let m_bytes_ref = write_with_compressor(m_ref, codec, ratio, is_v2);
                    let eager_m = compress_all_pages(m_new, codec, ratio).unwrap();
                    let m_bytes_new = write_single_col_parquet(eager_m, is_v2);
                    assert_eq!(
                        m_bytes_new, m_bytes_ref,
                        "small-page aggregate keep mismatch for codec={codec:?}, ratio={ratio}, v2={is_v2}"
                    );

                    // Small high-entropy pages (16 KiB x2) -> aggregate fallback.
                    let small_bufs = [high_ent(11, 16 * 1024), high_ent(22, 16 * 1024)];
                    let s_ref: Vec<Page> = small_bufs
                        .iter()
                        .cloned()
                        .map(|b| make_page(b, is_v2))
                        .collect();
                    let s_new: Vec<Page> = small_bufs
                        .iter()
                        .cloned()
                        .map(|b| make_page(b, is_v2))
                        .collect();
                    let s_bytes_ref = write_with_compressor(s_ref, codec, ratio, is_v2);
                    let eager_s = compress_all_pages(s_new, codec, ratio).unwrap();
                    let s_bytes_new = write_single_col_parquet(eager_s, is_v2);
                    assert_eq!(
                        s_bytes_new, s_bytes_ref,
                        "small-page aggregate fallback mismatch for codec={codec:?}, ratio={ratio}, v2={is_v2}"
                    );

                    // Dict + Data aggregate fallback.
                    let d_buf = high_ent(91, 40 * 1024);
                    let v_buf = high_ent(92, 40 * 1024);
                    let dp_ref = vec![
                        Page::Dict(DictPage::new(d_buf.clone(), 10_240, false)),
                        make_page(v_buf.clone(), is_v2),
                    ];
                    let dp_new = vec![
                        Page::Dict(DictPage::new(d_buf, 10_240, false)),
                        make_page(v_buf, is_v2),
                    ];
                    let d_bytes_ref = write_with_compressor(dp_ref, codec, ratio, is_v2);
                    let eager_d = compress_all_pages(dp_new, codec, ratio).unwrap();
                    assert_eq!(eager_d.len(), 2);
                    let d_bytes_new = write_single_col_parquet(eager_d, is_v2);
                    assert_eq!(
                        d_bytes_new, d_bytes_ref,
                        "dict+data aggregate mismatch for codec={codec:?}, ratio={ratio}, v2={is_v2}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_encode_single_column_chunk_rejects_invalid_row_range() {
        let vals: [i64; 4] = [10, 20, 30, 40];
        let prim =
            unsafe { std::slice::from_raw_parts(vals.as_ptr() as *const u8, vals.len() * 8) };
        let col = Column::from_raw_data(
            0,
            "ts",
            ColumnType::new(ColumnTypeTag::Timestamp, 0).code(),
            0,
            vals.len(),
            prim.as_ptr(),
            prim.len(),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            true,
            false,
            0,
        )
        .unwrap();
        let part = Partition { table: "t".into(), columns: vec![col] };
        let mut cursor = std::io::Cursor::new(Vec::<u8>::new());
        let (schema, _) = to_parquet_schema(&part, false, -1, SeqTxn::new(0)).unwrap();
        let encodings = to_encodings(&part);
        let compressions = to_compressions(&part);
        let chunked = ParquetWriter::new(&mut cursor)
            .with_parallel(false)
            .chunked_with_compressions(schema, encodings, compressions)
            .unwrap();
        let cfg = chunked.column_encode_config();

        // Inverted range (row_lo > row_hi) must error cleanly.
        assert!(encode_single_column_chunk(&part, 0, 3, 2, &cfg).is_err());
        // Out-of-bounds end (row_hi > row_count) must error cleanly.
        assert!(encode_single_column_chunk(&part, 0, 0, 5, &cfg).is_err());
        // Out-of-bounds col_idx must error cleanly.
        assert!(encode_single_column_chunk(&part, 1, 0, 4, &cfg).is_err());
        // Valid slice succeeds.
        assert!(encode_single_column_chunk(&part, 0, 0, 4, &cfg).is_ok());
    }

    #[test]
    fn test_auto_compression_text_probes_zstd_vs_lz4_and_respects_dict_first() {
        let n = 40_000usize;
        let mut rng = 0x517c_c1b7_2722_0a95u64;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        // 1. High-compressibility URL/JSON text (non-dict, >= 32 KiB): ZSTD crushes LZ4 (>=40% smaller).
        let url_owned: Vec<String> = (0..n)
            .map(|i| {
                format!(
                    "https://analytics.example.org/v2/events/click?site=shop&page={i:06}&ref=direct&ok=1"
                )
            })
            .collect();
        let url_vals: Vec<Option<&[u8]>> = url_owned.iter().map(|s| Some(s.as_bytes())).collect();

        // 2. High-entropy random printable ASCII tokens (64-char alphabet -> ~6 bits/byte,
        //    non-dict, >= 32 KiB): ZSTD cannot beat LZ4 by >= 40%, so it stays on LZ4_RAW
        //    (or falls back to UNCOMPRESSED under min_compression_ratio > 1.0).
        const ALPH64: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let rand_owned: Vec<Vec<u8>> = (0..n)
            .map(|_| {
                let mut s = Vec::with_capacity(24);
                for _ in 0..3 {
                    let mut x = next_u64();
                    for _ in 0..8 {
                        s.push(ALPH64[(x & 0x3f) as usize]);
                        x >>= 6;
                    }
                }
                s
            })
            .collect();
        let rand_vals: Vec<Option<&[u8]>> = rand_owned.iter().map(|s| Some(s.as_slice())).collect();

        // 3. Dictionary-encoded VARCHAR >= 32 KiB whose index stream is well-compressed by LZ4
        //    (must stay on LZ4_RAW, NOT unconditionally upgrade to ZSTD!).
        let dict_pool: Vec<String> = (0..4)
            .map(|k| format!("https://cdn.example.com/static/category_{k:02}/banner_payload_data"))
            .collect();
        let dict_vals: Vec<Option<&[u8]>> = (0..n)
            .map(|i| Some(dict_pool[(i / 64) % 4].as_bytes()))
            .collect();

        // 4. Low-gain already-LZ4-compact repetitive non-dict text (long identical blocks with a
        //    unique short suffix so it avoids dict encoding while LZ4 already compresses >10x):
        let lz4_compact_owned: Vec<Vec<u8>> = (0..n)
            .map(|i| {
                let mut s = vec![b'A'; 60];
                s.extend_from_slice(format!("{i:05}").as_bytes());
                s
            })
            .collect();
        let lz4_compact_vals: Vec<Option<&[u8]>> = lz4_compact_owned
            .iter()
            .map(|s| Some(s.as_slice()))
            .collect();

        let (url_d, url_a, url_col) = make_varchar_col("url", 0, &url_vals);
        let (rand_d, rand_a, rand_col) = make_varchar_col("rand_hex", 1, &rand_vals);
        let (dict_d, dict_a, dict_col) = make_varchar_col("dict_url", 2, &dict_vals);
        let (lz4_d, lz4_a, lz4_col) = make_varchar_col("lz4_compact", 3, &lz4_compact_vals);
        let _keep = (
            &url_d, &url_a, &rand_d, &rand_a, &dict_d, &dict_a, &lz4_d, &lz4_a,
        );

        // With min_compression_ratio = 0.0 (no Uncompressed fallback):
        // - url -> Zstd
        // - rand_hex -> Lz4Raw (NOT Zstd!)
        // - dict_url -> Lz4Raw (dict check runs BEFORE text check!)
        let part_ratio0 = Partition {
            table: "auto_text_probe".to_string(),
            columns: vec![url_col, rand_col, dict_col, lz4_col],
        };
        let mut buf0 = Vec::new();
        ParquetWriter::new(&mut buf0)
            .with_compression(WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()))
            .with_row_group_size(Some(n))
            .with_row_group_max_bytes(None)
            .with_min_compression_ratio(0.0)
            .finish(part_ratio0)
            .unwrap();
        let meta0 = read_metadata(&mut Cursor::new(&buf0)).unwrap();
        let cols0 = meta0.row_groups[0].columns();
        assert_eq!(
            cols0[0].compression(),
            Compression::Zstd,
            "high-compressibility URL text must upgrade to ZSTD under AUTO"
        );
        assert_eq!(
            cols0[1].compression(),
            Compression::Lz4Raw,
            "random high-entropy text must stay on LZ4_RAW when ratio fallback is off"
        );
        assert_eq!(
            cols0[2].compression(),
            Compression::Lz4Raw,
            "LZ4-compressible RLE_DICTIONARY VARCHAR must stay on LZ4_RAW"
        );

        // With min_compression_ratio = 1.2: random text falls back to Uncompressed, URL stays Zstd.
        let part_ratio12 = Partition {
            table: "auto_text_probe_ratio".to_string(),
            columns: vec![url_col, rand_col, dict_col],
        };
        let mut buf12 = Vec::new();
        ParquetWriter::new(&mut buf12)
            .with_compression(WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()))
            .with_row_group_size(Some(n))
            .with_row_group_max_bytes(None)
            .with_min_compression_ratio(1.2)
            .finish(part_ratio12)
            .unwrap();
        let meta12 = read_metadata(&mut Cursor::new(&buf12)).unwrap();
        let cols12 = meta12.row_groups[0].columns();
        assert_eq!(cols12[0].compression(), Compression::Zstd);
        assert_eq!(cols12[1].compression(), Compression::Uncompressed);
        assert_eq!(cols12[2].compression(), Compression::Lz4Raw);

        use parquet2::metadata::Descriptor;
        use parquet2::page::DataPageHeaderV1;
        use parquet2::schema::types::PrimitiveType;
        // Verify direct `resolve_column_chunk_compression` stays Lz4Raw on a 48 KiB high-entropy
        // page where ZSTD does not save >= 40% over LZ4.
        let vc_pt = ParquetType::PrimitiveType(PrimitiveType::from_physical(
            "s".into(),
            PhysicalType::ByteArray,
        ));
        let mut low_gain_buf = Vec::with_capacity(48 * 1024);
        for _ in 0..(48 * 1024 / 8) {
            low_gain_buf.extend_from_slice(&next_u64().to_le_bytes());
        }
        let low_gain_page = Page::Data(DataPage::new(
            DataPageHeader::V1(DataPageHeaderV1 {
                num_values: 4096,
                encoding: Encoding::Plain.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            low_gain_buf,
            Descriptor {
                primitive_type: PrimitiveType::from_physical("s".into(), PhysicalType::ByteArray),
                max_def_level: 0,
                max_rep_level: 0,
            },
            None,
        ));
        assert_eq!(
            resolve_column_chunk_compression(
                WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()),
                &vc_pt,
                ColumnTypeTag::Varchar,
                &[low_gain_page],
                1.2,
            ),
            CompressionOptions::Lz4Raw
        );
    }
}
