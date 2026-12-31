use std::cmp;

use crate::parquet::error::ParquetResult;
use crate::parquet_write::file::WriteOptions;
use parquet2::schema::types::PhysicalType;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};

/// Default cap on uncompressed data page size for fixed-width columns (1 MiB).
pub const DEFAULT_PAGE_SIZE: usize = 1024 * 1024;

/// Default maximum rows per data page for fixed-width/primitive columns when
/// `options.data_page_size` is unset (`None`).
///
/// `32_768` is an exact multiple of `128` (`DELTA_BINARY_PACKED` block size),
/// `64` (`BYTE_STREAM_SPLIT` AVX-512 width), and `2_048` (`BATCH_ROW_COUNT`),
/// and divides `DEFAULT_ROW_GROUP_SIZE` (`262_144`) into 8 uniform pages.
/// It keeps uncompressed `INT32` (128 KiB) and `INT64`/`TIMESTAMP` (256 KiB)
/// pages L2-resident and well above the `32 KiB` compression short-circuit
/// threshold while restoring fine-grained `ColumnIndex`/`OffsetIndex` pruning
/// and keeping small row groups (`<= 32_768` rows) as a single page.
pub const DEFAULT_PRIMITIVE_PAGE_ROWS: usize = 32_768;

/// Default cap on uncompressed data page size for variable-length ByteArray columns
/// (`VARCHAR`, `STRING`, `BINARY`) when `options.data_page_size` is unset.
/// 256 KiB yields ~36 indexed pages on a 100K-row ~95B URL column (~2,700 rows/page),
/// letting Parquet `OffsetIndex` Top-K / selective seeks skip ~97% of page decompression
/// with <0.5% compression loss.
pub const DEFAULT_VARLEN_PAGE_SIZE: usize = 256 * 1024;

/// Default maximum rows per data page in `RleDictionary` encoding.
/// Matches ClickHouse's `output_format_parquet_data_page_row_limit = 20_000`:
/// a 100K-row row group splits into 5 indexed pages (~20K rows/page) so Parquet
/// `ColumnIndex` / `OffsetIndex` can prune pages even when dictionary codes are
/// narrow (1-2 bytes/row), while small row groups (<= 20K rows) stay a single page.
pub const DEFAULT_DICT_PAGE_ROWS: usize = 20_000;

/// Compute the number of rows per data page for a given primitive size.
///
/// Honors an explicit `options.data_page_size` strictly without applying
/// [`DEFAULT_PRIMITIVE_PAGE_ROWS`]. When `options.data_page_size` is `None`,
/// caps at both [`DEFAULT_PAGE_SIZE`] bytes and [`DEFAULT_PRIMITIVE_PAGE_ROWS`] rows.
#[inline]
pub fn rows_per_page(options: &WriteOptions, bytes_per_row: usize) -> usize {
    let bpr = bytes_per_row.max(1);
    match options.data_page_size {
        Some(max_page_size) => cmp::max(max_page_size / bpr, 1),
        None => (DEFAULT_PAGE_SIZE / bpr).clamp(1, DEFAULT_PRIMITIVE_PAGE_ROWS),
    }
}

/// Target maximum uncompressed data page size in bytes for variable-length ByteArray columns.
/// Honors an explicit `options.data_page_size` strictly (clamped to >= 1 byte).
#[inline]
pub fn varlen_max_page_size(options: &WriteOptions) -> usize {
    options
        .data_page_size
        .unwrap_or(DEFAULT_VARLEN_PAGE_SIZE)
        .max(1)
}

#[inline]
fn bytes_per_primitive_type(physical_type: PhysicalType) -> usize {
    match physical_type {
        PhysicalType::Boolean => 1,
        PhysicalType::Int32 | PhysicalType::Float => 4,
        PhysicalType::Int96 => 12,
        PhysicalType::FixedLenByteArray(len) => len.max(1),
        _ => 8,
    }
}

#[inline]
fn bytes_per_group_type(column_type: ColumnType) -> ParquetResult<usize> {
    if column_type.tag() == ColumnTypeTag::Array {
        Ok((column_type.array_dimensionality()? as usize) * 8)
    } else {
        Ok(8)
    }
}

#[inline]
pub fn rows_per_primitive_page(options: &WriteOptions, physical_type: PhysicalType) -> usize {
    rows_per_page(options, bytes_per_primitive_type(physical_type))
}

#[inline]
pub fn rows_per_group_page(
    options: &WriteOptions,
    column_type: ColumnType,
) -> ParquetResult<usize> {
    let bytes_per_row = bytes_per_group_type(column_type)?;
    if column_type.tag() == ColumnTypeTag::Array {
        Ok(cmp::max(varlen_max_page_size(options) / bytes_per_row, 1))
    } else {
        Ok(rows_per_page(options, bytes_per_row))
    }
}
