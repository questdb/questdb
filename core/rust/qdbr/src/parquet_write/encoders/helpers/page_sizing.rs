use std::cmp;

use crate::parquet::error::ParquetResult;
use crate::parquet_write::file::WriteOptions;
use parquet2::schema::types::PhysicalType;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};

/// Default cap on uncompressed data page size for fixed-width columns (1 MiB).
pub const DEFAULT_PAGE_SIZE: usize = 1024 * 1024;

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
#[inline]
pub fn rows_per_page(options: &WriteOptions, bytes_per_row: usize) -> usize {
    let max_page_size = options.data_page_size.unwrap_or(DEFAULT_PAGE_SIZE);
    cmp::max(max_page_size / bytes_per_row, 1)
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
    let max_page_size = if column_type.tag() == ColumnTypeTag::Array {
        varlen_max_page_size(options)
    } else {
        options.data_page_size.unwrap_or(DEFAULT_PAGE_SIZE)
    };
    Ok(cmp::max(max_page_size / bytes_per_row, 1))
}
