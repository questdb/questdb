use crate::allocator::{AcVec, QdbAllocator};
use crate::parquet::error::{fmt_err, ParquetError, ParquetErrorReason, ParquetResult};
use crate::parquet::qdb_metadata::{
    column_top_evidence, extract_qdb_meta, ColumnTopEvidence, QdbMeta,
};
use crate::parquet_read::page_index::{AcPageIndexSink, FilePageIndex};
use crate::parquet_read::{ColumnMeta, ParquetDecoder};
use nonmax::NonMaxU32;
use parquet2::error::Error as Parquet2Error;
use parquet2::metadata::{ColumnDescriptor, FileMetaData};
use parquet2::read::{deserialize_metadata_projected_with_page_index, SharedFooterBytes};
use parquet2::schema::types::{
    IntegerType, PhysicalType, PrimitiveConvertedType, PrimitiveLogicalType, TimeUnit,
};
use parquet2::schema::Repetition;
use qdb_core::col_type::{ColumnType, ColumnTypeTag, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG};
use qdb_parquet_meta::convert::{
    is_unsigned_parquet_int, is_written_by_questdb, resolve_column_id,
};
use std::io::{Read, Seek, SeekFrom};
use std::sync::{Arc, OnceLock};

pub use qdb_parquet_meta::infer_column_type;

/// Upper bound on Thrift footer length accepted by [`ParquetDecoder::read_from_footer`], matching
/// Java's `ParquetFile.MAX_THRIFT_FOOTER_BYTES`.
pub const MAX_FOOTER_BYTES: usize = 128 * 1024 * 1024;
const PARQUET_HEADER_SIZE: u64 = 4;
const PARQUET_FOOTER_SIZE: u64 = 8;
const PARQUET_MAGIC: [u8; 4] = *b"PAR1";

pub const STAT_NEED_COUNT: u32 = 1 << 0;
pub const STAT_NEED_MIN: u32 = 1 << 1;
pub const STAT_NEED_MAX: u32 = 1 << 2;
const MILLIS_PER_DAY: i64 = 86_400_000;

#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct ColumnStatsRequest {
    pub col_idx: i32,
    pub qdb_col_type: i32,
    pub flags: u32,
}

#[repr(C)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnStatsResult {
    pub non_null_count: i64,
    pub min_bits: i64,
    pub max_bits: i64,
    pub has_value: i64,
}

#[derive(Copy, Clone)]
enum StatKind {
    Bool,
    Int8,
    Int16,
    Char,
    Int32,
    UInt8,
    UInt16,
    IPv4,
    Int64,
    DateInt32,
    Float,
    Double,
    DecimalI64 {
        limit: i64,
        phys_len: usize,
        is_be: bool,
    },
    CountOnlyNullable,
}

fn decode_be_signed_i64(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() || bytes.len() > 8 {
        return None;
    }
    let fill = if (bytes[0] & 0x80) != 0 { 0xFF } else { 0x00 };
    let mut buf = [fill; 8];
    buf[8 - bytes.len()..].copy_from_slice(bytes);
    Some(i64::from_be_bytes(buf))
}

fn resolve_stat_kind(
    expected_type: ColumnType,
    file_col_type: ColumnType,
    col_descr: &ColumnDescriptor,
    written_by_qdb: bool,
    need_extrema: bool,
    need_count: bool,
) -> Option<StatKind> {
    if col_descr.descriptor.max_rep_level != 0 {
        return None;
    }
    let prim = &col_descr.descriptor.primitive_type;
    let phys = prim.physical_type;
    let is_unsigned = is_unsigned_parquet_int(prim);

    let type_matches = file_col_type == expected_type
        || (!need_extrema
            && expected_type.tag() == ColumnTypeTag::Varchar
            && matches!(
                file_col_type.tag(),
                ColumnTypeTag::Binary | ColumnTypeTag::Symbol
            )
            && phys == PhysicalType::ByteArray);
    if !type_matches {
        return None;
    }

    match expected_type.tag() {
        ColumnTypeTag::Boolean => {
            if phys == PhysicalType::Boolean && !is_unsigned {
                Some(StatKind::Bool)
            } else {
                None
            }
        }
        ColumnTypeTag::Byte => {
            if phys == PhysicalType::Int32 && !is_unsigned {
                Some(StatKind::Int8)
            } else {
                None
            }
        }
        ColumnTypeTag::Short => {
            if phys == PhysicalType::Int32 && !is_unsigned {
                Some(StatKind::Int16)
            } else {
                None
            }
        }
        ColumnTypeTag::Char => {
            if phys == PhysicalType::Int32 {
                Some(StatKind::Char)
            } else {
                None
            }
        }
        ColumnTypeTag::Int => {
            if phys != PhysicalType::Int32 {
                None
            } else if !is_unsigned {
                Some(StatKind::Int32)
            } else if matches!(
                prim.logical_type,
                Some(PrimitiveLogicalType::Integer(IntegerType::UInt8))
            ) || (prim.logical_type.is_none()
                && matches!(prim.converted_type, Some(PrimitiveConvertedType::Uint8)))
            {
                Some(StatKind::UInt8)
            } else if matches!(
                prim.logical_type,
                Some(PrimitiveLogicalType::Integer(IntegerType::UInt16))
            ) || (prim.logical_type.is_none()
                && matches!(prim.converted_type, Some(PrimitiveConvertedType::Uint16)))
            {
                Some(StatKind::UInt16)
            } else {
                None
            }
        }
        ColumnTypeTag::IPv4 => {
            if phys != PhysicalType::Int32 {
                return None;
            }
            if need_extrema && !written_by_qdb {
                return None;
            }
            Some(StatKind::IPv4)
        }
        ColumnTypeTag::Long => {
            if phys == PhysicalType::Int64 && !is_unsigned {
                Some(StatKind::Int64)
            } else {
                None
            }
        }
        ColumnTypeTag::Timestamp => {
            if phys != PhysicalType::Int64 || is_unsigned {
                return None;
            }
            let is_ns = (expected_type.code() & QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG) != 0;
            let unit_ok = if written_by_qdb {
                true
            } else if is_ns {
                matches!(
                    prim.logical_type,
                    Some(PrimitiveLogicalType::Timestamp { unit: TimeUnit::Nanoseconds, .. })
                )
            } else {
                matches!(
                    prim.logical_type,
                    Some(PrimitiveLogicalType::Timestamp { unit: TimeUnit::Microseconds, .. })
                ) || (prim.logical_type.is_none()
                    && matches!(
                        prim.converted_type,
                        Some(PrimitiveConvertedType::TimestampMicros)
                    ))
            };
            if unit_ok {
                Some(StatKind::Int64)
            } else {
                None
            }
        }
        ColumnTypeTag::Date => {
            if is_unsigned {
                return None;
            }
            match phys {
                PhysicalType::Int64 => {
                    let unit_ok = written_by_qdb
                        || matches!(
                            prim.logical_type,
                            Some(PrimitiveLogicalType::Timestamp {
                                unit: TimeUnit::Milliseconds,
                                ..
                            })
                        )
                        || (prim.logical_type.is_none()
                            && matches!(
                                prim.converted_type,
                                Some(PrimitiveConvertedType::TimestampMillis)
                            ));
                    if unit_ok {
                        Some(StatKind::Int64)
                    } else {
                        None
                    }
                }
                PhysicalType::Int32 => {
                    let is_date = matches!(prim.logical_type, Some(PrimitiveLogicalType::Date))
                        || matches!(prim.converted_type, Some(PrimitiveConvertedType::Date));
                    if is_date {
                        Some(StatKind::DateInt32)
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
        ColumnTypeTag::Float => {
            if phys != PhysicalType::Float {
                return None;
            }
            if need_count && !written_by_qdb {
                return None;
            }
            Some(StatKind::Float)
        }
        ColumnTypeTag::Double => {
            if phys != PhysicalType::Double {
                return None;
            }
            if need_count && !written_by_qdb {
                return None;
            }
            Some(StatKind::Double)
        }
        ColumnTypeTag::Decimal8
        | ColumnTypeTag::Decimal16
        | ColumnTypeTag::Decimal32
        | ColumnTypeTag::Decimal64 => {
            if is_unsigned {
                return None;
            }
            let precision = expected_type.decimal_precision();
            let scale = expected_type.decimal_scale();
            if precision == 0 || precision > 18 {
                return None;
            }
            if !ColumnType::new_decimal(precision, 0)
                .is_some_and(|t| t.tag() == expected_type.tag())
            {
                return None;
            }
            let meta_ok = written_by_qdb
                || matches!(
                    prim.logical_type,
                    Some(PrimitiveLogicalType::Decimal(p, s))
                        if p == precision as usize && s == scale as usize
                )
                || (prim.logical_type.is_none()
                    && matches!(
                        prim.converted_type,
                        Some(PrimitiveConvertedType::Decimal(p, s))
                            if p == precision as usize && s == scale as usize
                    ));
            if !meta_ok {
                return None;
            }
            let limit = 10_i64.pow(precision as u32);
            match phys {
                PhysicalType::Int32 => {
                    Some(StatKind::DecimalI64 { limit, phys_len: 4, is_be: false })
                }
                PhysicalType::Int64 => {
                    Some(StatKind::DecimalI64 { limit, phys_len: 8, is_be: false })
                }
                PhysicalType::FixedLenByteArray(len) if (1..=8).contains(&len) => {
                    Some(StatKind::DecimalI64 { limit, phys_len: len, is_be: true })
                }
                _ => None,
            }
        }
        ColumnTypeTag::Varchar | ColumnTypeTag::String | ColumnTypeTag::Symbol => {
            if !need_extrema && phys == PhysicalType::ByteArray {
                Some(StatKind::CountOnlyNullable)
            } else {
                None
            }
        }
        ColumnTypeTag::Binary
        | ColumnTypeTag::Uuid
        | ColumnTypeTag::Long128
        | ColumnTypeTag::Long256
        | ColumnTypeTag::GeoByte
        | ColumnTypeTag::GeoShort
        | ColumnTypeTag::GeoInt
        | ColumnTypeTag::GeoLong => {
            if !need_extrema && written_by_qdb {
                Some(StatKind::CountOnlyNullable)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Raw Parquet Thrift footer bytes backed by [`AcVec`] so retained lazy-footer memory is tracked
/// by [`QdbAllocator`] and released deterministically when the decoder drops.
struct TrackedFooterBytes(AcVec<u8>);

impl AsRef<[u8]> for TrackedFooterBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TrackedFooterBytes>();
};

fn read_footer_bytes_into_acvec<R: Read + Seek>(
    allocator: &QdbAllocator,
    reader: &mut R,
    file_size: u64,
) -> ParquetResult<AcVec<u8>> {
    let actual_file_size = reader.seek(SeekFrom::End(0))?;
    if file_size > actual_file_size {
        return Err(
            Parquet2Error::oos("Provided file_size is greater than the actual file size").into(),
        );
    }
    if file_size < PARQUET_HEADER_SIZE + PARQUET_FOOTER_SIZE {
        return Err(Parquet2Error::oos(
            "A parquet file must contain a header and footer with at least 12 bytes",
        )
        .into());
    }

    reader.seek(SeekFrom::Start(file_size - PARQUET_FOOTER_SIZE))?;
    let mut trailer = [0u8; 8];
    reader.read_exact(&mut trailer)?;
    if trailer[4..8] != PARQUET_MAGIC {
        return Err(Parquet2Error::oos("The file must end with PAR1").into());
    }

    let metadata_len_i32 = i32::from_le_bytes(trailer[0..4].try_into().unwrap());
    let metadata_len: u64 = metadata_len_i32.try_into().map_err(Parquet2Error::from)?;
    let footer_len = PARQUET_FOOTER_SIZE
        .checked_add(metadata_len)
        .ok_or_else(|| Parquet2Error::oos("The footer size overflows u64"))?;
    if footer_len > file_size {
        return Err(Parquet2Error::oos(
            "The footer size must be smaller or equal to the file's size",
        )
        .into());
    }
    if metadata_len == 0 {
        let mut err = ParquetError::new(ParquetErrorReason::InvalidLayout);
        err.add_context("parquet footer is empty");
        return Err(err);
    }
    if metadata_len > MAX_FOOTER_BYTES as u64 {
        let mut err = ParquetError::new(ParquetErrorReason::InvalidLayout);
        err.add_context(format!(
            "parquet footer size {metadata_len} exceeds limit {MAX_FOOTER_BYTES}"
        ));
        return Err(err);
    }

    let mut raw = AcVec::new_in(allocator.clone());
    raw.resize(metadata_len as usize, 0)?;
    reader.seek(SeekFrom::Start(file_size - footer_len))?;
    reader.read_exact(&mut raw)?;
    Ok(raw)
}

impl ParquetDecoder {
    pub fn read<R: Read + Seek>(
        allocator: QdbAllocator,
        reader: &mut R,
        file_size: u64,
    ) -> ParquetResult<Self> {
        let raw_footer = read_footer_bytes_into_acvec(&allocator, reader, file_size)?;
        Self::from_tracked_footer(allocator, raw_footer, None)
    }

    /// Parses Parquet metadata lazily from raw Thrift-encoded footer bytes without mapping the
    /// whole file, deferring per-column `ColumnChunk` deserialization until each column is read.
    pub fn read_from_footer(allocator: QdbAllocator, footer_bytes: &[u8]) -> ParquetResult<Self> {
        Self::read_from_footer_projected(allocator, footer_bytes, None)
    }

    /// Parses Parquet metadata lazily from raw Thrift-encoded footer bytes and optionally
    /// pre-parses only the columns marked `true` in `needed_cols`. Unmarked columns remain
    /// lazily parsable on demand if a later query reusing a cached decoder requests them.
    pub fn read_from_footer_projected(
        allocator: QdbAllocator,
        footer_bytes: &[u8],
        needed_cols: Option<&[bool]>,
    ) -> ParquetResult<Self> {
        if footer_bytes.is_empty() {
            let mut err = ParquetError::new(ParquetErrorReason::InvalidLayout);
            err.add_context("parquet footer is empty");
            return Err(err);
        }
        if footer_bytes.len() > MAX_FOOTER_BYTES {
            let mut err = ParquetError::new(ParquetErrorReason::InvalidLayout);
            err.add_context(format!(
                "parquet footer size {} exceeds limit {}",
                footer_bytes.len(),
                MAX_FOOTER_BYTES
            ));
            return Err(err);
        }
        let mut raw_footer = AcVec::with_capacity_in(footer_bytes.len(), allocator.clone())?;
        raw_footer.extend_from_slice(footer_bytes)?;
        Self::from_tracked_footer(allocator, raw_footer, needed_cols)
    }

    /// Parses and caches `ColumnChunk` metadata for the specified column indices across all row
    /// groups on demand. Safe to invoke repeatedly or concurrently across queries sharing a
    /// cached decoder.
    pub fn ensure_columns_parsed(&self, col_indices: &[usize]) -> ParquetResult<()> {
        self.metadata.ensure_columns_parsed(col_indices)?;
        Ok(())
    }

    /// Aggregates exact row-group metadata statistics (`COUNT(col)`, `MIN(col)`, `MAX(col)`) across
    /// all row groups for every column in `requests`, writing per-request results into `results`.
    ///
    /// Returns `Ok(true)` if and only if every requested column satisfies all exactness, type,
    /// sentinel, and nullability invariants; returns `Ok(false)` so the caller falls back to a full
    /// scan whenever any invariant is not guaranteed.
    pub fn aggregate_column_stats(
        &self,
        requests: &[ColumnStatsRequest],
        results: &mut [ColumnStatsResult],
    ) -> ParquetResult<bool> {
        if requests.len() != results.len() {
            return Ok(false);
        }
        if requests.is_empty() {
            return Ok(true);
        }
        let col_count = self.col_count as usize;
        let schema_cols = self.metadata.schema_descr.columns();
        if schema_cols.len() != col_count || self.columns.len() != col_count {
            return Ok(false);
        }

        let written_by_qdb = is_written_by_questdb(self.metadata.created_by.as_deref());
        let mut needed_cols: Vec<usize> = Vec::with_capacity(requests.len());
        let mut resolved_kinds: Vec<StatKind> = Vec::with_capacity(requests.len());

        for req in requests {
            let Ok(col_idx) = usize::try_from(req.col_idx) else {
                return Ok(false);
            };
            if col_idx >= col_count {
                return Ok(false);
            }
            let valid_mask = STAT_NEED_COUNT | STAT_NEED_MIN | STAT_NEED_MAX;
            if req.flags == 0 || (req.flags & !valid_mask) != 0 {
                return Ok(false);
            }
            if self
                .qdb_meta
                .as_ref()
                .and_then(|m| m.schema.get(col_idx))
                .is_some_and(|c| c.column_top > 0)
            {
                return Ok(false);
            }
            let Ok(raw_expected) = ColumnType::try_from(req.qdb_col_type) else {
                return Ok(false);
            };
            let expected_type = if raw_expected.is_designated() {
                let Ok(t) = raw_expected.into_non_designated() else {
                    return Ok(false);
                };
                t
            } else {
                raw_expected
            };
            let Some(file_col_type) = self.columns[col_idx].column_type else {
                return Ok(false);
            };
            let need_extrema = (req.flags & (STAT_NEED_MIN | STAT_NEED_MAX)) != 0;
            let need_count = (req.flags & STAT_NEED_COUNT) != 0;
            let Some(kind) = resolve_stat_kind(
                expected_type,
                file_col_type,
                &schema_cols[col_idx],
                written_by_qdb,
                need_extrema,
                need_count,
            ) else {
                return Ok(false);
            };
            resolved_kinds.push(kind);
            if !needed_cols.contains(&col_idx) {
                needed_cols.push(col_idx);
            }
        }

        if self.row_count == 0 {
            for out in results.iter_mut() {
                *out = ColumnStatsResult::default();
            }
            return Ok(true);
        }

        self.ensure_columns_parsed(&needed_cols)?;

        for ((req, &kind), out) in requests
            .iter()
            .zip(resolved_kinds.iter())
            .zip(results.iter_mut())
        {
            if !self.aggregate_single_column_stats(req, kind, written_by_qdb, out) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn aggregate_single_column_stats(
        &self,
        req: &ColumnStatsRequest,
        kind: StatKind,
        written_by_qdb: bool,
        out: &mut ColumnStatsResult,
    ) -> bool {
        let col_idx = req.col_idx as usize;
        let max_def_level = self.metadata.schema_descr.columns()[col_idx]
            .descriptor
            .max_def_level;
        let need_min = (req.flags & STAT_NEED_MIN) != 0;
        let need_max = (req.flags & STAT_NEED_MAX) != 0;
        let need_extrema = need_min || need_max;
        let is_null_free = matches!(kind, StatKind::Bool | StatKind::Int8 | StatKind::Int16);
        let need_bounds = need_extrema
            || matches!(kind, StatKind::Char | StatKind::Float | StatKind::Double)
            || (!written_by_qdb
                && matches!(
                    kind,
                    StatKind::Int32
                        | StatKind::UInt8
                        | StatKind::UInt16
                        | StatKind::IPv4
                        | StatKind::Int64
                        | StatKind::DecimalI64 { .. }
                ));

        let mut non_null_count: i64 = 0;
        let mut has_value = false;
        let mut min_i64: i64 = 0;
        let mut max_i64: i64 = 0;
        let mut min_u32: u32 = 0;
        let mut max_u32: u32 = 0;
        let mut min_f32: f32 = 0.0;
        let mut max_f32: f32 = 0.0;
        let mut min_f64: f64 = 0.0;
        let mut max_f64: f64 = 0.0;

        for rg in &self.metadata.row_groups {
            let rg_rows = rg.num_rows();
            if rg_rows == 0 {
                continue;
            }
            let Ok(rg_rows_i64) = i64::try_from(rg_rows) else {
                return false;
            };
            let Some(col_chunk) = rg.columns().get(col_idx) else {
                return false;
            };
            let col_meta = col_chunk.metadata();
            if col_meta.num_values != rg_rows_i64 {
                return false;
            }
            let stats_opt = col_meta.statistics.as_ref();

            let nc: i64 = if max_def_level == 0 {
                if stats_opt.and_then(|s| s.null_count).is_some_and(|n| n != 0) {
                    return false;
                }
                0
            } else if is_null_free && !need_extrema {
                // BYTE, SHORT, and BOOLEAN have no SQL NULL: def-level 0 decodes to 0/false.
                match non_null_count.checked_add(rg_rows_i64) {
                    Some(v) => non_null_count = v,
                    None => return false,
                }
                continue;
            } else {
                let Some(n) = stats_opt.and_then(|s| s.null_count) else {
                    return false;
                };
                if n < 0 || n > rg_rows_i64 {
                    return false;
                }
                n
            };

            if is_null_free {
                if nc != 0 {
                    // Def-level 0 decodes to 0/false, which Parquet min/max omits.
                    return false;
                }
            } else if nc == rg_rows_i64 {
                // All-NULL row group contributes 0 to COUNT and is skipped by MIN/MAX.
                continue;
            }

            if need_bounds {
                let Some(stats) = stats_opt else {
                    return false;
                };
                if stats.is_min_value_exact == Some(false)
                    || stats.is_max_value_exact == Some(false)
                {
                    return false;
                }
                let (Some(min_b), Some(max_b)) =
                    (stats.min_value.as_deref(), stats.max_value.as_deref())
                else {
                    return false;
                };

                match kind {
                    StatKind::Bool => {
                        if min_b.len() != 1 || max_b.len() != 1 {
                            return false;
                        }
                        let (lo, hi) = (min_b[0], max_b[0]);
                        if lo > 1 || hi > 1 || lo > hi {
                            return false;
                        }
                        let (lo, hi) = (lo as i64, hi as i64);
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::Int8 => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (i32::from_le_bytes(min_arr), i32::from_le_bytes(max_arr));
                        if lo < i8::MIN as i32 || hi > i8::MAX as i32 || lo > hi {
                            return false;
                        }
                        let (lo, hi) = (lo as i64, hi as i64);
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::Int16 => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (i32::from_le_bytes(min_arr), i32::from_le_bytes(max_arr));
                        if lo < i16::MIN as i32 || hi > i16::MAX as i32 || lo > hi {
                            return false;
                        }
                        let (lo, hi) = (lo as i64, hi as i64);
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::Char => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (i32::from_le_bytes(min_arr), i32::from_le_bytes(max_arr));
                        if lo <= 0 || hi > u16::MAX as i32 || lo > hi {
                            return false;
                        }
                        let (lo, hi) = (lo as i64, hi as i64);
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::Int32 => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (i32::from_le_bytes(min_arr), i32::from_le_bytes(max_arr));
                        if lo == i32::MIN || lo > hi {
                            return false;
                        }
                        let (lo, hi) = (lo as i64, hi as i64);
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::UInt8 | StatKind::UInt16 => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (u32::from_le_bytes(min_arr), u32::from_le_bytes(max_arr));
                        let max_allowed = if matches!(kind, StatKind::UInt8) {
                            u8::MAX as u32
                        } else {
                            u16::MAX as u32
                        };
                        if hi > max_allowed || lo > hi {
                            return false;
                        }
                        let (lo, hi) = (lo as i64, hi as i64);
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::IPv4 => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (u32::from_le_bytes(min_arr), u32::from_le_bytes(max_arr));
                        if lo == 0 || lo > hi {
                            return false;
                        }
                        if !has_value {
                            min_u32 = lo;
                            max_u32 = hi;
                            has_value = true;
                        } else {
                            if lo < min_u32 {
                                min_u32 = lo;
                            }
                            if hi > max_u32 {
                                max_u32 = hi;
                            }
                        }
                    }
                    StatKind::Int64 => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 8]>::try_from(min_b), <[u8; 8]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (i64::from_le_bytes(min_arr), i64::from_le_bytes(max_arr));
                        if lo == i64::MIN || lo > hi {
                            return false;
                        }
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::DateInt32 => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo_d, hi_d) =
                            (i32::from_le_bytes(min_arr), i32::from_le_bytes(max_arr));
                        if lo_d > hi_d {
                            return false;
                        }
                        let lo = (lo_d as i64) * MILLIS_PER_DAY;
                        let hi = (hi_d as i64) * MILLIS_PER_DAY;
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::Float => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (f32::from_le_bytes(min_arr), f32::from_le_bytes(max_arr));
                        if !lo.is_finite() || !hi.is_finite() || lo > hi {
                            return false;
                        }
                        if need_extrema && (lo == 0.0 || hi == 0.0) {
                            return false;
                        }
                        if !has_value {
                            min_f32 = lo;
                            max_f32 = hi;
                            has_value = true;
                        } else {
                            if lo < min_f32 {
                                min_f32 = lo;
                            }
                            if hi > max_f32 {
                                max_f32 = hi;
                            }
                        }
                    }
                    StatKind::Double => {
                        let (Ok(min_arr), Ok(max_arr)) =
                            (<[u8; 8]>::try_from(min_b), <[u8; 8]>::try_from(max_b))
                        else {
                            return false;
                        };
                        let (lo, hi) = (f64::from_le_bytes(min_arr), f64::from_le_bytes(max_arr));
                        if !lo.is_finite() || !hi.is_finite() || lo > hi {
                            return false;
                        }
                        if need_extrema && (lo == 0.0 || hi == 0.0) {
                            return false;
                        }
                        if !has_value {
                            min_f64 = lo;
                            max_f64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_f64 {
                                min_f64 = lo;
                            }
                            if hi > max_f64 {
                                max_f64 = hi;
                            }
                        }
                    }
                    StatKind::DecimalI64 { limit, phys_len, is_be } => {
                        if min_b.len() != phys_len || max_b.len() != phys_len {
                            return false;
                        }
                        let (lo, hi) = if is_be {
                            let (Some(l), Some(h)) =
                                (decode_be_signed_i64(min_b), decode_be_signed_i64(max_b))
                            else {
                                return false;
                            };
                            (l, h)
                        } else if phys_len == 4 {
                            let (Ok(la), Ok(ha)) =
                                (<[u8; 4]>::try_from(min_b), <[u8; 4]>::try_from(max_b))
                            else {
                                return false;
                            };
                            (i32::from_le_bytes(la) as i64, i32::from_le_bytes(ha) as i64)
                        } else {
                            let (Ok(la), Ok(ha)) =
                                (<[u8; 8]>::try_from(min_b), <[u8; 8]>::try_from(max_b))
                            else {
                                return false;
                            };
                            (i64::from_le_bytes(la), i64::from_le_bytes(ha))
                        };
                        if lo <= -limit || hi >= limit || lo > hi {
                            return false;
                        }
                        if !has_value {
                            min_i64 = lo;
                            max_i64 = hi;
                            has_value = true;
                        } else {
                            if lo < min_i64 {
                                min_i64 = lo;
                            }
                            if hi > max_i64 {
                                max_i64 = hi;
                            }
                        }
                    }
                    StatKind::CountOnlyNullable => {
                        return false;
                    }
                }
            }

            let rg_non_null = rg_rows_i64 - nc;
            match non_null_count.checked_add(rg_non_null) {
                Some(v) => non_null_count = v,
                None => return false,
            }
        }

        let (min_bits, max_bits) = if !has_value {
            (0, 0)
        } else {
            match kind {
                StatKind::IPv4 => (min_u32 as i64, max_u32 as i64),
                StatKind::Float => (min_f32.to_bits() as i64, max_f32.to_bits() as i64),
                StatKind::Double => (min_f64.to_bits() as i64, max_f64.to_bits() as i64),
                _ => (min_i64, max_i64),
            }
        };

        *out = ColumnStatsResult {
            non_null_count,
            min_bits,
            max_bits,
            has_value: i64::from(has_value),
        };
        true
    }

    fn from_tracked_footer(
        allocator: QdbAllocator,
        raw_footer: AcVec<u8>,
        needed_cols: Option<&[bool]>,
    ) -> ParquetResult<Self> {
        // Mirror parquet2::read::read_metadata_with_size's Thrift allocation guard.
        let max_size = raw_footer.len().saturating_mul(2).saturating_add(1024);
        let shared = SharedFooterBytes::new(TrackedFooterBytes(raw_footer));
        // Extract `(OffsetIndex, ColumnIndex)` locations during the Pass-1 Thrift scan so
        // `page_index` is pre-initialized without a second full-footer Thrift pass or parsing
        // any lazy `ColumnChunk`s.
        let mut page_index_sink = AcPageIndexSink::new(allocator.clone());
        let metadata = deserialize_metadata_projected_with_page_index(
            shared,
            max_size,
            needed_cols,
            &mut page_index_sink,
        )?;
        let prebuilt_page_index = page_index_sink.into_file_page_index(
            metadata.row_groups.len(),
            metadata.schema_descr.columns().len(),
        );
        Self::from_metadata(allocator, metadata, Some(prebuilt_page_index))
    }

    fn from_metadata(
        allocator: QdbAllocator,
        metadata: FileMetaData,
        prebuilt_page_index: Option<Option<Arc<FilePageIndex>>>,
    ) -> ParquetResult<Self> {
        let col_len = metadata.schema_descr.columns().len();
        let qdb_meta = extract_qdb_meta(&metadata)?;

        // Discard QDB metadata when the schema length doesn't match the Parquet
        // column count. This happens when an external tool rewrites the file
        // (e.g. drops partition columns) but preserves the original key-value
        // metadata. Positional lookups into a stale schema return wrong types.
        //
        // Note: col_len is the number of leaf (primitive) columns from
        // schema_descr.columns(). For all column types QuestDB currently writes
        // (including arrays encoded as LIST groups), each top-level field
        // produces exactly one leaf column, so this matches qdb_meta.schema.len().
        let mut qdb_meta = qdb_meta.filter(|m| m.schema.len() == col_len);
        // An O3 merge of QuestDB 9.3.3 or older kept the footer metadata of the file it updated
        // in place, so a top there can cover rows the merge gave values. A top that the chunk
        // null counts contradict ends; one they cannot verify holds only over rows that decode
        // to 0, see verified_leading_nulls().
        let mut unverified_column_tops = AcVec::with_capacity_in(col_len, allocator.clone())?;
        if let Some(meta) = qdb_meta.as_mut() {
            for (index, column) in meta.schema.iter_mut().enumerate() {
                let evidence =
                    column_top_evidence(&metadata, index, column.column_type, column.column_top);
                if evidence == ColumnTopEvidence::Contradicted {
                    column.column_top = 0;
                }
                unverified_column_tops.push(evidence == ColumnTopEvidence::Unverifiable)?;
            }
        }
        let mut row_group_sizes: AcVec<u32> =
            AcVec::with_capacity_in(metadata.row_groups.len(), allocator.clone())?;
        let mut row_group_sizes_acc: AcVec<usize> =
            AcVec::with_capacity_in(metadata.row_groups.len(), allocator.clone())?;
        let mut columns = AcVec::with_capacity_in(col_len, allocator.clone())?;

        let mut accumulated_size: usize = 0;
        for row_group in metadata.row_groups.iter() {
            row_group_sizes_acc.push(accumulated_size)?;
            let row_group_size = row_group.num_rows();
            if row_group_size > i32::MAX as usize {
                return Err(fmt_err!(
                    Layout,
                    "row group size {} exceeds maximum {}",
                    row_group_size,
                    i32::MAX
                ));
            }
            row_group_sizes.push(row_group_size as u32)?;
            accumulated_size = accumulated_size
                .checked_add(row_group_size)
                .ok_or_else(|| {
                    fmt_err!(
                        Layout,
                        "accumulated row group size overflows usize at {}",
                        accumulated_size
                    )
                })?;
        }

        if accumulated_size != metadata.num_rows {
            let mut err = ParquetError::new(ParquetErrorReason::Layout);
            err.add_context("row group sizes do not sum to total row count");
            return Err(err);
        }

        let mut timestamp_index: Option<NonMaxU32> = None;

        let mut prev_base: Option<(*const parquet2::schema::types::ParquetType, *const u16, i32)> =
            None;

        for (index, column) in metadata.schema_descr.columns().iter().enumerate() {
            // Arrays have column name and id stored in the base group type.
            // Primitive type fields have the same primitive type as the base type.
            // That's why we're using the base type.

            let base_ptr = std::sync::Arc::as_ptr(&column.base_type);
            let base_field = column.base_type.get_field_info();
            let (name_vec, name_ptr, name_size) = match prev_base {
                Some((ptr, prev_name_ptr, prev_name_size)) if ptr == base_ptr => (
                    AcVec::new_in(allocator.clone()),
                    prev_name_ptr,
                    prev_name_size,
                ),
                _ => {
                    let name_str = &base_field.name;
                    // UTF-16 code unit count is always <= UTF-8 byte length.
                    let mut name = AcVec::with_capacity_in(name_str.len(), allocator.clone())?;
                    name.extend(name_str.encode_utf16())?;
                    let ptr = name.as_ptr();
                    let size = name.len() as i32;
                    prev_base = Some((base_ptr, ptr, size));
                    (name, ptr, size)
                }
            };

            if let Some(mut column_type) =
                Self::descriptor_to_column_type(column, index, qdb_meta.as_ref())
            {
                if column_type.is_designated() {
                    if column_type.is_designated_timestamp_ascending() {
                        timestamp_index = NonMaxU32::new(index as u32);
                    }
                    // Clear the bit as designated timestamp is reported in timestamp_index.
                    column_type = column_type.into_non_designated()?;
                }
                columns.push(ColumnMeta {
                    column_type: Some(column_type),
                    id: resolve_column_id(
                        qdb_meta
                            .as_ref()
                            .and_then(|m| m.schema.get(index))
                            .and_then(|c| c.id),
                        base_field.id,
                    ),
                    name_size,
                    name_ptr,
                    name_vec,
                })?;
            } else {
                // The column is not supported, Java code will have to skip it.
                columns.push(ColumnMeta {
                    column_type: None,
                    id: -1,
                    name_size,
                    name_ptr,
                    name_vec,
                })?;
            }
        }

        if timestamp_index.is_none() {
            // There was no designated timestamp flag in the metadata, so let's detect it.
            // First, find the first ASC order column, if it's the same across all row groups.
            let mut asc_column_index = -1_i32;
            for row_group in &metadata.row_groups {
                if let Some(sorting_columns) = row_group.sorting_columns() {
                    if let Some(sorting_column) = sorting_columns.first() {
                        if !sorting_column.descending
                            && (asc_column_index == -1
                                || asc_column_index == sorting_column.column_idx)
                        {
                            asc_column_index = sorting_column.column_idx;
                            continue;
                        }
                    }
                }
                asc_column_index = -1;
                break;
            }
            if asc_column_index > -1 {
                // We have a candidate, let's check its type and nullability.
                if let Some(column) = columns.get(asc_column_index as usize) {
                    if let Some(column_descr) = metadata
                        .schema_descr
                        .columns()
                        .get(asc_column_index as usize)
                    {
                        if let Some(column_type) = column.column_type {
                            if column_type.tag() == ColumnTypeTag::Timestamp
                                && column_descr.descriptor.primitive_type.field_info.repetition
                                    == Repetition::Required
                            {
                                timestamp_index = NonMaxU32::new(asc_column_index as u32);
                            }
                        }
                    }
                }
            }
        }

        let unused_bytes = qdb_meta.as_ref().map(|m| m.unused_bytes).unwrap_or(0);

        let page_index = match prebuilt_page_index {
            Some(pi) => OnceLock::from(pi),
            None => OnceLock::new(),
        };

        // TODO(eugenels): add some validation
        Ok(Self {
            allocator,
            col_count: columns.len() as u32,
            row_count: metadata.num_rows,
            row_group_count: metadata.row_groups.len() as u32,
            row_group_sizes_ptr: row_group_sizes.as_ptr(),
            row_group_sizes,
            timestamp_index,
            metadata,
            qdb_meta,
            columns_ptr: columns.as_ptr(),
            columns,
            row_group_sizes_acc,
            unused_bytes,
            unverified_column_tops,
            page_index,
            source_id: crate::parquet_read::next_parquet_source_id(),
        })
    }

    fn extract_column_type_from_qdb_meta(
        qdb_meta: Option<&QdbMeta>,
        column_index: usize,
    ) -> Option<ColumnType> {
        let col_meta = qdb_meta?.schema.get(column_index)?;
        Some(col_meta.column_type)
    }

    fn descriptor_to_column_type(
        column: &ColumnDescriptor,
        column_index: usize,
        qdb_meta: Option<&QdbMeta>,
    ) -> Option<ColumnType> {
        if let Some(col_type) = Self::extract_column_type_from_qdb_meta(qdb_meta, column_index) {
            return Some(col_type);
        }
        infer_column_type(column)
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::{Cursor, Write};
    use std::mem::size_of;
    use std::path::Path;
    use std::ptr::null;

    use crate::allocator::TestAllocatorState;
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_read::meta::ParquetDecoder;
    use crate::parquet_write::file::ParquetWriter;
    use crate::parquet_write::schema::{Column, Partition};
    use arrow::datatypes::ToByteSlice;
    use bytes::Bytes;
    use parquet::file::reader::Length;
    use parquet2::metadata::{ColumnDescriptor, Descriptor};
    use parquet2::schema::types::{
        FieldInfo, ParquetType, PhysicalType, PrimitiveLogicalType, PrimitiveType,
    };
    use parquet2::schema::Repetition;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};
    use tempfile::NamedTempFile;

    #[test]
    fn resolve_column_id_prefers_qdb_meta_then_field_id() {
        use crate::parquet_read::meta::resolve_column_id;
        // A non-negative QdbMeta id always wins over the parquet field_id.
        assert_eq!(resolve_column_id(Some(7), Some(3)), 7);
        assert_eq!(resolve_column_id(Some(5), None), 5);
        // Absent or negative QdbMeta id falls back to the field_id.
        assert_eq!(resolve_column_id(None, Some(3)), 3);
        assert_eq!(resolve_column_id(Some(-1), Some(3)), 3);
        // No id from either source yields the -1 sentinel.
        assert_eq!(resolve_column_id(None, None), -1);
        assert_eq!(resolve_column_id(Some(-1), None), -1);
    }

    #[test]
    fn read_prefers_qdb_meta_id_over_parquet_field_id() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // A single INT column. The writer stamps its id (4) into BOTH the
        // parquet field_id and the QdbMeta id, so a freshly written file has
        // them equal.
        let row_count = 4;
        let (_buff, column) =
            create_fix_column(4, row_count, ColumnType::new(ColumnTypeTag::Int, 0), 4, "c");
        let partition = Partition { table: "t".to_string(), columns: vec![column] };

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(false)
            .finish(partition)
            .expect("parquet writer");
        let mut bytes = buf.into_inner();

        // Rewrite ONLY the QdbMeta column id (4 -> 9) in the footer JSON, leaving
        // the parquet field_id at 4. The single-digit edit preserves the thrift
        // string length. A correct reader now reports 9, proving it prefers the
        // QdbMeta id over the field_id.
        let needle = b"\"id\":4";
        let occurrences = bytes.windows(needle.len()).filter(|w| *w == needle).count();
        assert_eq!(
            occurrences, 1,
            "expected exactly one QdbMeta id token to patch"
        );
        let pos = bytes
            .windows(needle.len())
            .position(|w| w == needle)
            .unwrap();
        bytes[pos + needle.len() - 1] = b'9';

        let mut temp_file = NamedTempFile::new().expect("Failed to create temp file");
        temp_file
            .write_all(&bytes)
            .expect("Failed to write to temp file");
        let path = temp_file.path().to_str().unwrap();
        let mut file = File::open(Path::new(path)).unwrap();
        let file_len = file.len();
        let meta = ParquetDecoder::read(allocator, &mut file, file_len).unwrap();

        assert_eq!(meta.columns.len(), 1);
        // The QdbMeta id (9) wins over the parquet field_id (4).
        assert_eq!(meta.columns[0].id, 9);
        // The QdbMeta still parses, so the column type is recovered: the patch
        // diverged the id without corrupting the metadata.
        assert_eq!(
            meta.columns[0].column_type.unwrap(),
            ColumnType::new(ColumnTypeTag::Int, 0)
        );

        temp_file.close().expect("Failed to delete temp file");
    }

    #[test]
    fn test_decode_column_type_fixed() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let row_count = 10;
        let mut buffers_columns = Vec::new();
        let mut columns = Vec::new();

        let cols: Vec<_> = [
            (ColumnTypeTag::Long128, size_of::<i64>() * 2, "col_long128"),
            (ColumnTypeTag::Long256, size_of::<i64>() * 4, "col_long256"),
            (ColumnTypeTag::Timestamp, size_of::<i64>(), "col_ts"),
            (ColumnTypeTag::Int, size_of::<i32>(), "col_int"),
            (ColumnTypeTag::Long, size_of::<i64>(), "col_long"),
            (ColumnTypeTag::Uuid, size_of::<i64>() * 2, "col_uuid"),
            (ColumnTypeTag::Boolean, size_of::<bool>(), "col_bool"),
            (ColumnTypeTag::Date, size_of::<i64>(), "col_date"),
            (ColumnTypeTag::Byte, size_of::<u8>(), "col_byte"),
            (ColumnTypeTag::Short, size_of::<i16>(), "col_short"),
            (ColumnTypeTag::Double, size_of::<f64>(), "col_double"),
            (ColumnTypeTag::Float, size_of::<f32>(), "col_float"),
            (ColumnTypeTag::GeoInt, size_of::<f32>(), "col_geo_int"),
            (ColumnTypeTag::GeoShort, size_of::<u16>(), "col_geo_short"),
            (ColumnTypeTag::GeoByte, size_of::<u8>(), "col_geo_byte"),
            (ColumnTypeTag::GeoLong, size_of::<i64>(), "col_geo_long"),
            (ColumnTypeTag::IPv4, size_of::<i32>(), "col_geo_ipv4"),
            (ColumnTypeTag::Char, size_of::<u16>(), "col_char"),
        ]
        .iter()
        .map(|(tag, value_size, name)| (ColumnType::new(*tag, 0), *value_size, *name))
        .collect();

        for (col_id, (col_type, value_size, name)) in cols.iter().enumerate() {
            let (buff, column) =
                create_fix_column(col_id as i32, row_count, *col_type, *value_size, name);
            columns.push(column);
            buffers_columns.push(buff);
        }

        let column_count = columns.len();
        let partition = Partition { table: "test_table".to_string(), columns };
        ParquetWriter::new(&mut buf)
            .with_statistics(false)
            .with_row_group_size(Some(1048576))
            .with_data_page_size(Some(1048576))
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let mut temp_file = NamedTempFile::new().expect("Failed to create temp file");
        temp_file
            .write_all(bytes.to_byte_slice())
            .expect("Failed to write to temp file");

        let path = temp_file.path().to_str().unwrap();
        let mut file = File::open(Path::new(path)).unwrap();
        let file_len = file.len();
        let meta = ParquetDecoder::read(allocator, &mut file, file_len).unwrap();

        assert_eq!(meta.columns.len(), column_count);
        assert_eq!(meta.row_count, row_count);

        for (i, col) in meta.columns.iter().enumerate() {
            let (col_type, _, name) = cols[i];
            assert!(col.column_type.is_some());
            assert_eq!(col.column_type.unwrap(), col_type);
            let actual_name: String = String::from_utf16(&col.name_vec).unwrap();
            assert_eq!(actual_name, name);
        }

        temp_file.close().expect("Failed to delete temp file");

        // make sure buffer live until the end of the test
        assert_eq!(buffers_columns.len(), column_count);
    }

    #[test]
    fn test_descriptor_to_column_type_byte_array_decimal() {
        for (logical_type, converted_type) in [
            (Some(PrimitiveLogicalType::Decimal(20, 4)), None),
            (
                None,
                Some(parquet2::schema::types::PrimitiveConvertedType::Decimal(
                    20, 4,
                )),
            ),
        ] {
            let primitive_type = PrimitiveType {
                field_info: FieldInfo {
                    name: "dec_ba".to_string(),
                    repetition: Repetition::Required,
                    id: None,
                },
                logical_type,
                converted_type,
                physical_type: PhysicalType::ByteArray,
            };
            let descriptor = ColumnDescriptor::new(
                Descriptor {
                    primitive_type: primitive_type.clone(),
                    max_def_level: 0,
                    max_rep_level: 0,
                },
                vec!["dec_ba".to_string()],
                ParquetType::PrimitiveType(primitive_type),
            );

            let column_type = ParquetDecoder::descriptor_to_column_type(&descriptor, 0, None)
                .expect("decimal type should be inferred from BYTE_ARRAY");

            assert_eq!(
                column_type,
                ColumnType::new_decimal(20, 4).expect("valid QuestDB decimal type")
            );
        }
    }

    /// Parquet thrift Encoding enum bytes that the writer emits and the
    /// `row_group_column_has_encoding` reader compares against.
    /// PLAIN=0, RLE=3, RLE_DICTIONARY=8, PLAIN_DICTIONARY=2.
    const PARQUET_ENCODING_PLAIN: i32 = 0;
    const PARQUET_ENCODING_RLE_DICTIONARY: i32 = 8;

    /// Build a 100-row Int column. `parquet_encoding` follows the
    /// `parquet_encoding_override_round_trip_representative_types` convention:
    /// the low byte is a QuestDB encoding id (1 = Plain, 2 = RleDictionary)
    /// and bit 24 marks the override as user-supplied.
    fn build_int_column_with_encoding(encoding_id: i32) -> (Vec<i32>, Column) {
        let data: Vec<i32> = (0..100i32).collect();
        let parquet_encoding = if encoding_id == 0 {
            0
        } else {
            encoding_id | (1 << 24)
        };
        let col = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Int.into_type().code(),
            0,
            data.len(),
            data.as_ptr() as *const u8,
            data.len() * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            parquet_encoding,
        )
        .unwrap();
        (data, col)
    }

    /// Write a single-column single-row-group parquet file to a temp file and
    /// open it through `ParquetDecoder::read`. Returns the decoder, the temp
    /// file (kept alive so the path stays valid), and the original buffer of
    /// column data so the caller can keep that alive too.
    fn round_trip_int_column(
        encoding_id: i32,
    ) -> (
        ParquetDecoder,
        NamedTempFile,
        Vec<i32>,
        crate::allocator::TestAllocatorState,
    ) {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let (data, col) = build_int_column_with_encoding(encoding_id);
        let partition = Partition { table: "t".to_string(), columns: vec![col] };

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_row_group_size(Some(1_048_576))
            .with_data_page_size(Some(1_048_576))
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let mut temp_file = NamedTempFile::new().expect("temp file");
        temp_file
            .write_all(bytes.to_byte_slice())
            .expect("write parquet bytes");

        let path = temp_file.path().to_str().unwrap();
        let mut file = File::open(Path::new(path)).unwrap();
        let file_len = file.len();
        let decoder = ParquetDecoder::read(allocator, &mut file, file_len).unwrap();
        (decoder, temp_file, data, tas)
    }

    #[test]
    fn row_group_column_has_encoding_finds_plain() {
        let (decoder, _temp_file, _data, _tas) = round_trip_int_column(0);

        // Sanity-check the file shape.
        assert_eq!(decoder.row_group_count, 1);
        assert_eq!(decoder.col_count, 1);

        let has_plain = decoder
            .row_group_column_has_encoding(0, 0, PARQUET_ENCODING_PLAIN)
            .expect("plain lookup");
        assert!(has_plain, "default-encoded column should report PLAIN");

        let has_dict = decoder
            .row_group_column_has_encoding(0, 0, PARQUET_ENCODING_RLE_DICTIONARY)
            .expect("dict lookup");
        assert!(
            !has_dict,
            "default-encoded column should not report RLE_DICTIONARY"
        );
    }

    #[test]
    fn row_group_column_has_encoding_finds_rle_dictionary() {
        // QuestDB encoding id 2 = RleDictionary; the writer should emit
        // RLE_DICTIONARY=8 in the column chunk's encoding list.
        let (decoder, _temp_file, _data, _tas) = round_trip_int_column(2);

        let has_dict = decoder
            .row_group_column_has_encoding(0, 0, PARQUET_ENCODING_RLE_DICTIONARY)
            .expect("dict lookup");
        assert!(
            has_dict,
            "RleDictionary-overridden column should report RLE_DICTIONARY"
        );
    }

    #[test]
    fn row_group_column_has_encoding_row_group_index_out_of_range() {
        let (decoder, _temp_file, _data, _tas) = round_trip_int_column(0);

        let err = decoder
            .row_group_column_has_encoding(5, 0, PARQUET_ENCODING_PLAIN)
            .expect_err("expected out-of-range row group error");
        assert!(
            matches!(
                err.reason(),
                crate::parquet::error::ParquetErrorReason::InvalidLayout
            ),
            "expected InvalidLayout, got {:?}",
            err.reason()
        );
        let msg = err.to_string();
        assert!(
            msg.contains("row group index"),
            "error should mention 'row group index', got: {msg}"
        );
        assert!(
            msg.contains("out of range"),
            "error should mention 'out of range', got: {msg}"
        );
    }

    #[test]
    fn row_group_column_has_encoding_column_index_out_of_range() {
        let (decoder, _temp_file, _data, _tas) = round_trip_int_column(0);

        let bad_col = decoder.col_count + 1;
        let err = decoder
            .row_group_column_has_encoding(0, bad_col, PARQUET_ENCODING_PLAIN)
            .expect_err("expected out-of-range column error");
        assert!(
            matches!(
                err.reason(),
                crate::parquet::error::ParquetErrorReason::InvalidLayout
            ),
            "expected InvalidLayout, got {:?}",
            err.reason()
        );
        let msg = err.to_string();
        assert!(
            msg.contains("column index"),
            "error should mention 'column index', got: {msg}"
        );
        assert!(
            msg.contains("out of range"),
            "error should mention 'out of range', got: {msg}"
        );
    }

    fn create_fix_column(
        id: i32,
        row_count: usize,
        col_type: ColumnType,
        value_size: usize,
        name: &'static str,
    ) -> (Vec<u8>, Column) {
        let mut buff = vec![0u8; row_count * value_size];
        for i in 0..row_count {
            let value = i as u8;
            let offset = i * value_size;
            buff[offset..offset + 1].copy_from_slice(&value.to_le_bytes());
        }
        let col_type_i32 = col_type.code();
        assert_eq!(
            col_type,
            ColumnType::try_from(col_type_i32).expect("invalid column type")
        );

        let ptr = buff.as_ptr();
        let data_size = buff.len();
        (
            buff,
            Column::from_raw_data(
                id,
                name,
                col_type.code(),
                0,
                row_count,
                ptr,
                data_size,
                null(),
                0,
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
        )
    }

    #[test]
    fn read_from_footer_rejects_empty_and_corrupt() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        assert!(ParquetDecoder::read_from_footer(allocator.clone(), &[]).is_err());
        assert!(ParquetDecoder::read_from_footer(allocator.clone(), &[0xFF, 0xFE, 0xFD]).is_err());
        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn read_from_footer_and_extents_zero_copy_decode() {
        use crate::parquet_read::column_chunk::tests::ReadFile;
        use crate::parquet_read::decode_progress::{DecodeProgress, WantedRows};
        use crate::parquet_read::{
            ColumnFilterPacked, DecodeContext, RowGroupBuffers, FILTER_OP_GT,
        };
        use parquet2::compression::CompressionOptions;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let row_count = 32usize;
        let ints: Vec<i32> = (0..row_count as i32).map(|v| v * 10).collect();
        let longs: Vec<i64> = (0..row_count as i64).map(|v| 1_000_000 + v).collect();
        let unused_longs: Vec<i64> = (0..row_count as i64).map(|v| -v - 1).collect();

        // Build QuestDB VARCHAR column with strings > 9 bytes so VarcharSlice borrows page bytes.
        let mut varchar_data = Vec::new();
        let mut varchar_aux = Vec::with_capacity(row_count * 16);
        for i in 0..row_count {
            let s = format!("zero_copy_varchar_payload_row_{i:04}");
            let offset = varchar_data.len() as u64;
            varchar_data.extend_from_slice(s.as_bytes());
            let header = ((s.len() as u32) << 4) | 0b010; // non-inlined UTF-8 ASCII (bit 1 = ASCII, bit 2 = NULL)
            varchar_aux.extend_from_slice(&header.to_le_bytes());
            varchar_aux.extend_from_slice(&s.as_bytes()[..6]);
            varchar_aux.extend_from_slice(&offset.to_le_bytes()[..6]);
        }

        // Build QuestDB BINARY column for binary_as_string decoding into VarcharSlice.
        let mut bin_data = Vec::new();
        let mut bin_aux = Vec::with_capacity(row_count * 8);
        for i in 0..row_count {
            let payload = format!("binary_as_string_entry_{i:04}");
            let offset = bin_data.len() as u64;
            bin_aux.extend_from_slice(&offset.to_le_bytes());
            bin_data.extend_from_slice(&(payload.len() as i64).to_le_bytes());
            bin_data.extend_from_slice(payload.as_bytes());
        }

        let columns = vec![
            Column::from_raw_data(
                0,
                "c_int",
                ColumnType::new(ColumnTypeTag::Int, 0).code(),
                0,
                row_count,
                ints.as_ptr() as *const u8,
                ints.len() * size_of::<i32>(),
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
                1,
                "c_long",
                ColumnType::new(ColumnTypeTag::Long, 0).code(),
                0,
                row_count,
                longs.as_ptr() as *const u8,
                longs.len() * size_of::<i64>(),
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
                "c_var",
                ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
                0,
                row_count,
                varchar_data.as_ptr(),
                varchar_data.len(),
                varchar_aux.as_ptr(),
                varchar_aux.len(),
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
            Column::from_raw_data(
                3,
                "c_bin",
                ColumnType::new(ColumnTypeTag::Binary, 0).code(),
                0,
                row_count,
                bin_data.as_ptr(),
                bin_data.len(),
                bin_aux.as_ptr(),
                bin_aux.len(),
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
            Column::from_raw_data(
                4,
                "c_unprojected",
                ColumnType::new(ColumnTypeTag::Long, 0).code(),
                0,
                row_count,
                unused_longs.as_ptr() as *const u8,
                unused_longs.len() * size_of::<i64>(),
                null(),
                0,
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
        ];

        let partition = Partition { table: "t".to_string(), columns };
        let mut parquet_buf: Vec<u8> = Vec::new();
        ParquetWriter::new(Cursor::new(&mut parquet_buf))
            .with_statistics(true)
            .with_version(parquet2::write::Version::V1)
            .with_compression(CompressionOptions::Uncompressed)
            .with_row_group_size(Some(16))
            .finish(partition)
            .unwrap();

        let file_size = parquet_buf.len() as u64;
        assert!(file_size >= 12);
        assert_eq!(&parquet_buf[parquet_buf.len() - 4..], b"PAR1");
        let footer_len = u32::from_le_bytes(
            parquet_buf[parquet_buf.len() - 8..parquet_buf.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let footer_start = parquet_buf.len() - 8 - footer_len;
        let footer_bytes = &parquet_buf[footer_start..parquet_buf.len() - 8];

        let footer_decoder =
            ParquetDecoder::read_from_footer(allocator.clone(), footer_bytes).unwrap();
        let mmap_decoder =
            ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&parquet_buf), file_size)
                .unwrap();

        assert_eq!(footer_decoder.col_count, mmap_decoder.col_count);
        assert_eq!(footer_decoder.row_count, mmap_decoder.row_count);
        assert_eq!(footer_decoder.row_group_count, 2);
        assert_eq!(
            footer_decoder.chunk_byte_range(0, 0).unwrap(),
            mmap_decoder.chunk_byte_range(0, 0).unwrap()
        );
        assert!(footer_decoder.chunk_byte_range(2, 0).is_err());
        assert!(footer_decoder.chunk_byte_range(0, 99).is_err());

        // Projected columns omit column 4 (c_unprojected); decode c_var and c_bin as VarcharSlice.
        let projected = [
            (0, ColumnType::new(ColumnTypeTag::Int, 0)),
            (1, ColumnType::new(ColumnTypeTag::Long, 0)),
            (2, ColumnType::new(ColumnTypeTag::VarcharSlice, 0)),
            (3, ColumnType::new(ColumnTypeTag::VarcharSlice, 0)),
        ];

        // 1. Progressive list_missing + zero-copy decode_row_group over FileExtents.
        let mut read_file = ReadFile::new(&parquet_buf, 0);
        let mut progress = DecodeProgress::default();
        progress.begin(false);
        let mut ext_ctx = DecodeContext::new(null(), file_size);
        ext_ctx.extents = read_file.extents();
        ext_ctx.progress = &mut progress;
        ext_ctx.allow_borrowed_data = true;
        ext_ctx.allow_unaligned_borrowed_data = true;

        let wanted = WantedRows::Range(0..16);
        loop {
            footer_decoder
                .list_missing(
                    &mut ext_ctx,
                    &allocator,
                    read_file.extents(),
                    &projected,
                    0,
                    &wanted,
                )
                .unwrap();
            if !read_file.read_missing() {
                break;
            }
        }
        assert!(read_file.rounds() >= 1);

        // Unprojected column 4 bytes must NOT have been read.
        let (unproj_off, unproj_len) = footer_decoder.chunk_byte_range(0, 4).unwrap();
        let unproj_end = unproj_off + unproj_len;
        for (lo, hi) in read_file.reads() {
            assert!(
                hi <= unproj_off || lo >= unproj_end,
                "unprojected column range {unproj_off}..{unproj_end} overlapped read {lo}..{hi}"
            );
        }

        // Uncompressed pages are read zero-copy directly from FileExtents, so window_page_bytes
        // matches mmap (0 decompressed-page bytes needed).
        let mut mmap_progress = DecodeProgress::default();
        mmap_progress.begin(false);
        let mut mmap_measure_ctx = DecodeContext::new(parquet_buf.as_ptr(), file_size);
        mmap_measure_ctx.progress = &mut mmap_progress;
        let win_bytes = footer_decoder
            .window_page_bytes(&mut ext_ctx, &allocator, &projected, 0, 0, 16)
            .unwrap();
        let mmap_win_bytes = mmap_decoder
            .window_page_bytes(&mut mmap_measure_ctx, &allocator, &projected, 0, 0, 16)
            .unwrap();
        assert_eq!(win_bytes, mmap_win_bytes);
        mmap_measure_ctx.progress = std::ptr::null_mut();
        drop(mmap_measure_ctx);
        drop(mmap_progress);

        let mut ext_bufs = RowGroupBuffers::new(allocator.clone());
        let decoded = footer_decoder
            .decode_row_group(&mut ext_ctx, &mut ext_bufs, &projected, 0, 0, 16)
            .unwrap();
        assert_eq!(decoded, 16);
        assert!(
            read_file.is_referenced(),
            "zero-copy decode must pin FileExtents"
        );

        let mem_lo = read_file.memory_addr();
        let mem_hi = mem_lo + parquet_buf.len();

        // Uncompressed PLAIN fixed-width INT column must point directly into FileExtents memory.
        let int_ptr = ext_bufs.column_bufs[0].data_ptr as usize;
        assert!(
            int_ptr >= mem_lo && int_ptr < mem_hi,
            "expected zero-copy INT data_ptr in FileExtents [{mem_lo:#x}, {mem_hi:#x}), got {int_ptr:#x}"
        );

        // Non-inlined VarcharSlice entries must point directly into FileExtents memory.
        let var_aux = ext_bufs.column_bufs[2].aux_vec.as_slice();
        assert_eq!(var_aux.len(), 16 * 16);
        let first_slice_ptr = u64::from_le_bytes(var_aux[8..16].try_into().unwrap()) as usize;
        assert!(
            first_slice_ptr >= mem_lo && first_slice_ptr < mem_hi,
            "expected zero-copy VarcharSlice ptr in FileExtents [{mem_lo:#x}, {mem_hi:#x}), got {first_slice_ptr:#x}"
        );

        // Compare every decoded column byte-for-byte with mmap decode.
        let mut mmap_ctx = DecodeContext::new(parquet_buf.as_ptr(), file_size);
        let mut mmap_bufs = RowGroupBuffers::new(allocator.clone());
        let mmap_decoded = mmap_decoder
            .decode_row_group(&mut mmap_ctx, &mut mmap_bufs, &projected, 0, 0, 16)
            .unwrap();
        assert_eq!(mmap_decoded, 16);

        let ext_int_bytes =
            unsafe { std::slice::from_raw_parts(ext_bufs.column_bufs[0].data_ptr, 16 * 4) };
        let mmap_int_bytes =
            unsafe { std::slice::from_raw_parts(mmap_bufs.column_bufs[0].data_ptr, 16 * 4) };
        assert_eq!(ext_int_bytes, mmap_int_bytes);

        let ext_long_bytes =
            unsafe { std::slice::from_raw_parts(ext_bufs.column_bufs[1].data_ptr, 16 * 8) };
        let mmap_long_bytes =
            unsafe { std::slice::from_raw_parts(mmap_bufs.column_bufs[1].data_ptr, 16 * 8) };
        assert_eq!(ext_long_bytes, mmap_long_bytes);

        // Verify VarcharSlice string payloads (both c_var and binary_as_string c_bin).
        for (col_slot, prefix) in [
            (2usize, "zero_copy_varchar_payload_row_"),
            (3, "binary_as_string_entry_"),
        ] {
            let aux = ext_bufs.column_bufs[col_slot].aux_vec.as_slice();
            for row in 0..16usize {
                let entry = &aux[row * 16..(row + 1) * 16];
                let header = u32::from_le_bytes(entry[0..4].try_into().unwrap());
                let len = (header >> 4) as usize;
                let ptr = u64::from_le_bytes(entry[8..16].try_into().unwrap()) as *const u8;
                let actual = unsafe { std::slice::from_raw_parts(ptr, len) };
                let expected = format!("{prefix}{row:04}");
                assert_eq!(actual, expected.as_bytes());
            }
        }

        // 2. Filtered decode (both FILL_NULLS = false and FILL_NULLS = true) over FileExtents.
        let filter_rows: [i64; 3] = [1, 5, 11];
        let mut ext_filt_bufs = RowGroupBuffers::new(allocator.clone());
        let mut mmap_filt_bufs = RowGroupBuffers::new(allocator.clone());
        let ext_filt_n = footer_decoder
            .decode_row_group_filtered::<false>(
                &mut ext_ctx,
                &mut ext_filt_bufs,
                0,
                &projected,
                0,
                0,
                16,
                &filter_rows,
            )
            .unwrap();
        let mmap_filt_n = mmap_decoder
            .decode_row_group_filtered::<false>(
                &mut mmap_ctx,
                &mut mmap_filt_bufs,
                0,
                &projected,
                0,
                0,
                16,
                &filter_rows,
            )
            .unwrap();
        assert_eq!(ext_filt_n, 3);
        assert_eq!(mmap_filt_n, 3);
        assert_eq!(
            ext_filt_bufs.column_bufs[0].data_vec.as_slice(),
            mmap_filt_bufs.column_bufs[0].data_vec.as_slice()
        );

        let ext_fill_n = footer_decoder
            .decode_row_group_filtered::<true>(
                &mut ext_ctx,
                &mut ext_filt_bufs,
                0,
                &projected[..2],
                0,
                0,
                16,
                &filter_rows,
            )
            .unwrap();
        let mmap_fill_n = mmap_decoder
            .decode_row_group_filtered::<true>(
                &mut mmap_ctx,
                &mut mmap_filt_bufs,
                0,
                &projected[..2],
                0,
                0,
                16,
                &filter_rows,
            )
            .unwrap();
        assert_eq!(ext_fill_n, 16);
        assert_eq!(mmap_fill_n, 16);
        assert_eq!(
            ext_filt_bufs.column_bufs[0].data_vec.as_slice(),
            mmap_filt_bufs.column_bufs[0].data_vec.as_slice()
        );

        // 3. Min/max row-group pruning works with empty file_data (no mmap).
        let threshold: i32 = 150; // RG 0 has 0..=150, RG 1 has 160..=310
        let threshold_bytes = threshold.to_le_bytes();
        let filter_ptr = threshold_bytes.as_ptr() as u64;
        let filter_buf_end = filter_ptr + threshold_bytes.len() as u64;
        let packed = ColumnFilterPacked {
            col_idx_and_count: (1u64 << 32) | ((FILTER_OP_GT as u64) << 56),
            ptr: filter_ptr,
            column_type: ColumnType::new(ColumnTypeTag::Int, 0).code() as u64,
        };
        assert!(footer_decoder
            .can_skip_row_group(0, &[], &[packed], filter_buf_end)
            .unwrap());
        assert!(!footer_decoder
            .can_skip_row_group(1, &[], &[packed], filter_buf_end)
            .unwrap());

        ext_ctx.progress = std::ptr::null_mut();
        ext_ctx.extents = std::ptr::null();
        drop(ext_bufs);
        drop(mmap_bufs);
        drop(ext_filt_bufs);
        drop(mmap_filt_bufs);
        drop(ext_ctx);
        drop(mmap_ctx);
        drop(progress);
        drop(footer_decoder);
        drop(mmap_decoder);
        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn read_from_footer_page_index_prune_and_slice_zero_mmap() {
        use crate::parquet_read::column_chunk::ByteRange;
        use crate::parquet_read::page_index::RowRangeResult;
        use crate::parquet_read::{ColumnFilterPacked, FILTER_OP_BETWEEN};
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, Partition};
        use parquet2::compression::CompressionOptions;
        use qdb_core::col_type::{ColumnType, ColumnTypeTag};
        use std::io::Cursor;
        use std::ptr::null;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let row_count = 4_000usize;
        let keys: Vec<i64> = (0..row_count as i64).collect();
        let vals: Vec<i64> = (0..row_count as i64).map(|i| i * 3).collect();
        let columns = vec![
            Column::from_raw_data(
                0,
                "k",
                ColumnType::new(ColumnTypeTag::Long, 0).code(),
                0,
                row_count,
                keys.as_ptr() as *const u8,
                keys.len() * size_of::<i64>(),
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
                1,
                "v",
                ColumnType::new(ColumnTypeTag::Long, 0).code(),
                0,
                row_count,
                vals.as_ptr() as *const u8,
                vals.len() * size_of::<i64>(),
                null(),
                0,
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
        ];

        let partition = Partition { table: "t_pi".to_string(), columns };
        let mut parquet_buf: Vec<u8> = Vec::new();
        ParquetWriter::new(Cursor::new(&mut parquet_buf))
            .with_statistics(true)
            .with_version(parquet2::write::Version::V1)
            .with_compression(CompressionOptions::Uncompressed)
            .with_row_group_size(Some(row_count))
            .with_data_page_size(Some(1_024))
            .finish(partition)
            .unwrap();

        let file_size = parquet_buf.len() as u64;
        let footer_len = u32::from_le_bytes(
            parquet_buf[parquet_buf.len() - 8..parquet_buf.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let footer_start = parquet_buf.len() - 8 - footer_len;
        let footer_bytes = &parquet_buf[footer_start..parquet_buf.len() - 8];

        let footer_decoder =
            ParquetDecoder::read_from_footer(allocator.clone(), footer_bytes).unwrap();
        let mmap_decoder =
            ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&parquet_buf), file_size)
                .unwrap();

        assert!(footer_decoder.has_page_index());

        let mut planned: Vec<ByteRange> = Vec::new();
        footer_decoder.plan_rg_index_ranges(0, &[0], &[0, 1], file_size, 4_096, &mut planned);
        assert!(
            !planned.is_empty(),
            "expected non-empty page index byte ranges"
        );

        let buffers: Vec<(u64, &[u8])> = planned
            .iter()
            .map(|r| (r.lo, &parquet_buf[r.lo as usize..r.hi as usize]))
            .collect();
        footer_decoder.load_rg_offset_indexes_from_buffers(0, &[0, 1], file_size, &buffers);

        // BETWEEN [2000, 2150] prunes almost all pages in both explicit-IO and mmap modes identically.
        let mut bounds = [0u8; 16];
        bounds[0..8].copy_from_slice(&2_000i64.to_le_bytes());
        bounds[8..16].copy_from_slice(&2_150i64.to_le_bytes());
        let filter_ptr = bounds.as_ptr() as u64;
        let filter_buf_end = filter_ptr + bounds.len() as u64;
        let packed = ColumnFilterPacked {
            col_idx_and_count: (2u64 << 32) | ((FILTER_OP_BETWEEN as u64) << 56),
            ptr: filter_ptr,
            column_type: ColumnType::new(ColumnTypeTag::Long, 0).code() as u64,
        };

        let io_pruned = footer_decoder
            .prune_row_group_pages_from_buffers(0, file_size, &buffers, &[packed], filter_buf_end)
            .unwrap();
        let mmap_pruned = mmap_decoder
            .prune_row_group_pages(0, &parquet_buf, &[packed], filter_buf_end)
            .unwrap();
        assert_eq!(io_pruned, mmap_pruned);
        match io_pruned {
            RowRangeResult::Ranges(ranges) => {
                let total_rows: usize = ranges.iter().map(|r| r.end - r.start).sum();
                assert!(
                    total_rows < row_count / 4,
                    "expected sharp page pruning, got {total_rows}/{row_count}"
                );
            }
            other => panic!("expected pruned ranges, got {other:?}"),
        }

        // Intra-RG slicing with file_data = None uses cached OffsetIndex and matches mmap slices.
        let mut io_slices = Vec::new();
        let mut mmap_slices = Vec::new();
        footer_decoder
            .compute_rg_page_slices_opt(
                0,
                file_size,
                None,
                &[0, 1],
                0,
                row_count,
                4,
                500,
                &mut io_slices,
            )
            .unwrap();
        mmap_decoder
            .compute_rg_page_slices(
                0,
                &parquet_buf,
                &[0, 1],
                0,
                row_count,
                4,
                500,
                &mut mmap_slices,
            )
            .unwrap();
        assert_eq!(io_slices, mmap_slices);
        assert!(io_slices.len() > 1, "expected multiple page-aligned slices");

        drop(footer_decoder);
        drop(mmap_decoder);
        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// Serializes a `parquet_format_safe::FileMetaData` to raw Thrift Compact Protocol bytes.
    fn serialize_thrift_footer(meta: &parquet_format_safe::FileMetaData) -> Vec<u8> {
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        let mut buf = Vec::new();
        let mut prot = TCompactOutputProtocol::new(&mut buf);
        meta.write_to_out_protocol(&mut prot).unwrap();
        buf
    }

    /// Wraps raw Thrift footer bytes in a minimal valid Parquet container (`PAR1` + footer + len + `PAR1`).
    fn wrap_footer_as_parquet(footer_bytes: &[u8]) -> Vec<u8> {
        let mut file = Vec::with_capacity(4 + footer_bytes.len() + 8);
        file.extend_from_slice(b"PAR1");
        file.extend_from_slice(footer_bytes);
        file.extend_from_slice(&(footer_bytes.len() as u32).to_le_bytes());
        file.extend_from_slice(b"PAR1");
        file
    }

    /// Builds a rich, realistic synthetic Thrift `FileMetaData` with `col_count` columns and
    /// `rg_count` row groups, optionally populating statistics, page encoding stats, page index
    /// offsets, Bloom filter offsets, sorting columns, and key-value metadata.
    fn build_synthetic_thrift_footer(
        col_count: usize,
        rg_count: usize,
        rows_per_rg: i64,
        with_page_index: bool,
        with_bloom_filters: bool,
    ) -> parquet_format_safe::FileMetaData {
        use parquet_format_safe::{
            ColumnChunk, ColumnMetaData, ColumnOrder, CompressionCodec, Encoding,
            FieldRepetitionType, FileMetaData as TFileMetaData, KeyValue, PageEncodingStats,
            PageType, RowGroup, SchemaElement, SortingColumn, Statistics, Type, TypeDefinedOrder,
        };

        let mut schema = Vec::with_capacity(col_count + 1);
        schema.push(SchemaElement::new(
            None::<Type>,
            None::<i32>,
            None::<FieldRepetitionType>,
            "schema".to_string(),
            col_count as i32,
            None,
            None,
            None,
            None,
            None,
        ));
        for c in 0..col_count {
            let phys = match c % 4 {
                0 => Type::INT64,
                1 => Type::INT32,
                2 => Type::BYTE_ARRAY,
                _ => Type::DOUBLE,
            };
            let rep = if c == 0 {
                FieldRepetitionType::REQUIRED
            } else {
                FieldRepetitionType::OPTIONAL
            };
            schema.push(SchemaElement::new(
                phys,
                None::<i32>,
                rep,
                format!("col_{c:03}"),
                None::<i32>,
                None,
                None,
                None,
                Some(c as i32),
                None,
            ));
        }

        let mut row_groups = Vec::with_capacity(rg_count);
        let mut file_cursor = 4i64;
        for rg in 0..rg_count {
            let mut columns = Vec::with_capacity(col_count);
            for c in 0..col_count {
                let phys = match c % 4 {
                    0 => Type::INT64,
                    1 => Type::INT32,
                    2 => Type::BYTE_ARRAY,
                    _ => Type::DOUBLE,
                };
                let (min_bytes, max_bytes) = match c % 4 {
                    0 => (
                        ((rg as i64) * 1000 + c as i64).to_le_bytes().to_vec(),
                        ((rg as i64) * 1000 + c as i64 + 999).to_le_bytes().to_vec(),
                    ),
                    1 => (
                        ((rg as i32) * 100 + c as i32).to_le_bytes().to_vec(),
                        ((rg as i32) * 100 + c as i32 + 99).to_le_bytes().to_vec(),
                    ),
                    2 => (
                        format!("https://example.com/rg/{rg:03}/col/{c:03}/alpha").into_bytes(),
                        format!("https://example.com/rg/{rg:03}/col/{c:03}/omega_long_url_tail")
                            .into_bytes(),
                    ),
                    _ => (
                        (rg as f64 + 0.5).to_le_bytes().to_vec(),
                        (rg as f64 + 99.5).to_le_bytes().to_vec(),
                    ),
                };
                let stats = Statistics::new(
                    None::<Vec<u8>>,
                    None::<Vec<u8>>,
                    Some(if c == 0 { 0 } else { (rg % 7) as i64 }),
                    Some((rows_per_rg / 2).max(1)),
                    Some(max_bytes),
                    Some(min_bytes),
                    Some(true),
                    Some(true),
                );
                let enc_stats = vec![
                    PageEncodingStats::new(PageType::DICTIONARY_PAGE, Encoding::PLAIN, 1),
                    PageEncodingStats::new(PageType::DATA_PAGE, Encoding::RLE_DICTIONARY, 4),
                ];
                let dict_off = if c % 2 == 0 { Some(file_cursor) } else { None };
                let data_off = file_cursor + if dict_off.is_some() { 512 } else { 0 };
                let comp_size = 4_096 + ((c as i64) * 17);
                let uncomp_size = comp_size * 2;
                let bloom_off = if with_bloom_filters && c == col_count.saturating_sub(1) {
                    Some(file_cursor + comp_size)
                } else {
                    None
                };
                let bloom_len = bloom_off.map(|_| 2_048i32);
                let col_kv = if c == 0 && rg == 0 {
                    Some(vec![KeyValue::new(
                        "col_meta_k".to_string(),
                        Some("col_meta_v".to_string()),
                    )])
                } else {
                    None
                };
                let meta = ColumnMetaData::new(
                    phys,
                    vec![Encoding::PLAIN, Encoding::RLE, Encoding::RLE_DICTIONARY],
                    vec![format!("col_{c:03}")],
                    CompressionCodec::ZSTD,
                    rows_per_rg,
                    uncomp_size,
                    comp_size,
                    col_kv,
                    data_off,
                    if c == 1 { Some(data_off + 64) } else { None },
                    dict_off,
                    Some(stats),
                    Some(enc_stats),
                    bloom_off,
                    bloom_len,
                );
                let (off_idx_off, off_idx_len, col_idx_off, col_idx_len) = if with_page_index {
                    (
                        Some(file_cursor + comp_size + 4_096),
                        Some(128i32),
                        Some(file_cursor + comp_size + 4_224),
                        Some(256i32),
                    )
                } else {
                    (None, None, None, None)
                };
                columns.push(ColumnChunk::new(
                    if c == 0 && rg == 0 {
                        Some("part_0.parquet".to_string())
                    } else {
                        None
                    },
                    file_cursor,
                    Some(meta),
                    off_idx_off,
                    off_idx_len,
                    col_idx_off,
                    col_idx_len,
                    None,
                    None,
                ));
                file_cursor += comp_size + 8_192;
            }
            let sorting = if col_count > 0 {
                Some(vec![SortingColumn::new(0, false, false)])
            } else {
                None
            };
            row_groups.push(RowGroup::new(
                columns,
                rows_per_rg * (col_count as i64) * 8,
                rows_per_rg,
                sorting,
                Some(4),
                Some(rows_per_rg * (col_count as i64) * 4),
                Some(rg as i16),
            ));
        }

        let column_orders = (0..col_count)
            .map(|_| ColumnOrder::TYPEORDER(TypeDefinedOrder::new()))
            .collect();

        TFileMetaData::new(
            2,
            schema,
            rows_per_rg * rg_count as i64,
            row_groups,
            Some(vec![
                KeyValue::new("writer".to_string(), Some("synthetic".to_string())),
                KeyValue::new("empty_val_key".to_string(), None::<String>),
            ]),
            Some("synthetic-parquet-bench 1.0".to_string()),
            Some(column_orders),
            None,
            None,
        )
    }

    /// Asserts field-for-field bit-for-bit parity between two `parquet2::metadata::FileMetaData`
    /// instances (one eagerly parsed by `TCompactInputProtocol`, one lazily parsed).
    fn assert_metadata_exact_parity(
        expected: &parquet2::metadata::FileMetaData,
        actual: &parquet2::metadata::FileMetaData,
    ) {
        assert_eq!(actual.version, expected.version);
        assert_eq!(actual.num_rows, expected.num_rows);
        assert_eq!(actual.created_by, expected.created_by);
        assert_eq!(actual.key_value_metadata, expected.key_value_metadata);
        assert_eq!(actual.column_orders, expected.column_orders);
        assert_eq!(actual.schema_descr.name(), expected.schema_descr.name());
        assert_eq!(actual.schema_descr.fields(), expected.schema_descr.fields());
        assert_eq!(
            actual.schema_descr.columns(),
            expected.schema_descr.columns()
        );
        assert_eq!(actual.row_groups.len(), expected.row_groups.len());
        assert_eq!(actual.has_bloom_filters(), expected.has_bloom_filters());
        assert_eq!(actual.has_page_index(), expected.has_page_index());

        for (rg_idx, (exp_rg, act_rg)) in expected
            .row_groups
            .iter()
            .zip(actual.row_groups.iter())
            .enumerate()
        {
            assert_eq!(act_rg.num_rows(), exp_rg.num_rows(), "rg={rg_idx}");
            assert_eq!(
                act_rg.total_byte_size(),
                exp_rg.total_byte_size(),
                "rg={rg_idx}"
            );
            assert_eq!(
                act_rg.sorting_columns(),
                exp_rg.sorting_columns(),
                "rg={rg_idx}"
            );
            assert_eq!(
                act_rg.has_bloom_filter(),
                exp_rg.has_bloom_filter(),
                "rg={rg_idx}"
            );
            assert_eq!(
                act_rg.has_page_index(),
                exp_rg.has_page_index(),
                "rg={rg_idx}"
            );
            assert_eq!(
                act_rg.columns().len(),
                exp_rg.columns().len(),
                "rg={rg_idx}"
            );
            for (col_idx, (exp_col, act_col)) in exp_rg
                .columns()
                .iter()
                .zip(act_rg.columns().iter())
                .enumerate()
            {
                assert_eq!(
                    act_col.descriptor(),
                    exp_col.descriptor(),
                    "rg={rg_idx} col={col_idx}"
                );
                assert_eq!(
                    act_col.column_chunk(),
                    exp_col.column_chunk(),
                    "rg={rg_idx} col={col_idx}"
                );
                assert_eq!(
                    act_col.byte_range(),
                    exp_col.byte_range(),
                    "rg={rg_idx} col={col_idx}"
                );
            }
            assert_eq!(
                act_rg.compressed_size(),
                exp_rg.compressed_size(),
                "rg={rg_idx}"
            );
        }

        // Verify `into_thrift()` round-trip parity.
        assert_eq!(actual.clone().into_thrift(), expected.clone().into_thrift());
    }

    #[test]
    fn lazy_thrift_footer_parity_empty_single_wide_and_nested_schemas() {
        use parquet2::read::{deserialize_metadata, deserialize_metadata_lazy, SharedFooterBytes};
        use parquet_format_safe::{
            AesGcmV1, ColumnChunk, ColumnCryptoMetaData, ColumnMetaData, CompressionCodec,
            ConvertedType, Encoding, EncryptionAlgorithm, EncryptionWithColumnKey,
            EncryptionWithFooterKey, FieldRepetitionType, FileMetaData as TFileMetaData, RowGroup,
            SchemaElement, Type,
        };

        // 1a. A 0-child root schema is rejected identically by both reference and lazy parsers.
        {
            let thrift = build_synthetic_thrift_footer(0, 0, 0, false, false);
            let raw = serialize_thrift_footer(&thrift);
            let max_size = raw.len().saturating_mul(2).saturating_add(1024);
            assert!(deserialize_metadata(raw.as_slice(), max_size).is_err());
            assert!(deserialize_metadata_lazy(SharedFooterBytes::from_vec(raw), max_size).is_err());
        }

        // 1b. Empty 1-column & 3-column 0-RG files, 1-column 1-RG, and wide multi-RG with
        //     page indexes & Bloom filters.
        for (cols, rgs, pi, bf) in [
            (1usize, 0usize, false, false),
            (3, 0, false, false),
            (1, 1, false, false),
            (1, 1, true, true),
            (32, 8, true, true),
            (105, 4, false, false),
        ] {
            let thrift = build_synthetic_thrift_footer(cols, rgs, 1_000, pi, bf);
            let raw = serialize_thrift_footer(&thrift);
            let max_size = raw.len().saturating_mul(2).saturating_add(1024);
            let expected = deserialize_metadata(raw.as_slice(), max_size).unwrap();
            let actual =
                deserialize_metadata_lazy(SharedFooterBytes::from_vec(raw.clone()), max_size)
                    .unwrap();
            assert_eq!(actual.parsed_column_chunk_count(), 0);
            assert_eq!(actual.has_bloom_filters(), bf && cols > 0 && rgs > 0);
            assert_eq!(actual.has_page_index(), pi && cols > 0 && rgs > 0);
            // Checking bloom/page-index flags must parse zero ColumnChunks.
            assert_eq!(actual.parsed_column_chunk_count(), 0);
            // Cloning an unparsed lazy metadata must not trigger parsing.
            let cloned_unparsed = actual.clone();
            assert_eq!(cloned_unparsed.parsed_column_chunk_count(), 0);
            assert_eq!(
                cloned_unparsed.into_thrift(),
                expected.clone().into_thrift()
            );
            assert_metadata_exact_parity(&expected, &actual);
            assert_eq!(actual.parsed_column_chunk_count(), cols * rgs);
        }

        // 2. Nested schema: LIST (array), MAP, nested STRUCT, Optional/Required/Repeated, plus
        //    encrypted column crypto metadata variants and FileMetaData encryption fields.
        let nested_schema = vec![
            SchemaElement::new(
                None,
                None,
                None,
                "root".to_string(),
                3,
                None,
                None,
                None,
                None,
                None,
            ),
            // Field 0: LIST<INT64> (1 leaf: arr.list.element)
            SchemaElement::new(
                None,
                None,
                Some(FieldRepetitionType::OPTIONAL),
                "arr".to_string(),
                1,
                Some(ConvertedType::LIST),
                None,
                None,
                Some(10),
                None,
            ),
            SchemaElement::new(
                None,
                None,
                Some(FieldRepetitionType::REPEATED),
                "list".to_string(),
                1,
                None,
                None,
                None,
                None,
                None,
            ),
            SchemaElement::new(
                Some(Type::INT64),
                None,
                Some(FieldRepetitionType::OPTIONAL),
                "element".to_string(),
                None,
                None,
                None,
                None,
                None,
                None,
            ),
            // Field 1: MAP<UTF8, DOUBLE> (2 leaves: mp.key_value.key, mp.key_value.value)
            SchemaElement::new(
                None,
                None,
                Some(FieldRepetitionType::OPTIONAL),
                "mp".to_string(),
                1,
                Some(ConvertedType::MAP),
                None,
                None,
                Some(20),
                None,
            ),
            SchemaElement::new(
                None,
                None,
                Some(FieldRepetitionType::REPEATED),
                "key_value".to_string(),
                2,
                None,
                None,
                None,
                None,
                None,
            ),
            SchemaElement::new(
                Some(Type::BYTE_ARRAY),
                None,
                Some(FieldRepetitionType::REQUIRED),
                "key".to_string(),
                None,
                Some(ConvertedType::UTF8),
                None,
                None,
                None,
                None,
            ),
            SchemaElement::new(
                Some(Type::DOUBLE),
                None,
                Some(FieldRepetitionType::OPTIONAL),
                "value".to_string(),
                None,
                None,
                None,
                None,
                None,
                None,
            ),
            // Field 2: Required primitive INT32
            SchemaElement::new(
                Some(Type::INT32),
                None,
                Some(FieldRepetitionType::REQUIRED),
                "req_i32".to_string(),
                None,
                None,
                None,
                None,
                Some(30),
                None,
            ),
        ];
        let make_leaf_chunk = |t: Type,
                               path: Vec<&str>,
                               crypto: Option<ColumnCryptoMetaData>,
                               enc_meta: Option<Vec<u8>>| {
            let meta = ColumnMetaData::new(
                t,
                vec![Encoding::PLAIN, Encoding::RLE],
                path.into_iter().map(String::from).collect(),
                CompressionCodec::SNAPPY,
                100,
                800,
                400,
                None::<Vec<parquet_format_safe::KeyValue>>,
                128,
                None::<i64>,
                None::<i64>,
                None,
                None,
                None::<i64>,
                None::<i32>,
            );
            ColumnChunk::new(
                None::<String>,
                128,
                Some(meta),
                None,
                None,
                None,
                None,
                crypto,
                enc_meta,
            )
        };
        let nested_rg = RowGroup::new(
            vec![
                make_leaf_chunk(
                    Type::INT64,
                    vec!["arr", "list", "element"],
                    Some(ColumnCryptoMetaData::ENCRYPTIONWITHFOOTERKEY(
                        EncryptionWithFooterKey::new(),
                    )),
                    Some(vec![1, 2, 3, 4]),
                ),
                make_leaf_chunk(
                    Type::BYTE_ARRAY,
                    vec!["mp", "key_value", "key"],
                    Some(ColumnCryptoMetaData::ENCRYPTIONWITHCOLUMNKEY(
                        EncryptionWithColumnKey::new(
                            vec!["mp".to_string(), "key_value".to_string(), "key".to_string()],
                            Some(vec![0xAA, 0xBB]),
                        ),
                    )),
                    None,
                ),
                make_leaf_chunk(Type::DOUBLE, vec!["mp", "key_value", "value"], None, None),
                make_leaf_chunk(Type::INT32, vec!["req_i32"], None, None),
            ],
            3_200,
            100,
            None,
            None,
            None,
            None,
        );
        let nested_meta = TFileMetaData::new(
            2,
            nested_schema,
            100,
            vec![nested_rg],
            None,
            Some("nested-test".to_string()),
            None,
            Some(EncryptionAlgorithm::AESGCMV1(AesGcmV1::new(
                Some(vec![0x01, 0x02]),
                None::<Vec<u8>>,
                Some(true),
            ))),
            Some(vec![0xDE, 0xAD]),
        );
        let raw = serialize_thrift_footer(&nested_meta);
        let max_size = raw.len().saturating_mul(2).saturating_add(1024);
        let expected = deserialize_metadata(raw.as_slice(), max_size).unwrap();
        let actual = deserialize_metadata_lazy(SharedFooterBytes::from_vec(raw), max_size).unwrap();
        assert_eq!(actual.parsed_column_chunk_count(), 0);
        assert_metadata_exact_parity(&expected, &actual);
    }

    #[test]
    fn lazy_thrift_footer_non_canonical_field_order_duplicate_and_unknown_fields() {
        use parquet2::read::{deserialize_metadata, deserialize_metadata_lazy, SharedFooterBytes};
        use parquet_format_safe::thrift::protocol::{
            TCompactOutputProtocol, TFieldIdentifier, TListIdentifier, TMapIdentifier,
            TOutputProtocol, TSetIdentifier, TStructIdentifier, TType,
        };
        use parquet_format_safe::{
            ColumnChunk, ColumnMetaData, CompressionCodec, Encoding, FieldRepetitionType,
            SchemaElement, Type,
        };

        // Write FileMetaData manually with:
        // - row_groups (field 4) BEFORE schema (field 2)
        // - duplicate RowGroup.columns (field 1) where the first has a different count and the
        //   second is valid (matching schema)
        // - unknown fields of every Thrift Compact wire type (bool true/false, i8, i16, i32, i64,
        //   double, non-UTF-8 binary, list<bool>, empty list, set<i32>, map<bool, struct>, empty
        //   map, nested struct) inside FileMetaData, RowGroup, and ColumnChunk!
        let mut buf = Vec::new();
        {
            let mut p = TCompactOutputProtocol::new(&mut buf);
            p.write_struct_begin(&TStructIdentifier::new("FileMetaData"))
                .unwrap();

            // Unknown fields before standard ones (field ids 90..102)
            p.write_field_begin(&TFieldIdentifier::new("u_bool_t", TType::Bool, 90))
                .unwrap();
            p.write_bool(true).unwrap();
            p.write_field_end().unwrap();

            p.write_field_begin(&TFieldIdentifier::new("u_bool_f", TType::Bool, 91))
                .unwrap();
            p.write_bool(false).unwrap();
            p.write_field_end().unwrap();

            p.write_field_begin(&TFieldIdentifier::new("u_i8", TType::I08, 92))
                .unwrap();
            p.write_i8(-42).unwrap();
            p.write_field_end().unwrap();

            p.write_field_begin(&TFieldIdentifier::new("u_i16", TType::I16, 93))
                .unwrap();
            p.write_i16(-1234).unwrap();
            p.write_field_end().unwrap();

            p.write_field_begin(&TFieldIdentifier::new("u_dbl", TType::Double, 94))
                .unwrap();
            p.write_double(3.5).unwrap();
            p.write_field_end().unwrap();

            p.write_field_begin(&TFieldIdentifier::new("u_list_bool", TType::List, 95))
                .unwrap();
            p.write_list_begin(&TListIdentifier::new(TType::Bool, 3))
                .unwrap();
            p.write_bool(true).unwrap();
            p.write_bool(false).unwrap();
            p.write_bool(true).unwrap();
            p.write_list_end().unwrap();
            p.write_field_end().unwrap();

            p.write_field_begin(&TFieldIdentifier::new("u_set_i32", TType::Set, 96))
                .unwrap();
            p.write_set_begin(&TSetIdentifier::new(TType::I32, 2))
                .unwrap();
            p.write_i32(7).unwrap();
            p.write_i32(-9).unwrap();
            p.write_set_end().unwrap();
            p.write_field_end().unwrap();

            p.write_field_begin(&TFieldIdentifier::new("u_map", TType::Map, 97))
                .unwrap();
            p.write_map_begin(&TMapIdentifier::new(TType::Bool, TType::Struct, 1))
                .unwrap();
            p.write_bool(true).unwrap();
            p.write_struct_begin(&TStructIdentifier::new("S")).unwrap();
            p.write_field_begin(&TFieldIdentifier::new("x", TType::I64, 1))
                .unwrap();
            p.write_i64(999_999).unwrap();
            p.write_field_end().unwrap();
            p.write_field_stop().unwrap();
            p.write_struct_end().unwrap();
            p.write_map_end().unwrap();
            p.write_field_end().unwrap();

            p.write_field_begin(&TFieldIdentifier::new("u_empty_map", TType::Map, 98))
                .unwrap();
            p.write_map_begin(&TMapIdentifier::new(None, None, 0))
                .unwrap();
            p.write_map_end().unwrap();
            p.write_field_end().unwrap();

            // Field 4 (row_groups) BEFORE field 2 (schema)!
            let valid_chunk = ColumnChunk::new(
                None::<String>,
                4,
                Some(ColumnMetaData::new(
                    Type::INT64,
                    vec![Encoding::PLAIN],
                    vec!["a".to_string()],
                    CompressionCodec::UNCOMPRESSED,
                    10,
                    80,
                    80,
                    None::<Vec<parquet_format_safe::KeyValue>>,
                    4,
                    None::<i64>,
                    None::<i64>,
                    None,
                    None,
                    None::<i64>,
                    None::<i32>,
                )),
                None,
                None,
                None,
                None,
                None,
                None,
            );
            p.write_field_begin(&TFieldIdentifier::new("row_groups", TType::List, 4))
                .unwrap();
            p.write_list_begin(&TListIdentifier::new(TType::Struct, 1))
                .unwrap();
            {
                p.write_struct_begin(&TStructIdentifier::new("RowGroup"))
                    .unwrap();
                // Duplicate field 1: first list has 2 chunks, second overwrites with 1 chunk.
                p.write_field_begin(&TFieldIdentifier::new("columns", TType::List, 1))
                    .unwrap();
                p.write_list_begin(&TListIdentifier::new(TType::Struct, 2))
                    .unwrap();
                valid_chunk.write_to_out_protocol(&mut p).unwrap();
                valid_chunk.write_to_out_protocol(&mut p).unwrap();
                p.write_list_end().unwrap();
                p.write_field_end().unwrap();

                p.write_field_begin(&TFieldIdentifier::new("num_rows", TType::I64, 3))
                    .unwrap();
                p.write_i64(10).unwrap();
                p.write_field_end().unwrap();

                p.write_field_begin(&TFieldIdentifier::new("total_byte_size", TType::I64, 2))
                    .unwrap();
                p.write_i64(80).unwrap();
                p.write_field_end().unwrap();

                p.write_field_begin(&TFieldIdentifier::new("columns", TType::List, 1))
                    .unwrap();
                p.write_list_begin(&TListIdentifier::new(TType::Struct, 1))
                    .unwrap();
                valid_chunk.write_to_out_protocol(&mut p).unwrap();
                p.write_list_end().unwrap();
                p.write_field_end().unwrap();

                p.write_field_stop().unwrap();
                p.write_struct_end().unwrap();
            }
            p.write_list_end().unwrap();
            p.write_field_end().unwrap();

            // Field 3: num_rows
            p.write_field_begin(&TFieldIdentifier::new("num_rows", TType::I64, 3))
                .unwrap();
            p.write_i64(10).unwrap();
            p.write_field_end().unwrap();

            // Field 2: schema
            let root = SchemaElement::new(
                None,
                None,
                None,
                "r".to_string(),
                1,
                None,
                None,
                None,
                None,
                None,
            );
            let leaf = SchemaElement::new(
                Some(Type::INT64),
                None,
                Some(FieldRepetitionType::REQUIRED),
                "a".to_string(),
                None,
                None,
                None,
                None,
                None,
                None,
            );
            p.write_field_begin(&TFieldIdentifier::new("schema", TType::List, 2))
                .unwrap();
            p.write_list_begin(&TListIdentifier::new(TType::Struct, 2))
                .unwrap();
            root.write_to_out_protocol(&mut p).unwrap();
            leaf.write_to_out_protocol(&mut p).unwrap();
            p.write_list_end().unwrap();
            p.write_field_end().unwrap();

            // Field 1: version
            p.write_field_begin(&TFieldIdentifier::new("version", TType::I32, 1))
                .unwrap();
            p.write_i32(1).unwrap();
            p.write_field_end().unwrap();

            p.write_field_stop().unwrap();
            p.write_struct_end().unwrap();
        }

        let max_size = buf.len().saturating_mul(2).saturating_add(1024);
        let expected = deserialize_metadata(buf.as_slice(), max_size).unwrap();
        let actual = deserialize_metadata_lazy(SharedFooterBytes::from_vec(buf), max_size).unwrap();
        assert_eq!(actual.parsed_column_chunk_count(), 0);
        assert_metadata_exact_parity(&expected, &actual);
    }

    #[test]
    fn lazy_footer_multi_projection_and_concurrent_reuse() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let col_count = 105usize;
        let rg_count = 12usize;
        let thrift = build_synthetic_thrift_footer(col_count, rg_count, 500, true, true);
        let raw_footer = serialize_thrift_footer(&thrift);
        let parquet_file = wrap_footer_as_parquet(&raw_footer);

        // 1. Sequential multi-projection evolution: {} -> {0, 5} -> {5, 104} -> all.
        let decoder = ParquetDecoder::read(
            allocator.clone(),
            &mut Cursor::new(&parquet_file),
            parquet_file.len() as u64,
        )
        .unwrap();
        assert_eq!(decoder.col_count as usize, col_count);
        assert_eq!(decoder.row_group_count as usize, rg_count);
        assert_eq!(decoder.row_count, rg_count * 500);
        assert_eq!(decoder.metadata.parsed_column_chunk_count(), 0);
        assert!(decoder.has_page_index());
        assert!(decoder.metadata.has_bloom_filters());
        assert_eq!(
            decoder.metadata.parsed_column_chunk_count(),
            0,
            "has_page_index and has_bloom_filters must not parse lazy ColumnChunks"
        );

        // Project {0, 5}: parses only 2 * rg_count chunks.
        decoder.ensure_columns_parsed(&[0, 5]).unwrap();
        assert_eq!(decoder.metadata.parsed_column_chunk_count(), 2 * rg_count);
        for rg in 0..rg_count {
            assert!(decoder.metadata.is_column_parsed(rg, 0));
            assert!(decoder.metadata.is_column_parsed(rg, 5));
            assert!(!decoder.metadata.is_column_parsed(rg, 1));
            assert!(!decoder.metadata.is_column_parsed(rg, 104));
        }

        // Follow-up projection {5, 104}: reuses col 5, parses only col 104 -> 3 * rg_count total.
        decoder.ensure_columns_parsed(&[5, 104]).unwrap();
        assert_eq!(decoder.metadata.parsed_column_chunk_count(), 3 * rg_count);
        for rg in 0..rg_count {
            assert!(decoder.metadata.is_column_parsed(rg, 0));
            assert!(decoder.metadata.is_column_parsed(rg, 5));
            assert!(decoder.metadata.is_column_parsed(rg, 104));
            assert!(!decoder.metadata.is_column_parsed(rg, 50));
        }

        // Out-of-range column index fails cleanly without panicking.
        assert!(decoder.ensure_columns_parsed(&[col_count]).is_err());

        // Single-RG on-demand access parses ONLY that (rg, col).
        let _ = decoder.chunk_byte_range(3, 50).unwrap();
        assert!(decoder.metadata.is_column_parsed(3, 50));
        assert!(!decoder.metadata.is_column_parsed(0, 50));
        assert_eq!(
            decoder.metadata.parsed_column_chunk_count(),
            3 * rg_count + 1
        );

        // Full materialization parses remaining columns.
        decoder.metadata.ensure_all_columns_parsed().unwrap();
        assert_eq!(
            decoder.metadata.parsed_column_chunk_count(),
            col_count * rg_count
        );
        drop(decoder);

        // 2. Projected constructor: pre-parses only masked columns, later demand parses new ones.
        let mut mask = vec![false; col_count];
        mask[2] = true;
        mask[7] = true;
        let proj_decoder =
            ParquetDecoder::read_from_footer_projected(allocator.clone(), &raw_footer, Some(&mask))
                .unwrap();
        assert_eq!(
            proj_decoder.metadata.parsed_column_chunk_count(),
            2 * rg_count
        );
        let _ = proj_decoder.chunk_byte_range(0, 99).unwrap();
        assert_eq!(
            proj_decoder.metadata.parsed_column_chunk_count(),
            2 * rg_count + 1
        );
        drop(proj_decoder);

        // 3. Concurrent multi-threaded sharing (simulating ParquetFooterCache reuse across
        //    8 threads projecting overlapping and disjoint column subsets).
        struct SyncDecoder(ParquetDecoder);
        // SAFETY: Java shares immutable `*const ParquetDecoder` across worker threads; all
        // interior lazy state (`OnceLock` in `FileMetaData` / `FilePageIndex`) is `Send + Sync`.
        unsafe impl Sync for SyncDecoder {}
        unsafe impl Send for SyncDecoder {}

        let shared = Arc::new(SyncDecoder(
            ParquetDecoder::read_from_footer(allocator.clone(), &raw_footer).unwrap(),
        ));
        // Compile-time guarantee that `parquet2::metadata::FileMetaData` itself is `Send + Sync`.
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<parquet2::metadata::FileMetaData>();

        assert_eq!(shared.0.metadata.parsed_column_chunk_count(), 0);
        let thread_count = 8usize;
        let barrier = Arc::new(Barrier::new(thread_count));
        let mut handles = Vec::with_capacity(thread_count);
        for tid in 0..thread_count {
            let dec = Arc::clone(&shared);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                let cols = [tid, tid + 8, 50, col_count - 1 - tid];
                dec.0.ensure_columns_parsed(&cols).unwrap();
                assert!(dec.0.has_page_index());
                assert!(dec.0.metadata.has_bloom_filters());
                for rg in 0..rg_count {
                    for &c in &cols {
                        let (off, len) = dec.0.chunk_byte_range(rg as u32, c as u32).unwrap();
                        assert!(off >= 4);
                        assert!(len >= 4_096);
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Only the 25 distinct columns touched across the 8 threads should be parsed!
        let mut touched = std::collections::HashSet::new();
        for tid in 0..thread_count {
            touched.insert(tid);
            touched.insert(tid + 8);
            touched.insert(50);
            touched.insert(col_count - 1 - tid);
        }
        assert_eq!(
            shared.0.metadata.parsed_column_chunk_count(),
            touched.len() * rg_count
        );
        drop(shared);
        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn lazy_footer_corrupt_truncated_deep_nesting_and_oom_zero_leaks() {
        use parquet2::read::{deserialize_metadata_lazy, SharedFooterBytes};
        use parquet_format_safe::thrift::protocol::{
            TCompactOutputProtocol, TFieldIdentifier, TListIdentifier, TOutputProtocol,
            TStructIdentifier, TType,
        };
        use parquet_format_safe::CompressionCodec;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // 1. Exhaustive byte-by-byte truncation on a rich multi-RG footer: every truncation must
        //    return Err, never panic, and leak zero tracked memory.
        let thrift = build_synthetic_thrift_footer(4, 2, 100, true, true);
        let raw = serialize_thrift_footer(&thrift);
        for trunc in 0..raw.len() {
            assert!(
                ParquetDecoder::read_from_footer(allocator.clone(), &raw[..trunc]).is_err(),
                "truncated footer of len {trunc}/{} must fail",
                raw.len()
            );
        }
        assert_eq!(tas.rss_mem_used(), 0);

        // 2. Deeply nested unknown Thrift structs (depth > 64) must fail cleanly without stack overflow.
        let mut deep = Vec::new();
        // Field id 99, type STRUCT (0x0C), repeated 80 times.
        for _ in 0..80 {
            deep.push(0x0C); // delta=0, type=STRUCT
            deep.push(0xC6); // zigzag(99) = 198 -> varint [0xC6, 0x01]
            deep.push(0x01);
        }
        deep.extend(std::iter::repeat_n(0x00u8, 80));
        assert!(
            deserialize_metadata_lazy(SharedFooterBytes::from_vec(deep), 4096).is_err(),
            "nesting depth > 64 must be rejected"
        );

        // 3. Forged huge list/binary sizes & unterminated varints.
        let forged_list = vec![0x49, 0xFC, 0xFF, 0xFF, 0xFF, 0xFF, 0x07, 0x00];
        assert!(deserialize_metadata_lazy(SharedFooterBytes::from_vec(forged_list), 2048).is_err());
        let unterminated_varint = vec![0x15, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
        assert!(
            deserialize_metadata_lazy(SharedFooterBytes::from_vec(unterminated_varint), 2048)
                .is_err()
        );

        // 4. Semantic upfront validation parity: negative sizes/offsets, bad codec, missing
        //    meta_data, column count mismatch, invalid UTF-8 in path_in_schema / file_path.
        let mut bad_comp_size = build_synthetic_thrift_footer(2, 1, 10, false, false);
        bad_comp_size.row_groups[0].columns[1]
            .meta_data
            .as_mut()
            .unwrap()
            .total_compressed_size = -1;
        assert!(ParquetDecoder::read_from_footer(
            allocator.clone(),
            &serialize_thrift_footer(&bad_comp_size)
        )
        .is_err());

        let mut bad_data_off = build_synthetic_thrift_footer(2, 1, 10, false, false);
        bad_data_off.row_groups[0].columns[0]
            .meta_data
            .as_mut()
            .unwrap()
            .data_page_offset = -5;
        assert!(ParquetDecoder::read_from_footer(
            allocator.clone(),
            &serialize_thrift_footer(&bad_data_off)
        )
        .is_err());

        let mut bad_dict_off = build_synthetic_thrift_footer(2, 1, 10, false, false);
        bad_dict_off.row_groups[0].columns[0]
            .meta_data
            .as_mut()
            .unwrap()
            .dictionary_page_offset = Some(-1);
        assert!(ParquetDecoder::read_from_footer(
            allocator.clone(),
            &serialize_thrift_footer(&bad_dict_off)
        )
        .is_err());

        let mut bad_codec = build_synthetic_thrift_footer(2, 1, 10, false, false);
        bad_codec.row_groups[0].columns[0]
            .meta_data
            .as_mut()
            .unwrap()
            .codec = CompressionCodec(999);
        assert!(ParquetDecoder::read_from_footer(
            allocator.clone(),
            &serialize_thrift_footer(&bad_codec)
        )
        .is_err());

        let mut missing_meta = build_synthetic_thrift_footer(2, 1, 10, false, false);
        missing_meta.row_groups[0].columns[0].meta_data = None;
        assert!(ParquetDecoder::read_from_footer(
            allocator.clone(),
            &serialize_thrift_footer(&missing_meta)
        )
        .is_err());

        let mut mismatch_cols = build_synthetic_thrift_footer(2, 1, 10, false, false);
        mismatch_cols.row_groups[0].columns.pop();
        assert!(ParquetDecoder::read_from_footer(
            allocator.clone(),
            &serialize_thrift_footer(&mismatch_cols)
        )
        .is_err());

        // Patch a valid ASCII path_in_schema byte to invalid UTF-8 (0xFF) inside a valid footer.
        let mut bad_utf8 =
            serialize_thrift_footer(&build_synthetic_thrift_footer(1, 1, 10, false, false));
        let needle = b"col_000";
        // Find the last occurrence (inside ColumnMetaData.path_in_schema, not SchemaElement).
        let pos = bad_utf8
            .windows(needle.len())
            .rposition(|w| w == needle)
            .expect("path_in_schema col_000");
        bad_utf8[pos] = 0xFF;
        assert!(
            ParquetDecoder::read_from_footer(allocator.clone(), &bad_utf8).is_err(),
            "invalid UTF-8 in ColumnMetaData.path_in_schema must be rejected upfront"
        );

        // 5. Invalid container checks in ParquetDecoder::read.
        assert!(ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&[0u8; 8]), 8).is_err());
        assert!(ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&[0u8; 16]), 32).is_err());
        assert!(ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&[0u8; 16]), 16).is_err());
        let mut zero_len_pq = Vec::new();
        zero_len_pq.extend_from_slice(b"PAR1");
        zero_len_pq.extend_from_slice(&0u32.to_le_bytes());
        zero_len_pq.extend_from_slice(b"PAR1");
        assert!(ParquetDecoder::read(
            allocator.clone(),
            &mut Cursor::new(&zero_len_pq),
            zero_len_pq.len() as u64
        )
        .is_err());

        // 5b. Missing required fields & invalid union / wrong wire types rejected upfront.
        // Empty FileMetaData struct (missing version, schema, num_rows, row_groups).
        assert!(ParquetDecoder::read_from_footer(allocator.clone(), &[0x00]).is_err());

        // Wrong wire type on FileMetaData.version (field 1 encoded as STRING instead of I32).
        let mut wrong_wire = Vec::new();
        {
            let mut p = TCompactOutputProtocol::new(&mut wrong_wire);
            p.write_struct_begin(&TStructIdentifier::new("FileMetaData"))
                .unwrap();
            p.write_field_begin(&TFieldIdentifier::new("version", TType::String, 1))
                .unwrap();
            p.write_string("not_an_i32").unwrap();
            p.write_field_end().unwrap();
            p.write_field_stop().unwrap();
            p.write_struct_end().unwrap();
        }
        assert!(ParquetDecoder::read_from_footer(allocator.clone(), &wrong_wire).is_err());

        // ColumnChunk missing required field 2 (file_offset), and empty ColumnCryptoMetaData union.
        let mut bad_union = Vec::new();
        {
            let mut p = TCompactOutputProtocol::new(&mut bad_union);
            p.write_struct_begin(&TStructIdentifier::new("FileMetaData"))
                .unwrap();
            p.write_field_begin(&TFieldIdentifier::new("version", TType::I32, 1))
                .unwrap();
            p.write_i32(1).unwrap();
            p.write_field_end().unwrap();
            p.write_field_begin(&TFieldIdentifier::new("schema", TType::List, 2))
                .unwrap();
            p.write_list_begin(&TListIdentifier::new(TType::Struct, 0))
                .unwrap();
            p.write_list_end().unwrap();
            p.write_field_end().unwrap();
            p.write_field_begin(&TFieldIdentifier::new("num_rows", TType::I64, 3))
                .unwrap();
            p.write_i64(0).unwrap();
            p.write_field_end().unwrap();
            p.write_field_begin(&TFieldIdentifier::new("row_groups", TType::List, 4))
                .unwrap();
            p.write_list_begin(&TListIdentifier::new(TType::Struct, 1))
                .unwrap();
            p.write_struct_begin(&TStructIdentifier::new("RowGroup"))
                .unwrap();
            p.write_field_begin(&TFieldIdentifier::new("columns", TType::List, 1))
                .unwrap();
            p.write_list_begin(&TListIdentifier::new(TType::Struct, 1))
                .unwrap();
            p.write_struct_begin(&TStructIdentifier::new("ColumnChunk"))
                .unwrap();
            p.write_field_begin(&TFieldIdentifier::new("crypto_metadata", TType::Struct, 8))
                .unwrap();
            // Empty union (0 fields) -> invalid!
            p.write_struct_begin(&TStructIdentifier::new("ColumnCryptoMetaData"))
                .unwrap();
            p.write_field_stop().unwrap();
            p.write_struct_end().unwrap();
            p.write_field_end().unwrap();
            p.write_field_stop().unwrap();
            p.write_struct_end().unwrap();
            p.write_list_end().unwrap();
            p.write_field_end().unwrap();
            p.write_field_begin(&TFieldIdentifier::new("total_byte_size", TType::I64, 2))
                .unwrap();
            p.write_i64(0).unwrap();
            p.write_field_end().unwrap();
            p.write_field_begin(&TFieldIdentifier::new("num_rows", TType::I64, 3))
                .unwrap();
            p.write_i64(0).unwrap();
            p.write_field_end().unwrap();
            p.write_field_stop().unwrap();
            p.write_struct_end().unwrap();
            p.write_list_end().unwrap();
            p.write_field_end().unwrap();
            p.write_field_stop().unwrap();
            p.write_struct_end().unwrap();
        }
        assert!(ParquetDecoder::read_from_footer(allocator.clone(), &bad_union).is_err());

        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);

        // 6. OOM sweep under `TestAllocatorState::with_memory_tracker()`: zero leaks on every limit.
        let parquet_file = wrap_footer_as_parquet(&raw);
        for limit in [0usize, 16, 128, raw.len() / 2, raw.len(), raw.len() + 64] {
            let oom_tas = TestAllocatorState::new().with_memory_tracker();
            oom_tas.set_mem_rss_limit(limit);
            let alloc = oom_tas.allocator();
            let r1 = ParquetDecoder::read_from_footer(alloc.clone(), &raw);
            if let Ok(dec) = r1 {
                drop(dec);
            }
            let r2 = ParquetDecoder::read(
                alloc.clone(),
                &mut Cursor::new(&parquet_file),
                parquet_file.len() as u64,
            );
            if let Ok(dec) = r2 {
                drop(dec);
            }
            drop(alloc);
            assert_eq!(
                oom_tas.rss_mem_used(),
                0,
                "memory leak under OOM limit={limit}"
            );
        }
    }

    #[test]
    fn lazy_footer_qdb_column_top_parses_only_column_with_top() {
        use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol};
        use parquet_format_safe::KeyValue;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let col_count = 16usize;
        let rg_count = 4usize;
        let mut thrift = build_synthetic_thrift_footer(col_count, rg_count, 100, false, false);
        let mut qdb_meta = QdbMeta::new(col_count);
        for c in 0..col_count {
            qdb_meta.schema.push(QdbMetaCol {
                column_type: if c == 3 {
                    ColumnType::new(ColumnTypeTag::Short, 0)
                } else {
                    ColumnType::new(ColumnTypeTag::Long, 0)
                },
                column_top: if c == 3 { 150 } else { 0 },
                format: None,
                ascii: None,
                id: Some(c as i32),
            });
        }
        thrift.key_value_metadata = Some(vec![KeyValue::new(
            crate::parquet::qdb_metadata::QDB_META_KEY.to_string(),
            Some(qdb_meta.serialize().unwrap()),
        )]);
        // Case A: RG 0 col 3 has null_count=0 < 100 -> `column_top_evidence` contradicts on RG 0
        // immediately, parsing ONLY (rg=0, col=3) and leaving all other 63 chunks lazy!
        let raw_contradicted = serialize_thrift_footer(&thrift);
        let dec_contradicted =
            ParquetDecoder::read_from_footer(allocator.clone(), &raw_contradicted).unwrap();
        assert_eq!(dec_contradicted.metadata.parsed_column_chunk_count(), 1);
        assert!(dec_contradicted.metadata.is_column_parsed(0, 3));
        assert!(!dec_contradicted.metadata.is_column_parsed(1, 3));
        assert!(!dec_contradicted.metadata.is_column_parsed(0, 0));
        drop(dec_contradicted);

        // Case B: RG 0 col 3 has null_count=100 and RG 1 col 3 has null_count=50 -> verifies both
        // RGs below column_top=150, parsing ONLY (rg=0, col=3) and (rg=1, col=3) while leaving
        // all other 62 chunks lazy!
        thrift.row_groups[0].columns[3]
            .meta_data
            .as_mut()
            .unwrap()
            .statistics
            .as_mut()
            .unwrap()
            .null_count = Some(100);
        thrift.row_groups[1].columns[3]
            .meta_data
            .as_mut()
            .unwrap()
            .statistics
            .as_mut()
            .unwrap()
            .null_count = Some(50);
        let raw = serialize_thrift_footer(&thrift);
        let decoder = ParquetDecoder::read_from_footer(allocator.clone(), &raw).unwrap();
        assert_eq!(decoder.metadata.parsed_column_chunk_count(), 2);
        assert!(decoder.metadata.is_column_parsed(0, 3));
        assert!(decoder.metadata.is_column_parsed(1, 3));
        assert!(!decoder.metadata.is_column_parsed(2, 3));
        assert!(!decoder.metadata.is_column_parsed(0, 0));
        drop(decoder);
        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    fn encode_u32_varint(mut v: u32, out: &mut Vec<u8>) {
        loop {
            let mut b = (v & 0x7F) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }

    fn assert_both_fast_parsers_reject(buf: &[u8], max_size: usize, label: &str) {
        use parquet2::read::{
            deserialize_metadata_lazy, deserialize_metadata_slice, SharedFooterBytes,
        };
        assert!(
            deserialize_metadata_slice(buf, max_size).is_err(),
            "deserialize_metadata_slice must reject: {label}"
        );
        assert!(
            deserialize_metadata_lazy(SharedFooterBytes::from_vec(buf.to_vec()), max_size).is_err(),
            "deserialize_metadata_lazy must reject: {label}"
        );
    }

    #[test]
    fn lazy_thrift_footer_rejects_forged_list_and_map_lengths_without_oom() {
        use parquet2::read::{
            deserialize_metadata_lazy, deserialize_metadata_slice, SharedFooterBytes,
        };

        // Shared 34 MiB padding backing (> 33_554_432) so tests with forged count = 33_554_432
        // bypass the `count <= remaining_input()` fast check and directly prove that initial
        // pre-reservation is capped (`MAX_INITIAL_LIST_CAP`) without allocating gigabytes.
        const FORGED_COUNT: u32 = 33_554_432;
        const PAD_LEN: usize = 34 * 1024 * 1024;

        struct PrefixedPad {
            prefix: Vec<u8>,
            pad_byte: u8,
            total_len: usize,
        }
        impl PrefixedPad {
            fn materialize(&self) -> Vec<u8> {
                let mut v = vec![self.pad_byte; self.total_len];
                v[..self.prefix.len()].copy_from_slice(&self.prefix);
                v
            }
        }

        // Helper: minimal valid FileMetaData prefix containing version=1, schema=[root(col0)], num_rows=1.
        let base_thrift = build_synthetic_thrift_footer(1, 0, 0, false, false);
        let base_bytes = serialize_thrift_footer(&base_thrift);
        // Strip the trailing FileMetaData STOP byte (0x00) and replace field 4 (row_groups) cleanly
        // by building minimal valid Thrift prefixes by hand.
        // FileMetaData:
        //   field 1 (delta +1, I32=0x05): version = 1 (zigzag 2 = 0x02) -> [0x15, 0x02]
        //   field 2 (delta +1, LIST=0x09): schema = [root(name="r", num_children=1), leaf(name="c", type=INT64)]
        //   field 3 (delta +1, I64=0x06): num_rows = 1 (zigzag 2 = 0x02) -> [0x16, 0x02]
        let valid_schema_prefix: Vec<u8> = {
            let mut b = vec![0x15, 0x02]; // field 1: version = 1
            b.push(0x19); // field 2: LIST
            b.push(0x2C); // count=2, elem=STRUCT(0x0C)
                          // SchemaElement 0 (root): field 4 name="r", field 5 num_children=1, STOP
            b.extend_from_slice(&[0x48, 0x01, b'r', 0x15, 0x02, 0x00]);
            // SchemaElement 1 (leaf): field 1 type=INT64(2->zz4), field 3 rep=OPT(1->zz2), field 4 name="c", STOP
            b.extend_from_slice(&[0x15, 0x04, 0x25, 0x02, 0x18, 0x01, b'c', 0x00]);
            // field 3: num_rows = 1
            b.extend_from_slice(&[0x16, 0x02]);
            b
        };
        let _ = base_bytes;

        // Build each forged prefix with a parameterized count varint.
        let make_cases = |count: u32| -> Vec<(&'static str, Vec<u8>, u8)> {
            let mut cases = Vec::new();
            let mut cnt = Vec::new();
            encode_u32_varint(count, &mut cnt);

            // 1. FileMetaData.schema (field 2, LIST<STRUCT>)
            let mut p = vec![0x15, 0x02, 0x19, 0xFC]; // field 1=1, field 2 LIST(count>=15, STRUCT)
            p.extend_from_slice(&cnt);
            cases.push(("schema", p, 0x00));

            // 2. FileMetaData.row_groups (field 4, LIST<STRUCT>)
            let mut p = valid_schema_prefix.clone();
            p.extend_from_slice(&[0x19, 0xFC]); // field 4 LIST(count>=15, STRUCT)
            p.extend_from_slice(&cnt);
            cases.push(("row_groups", p, 0x00));

            // 3. RowGroup.columns (field 1 inside RG 0, LIST<STRUCT>)
            let mut p = valid_schema_prefix.clone();
            p.extend_from_slice(&[0x19, 0x1C]); // field 4: 1 RowGroup
            p.extend_from_slice(&[0x19, 0xFC]); // RG field 1: columns LIST(count>=15, STRUCT)
            p.extend_from_slice(&cnt);
            cases.push(("columns", p, 0x00));

            // 4. ColumnMetaData.encodings (field 2 inside ColumnMetaData, LIST<I32>)
            // Pad with 0xFF so element 0 triggers an immediate varint overflow error.
            let mut p = valid_schema_prefix.clone();
            p.extend_from_slice(&[0x19, 0x1C, 0x19, 0x1C]); // 1 RG, 1 ColumnChunk
            p.extend_from_slice(&[0x26, 0x00, 0x1C]); // CC field 2 file_offset=0, field 3 meta_data STRUCT
            p.extend_from_slice(&[0x15, 0x04, 0x19, 0xF5]); // CMD field 1 type=INT64, field 2 encodings LIST<I32>
            p.extend_from_slice(&cnt);
            cases.push(("encodings", p, 0xFF));

            // 5. ColumnMetaData.path_in_schema (field 3 inside ColumnMetaData, LIST<BINARY>)
            let mut p = valid_schema_prefix.clone();
            p.extend_from_slice(&[0x19, 0x1C, 0x19, 0x1C, 0x26, 0x00, 0x1C]);
            p.extend_from_slice(&[0x15, 0x04, 0x19, 0x15, 0x00]); // field 1 type, field 2 encodings=[PLAIN]
            p.extend_from_slice(&[0x19, 0xF8]); // field 3 path_in_schema LIST<BINARY>
            p.extend_from_slice(&cnt);
            cases.push(("path_in_schema", p, 0xFF));

            // 6. ColumnMetaData.key_value_metadata (field 8 inside ColumnMetaData, LIST<STRUCT>)
            let mut p = valid_schema_prefix.clone();
            p.extend_from_slice(&[0x19, 0x1C, 0x19, 0x1C, 0x26, 0x00, 0x1C]);
            p.extend_from_slice(&[0x89, 0xFC]); // CMD field 8 (delta +8 from 0) LIST<STRUCT>
            p.extend_from_slice(&cnt);
            cases.push(("column_key_value_metadata", p, 0x00));

            // 7. ColumnMetaData.encoding_stats (field 13 inside ColumnMetaData, LIST<STRUCT>)
            let mut p = valid_schema_prefix.clone();
            p.extend_from_slice(&[0x19, 0x1C, 0x19, 0x1C, 0x26, 0x00, 0x1C]);
            p.extend_from_slice(&[0xD9, 0xFC]); // CMD field 13 (delta +13 from 0) LIST<STRUCT>
            p.extend_from_slice(&cnt);
            cases.push(("encoding_stats", p, 0x00));

            // 8. FileMetaData.key_value_metadata (field 5, LIST<STRUCT>)
            let mut p = valid_schema_prefix.clone();
            p.extend_from_slice(&[0x29, 0xFC]); // field 5 (delta +2 from 3) LIST<STRUCT>
            p.extend_from_slice(&cnt);
            cases.push(("file_key_value_metadata", p, 0x00));

            // 9. Unknown MAP field on FileMetaData (field 15, COMPACT_MAP)
            let mut p = valid_schema_prefix.clone();
            p.push(0xCB); // delta +12 from 3 -> field 15, type MAP(0x0B)
            p.extend_from_slice(&cnt);
            p.push(0x55); // key=I32, val=I32
            cases.push(("unknown_map", p, 0xFF));

            cases
        };

        // Pass A: forged u32::MAX with max_size = usize::MAX on tiny buffers (must fail immediately
        // via negative-i32 length / remaining_input check with zero large allocation).
        for (label, prefix, _) in make_cases(u32::MAX) {
            assert_both_fast_parsers_reject(&prefix, usize::MAX, &format!("u32::MAX {label}"));
        }
        // Also forged i32::MAX with max_size = usize::MAX on tiny buffers (passes nonneg_i32_len
        // and hits `remaining_input()` before `charge` or allocation).
        for (label, prefix, _) in make_cases(i32::MAX as u32) {
            assert_both_fast_parsers_reject(&prefix, usize::MAX, &format!("i32::MAX {label}"));
        }

        // Pass B: forged 33_554_432 on 34 MiB padded buffer with max_size = usize::MAX!
        // Allocates one 34 MiB buffer per case, proving initial Vec reservation stays capped at
        // MAX_INITIAL_LIST_CAP (1024) instead of reserving 33M * size_of::<T>().
        for (label, prefix, pad_byte) in make_cases(FORGED_COUNT) {
            let padded = PrefixedPad { prefix, pad_byte, total_len: PAD_LEN }.materialize();
            assert!(
                deserialize_metadata_slice(&padded, usize::MAX).is_err(),
                "padded slice must reject {label}"
            );
            let shared = SharedFooterBytes::from_vec(padded);
            assert!(
                deserialize_metadata_lazy(shared, usize::MAX).is_err(),
                "padded lazy must reject {label}"
            );
        }
    }

    #[test]
    fn lazy_thrift_footer_rejects_varint_overflow_and_negative_i32_lengths() {
        // Minimal valid FileMetaData prefix with version=1, 1-column schema, num_rows=1.
        let valid_prefix: Vec<u8> = vec![
            0x15, 0x02, // field 1: version = 1
            0x19, 0x2C, // field 2: schema LIST len=2 STRUCT
            0x48, 0x01, b'r', 0x15, 0x02, 0x00, // root(name="r", num_children=1)
            0x15, 0x04, 0x25, 0x02, 0x18, 0x01, b'c', 0x00, // leaf(INT64, OPT, "c")
            0x16, 0x02, // field 3: num_rows = 1
        ];
        // Minimal valid FileMetaData with 1 RG, 1 ColumnChunk prefix up to ColumnMetaData start.
        let cmd_prefix: Vec<u8> = {
            let mut p = valid_prefix.clone();
            p.extend_from_slice(&[0x19, 0x1C]); // field 4: 1 RG
            p.extend_from_slice(&[0x19, 0x1C]); // RG field 1: 1 ColumnChunk
            p.extend_from_slice(&[0x26, 0x00, 0x1C]); // CC field 2 file_offset=0, field 3 meta_data
            p
        };

        // 1. i16 3rd-byte overflow (0x04 > 0x03):
        // 1a. Explicit field_id (delta=0 -> read_i16_raw): [0x05, 0x80, 0x80, 0x04, 0x00, 0x00]
        assert_both_fast_parsers_reject(
            &[0x05, 0x80, 0x80, 0x04, 0x00, 0x00],
            1024,
            "i16 explicit field_id 3rd byte 0x04",
        );
        // 1b. Unknown I16 field inside FileMetaData (skip_varint(3, 0x03)):
        let mut p = valid_prefix.clone();
        p.extend_from_slice(&[0xC4, 0x80, 0x80, 0x04, 0x00]); // field 15, I16, 3rd byte 0x04
        assert_both_fast_parsers_reject(&p, 4096, "unknown i16 skip_varint 3rd byte 0x04");
        // 1c. RowGroup.ordinal (field 7, I16):
        let mut p = valid_prefix.clone();
        p.extend_from_slice(&[0x19, 0x1C, 0x74, 0x80, 0x80, 0x04, 0x00]);
        assert_both_fast_parsers_reject(&p, 4096, "RowGroup.ordinal i16 3rd byte 0x04");

        // 2. i32 5th-byte overflow (0x10 > 0x0F):
        // 2a. FileMetaData.version (field 1, I32):
        assert_both_fast_parsers_reject(
            &[0x15, 0x80, 0x80, 0x80, 0x80, 0x10, 0x00],
            1024,
            "version i32 5th byte 0x10",
        );
        // 2b. ColumnMetaData.type_ (field 1, I32 -> skip_varint(5, 0x0F) in scan path):
        let mut p = cmd_prefix.clone();
        p.extend_from_slice(&[0x15, 0x80, 0x80, 0x80, 0x80, 0x10, 0x00]);
        assert_both_fast_parsers_reject(&p, 4096, "ColumnMetaData.type_ i32 5th byte 0x10");

        // 3. i64 10th-byte overflow (0x02 > 0x01):
        // 3a. FileMetaData.num_rows (field 3, I64):
        let mut p = valid_prefix[..valid_prefix.len() - 2].to_vec();
        p.push(0x16);
        p.extend_from_slice(&[0x80; 9]);
        p.push(0x02);
        p.push(0x00);
        assert_both_fast_parsers_reject(&p, 4096, "num_rows i64 10th byte 0x02");
        // 3b. ColumnChunk.file_offset (field 2, I64 -> skip_varint(10, 0x01) in scan path):
        let mut p = valid_prefix.clone();
        p.extend_from_slice(&[0x19, 0x1C, 0x19, 0x1C, 0x26]);
        p.extend_from_slice(&[0x80; 9]);
        p.push(0x02);
        p.push(0x00);
        assert_both_fast_parsers_reject(&p, 4096, "ColumnChunk.file_offset i64 10th byte 0x02");

        // 4. Negative i32 wire lengths (0x8000_0000 -> 5th byte 0x08; 0xFFFF_FFFF -> 5th byte 0x0F):
        for (tag, bad_len) in [
            ("0x8000_0000", [0x80u8, 0x80, 0x80, 0x80, 0x08]),
            ("0xFFFF_FFFF", [0xFFu8, 0xFF, 0xFF, 0xFF, 0x0F]),
        ] {
            // 4a. String length (created_by field 6)
            let mut p = valid_prefix.clone();
            p.push(0x38); // delta +3 from 3 -> field 6, BINARY
            p.extend_from_slice(&bad_len);
            assert_both_fast_parsers_reject(&p, usize::MAX, &format!("string neg len {tag}"));

            // 4b. Binary length (footer_signing_key_metadata field 9)
            let mut p = valid_prefix.clone();
            p.push(0x68); // delta +6 from 3 -> field 9, BINARY
            p.extend_from_slice(&bad_len);
            assert_both_fast_parsers_reject(&p, usize::MAX, &format!("binary neg len {tag}"));

            // 4c. List length (row_groups field 4)
            let mut p = valid_prefix.clone();
            p.extend_from_slice(&[0x19, 0xFC]);
            p.extend_from_slice(&bad_len);
            assert_both_fast_parsers_reject(&p, usize::MAX, &format!("list neg len {tag}"));

            // 4d. Map length (unknown field 15, MAP)
            let mut p = valid_prefix.clone();
            p.push(0xCB);
            p.extend_from_slice(&bad_len);
            p.push(0x55);
            assert_both_fast_parsers_reject(&p, usize::MAX, &format!("map neg len {tag}"));
        }

        // 5. Valid boundary max-width varints (i16::MIN, i32::MIN, i64::MIN in Statistics / version)
        //    must still succeed!
        let mut valid_boundary = build_synthetic_thrift_footer(1, 1, 10, false, false);
        valid_boundary.version = i32::MIN;
        valid_boundary.row_groups[0].ordinal = Some(i16::MIN);
        valid_boundary.row_groups[0].columns[0]
            .meta_data
            .as_mut()
            .unwrap()
            .statistics
            .as_mut()
            .unwrap()
            .null_count = Some(i64::MIN);
        let raw = serialize_thrift_footer(&valid_boundary);
        let max_size = raw.len().saturating_mul(2).saturating_add(1024);
        let parsed_eager = parquet2::read::deserialize_metadata_slice(&raw, max_size).unwrap();
        let parsed_lazy = parquet2::read::deserialize_metadata_lazy(
            parquet2::read::SharedFooterBytes::from_vec(raw),
            max_size,
        )
        .unwrap();
        assert_eq!(parsed_eager.version, i32::MIN);
        assert_eq!(parsed_lazy.version, i32::MIN);
        assert_eq!(
            parsed_lazy.row_groups[0].columns()[0]
                .metadata()
                .statistics
                .as_ref()
                .unwrap()
                .null_count,
            Some(i64::MIN)
        );
    }

    #[test]
    fn lazy_footer_page_index_only_on_last_column_zero_chunks_parsed() {
        use std::io::Cursor;

        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();

        let col_count = 105usize;
        let rg_count = 4usize;
        let mut thrift = build_synthetic_thrift_footer(col_count, rg_count, 100, false, false);
        // Attach page index ONLY to the very last column (col 104 of 105) in the very last RG (RG 3).
        let last_chunk = &mut thrift.row_groups[rg_count - 1].columns[col_count - 1];
        last_chunk.offset_index_offset = Some(4096);
        last_chunk.offset_index_length = Some(64);
        last_chunk.column_index_offset = Some(4160);
        last_chunk.column_index_length = Some(64);

        let raw_footer = serialize_thrift_footer(&thrift);

        // 1. Via ParquetDecoder::read_from_footer
        let dec_footer = ParquetDecoder::read_from_footer(allocator.clone(), &raw_footer).unwrap();
        assert!(dec_footer.metadata.has_page_index());
        for rg in dec_footer.metadata.row_groups.iter().take(rg_count - 1) {
            assert!(!rg.has_page_index());
        }
        assert!(dec_footer.metadata.row_groups[rg_count - 1].has_page_index());
        assert_eq!(dec_footer.metadata.parsed_column_chunk_count(), 0);
        assert!(dec_footer.get_or_init_page_index().is_some());
        // Prebuilt FilePageIndex must NOT parse any lazy ColumnChunks.
        assert_eq!(dec_footer.metadata.parsed_column_chunk_count(), 0);
        drop(dec_footer);

        // 2. Via ParquetDecoder::read (full file with PAR1 header + body + footer + len + PAR1)
        let mut file_bytes = Vec::new();
        file_bytes.extend_from_slice(b"PAR1");
        file_bytes.resize(4096 + 128, 0);
        file_bytes.extend_from_slice(&raw_footer);
        file_bytes.extend_from_slice(&(raw_footer.len() as u32).to_le_bytes());
        file_bytes.extend_from_slice(b"PAR1");
        let file_len = file_bytes.len() as u64;

        let mut cursor = Cursor::new(file_bytes.as_slice());
        let dec_file = ParquetDecoder::read(allocator.clone(), &mut cursor, file_len).unwrap();
        assert!(dec_file.metadata.has_page_index());
        assert_eq!(dec_file.metadata.parsed_column_chunk_count(), 0);
        assert!(dec_file.get_or_init_page_index().is_some());
        assert_eq!(dec_file.metadata.parsed_column_chunk_count(), 0);
        drop(dec_file);

        // 3. Also verify read_metadata_lazy_with_size handles small footers cleanly with 0 parsed chunks.
        let mut cursor2 = Cursor::new(file_bytes.as_slice());
        let lazy_meta =
            parquet2::read::read_metadata_lazy_with_size(&mut cursor2, file_len).unwrap();
        assert!(lazy_meta.has_page_index());
        assert_eq!(lazy_meta.parsed_column_chunk_count(), 0);

        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    #[ignore = "microbenchmark: run with --release -- --ignored --nocapture"]
    fn bench_lazy_vs_eager_thrift_footer_105cols_226rgs() {
        use parquet2::read::{
            deserialize_metadata, deserialize_metadata_lazy, deserialize_metadata_slice,
            SharedFooterBytes,
        };
        use std::hint::black_box;
        use std::time::Instant;

        let col_count = 105usize;
        let rg_count = 226usize;
        let thrift = build_synthetic_thrift_footer(col_count, rg_count, 442_478, true, true);
        let raw = serialize_thrift_footer(&thrift);
        let shared = SharedFooterBytes::from_vec(raw.clone());
        let max_size = raw.len().saturating_mul(2).saturating_add(1024);
        let iters = 10usize;

        eprintln!(
            "Synthetic ClickBench-scale footer: {col_count} cols x {rg_count} RGs = {} chunks, raw Thrift size = {:.2} MiB",
            col_count * rg_count,
            raw.len() as f64 / (1024.0 * 1024.0)
        );

        // Warmup allocator and caches before timing.
        for _ in 0..2 {
            black_box(deserialize_metadata(raw.as_slice(), max_size).unwrap());
            black_box(deserialize_metadata_lazy(shared.clone(), max_size).unwrap());
        }

        let t0 = Instant::now();
        for _ in 0..iters {
            let m = deserialize_metadata(black_box(raw.as_slice()), max_size).unwrap();
            black_box(m);
        }
        let eager_ms = t0.elapsed().as_secs_f64() * 1000.0 / iters as f64;

        let t1 = Instant::now();
        for _ in 0..iters {
            let m = deserialize_metadata_slice(black_box(raw.as_slice()), max_size).unwrap();
            black_box(m);
        }
        let slice_eager_ms = t1.elapsed().as_secs_f64() * 1000.0 / iters as f64;

        let t2 = Instant::now();
        for _ in 0..iters {
            let m = deserialize_metadata_lazy(black_box(shared.clone()), max_size).unwrap();
            black_box(m);
        }
        let lazy_0_ms = t2.elapsed().as_secs_f64() * 1000.0 / iters as f64;

        let t3 = Instant::now();
        for _ in 0..iters {
            let m = deserialize_metadata_lazy(black_box(shared.clone()), max_size).unwrap();
            m.ensure_columns_parsed(&[0, 1]).unwrap();
            black_box(m);
        }
        let lazy_2_ms = t3.elapsed().as_secs_f64() * 1000.0 / iters as f64;

        let t4 = Instant::now();
        for _ in 0..iters {
            let m = deserialize_metadata_lazy(black_box(shared.clone()), max_size).unwrap();
            m.ensure_columns_parsed(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
                .unwrap();
            black_box(m);
        }
        let lazy_10_ms = t4.elapsed().as_secs_f64() * 1000.0 / iters as f64;

        let t5 = Instant::now();
        for _ in 0..iters {
            let m = deserialize_metadata_lazy(black_box(shared.clone()), max_size).unwrap();
            m.ensure_all_columns_parsed().unwrap();
            black_box(m);
        }
        let lazy_all_ms = t5.elapsed().as_secs_f64() * 1000.0 / iters as f64;

        // Warm cache repeat hit on 2 columns.
        let warm = deserialize_metadata_lazy(shared, max_size).unwrap();
        warm.ensure_columns_parsed(&[0, 1]).unwrap();
        let t6 = Instant::now();
        for _ in 0..1_000 {
            warm.ensure_columns_parsed(&[0, 1]).unwrap();
        }
        let warm_us = t6.elapsed().as_secs_f64() * 1_000_000.0 / 1_000.0;

        eprintln!("  Eager reference (TCompactInputProtocol): {eager_ms:.2} ms");
        eprintln!(
            "  Eager fast slice (CompactSliceReader):   {slice_eager_ms:.2} ms ({:.2}x)",
            eager_ms / slice_eager_ms
        );
        eprintln!(
            "  Lazy 0/105 cols (count(*) / compile):    {lazy_0_ms:.2} ms ({:.2}x)",
            eager_ms / lazy_0_ms
        );
        eprintln!(
            "  Lazy 2/105 cols (2-col projection):      {lazy_2_ms:.2} ms ({:.2}x)",
            eager_ms / lazy_2_ms
        );
        eprintln!(
            "  Lazy 10/105 cols (10-col projection):    {lazy_10_ms:.2} ms ({:.2}x)",
            eager_ms / lazy_10_ms
        );
        eprintln!(
            "  Lazy 105/105 cols (SELECT *):            {lazy_all_ms:.2} ms ({:.2}x)",
            eager_ms / lazy_all_ms
        );
        eprintln!("  Warm cache hit 2/105 cols:               {warm_us:.2} us");
    }

    #[test]
    fn aggregate_column_stats_qdb_multi_rg_and_null_rgs() {
        use crate::parquet_read::meta::{
            ColumnStatsRequest, ColumnStatsResult, STAT_NEED_COUNT, STAT_NEED_MAX, STAT_NEED_MIN,
        };
        use qdb_core::col_type::QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // 3 row groups of 4 rows each (12 rows total):
        // RG0: all NULL for i_col, l_col, d_col
        // RG1: mixed values + NULLs
        // RG2: non-NULL values extending min/max
        let i_vals: Vec<i32> = vec![
            i32::MIN,
            i32::MIN,
            i32::MIN,
            i32::MIN,
            10,
            i32::MIN,
            -5,
            20,
            -100,
            50,
            0,
            7,
        ];
        let l_vals: Vec<i64> = vec![
            i64::MIN,
            i64::MIN,
            i64::MIN,
            i64::MIN,
            1_000,
            i64::MIN,
            -500,
            2_000,
            -9_999,
            123_456,
            0,
            42,
        ];
        let d_vals: Vec<f64> = vec![
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            1.5,
            f64::NAN,
            -3.25,
            4.75,
            -10.5,
            99.25,
            0.0,
            2.0,
        ];
        let ts_ns_vals: Vec<i64> = (0..12).map(|k| 1_000_000_000_i64 + k * 500).collect();
        let b_vals: Vec<u8> = vec![0, 1, 0, 0, 1, 1, 0, 1, 0, 0, 1, 0];

        let cols = vec![
            Column::from_raw_data(
                0,
                "i",
                ColumnType::new(ColumnTypeTag::Int, 0).code(),
                0,
                i_vals.len(),
                i_vals.as_ptr() as *const u8,
                i_vals.len() * size_of::<i32>(),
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
                1,
                "l",
                ColumnType::new(ColumnTypeTag::Long, 0).code(),
                0,
                l_vals.len(),
                l_vals.as_ptr() as *const u8,
                l_vals.len() * size_of::<i64>(),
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
                "d",
                ColumnType::new(ColumnTypeTag::Double, 0).code(),
                0,
                d_vals.len(),
                d_vals.as_ptr() as *const u8,
                d_vals.len() * size_of::<f64>(),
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
                3,
                "tns",
                ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG).code(),
                0,
                ts_ns_vals.len(),
                ts_ns_vals.as_ptr() as *const u8,
                ts_ns_vals.len() * size_of::<i64>(),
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
                4,
                "b",
                ColumnType::new(ColumnTypeTag::Boolean, 0).code(),
                0,
                b_vals.len(),
                b_vals.as_ptr(),
                b_vals.len(),
                null(),
                0,
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
        ];
        let partition = Partition { table: "t".to_string(), columns: cols };
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_row_group_size(Some(4))
            .with_data_page_size(Some(1024))
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();
        let len = data.len() as u64;
        let mut cursor = Cursor::new(data);
        let decoder = ParquetDecoder::read(allocator, &mut cursor, len).unwrap();
        assert_eq!(decoder.row_group_count, 3);

        let all_flags = STAT_NEED_COUNT | STAT_NEED_MIN | STAT_NEED_MAX;
        let reqs = [
            ColumnStatsRequest {
                col_idx: 0,
                qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
                flags: all_flags,
            },
            ColumnStatsRequest {
                col_idx: 1,
                qdb_col_type: ColumnType::new(ColumnTypeTag::Long, 0).code(),
                flags: all_flags,
            },
            ColumnStatsRequest {
                col_idx: 2,
                qdb_col_type: ColumnType::new(ColumnTypeTag::Double, 0).code(),
                flags: all_flags,
            },
            ColumnStatsRequest {
                col_idx: 3,
                qdb_col_type: ColumnType::new(
                    ColumnTypeTag::Timestamp,
                    QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG,
                )
                .code(),
                flags: all_flags,
            },
            ColumnStatsRequest {
                col_idx: 4,
                qdb_col_type: ColumnType::new(ColumnTypeTag::Boolean, 0).code(),
                flags: all_flags,
            },
        ];
        let mut res = [ColumnStatsResult::default(); 5];
        assert!(decoder.aggregate_column_stats(&reqs, &mut res).unwrap());

        assert_eq!(res[0].non_null_count, 7);
        assert_eq!(res[0].min_bits, -100);
        assert_eq!(res[0].max_bits, 50);
        assert_eq!(res[0].has_value, 1);

        assert_eq!(res[1].non_null_count, 7);
        assert_eq!(res[1].min_bits, -9_999);
        assert_eq!(res[1].max_bits, 123_456);
        assert_eq!(res[1].has_value, 1);

        assert_eq!(res[2].non_null_count, 7);
        assert_eq!(f64::from_bits(res[2].min_bits as u64), -10.5);
        assert_eq!(f64::from_bits(res[2].max_bits as u64), 99.25);
        assert_eq!(res[2].has_value, 1);

        assert_eq!(res[3].non_null_count, 12);
        assert_eq!(res[3].min_bits, 1_000_000_000);
        assert_eq!(res[3].max_bits, 1_000_005_500);
        assert_eq!(res[3].has_value, 1);

        assert_eq!(res[4].non_null_count, 12);
        assert_eq!(res[4].min_bits, 0);
        assert_eq!(res[4].max_bits, 1);
        assert_eq!(res[4].has_value, 1);

        // Wrong expected type or out-of-range col_idx must bail cleanly.
        let bad_type = [ColumnStatsRequest {
            col_idx: 0,
            qdb_col_type: ColumnType::new(ColumnTypeTag::Long, 0).code(),
            flags: all_flags,
        }];
        let mut bad_res = [ColumnStatsResult::default(); 1];
        assert!(!decoder
            .aggregate_column_stats(&bad_type, &mut bad_res)
            .unwrap());

        let bad_col = [ColumnStatsRequest {
            col_idx: 99,
            qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
            flags: all_flags,
        }];
        assert!(!decoder
            .aggregate_column_stats(&bad_col, &mut bad_res)
            .unwrap());
    }

    #[test]
    fn aggregate_column_stats_external_arrow_sentinels_date32_nan_and_unsigned() {
        use crate::parquet_read::meta::{
            ColumnStatsRequest, ColumnStatsResult, MILLIS_PER_DAY, STAT_NEED_COUNT, STAT_NEED_MAX,
            STAT_NEED_MIN,
        };
        use arrow::array::{
            Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
            UInt32Array,
        };
        use arrow::datatypes::{DataType, Field, Schema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{EnabledStatistics, WriterProperties};
        use std::sync::Arc;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let schema = Arc::new(Schema::new(vec![
            Field::new("i_ok", DataType::Int32, true),
            Field::new("i_sentinel", DataType::Int32, true),
            Field::new("l_sentinel", DataType::Int64, true),
            Field::new("d32", DataType::Date32, true),
            Field::new("f_nan", DataType::Float64, true),
            Field::new("f_inf", DataType::Float64, true),
            Field::new("u32_col", DataType::UInt32, true),
            Field::new("str_col", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(-10), None, Some(25), Some(3)])),
                Arc::new(Int32Array::from(vec![
                    Some(i32::MIN),
                    Some(1),
                    Some(2),
                    Some(3),
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(i64::MIN),
                    Some(10),
                    Some(20),
                    Some(30),
                ])),
                Arc::new(Date32Array::from(vec![Some(-2), None, Some(100), Some(5)])),
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    Some(f64::NAN),
                    Some(8.25),
                    None,
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(1.0),
                    Some(f64::INFINITY),
                    Some(2.0),
                    Some(3.0),
                ])),
                Arc::new(UInt32Array::from(vec![Some(1), Some(2), Some(3), Some(4)])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some("z"),
                    Some("m"),
                ])),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let mut bytes = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let len = bytes.len() as u64;
        let mut cursor = Cursor::new(bytes);
        let decoder = ParquetDecoder::read(allocator, &mut cursor, len).unwrap();

        let all_flags = STAT_NEED_COUNT | STAT_NEED_MIN | STAT_NEED_MAX;
        let mut out = [ColumnStatsResult::default(); 1];

        // 1. External INT32 without sentinel -> exact!
        assert!(decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 0,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
                    flags: all_flags,
                }],
                &mut out,
            )
            .unwrap());
        assert_eq!(out[0].non_null_count, 3);
        assert_eq!(out[0].min_bits, -10);
        assert_eq!(out[0].max_bits, 25);

        // 2. External INT32 with i32::MIN sentinel -> MUST bail for BOTH COUNT and MIN/MAX!
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 1,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
                    flags: STAT_NEED_COUNT,
                }],
                &mut out,
            )
            .unwrap());
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 1,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
                    flags: STAT_NEED_MIN | STAT_NEED_MAX,
                }],
                &mut out,
            )
            .unwrap());

        // 3. External INT64 with i64::MIN sentinel -> MUST bail!
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 2,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Long, 0).code(),
                    flags: all_flags,
                }],
                &mut out,
            )
            .unwrap());

        // 4. External DATE32 (days) -> scaled to millis!
        assert!(decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 3,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Date, 0).code(),
                    flags: all_flags,
                }],
                &mut out,
            )
            .unwrap());
        assert_eq!(out[0].non_null_count, 3);
        assert_eq!(out[0].min_bits, -2 * MILLIS_PER_DAY);
        assert_eq!(out[0].max_bits, 100 * MILLIS_PER_DAY);

        // 5. External FLOAT64 with NaN: MIN/MAX exact, COUNT must bail!
        assert!(decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 4,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Double, 0).code(),
                    flags: STAT_NEED_MIN | STAT_NEED_MAX,
                }],
                &mut out,
            )
            .unwrap());
        assert_eq!(f64::from_bits(out[0].min_bits as u64), 1.5);
        assert_eq!(f64::from_bits(out[0].max_bits as u64), 8.25);
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 4,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Double, 0).code(),
                    flags: STAT_NEED_COUNT,
                }],
                &mut out,
            )
            .unwrap());

        // 6. External FLOAT64 with +Infinity -> MUST bail!
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 5,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Double, 0).code(),
                    flags: STAT_NEED_MIN | STAT_NEED_MAX,
                }],
                &mut out,
            )
            .unwrap());

        // 7. External UINT32 -> MUST bail!
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 6,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
                    flags: all_flags,
                }],
                &mut out,
            )
            .unwrap());

        // 8. External VARCHAR: COUNT exact, MIN/MAX must bail!
        assert!(decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 7,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
                    flags: STAT_NEED_COUNT,
                }],
                &mut out,
            )
            .unwrap());
        assert_eq!(out[0].non_null_count, 3);
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 7,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
                    flags: STAT_NEED_MIN,
                }],
                &mut out,
            )
            .unwrap());
    }

    #[test]
    fn aggregate_column_stats_external_unsigned_ints_lossless_and_lossy() {
        use crate::parquet_read::meta::{
            ColumnStatsRequest, ColumnStatsResult, STAT_NEED_COUNT, STAT_NEED_MAX, STAT_NEED_MIN,
        };
        use arrow::array::{RecordBatch, UInt16Array, UInt32Array, UInt64Array, UInt8Array};
        use arrow::datatypes::{DataType, Field, Schema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{EnabledStatistics, WriterProperties};
        use std::sync::Arc;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let schema = Arc::new(Schema::new(vec![
            Field::new("u8_col", DataType::UInt8, true),
            Field::new("u16_col", DataType::UInt16, true),
            Field::new("u32_col", DataType::UInt32, true),
            Field::new("u64_col", DataType::UInt64, true),
        ]));
        // 3 row groups: RG0 has low/mid values + NULL; RG1 is all NULL; RG2 has unsigned max (255, 65535).
        let rg0 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt8Array::from(vec![
                    Some(0u8),
                    None,
                    Some(127),
                    Some(128),
                ])),
                Arc::new(UInt16Array::from(vec![
                    Some(0u16),
                    None,
                    Some(32_767),
                    Some(32_768),
                ])),
                Arc::new(UInt32Array::from(vec![
                    Some(0u32),
                    None,
                    Some(10),
                    Some(20),
                ])),
                Arc::new(UInt64Array::from(vec![
                    Some(0u64),
                    None,
                    Some(10),
                    Some(20),
                ])),
            ],
        )
        .unwrap();
        let rg1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt8Array::from(vec![None, None])),
                Arc::new(UInt16Array::from(vec![None, None])),
                Arc::new(UInt32Array::from(vec![None, None])),
                Arc::new(UInt64Array::from(vec![None, None])),
            ],
        )
        .unwrap();
        let rg2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt8Array::from(vec![Some(255u8), Some(42)])),
                Arc::new(UInt16Array::from(vec![Some(65_535u16), Some(16_000)])),
                Arc::new(UInt32Array::from(vec![Some(u32::MAX), Some(1)])),
                Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(1)])),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_max_row_group_size(4)
            .build();
        let mut bytes = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
            writer.write(&rg0).unwrap();
            writer.flush().unwrap();
            writer.write(&rg1).unwrap();
            writer.flush().unwrap();
            writer.write(&rg2).unwrap();
            writer.close().unwrap();
        }

        let len = bytes.len() as u64;
        let mut cursor = Cursor::new(bytes);
        let decoder = ParquetDecoder::read(allocator, &mut cursor, len).unwrap();
        assert_eq!(decoder.row_group_count, 3);

        let all_flags = STAT_NEED_COUNT | STAT_NEED_MIN | STAT_NEED_MAX;
        let mut out = [ColumnStatsResult::default(); 2];
        // UINT_8 and UINT_16 map losslessly to QuestDB INT: exact COUNT/MIN/MAX across multi-RG + all-NULL RG.
        assert!(decoder
            .aggregate_column_stats(
                &[
                    ColumnStatsRequest {
                        col_idx: 0,
                        qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
                        flags: all_flags,
                    },
                    ColumnStatsRequest {
                        col_idx: 1,
                        qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
                        flags: all_flags,
                    },
                ],
                &mut out,
            )
            .unwrap());
        assert_eq!(out[0].non_null_count, 5);
        assert_eq!(out[0].min_bits, 0);
        assert_eq!(out[0].max_bits, 255);
        assert_eq!(out[0].has_value, 1);
        assert_eq!(out[1].non_null_count, 5);
        assert_eq!(out[1].min_bits, 0);
        assert_eq!(out[1].max_bits, 65_535);
        assert_eq!(out[1].has_value, 1);

        // Lossy UINT_32 -> INT and UINT_64 -> LONG must still bail cleanly!
        let mut single = [ColumnStatsResult::default(); 1];
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 2,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Int, 0).code(),
                    flags: all_flags,
                }],
                &mut single,
            )
            .unwrap());
        assert!(!decoder
            .aggregate_column_stats(
                &[ColumnStatsRequest {
                    col_idx: 3,
                    qdb_col_type: ColumnType::new(ColumnTypeTag::Long, 0).code(),
                    flags: all_flags,
                }],
                &mut single,
            )
            .unwrap());
    }

    #[test]
    fn aggregate_column_stats_qdb_signed_zero_extrema_bails() {
        use crate::parquet_read::meta::{
            ColumnStatsRequest, ColumnStatsResult, STAT_NEED_COUNT, STAT_NEED_MAX, STAT_NEED_MIN,
        };
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, Partition};
        use std::io::Cursor;
        use std::mem::size_of;
        use std::ptr::null;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // QuestDB's writer canonicalizes max(-0.0) -> +0.0 and min(+0.0) -> -0.0 per parquet.thrift,
        // so MIN/MAX metadata stats MUST bail whenever min == 0.0 or max == 0.0 on FLOAT/DOUBLE,
        // while COUNT-only remains exact.
        let f_neg_zero: Vec<f32> = vec![-5.0f32, -0.0f32];
        let f_pos_zero: Vec<f32> = vec![0.0f32, 5.0f32];
        let d_neg_zero: Vec<f64> = vec![-5.0f64, -0.0f64];
        let d_pos_zero: Vec<f64> = vec![0.0f64, 5.0f64];

        let cols = vec![
            Column::from_raw_data(
                0,
                "f_neg",
                ColumnType::new(ColumnTypeTag::Float, 0).code(),
                0,
                f_neg_zero.len(),
                f_neg_zero.as_ptr() as *const u8,
                f_neg_zero.len() * size_of::<f32>(),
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
                1,
                "f_pos",
                ColumnType::new(ColumnTypeTag::Float, 0).code(),
                0,
                f_pos_zero.len(),
                f_pos_zero.as_ptr() as *const u8,
                f_pos_zero.len() * size_of::<f32>(),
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
                "d_neg",
                ColumnType::new(ColumnTypeTag::Double, 0).code(),
                0,
                d_neg_zero.len(),
                d_neg_zero.as_ptr() as *const u8,
                d_neg_zero.len() * size_of::<f64>(),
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
                3,
                "d_pos",
                ColumnType::new(ColumnTypeTag::Double, 0).code(),
                0,
                d_pos_zero.len(),
                d_pos_zero.as_ptr() as *const u8,
                d_pos_zero.len() * size_of::<f64>(),
                null(),
                0,
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
        ];
        let partition = Partition { table: "signed_zero".to_string(), columns: cols };
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_row_group_size(Some(2))
            .with_data_page_size(Some(1024))
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();
        let len = data.len() as u64;
        let mut cursor = Cursor::new(data);
        let decoder = ParquetDecoder::read(allocator, &mut cursor, len).unwrap();

        let float_code = ColumnType::new(ColumnTypeTag::Float, 0).code();
        let double_code = ColumnType::new(ColumnTypeTag::Double, 0).code();
        let cases = [
            (0, float_code),
            (1, float_code),
            (2, double_code),
            (3, double_code),
        ];
        let mut out = [ColumnStatsResult::default(); 1];
        for (col_idx, qdb_col_type) in cases {
            for flag in [STAT_NEED_MIN, STAT_NEED_MAX, STAT_NEED_MIN | STAT_NEED_MAX] {
                assert!(
                    !decoder
                        .aggregate_column_stats(
                            &[ColumnStatsRequest { col_idx, qdb_col_type, flags: flag }],
                            &mut out,
                        )
                        .unwrap(),
                    "expected bail for col {col_idx} flags {flag}"
                );
            }
            assert!(
                decoder
                    .aggregate_column_stats(
                        &[ColumnStatsRequest { col_idx, qdb_col_type, flags: STAT_NEED_COUNT }],
                        &mut out,
                    )
                    .unwrap(),
                "expected COUNT-only exact for col {col_idx}"
            );
            assert_eq!(out[0].non_null_count, 2);
        }
    }

    #[test]
    fn single_pass_page_index_matches_thrift_footer_across_shapes() {
        use crate::parquet_read::page_index::FilePageIndex;
        use std::io::Cursor;

        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();

        let assert_dir_matches_thrift = |raw_footer: &[u8], rg_count: usize, col_count: usize| {
            let dec_footer =
                ParquetDecoder::read_from_footer(allocator.clone(), raw_footer).unwrap();
            assert_eq!(dec_footer.metadata.parsed_column_chunk_count(), 0);

            let file_bytes = wrap_footer_as_parquet(raw_footer);
            let file_len = file_bytes.len() as u64;
            let dec_file =
                ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&file_bytes), file_len)
                    .unwrap();
            assert_eq!(dec_file.metadata.parsed_column_chunk_count(), 0);

            let expected = FilePageIndex::from_thrift_footer(
                raw_footer,
                rg_count,
                col_count,
                allocator.clone(),
            );

            for (label, dec) in [("from_footer", &dec_footer), ("from_file", &dec_file)] {
                let actual = dec.get_or_init_page_index();
                assert_eq!(
                    dec.metadata.parsed_column_chunk_count(),
                    0,
                    "{label}: get_or_init_page_index must not parse lazy ColumnChunks"
                );
                assert_eq!(actual.is_some(), expected.is_some(), "{label}: presence");
                assert_eq!(
                    dec.has_page_index(),
                    expected.is_some(),
                    "{label}: has_page_index"
                );
                if let (Some(a), Some(e)) = (actual, expected.as_ref()) {
                    let ad = a.directory();
                    let ed = e.directory();
                    assert_eq!(ad.row_group_count(), ed.row_group_count());
                    assert_eq!(ad.col_count(), ed.col_count());
                    assert_eq!(ad.has_any_offset_index(), ed.has_any_offset_index());
                    assert_eq!(ad.has_any_column_index(), ed.has_any_column_index());
                    for rg in 0..rg_count {
                        for col in 0..col_count {
                            assert_eq!(
                                ad.get(rg, col),
                                ed.get(rg, col),
                                "{label}: mismatch at ({rg}, {col})"
                            );
                        }
                    }
                    assert_eq!(
                        dec.page_index_byte_span(file_len),
                        ed.byte_span(file_len),
                        "{label}: byte_span mismatch"
                    );
                } else {
                    assert_eq!(dec.page_index_byte_span(file_len), None);
                }
            }
        };

        // 1. Full Page Index across multiple RGs and columns.
        let full = build_synthetic_thrift_footer(6, 4, 250, true, true);
        assert_dir_matches_thrift(&serialize_thrift_footer(&full), 4, 6);

        // 2. No Page Index at all (zero locs allocation).
        let none = build_synthetic_thrift_footer(6, 4, 250, false, false);
        assert_dir_matches_thrift(&serialize_thrift_footer(&none), 4, 6);

        // 3. Partial Page Index: only first, only middle, only last, offset-only, column-only.
        for (rg_i, col_i, set_off, set_col) in [
            (0usize, 0usize, true, true),
            (1, 3, true, true),
            (3, 5, true, true),
            (2, 1, true, false),
            (2, 4, false, true),
        ] {
            let mut partial = build_synthetic_thrift_footer(6, 4, 250, false, false);
            let cc = &mut partial.row_groups[rg_i].columns[col_i];
            if set_off {
                cc.offset_index_offset = Some(1024);
                cc.offset_index_length = Some(64);
            }
            if set_col {
                cc.column_index_offset = Some(1088);
                cc.column_index_length = Some(48);
            }
            assert_dir_matches_thrift(&serialize_thrift_footer(&partial), 4, 6);
        }

        // 4. Zero row groups (empty file).
        let empty = build_synthetic_thrift_footer(4, 0, 0, false, false);
        assert_dir_matches_thrift(&serialize_thrift_footer(&empty), 0, 4);

        // 5. Duplicate RowGroup.columns field 1 in non-canonical Thrift:
        //    (a) first list has page index, second list has none -> must yield has_page_index() == false.
        //    (b) first list has none, second list has page index -> must yield exact second list locs.
        {
            use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
            // Helper to encode a single RowGroup with two field-1 (columns) lists back-to-back.
            let build_dup_rg_footer = |first_has_pi: bool, second_has_pi: bool| -> Vec<u8> {
                let base = build_synthetic_thrift_footer(2, 1, 10, first_has_pi, false);
                let second_rg = build_synthetic_thrift_footer(2, 1, 10, second_has_pi, false)
                    .row_groups
                    .remove(0);
                // Serialize `base` manually up to RowGroup[0], injecting duplicate field 1 inside RG 0.
                let mut rg_bytes = Vec::new();
                {
                    let mut p = TCompactOutputProtocol::new(&mut rg_bytes);
                    base.row_groups[0].write_to_out_protocol(&mut p).unwrap();
                }
                let mut second_rg_bytes = Vec::new();
                {
                    let mut p = TCompactOutputProtocol::new(&mut second_rg_bytes);
                    second_rg.write_to_out_protocol(&mut p).unwrap();
                }
                // Extract the first field (field 1: columns list) of `second_rg_bytes` by writing
                // only `columns` via a minimal RowGroup prefix:
                // In Thrift Compact, field 1 starts with byte 0x19 (delta=1, type=LIST=9),
                // and field 2 starts after the list ends. Find where field 1 ends in `second_rg_bytes`.
                // Simpler: encode `FileMetaData` normally, then locate RG0's trailing 0x00 stop byte
                // and splice an extra field 1 (header delta=0 + zigzag(1)=0x02 + type=LIST=9 -> [0x09, 0x02])
                // followed by the list body from `second_rg_bytes`!
                let list_len_pos = 1usize; // byte 0 is 0x19 (field_id=1, LIST)
                                           // Find the end of field 1 in `second_rg_bytes` by encoding a copy with different total_byte_size
                                           // -- field 2 immediately follows field 1!
                let mut probe_rg = second_rg.clone();
                probe_rg.total_byte_size = 0x1234_5678;
                let mut probe_bytes = Vec::new();
                {
                    let mut p = TCompactOutputProtocol::new(&mut probe_bytes);
                    probe_rg.write_to_out_protocol(&mut p).unwrap();
                }
                let field1_end = second_rg_bytes
                    .iter()
                    .zip(probe_bytes.iter())
                    .position(|(a, b)| a != b)
                    .unwrap()
                    - 1; // byte before diff is field 2 header (0x16)
                assert_eq!(second_rg_bytes[0], 0x19);
                assert_eq!(second_rg_bytes[field1_end], 0x16);

                // Build a modified RG0 with duplicate field 1 appended right before its stop byte (0x00).
                assert_eq!(*rg_bytes.last().unwrap(), 0x00);
                rg_bytes.pop();
                // Explicit field header: delta=0 (low nibble = COMPACT_LIST = 9), then zigzag(1) = 2.
                rg_bytes.push(0x09);
                rg_bytes.push(0x02);
                rg_bytes.extend_from_slice(&second_rg_bytes[list_len_pos..field1_end]);
                rg_bytes.push(0x00);

                // Splice modified RG0 into serialized `base`: locate original RG0 inside `base_bytes`.
                let mut orig_rg_bytes = Vec::new();
                {
                    let mut p = TCompactOutputProtocol::new(&mut orig_rg_bytes);
                    base.row_groups[0].write_to_out_protocol(&mut p).unwrap();
                }
                let base_bytes = serialize_thrift_footer(&base);
                let pos = base_bytes
                    .windows(orig_rg_bytes.len())
                    .position(|w| w == orig_rg_bytes.as_slice())
                    .unwrap();
                let mut out = Vec::with_capacity(base_bytes.len() + rg_bytes.len());
                out.extend_from_slice(&base_bytes[..pos]);
                out.extend_from_slice(&rg_bytes);
                out.extend_from_slice(&base_bytes[pos + orig_rg_bytes.len()..]);
                out
            };

            let dup_cleared = build_dup_rg_footer(true, false);
            let dec_cleared =
                ParquetDecoder::read_from_footer(allocator.clone(), &dup_cleared).unwrap();
            assert!(!dec_cleared.metadata.has_page_index());
            assert!(!dec_cleared.has_page_index());
            assert!(dec_cleared.get_or_init_page_index().is_none());

            let dup_added = build_dup_rg_footer(false, true);
            let dec_added =
                ParquetDecoder::read_from_footer(allocator.clone(), &dup_added).unwrap();
            assert!(dec_added.metadata.has_page_index());
            assert!(dec_added.has_page_index());
            let dir = dec_added.get_or_init_page_index().unwrap().directory();
            assert_eq!(dir.row_group_count(), 1);
            assert_eq!(dir.col_count(), 2);
            assert!(dir.get(0, 0).unwrap().offset_index_offset > 0);
            assert!(dir.get(0, 1).unwrap().offset_index_offset > 0);
        }

        // 6. OOM inside AcPageIndexSink degrades gracefully: metadata still parses cleanly,
        //    has_page_index() == false, thread-local alloc error is cleared, zero RSS leak.
        {
            let big = build_synthetic_thrift_footer(16, 16, 100, true, false);
            let raw_big = serialize_thrift_footer(&big);
            let mut saw_oom_degrade = false;
            // Sweep RSS limits above raw_footer size so raw_footer succeeds while AcPageIndexSink OOMs.
            let base = raw_big.len() + 2048;
            for limit in (base..base + 16_384).step_by(512) {
                tas.set_mem_rss_limit(limit);
                let res = ParquetDecoder::read_from_footer(allocator.clone(), &raw_big);
                tas.set_mem_rss_limit(usize::MAX);
                assert!(
                    crate::allocator::take_last_alloc_error().is_none(),
                    "thread-local alloc error must be cleared"
                );
                if let Ok(dec) = res {
                    if !dec.has_page_index() {
                        assert!(dec.metadata.has_page_index());
                        assert_eq!(dec.col_count, 16);
                        assert_eq!(dec.row_group_count, 16);
                        assert_eq!(dec.page_index_byte_span(1_000_000), None);
                        saw_oom_degrade = true;
                        drop(dec);
                        break;
                    }
                    drop(dec);
                }
            }
            assert!(
                saw_oom_degrade,
                "expected RSS sweep to trigger graceful AcPageIndexSink OOM degradation"
            );
        }

        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn single_pass_page_index_hostile_duplicates_and_bounded_rss() {
        use crate::parquet_read::page_index::{
            AcPageIndexSink, ChunkIndexLoc, FooterIndexDirectory,
        };
        use parquet2::read::{
            deserialize_metadata_lazy_with_page_index, deserialize_metadata_slice,
            PageIndexLocation, PageIndexSink, SharedFooterBytes,
        };
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;

        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();

        // Helper: extract raw Thrift Compact bytes of field 1 (list<ColumnChunk>) body (excluding
        // the leading 0x19 field header) from a serialized RowGroup.
        let extract_rg_field1_body = |rg: &parquet_format_safe::RowGroup| -> Vec<u8> {
            let mut rg_bytes = Vec::new();
            {
                let mut p = TCompactOutputProtocol::new(&mut rg_bytes);
                rg.write_to_out_protocol(&mut p).unwrap();
            }
            let mut probe = rg.clone();
            probe.total_byte_size ^= 0x55AA_1234;
            let mut probe_bytes = Vec::new();
            {
                let mut p = TCompactOutputProtocol::new(&mut probe_bytes);
                probe.write_to_out_protocol(&mut p).unwrap();
            }
            let field1_end = rg_bytes
                .iter()
                .zip(probe_bytes.iter())
                .position(|(a, b)| a != b)
                .unwrap()
                - 1;
            assert_eq!(rg_bytes[0], 0x19);
            assert_eq!(rg_bytes[field1_end], 0x16);
            rg_bytes[1..field1_end].to_vec()
        };

        // Helper: extract raw Thrift Compact bytes of field 4 (list<RowGroup>) body (excluding
        // the field-4 header byte) from a FileMetaData with no fields after field 4.
        let extract_meta_field4_body = |meta: &parquet_format_safe::FileMetaData| -> Vec<u8> {
            let mut clean = meta.clone();
            clean.key_value_metadata = None;
            clean.created_by = None;
            clean.column_orders = None;
            clean.encryption_algorithm = None;
            clean.footer_signing_key_metadata = None;
            let full = serialize_thrift_footer(&clean);
            // Serialize a copy with 0 row groups so the first differing byte is field 4's list header.
            let mut empty_rgs = clean.clone();
            empty_rgs.row_groups.clear();
            let empty_bytes = serialize_thrift_footer(&empty_rgs);
            let list_hdr_pos = full
                .iter()
                .zip(empty_bytes.iter())
                .position(|(a, b)| a != b)
                .unwrap();
            // Byte immediately before `list_hdr_pos` is field 4's header (0x19: delta=1 from field 3, LIST=9).
            assert_eq!(full[list_hdr_pos - 1], 0x19);
            assert_eq!(*full.last().unwrap(), 0x00);
            full[list_hdr_pos..full.len() - 1].to_vec()
        };

        // Helper: assert single-pass ParquetDecoder matches eager deserialize_metadata_slice
        // (`FooterIndexDirectory::from_file_metadata`) bit-for-bit.
        let assert_matches_eager = |raw: &[u8], label: &str| {
            let max_size = raw.len().saturating_mul(2).saturating_add(1024);
            let eager = deserialize_metadata_slice(raw, max_size).unwrap();
            let expected = FooterIndexDirectory::from_file_metadata(&eager, allocator.clone());
            let dec = ParquetDecoder::read_from_footer(allocator.clone(), raw).unwrap();
            assert_eq!(dec.metadata.parsed_column_chunk_count(), 0, "{label}");
            let actual = dec.get_or_init_page_index();
            assert_eq!(actual.is_some(), expected.is_some(), "{label}: presence");
            if let (Some(a), Some(e)) = (actual, expected.as_ref()) {
                let ad = a.directory();
                assert_eq!(ad.row_group_count(), e.row_group_count(), "{label}");
                assert_eq!(ad.col_count(), e.col_count(), "{label}");
                assert_eq!(
                    ad.has_any_offset_index(),
                    e.has_any_offset_index(),
                    "{label}"
                );
                assert_eq!(
                    ad.has_any_column_index(),
                    e.has_any_column_index(),
                    "{label}"
                );
                for rg in 0..e.row_group_count() {
                    for col in 0..e.col_count() {
                        assert_eq!(
                            ad.get(rg, col),
                            e.get(rg, col),
                            "{label}: mismatch at ({rg}, {col})"
                        );
                    }
                }
            }
        };

        // 1. Explicit assertion: a file with NO Page Index allocates 0 bytes in AcPageIndexSink.
        {
            let no_pi = build_synthetic_thrift_footer(105, 16, 100, false, false);
            let raw = serialize_thrift_footer(&no_pi);
            let shared = SharedFooterBytes::from_vec(raw.clone());
            let max_size = raw.len().saturating_mul(2).saturating_add(1024);
            let rss_before = tas.rss_mem_used();
            let mut sink = AcPageIndexSink::new(allocator.clone());
            let meta =
                deserialize_metadata_lazy_with_page_index(shared, max_size, &mut sink).unwrap();
            assert_eq!(
                tas.rss_mem_used(),
                rss_before,
                "AcPageIndexSink must allocate 0 bytes when file has no Page Index"
            );
            assert!(sink
                .into_file_page_index(meta.row_groups.len(), meta.schema_descr.columns().len())
                .is_none());
            assert_eq!(tas.rss_mem_used(), rss_before);
        }

        // 2. Duplicate FileMetaData.row_groups (field 4): PI -> no-PI, no-PI -> PI, PI -> different PI.
        {
            let build_dup_field4 = |first: &parquet_format_safe::FileMetaData,
                                    second: &parquet_format_safe::FileMetaData|
             -> Vec<u8> {
                let mut out = serialize_thrift_footer(first);
                assert_eq!(*out.last().unwrap(), 0x00);
                out.pop();
                // Explicit field 4 (delta=0, type=LIST=9 -> 0x09; zigzag(4) = 0x08).
                out.push(0x09);
                out.push(0x08);
                out.extend_from_slice(&extract_meta_field4_body(second));
                out.push(0x00);
                out
            };

            let mut pi_a = build_synthetic_thrift_footer(3, 2, 50, true, false);
            pi_a.row_groups[0].columns[0].offset_index_offset = Some(1111);
            pi_a.row_groups[0].columns[0].offset_index_length = Some(22);
            let mut pi_b = build_synthetic_thrift_footer(3, 2, 50, true, false);
            pi_b.row_groups[0].columns[0].offset_index_offset = Some(7777);
            pi_b.row_groups[0].columns[0].offset_index_length = Some(88);
            pi_b.row_groups[1].columns[2].column_index_offset = Some(9999);
            pi_b.row_groups[1].columns[2].column_index_length = Some(66);
            let no_pi = build_synthetic_thrift_footer(3, 2, 50, false, false);

            let f4_pi_to_none = build_dup_field4(&pi_a, &no_pi);
            assert_matches_eager(&f4_pi_to_none, "dup field4 PI -> no-PI");
            let dec = ParquetDecoder::read_from_footer(allocator.clone(), &f4_pi_to_none).unwrap();
            assert!(!dec.has_page_index());

            let f4_none_to_pi = build_dup_field4(&no_pi, &pi_b);
            assert_matches_eager(&f4_none_to_pi, "dup field4 no-PI -> PI");

            let f4_pi_to_diff = build_dup_field4(&pi_a, &pi_b);
            assert_matches_eager(&f4_pi_to_diff, "dup field4 PI_a -> PI_b");
            let dec = ParquetDecoder::read_from_footer(allocator.clone(), &f4_pi_to_diff).unwrap();
            assert_eq!(
                dec.get_or_init_page_index()
                    .unwrap()
                    .directory()
                    .get(0, 0)
                    .unwrap()
                    .offset_index_offset,
                7777
            );
        }

        // 3. Multi-RG duplicate RowGroup.columns (field 1) with mark > 0 AND 500-duplicate O(N) test.
        {
            let splice_rg_dup_field1 = |base: &parquet_format_safe::FileMetaData,
                                        rg_idx: usize,
                                        extra_rgs: &[&parquet_format_safe::RowGroup]|
             -> Vec<u8> {
                let mut orig_rg_bytes = Vec::new();
                {
                    let mut p = TCompactOutputProtocol::new(&mut orig_rg_bytes);
                    base.row_groups[rg_idx]
                        .write_to_out_protocol(&mut p)
                        .unwrap();
                }
                let mut mod_rg_bytes = orig_rg_bytes.clone();
                assert_eq!(*mod_rg_bytes.last().unwrap(), 0x00);
                mod_rg_bytes.pop();
                for extra in extra_rgs {
                    // Explicit field 1: delta=0, type=LIST=9 -> 0x09; zigzag(1) = 0x02.
                    mod_rg_bytes.push(0x09);
                    mod_rg_bytes.push(0x02);
                    mod_rg_bytes.extend_from_slice(&extract_rg_field1_body(extra));
                }
                mod_rg_bytes.push(0x00);

                // Find the rg_idx-th RowGroup occurrence in serialized `base`.
                let base_bytes = serialize_thrift_footer(base);
                let mut search_start = 0usize;
                let mut found_pos = 0usize;
                for rg in base.row_groups.iter().take(rg_idx + 1) {
                    let mut cur_bytes = Vec::new();
                    {
                        let mut p = TCompactOutputProtocol::new(&mut cur_bytes);
                        rg.write_to_out_protocol(&mut p).unwrap();
                    }
                    let rel = base_bytes[search_start..]
                        .windows(cur_bytes.len())
                        .position(|w| w == cur_bytes.as_slice())
                        .unwrap();
                    found_pos = search_start + rel;
                    search_start = found_pos + cur_bytes.len();
                }
                let mut out = Vec::with_capacity(base_bytes.len() + mod_rg_bytes.len());
                out.extend_from_slice(&base_bytes[..found_pos]);
                out.extend_from_slice(&mod_rg_bytes);
                out.extend_from_slice(&base_bytes[found_pos + orig_rg_bytes.len()..]);
                out
            };

            // 3a: 3 RGs (RG 0 has PI so mark == 2 > 0 at RG 1), RG 1 overwrites PI -> no-PI, RG 2 has PI.
            let mut base_3rg = build_synthetic_thrift_footer(2, 3, 20, true, false);
            let rg_no_pi = build_synthetic_thrift_footer(2, 1, 20, false, false)
                .row_groups
                .remove(0);
            let raw_3a = splice_rg_dup_field1(&base_3rg, 1, &[&rg_no_pi]);
            assert_matches_eager(&raw_3a, "multi-RG mark>0 RG1 PI -> no-PI");
            let dec_3a = ParquetDecoder::read_from_footer(allocator.clone(), &raw_3a).unwrap();
            let d3a = dec_3a.get_or_init_page_index().unwrap().directory();
            assert!(d3a.get(0, 0).unwrap().offset_index_offset > 0);
            assert_eq!(d3a.get(1, 0).unwrap(), ChunkIndexLoc::default());
            assert_eq!(d3a.get(1, 1).unwrap(), ChunkIndexLoc::default());
            assert!(d3a.get(2, 0).unwrap().offset_index_offset > 0);

            // 3b: 3 RGs (RG 0 has PI, RG 1 starts with no-PI and overwrites -> PI, RG 2 has PI).
            base_3rg.row_groups[1] = rg_no_pi.clone();
            let rg_with_pi = build_synthetic_thrift_footer(2, 1, 20, true, false)
                .row_groups
                .remove(0);
            let raw_3b = splice_rg_dup_field1(&base_3rg, 1, &[&rg_with_pi]);
            assert_matches_eager(&raw_3b, "multi-RG mark>0 RG1 no-PI -> PI");

            // 3c: RG 0 has no-PI, RG 1 starts with PI (materializes locs) then overwrites -> no-PI
            //     (counts drop to 0 while keeping zeroed prefix intact), RG 2 has no-PI -> has_page_index() == false.
            let mut base_clear = build_synthetic_thrift_footer(2, 3, 20, false, false);
            base_clear.row_groups[1] = rg_with_pi.clone();
            let raw_3c = splice_rg_dup_field1(&base_clear, 1, &[&rg_no_pi]);
            assert_matches_eager(&raw_3c, "multi-RG mark>0 RG1 PI -> no-PI drops to None");
            let dec_3c = ParquetDecoder::read_from_footer(allocator.clone(), &raw_3c).unwrap();
            assert!(!dec_3c.has_page_index());

            // 3e: Large no-PI prefix (`mark = 4_096`) followed by 2_000 alternating 1-PI / truncate(mark)
            //     overwrites must stay strictly O(1) per cycle (never re-triggering 0..mark backfill)
            //     and produce exact None / Some results for both ending states.
            {
                const PREFIX: usize = 4_096;
                const CYCLES: usize = 2_000;
                for end_with_pi in [false, true] {
                    let mut sink = AcPageIndexSink::new(allocator.clone());
                    sink.hint_total_chunks(PREFIX + 1);
                    for _ in 0..PREFIX {
                        sink.push(PageIndexLocation::default());
                    }
                    let mark = sink.mark();
                    assert_eq!(mark, PREFIX);
                    for cycle in 0..CYCLES {
                        sink.push(PageIndexLocation {
                            offset_index_offset: 1_000 + cycle as i64,
                            offset_index_length: 64,
                            column_index_offset: 0,
                            column_index_length: 0,
                        });
                        sink.truncate(mark);
                    }
                    if end_with_pi {
                        sink.push(PageIndexLocation {
                            offset_index_offset: 9_999,
                            offset_index_length: 48,
                            column_index_offset: 10_047,
                            column_index_length: 32,
                        });
                        let pi = sink.into_file_page_index(PREFIX + 1, 1).unwrap();
                        let dir = pi.directory();
                        assert_eq!(dir.get(0, 0).unwrap(), ChunkIndexLoc::default());
                        assert_eq!(dir.get(PREFIX - 1, 0).unwrap(), ChunkIndexLoc::default());
                        assert_eq!(
                            dir.get(PREFIX, 0).unwrap(),
                            ChunkIndexLoc {
                                offset_index_offset: 9_999,
                                offset_index_length: 48,
                                column_index_offset: 10_047,
                                column_index_length: 32,
                            }
                        );
                    } else {
                        sink.push(PageIndexLocation::default());
                        assert!(sink.into_file_page_index(PREFIX + 1, 1).is_none());
                    }
                }
            }

            // 3d: Many duplicate field-1 overwrites on the last RG of a 64-RG file (O(N) regression).
            let many_rg = build_synthetic_thrift_footer(4, 64, 10, true, false);
            let dup_rg_a = build_synthetic_thrift_footer(4, 1, 10, false, false)
                .row_groups
                .remove(0);
            let mut dup_rg_b = build_synthetic_thrift_footer(4, 1, 10, true, false)
                .row_groups
                .remove(0);
            dup_rg_b.columns[3].offset_index_offset = Some(42_424);
            dup_rg_b.columns[3].offset_index_length = Some(77);
            let mut extras: Vec<&parquet_format_safe::RowGroup> = Vec::with_capacity(500);
            for i in 0..499 {
                extras.push(if i % 2 == 0 { &dup_rg_a } else { &dup_rg_b });
            }
            extras.push(&dup_rg_b);
            let raw_many = splice_rg_dup_field1(&many_rg, 63, &extras);
            assert_matches_eager(&raw_many, "64-RG x 500 dup field-1 O(N)");
            let dec_many = ParquetDecoder::read_from_footer(allocator.clone(), &raw_many).unwrap();
            assert_eq!(
                dec_many
                    .get_or_init_page_index()
                    .unwrap()
                    .directory()
                    .get(63, 3)
                    .unwrap()
                    .offset_index_offset,
                42_424
            );
        }

        // 4. Duplicate ColumnChunk fields 4/5/6/7 (last-write-wins parity with FileMetaData).
        {
            let write_zigzag_varint = |out: &mut Vec<u8>, v: i64| {
                let mut u = ((v << 1) ^ (v >> 63)) as u64;
                loop {
                    let mut b = (u & 0x7F) as u8;
                    u >>= 7;
                    if u != 0 {
                        b |= 0x80;
                    }
                    out.push(b);
                    if u == 0 {
                        break;
                    }
                }
            };
            let append_dup_cc_fields = |base: &parquet_format_safe::FileMetaData,
                                        off_off: i64,
                                        off_len: i32,
                                        col_off: i64,
                                        col_len: i32|
             -> Vec<u8> {
                let mut orig_cc = Vec::new();
                {
                    let mut p = TCompactOutputProtocol::new(&mut orig_cc);
                    base.row_groups[0].columns[0]
                        .write_to_out_protocol(&mut p)
                        .unwrap();
                }
                let mut mod_cc = orig_cc.clone();
                assert_eq!(*mod_cc.last().unwrap(), 0x00);
                mod_cc.pop();
                // Explicit field 4 (I64=6): [0x06, zigzag(4)=0x08] + zigzag(off_off)
                mod_cc.extend_from_slice(&[0x06, 0x08]);
                write_zigzag_varint(&mut mod_cc, off_off);
                // Explicit field 5 (I32=5): [0x05, zigzag(5)=0x0A] + zigzag(off_len)
                mod_cc.extend_from_slice(&[0x05, 0x0A]);
                write_zigzag_varint(&mut mod_cc, off_len as i64);
                // Explicit field 6 (I64=6): [0x06, zigzag(6)=0x0C] + zigzag(col_off)
                mod_cc.extend_from_slice(&[0x06, 0x0C]);
                write_zigzag_varint(&mut mod_cc, col_off);
                // Explicit field 7 (I32=5): [0x05, zigzag(7)=0x0E] + zigzag(col_len)
                mod_cc.extend_from_slice(&[0x05, 0x0E]);
                write_zigzag_varint(&mut mod_cc, col_len as i64);
                mod_cc.push(0x00);

                let base_bytes = serialize_thrift_footer(base);
                let pos = base_bytes
                    .windows(orig_cc.len())
                    .position(|w| w == orig_cc.as_slice())
                    .unwrap();
                let mut out = Vec::with_capacity(base_bytes.len() + mod_cc.len());
                out.extend_from_slice(&base_bytes[..pos]);
                out.extend_from_slice(&mod_cc);
                out.extend_from_slice(&base_bytes[pos + orig_cc.len()..]);
                out
            };

            let base_cc = build_synthetic_thrift_footer(1, 1, 10, true, false);
            let overwritten_pos = append_dup_cc_fields(&base_cc, 5555, 66, 7777, 88);
            assert_matches_eager(&overwritten_pos, "dup ColumnChunk fields 4/5/6/7 positive");
            let dec_pos =
                ParquetDecoder::read_from_footer(allocator.clone(), &overwritten_pos).unwrap();
            assert_eq!(
                dec_pos
                    .get_or_init_page_index()
                    .unwrap()
                    .directory()
                    .get(0, 0)
                    .unwrap(),
                ChunkIndexLoc {
                    offset_index_offset: 5555,
                    offset_index_length: 66,
                    column_index_offset: 7777,
                    column_index_length: 88,
                }
            );

            // Overwriting positive page index fields with 0 disables page index cleanly.
            let overwritten_zero = append_dup_cc_fields(&base_cc, 0, 0, 0, 0);
            assert_matches_eager(&overwritten_zero, "dup ColumnChunk fields 4/5/6/7 -> zero");
            let dec_zero =
                ParquetDecoder::read_from_footer(allocator.clone(), &overwritten_zero).unwrap();
            assert!(!dec_zero.has_page_index());
        }

        // 5. Hostile padded footer with forged rg_count/col_count asserts bounded upfront RSS
        //    AND sticky OOM across duplicate field-4 clear().
        {
            // 5a: Direct AcPageIndexSink cap test: huge hint (10_000_000) caps upfront reserve
            //     at MAX_INITIAL_PAGE_INDEX_CAP (65_536 * 24B = 1.5 MiB < 2 MiB limit).
            let rss_before = tas.rss_mem_used();
            tas.set_mem_rss_limit(rss_before + 2 * 1024 * 1024);
            let mut sink = AcPageIndexSink::new(allocator.clone());
            sink.hint_total_chunks(10_000_000);
            sink.push(PageIndexLocation {
                offset_index_offset: 100,
                offset_index_length: 20,
                column_index_offset: 120,
                column_index_length: 20,
            });
            let rss_peak = tas.rss_mem_used() - rss_before;
            assert!(
                rss_peak > 0 && rss_peak <= 2 * 1024 * 1024,
                "upfront allocation must stay capped <= 2 MiB, got {rss_peak}"
            );
            assert!(sink.into_file_page_index(1, 1).is_some());
            tas.set_mem_rss_limit(usize::MAX);
            assert_eq!(tas.rss_mem_used(), rss_before);

            // 5b: Sticky OOM across clear(): once OOM triggers, subsequent clear() + push()
            //     must NOT re-attempt allocation or clear sticky OOM.
            tas.set_mem_rss_limit(rss_before + 64);
            let mut oom_sink = AcPageIndexSink::new(allocator.clone());
            oom_sink.hint_total_chunks(1024);
            oom_sink.push(PageIndexLocation {
                offset_index_offset: 100,
                offset_index_length: 20,
                column_index_offset: 0,
                column_index_length: 0,
            });
            tas.set_mem_rss_limit(usize::MAX);
            assert!(crate::allocator::take_last_alloc_error().is_none());
            oom_sink.clear();
            oom_sink.push(PageIndexLocation {
                offset_index_offset: 200,
                offset_index_length: 20,
                column_index_offset: 0,
                column_index_length: 0,
            });
            assert_eq!(tas.rss_mem_used(), rss_before);
            assert!(oom_sink.into_file_page_index(1, 1).is_none());

            // 5c: Hostile 2 MiB padded Thrift footer forging rg_count = 100_000 in field 4,
            //     with one valid ColumnChunk carrying a Page Index followed by truncated bytes.
            let sample = build_synthetic_thrift_footer(1, 1, 10, true, false);
            let mut sample_cc = Vec::new();
            {
                let mut p = TCompactOutputProtocol::new(&mut sample_cc);
                sample.row_groups[0].columns[0]
                    .write_to_out_protocol(&mut p)
                    .unwrap();
            }
            let mut hostile = Vec::new();
            // FileMetaData field 1 (version = 2): delta=1, I32=5 -> 0x15, zigzag(2)=0x04
            hostile.extend_from_slice(&[0x15, 0x04]);
            // Field 4 (row_groups, delta=3 from 1, LIST=9 -> 0x39), elem_type=STRUCT(0x0C),
            // extended len nibble 0xF -> 0xFC, varint u32(100_000) = [0xA0, 0x8D, 0x06].
            hostile.extend_from_slice(&[0x39, 0xFC, 0xA0, 0x8D, 0x06]);
            // RG 0 field 1 (columns, delta=1, LIST=9 -> 0x19), elem_type=STRUCT(0x0C),
            // extended len nibble 0xF -> 0xFC, varint u32(100_000) = [0xA0, 0x8D, 0x06].
            hostile.extend_from_slice(&[0x19, 0xFC, 0xA0, 0x8D, 0x06]);
            // First valid ColumnChunk triggers AcPageIndexSink pre-reserve, then 2 MiB of zeros fails parse.
            hostile.extend_from_slice(&sample_cc);
            hostile.resize(2 * 1024 * 1024, 0x00);

            // Limit RSS to raw_footer (2 MiB) + 2 MiB headroom (4 MiB total): must reject cleanly
            // without ever attempting a multi-hundred-MiB allocation, and leak 0 bytes.
            tas.set_mem_rss_limit(rss_before + hostile.len() + 2 * 1024 * 1024);
            let err = ParquetDecoder::read_from_footer(allocator.clone(), &hostile);
            tas.set_mem_rss_limit(usize::MAX);
            assert!(err.is_err());
            assert!(crate::allocator::take_last_alloc_error().is_none());
            assert_eq!(tas.rss_mem_used(), rss_before);
        }

        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_wide_group_shares_utf16_name_and_bounds_expanded_paths() {
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{
            FieldRepetitionType, FileMetaData as ThriftFileMetaData, SchemaElement, Type,
        };

        let serialize = |meta: &ThriftFileMetaData| -> Vec<u8> {
            let mut buf = Vec::new();
            let mut prot = TCompactOutputProtocol::new(&mut buf);
            meta.write_to_out_protocol(&mut prot).unwrap();
            buf
        };

        // 1. A wide group with a modest name shares one UTF-16 name allocation across all leaves.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let leaf_count = 64usize;
        let group_name = "g".repeat(256);
        let mut schema = Vec::with_capacity(leaf_count + 2);
        schema.push(SchemaElement {
            type_: None,
            type_length: None,
            repetition_type: None,
            name: "schema".to_string(),
            num_children: Some(1),
            converted_type: None,
            scale: None,
            precision: None,
            field_id: None,
            logical_type: None,
        });
        schema.push(SchemaElement {
            type_: None,
            type_length: None,
            repetition_type: Some(FieldRepetitionType::OPTIONAL),
            name: group_name.clone(),
            num_children: Some(leaf_count as i32),
            converted_type: None,
            scale: None,
            precision: None,
            field_id: None,
            logical_type: None,
        });
        for i in 0..leaf_count {
            schema.push(SchemaElement {
                type_: Some(Type::INT32),
                type_length: None,
                repetition_type: Some(FieldRepetitionType::OPTIONAL),
                name: format!("c{i}"),
                num_children: None,
                converted_type: None,
                scale: None,
                precision: None,
                field_id: None,
                logical_type: None,
            });
        }
        let meta = ThriftFileMetaData {
            version: 2,
            schema,
            num_rows: 0,
            row_groups: vec![],
            key_value_metadata: None,
            created_by: None,
            column_orders: None,
            encryption_algorithm: None,
            footer_signing_key_metadata: None,
        };
        let footer = serialize(&meta);
        let decoder = ParquetDecoder::read_from_footer(allocator.clone(), &footer).unwrap();
        assert_eq!(decoder.columns.len(), leaf_count);
        let first_ptr = decoder.columns[0].name_ptr;
        assert_eq!(decoder.columns[0].name_size as usize, group_name.len());
        assert_eq!(decoder.columns[0].name_vec.len(), group_name.len());
        for col in &decoder.columns[1..] {
            assert_eq!(col.name_ptr, first_ptr);
            assert_eq!(col.name_size as usize, group_name.len());
            assert!(col.name_vec.is_empty());
        }
        drop(decoder);

        // 2. A wide group whose expanded path bytes exceed the limit fails cleanly.
        let large_group_name = "p".repeat(16 * 1024);
        let large_leaves = 512usize;
        let mut large_schema = Vec::with_capacity(large_leaves + 2);
        large_schema.push(SchemaElement {
            type_: None,
            type_length: None,
            repetition_type: None,
            name: "schema".to_string(),
            num_children: Some(1),
            converted_type: None,
            scale: None,
            precision: None,
            field_id: None,
            logical_type: None,
        });
        large_schema.push(SchemaElement {
            type_: None,
            type_length: None,
            repetition_type: Some(FieldRepetitionType::OPTIONAL),
            name: large_group_name,
            num_children: Some(large_leaves as i32),
            converted_type: None,
            scale: None,
            precision: None,
            field_id: None,
            logical_type: None,
        });
        for i in 0..large_leaves {
            large_schema.push(SchemaElement {
                type_: Some(Type::INT32),
                type_length: None,
                repetition_type: Some(FieldRepetitionType::OPTIONAL),
                name: format!("c{i}"),
                num_children: None,
                converted_type: None,
                scale: None,
                precision: None,
                field_id: None,
                logical_type: None,
            });
        }
        let large_meta = ThriftFileMetaData {
            version: 2,
            schema: large_schema,
            num_rows: 0,
            row_groups: vec![],
            key_value_metadata: None,
            created_by: None,
            column_orders: None,
            encryption_algorithm: None,
            footer_signing_key_metadata: None,
        };
        let large_footer = serialize(&large_meta);
        let err = ParquetDecoder::read_from_footer(allocator.clone(), &large_footer)
            .err()
            .expect("expected expanded path bytes limit error");
        assert!(
            err.to_string().contains("expanded path bytes exceed limit"),
            "unexpected error: {err}"
        );

        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
