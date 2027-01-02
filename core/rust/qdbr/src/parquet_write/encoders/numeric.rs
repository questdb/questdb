//! Numeric primitive encoders, organized around the `SimdEncodable` trait.
//!
//! This file holds the leaf-level page encoders for SIMD-encodable types
//! (i32, i64, f32, f64, plus widening helpers for Byte/Short/Char/IPv4/Geo*)
//! and the matching decimal encoders. Both the Plain and DeltaBinaryPacked
//! encoding paths route through here — `slice_to_page_simd` /
//! `int_slice_to_page_*` take an `Encoding` parameter and dispatch internally.

use std::fmt::Debug;

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::util::{
    build_plain_page, encode_primitive_def_levels, ExactSizedIter, MaxMin,
};
use crate::parquet_write::Nullable;
use parquet2::bloom_filter::{hash_native, BloomFilterBuilder};
use parquet2::encoding::delta_bitpacked::{encode, encode_i32};
use parquet2::encoding::Encoding;
use parquet2::page::{DataPage, Page};
use parquet2::schema::types::PrimitiveType;
use parquet2::schema::Repetition;
use parquet2::statistics::{serialize_statistics, ParquetStatistics, PrimitiveStatistics};
use parquet2::types::NativeType;
use qdb_core::col_type::nulls;

pub fn int_slice_to_page_nullable<T, P, const UNSIGNED_STATS: bool>(
    slice: &[T],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    T: Nullable + num_traits::AsPrimitive<P> + Debug,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    match encoding {
        Encoding::Plain => slice_to_page_nullable_impl::<_, P, UNSIGNED_STATS, _>(
            slice,
            column_top,
            options,
            primitive_type,
            encoding,
            encode_plain_nullable,
            bloom_hashes,
        ),
        Encoding::DeltaBinaryPacked => slice_to_page_nullable_impl::<_, P, UNSIGNED_STATS, _>(
            slice,
            column_top,
            options,
            primitive_type,
            encoding,
            encode_delta_nullable,
            bloom_hashes,
        ),
        other => {
            return Err(fmt_err!(
                Unsupported,
                "unsupported encoding {other:?} while writing an int column"
            ))
        }
    }
    .map(Page::Data)
}

pub trait StatsUpdater<T, const UNSIGNED: bool> {
    fn update_stats(&mut self, v: T);
}

// Signed ordering is the default for every native type. Only IPv4 (stored as
// i32 but logically UINT_32) overrides this with the unsigned impl below.
impl<T: Copy + NativeType> StatsUpdater<T, false> for MaxMin<T> {
    #[inline]
    fn update_stats(&mut self, v: T) {
        self.update(v);
    }
}

impl StatsUpdater<i32, true> for MaxMin<i32> {
    #[inline]
    fn update_stats(&mut self, v: i32) {
        self.update_unsigned(v);
    }
}

fn slice_to_page_nullable_impl<T, P, const UNSIGNED_STATS: bool, F>(
    slice: &[T],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    encode_fn: F,
    mut bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<DataPage>
where
    P: NativeType,
    T: Nullable + num_traits::AsPrimitive<P> + Debug,
    F: Fn(&[T], usize, Vec<u8>) -> Vec<u8>,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    if primitive_type.field_info.repetition != Repetition::Optional {
        return Err(fmt_err!(
            InvalidLayout,
            "nullable encoder requires Optional repetition, got {:?} for column {}",
            primitive_type.field_info.repetition,
            primitive_type.field_info.name
        ));
    }
    let num_rows = column_top + slice.len();
    let mut null_count = 0;
    let write_stats = options.write_statistics;
    let mut statistics: MaxMin<P> = MaxMin::new();

    let def_levels_iter = (0..num_rows).map(|i| {
        if i < column_top {
            false
        } else {
            let value = slice[i - column_top];
            if value.is_null() {
                null_count += 1;
                false
            } else {
                let v: P = value.as_();
                if write_stats {
                    statistics.update_stats(v);
                }
                if let Some(ref mut h) = bloom_hashes {
                    h.insert(hash_native(v));
                }
                true
            }
        }
    });
    let mut buffer = vec![];
    encode_primitive_def_levels(&mut buffer, def_levels_iter, num_rows, options.version)?;

    let definition_levels_byte_length = buffer.len();
    let buffer = encode_fn(slice, null_count, buffer);

    let statistics = if options.write_statistics {
        Some(build_statistics(
            Some((column_top + null_count) as i64),
            statistics,
            primitive_type.clone(),
        ))
    } else {
        None
    };

    build_plain_page(
        buffer,
        num_rows,
        column_top + null_count,
        definition_levels_byte_length,
        statistics,
        primitive_type,
        options,
        encoding,
        false,
    )
}

pub fn int_slice_to_page_notnull<T, P>(
    slice: &[T],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    T: Default + num_traits::AsPrimitive<P> + Debug,
{
    match encoding {
        Encoding::Plain => slice_to_page_notnull(
            slice,
            column_top,
            options,
            primitive_type,
            encoding,
            encode_plain_notnull,
            bloom_hashes,
        ),
        Encoding::DeltaBinaryPacked => slice_to_page_notnull(
            slice,
            column_top,
            options,
            primitive_type,
            encoding,
            encode_delta_notnull,
            bloom_hashes,
        ),
        other => {
            return Err(fmt_err!(
                Unsupported,
                "unsupported encoding {other:?} while writing an int column"
            ))
        }
    }
    .map(Page::Data)
}

fn slice_to_page_notnull<T, P, F: Fn(&[T], usize) -> Vec<u8>>(
    slice: &[T],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    encode_fn: F,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<DataPage>
where
    P: NativeType,
    T: Default + num_traits::AsPrimitive<P> + Debug,
{
    if primitive_type.field_info.repetition != Repetition::Required {
        return Err(fmt_err!(
            InvalidLayout,
            "notnull encoder requires Required repetition, got {:?} for column {}",
            primitive_type.field_info.repetition,
            primitive_type.field_info.name
        ));
    }

    let default_val: P = T::default().as_();
    let statistics = match (options.write_statistics, bloom_hashes) {
        (true, Some(h)) => {
            h.reserve(slice.len() + usize::from(column_top > 0));
            let mut statistics = MaxMin::new();
            if column_top > 0 {
                statistics.update(default_val);
                h.insert(hash_native(default_val));
            }
            for value in slice {
                let v: P = value.as_();
                statistics.update(v);
                h.insert(hash_native(v));
            }
            Some(build_statistics(
                Some(column_top as i64),
                statistics,
                primitive_type.clone(),
            ))
        }
        (true, None) => {
            let mut statistics = MaxMin::new();
            if column_top > 0 {
                statistics.update(default_val);
            }
            for value in slice {
                statistics.update(value.as_());
            }
            Some(build_statistics(
                Some(column_top as i64),
                statistics,
                primitive_type.clone(),
            ))
        }
        (false, Some(h)) => {
            h.reserve(slice.len() + usize::from(column_top > 0));
            if column_top > 0 {
                h.insert(hash_native(default_val));
            }
            for value in slice {
                h.insert(hash_native(value.as_()));
            }
            None
        }
        (false, None) => None,
    };

    build_plain_page(
        encode_fn(slice, column_top),
        column_top + slice.len(),
        column_top,
        0,
        statistics,
        primitive_type,
        options,
        encoding,
        true,
    )
}

fn encode_plain_notnull<T, P>(slice: &[T], column_top: usize) -> Vec<u8>
where
    P: NativeType,
    T: Default + num_traits::AsPrimitive<P>,
{
    let mut buffer = Vec::with_capacity(size_of::<P>() * (column_top + slice.len()));
    for i in 0..column_top + slice.len() {
        let x = if i < column_top {
            T::default()
        } else {
            slice[i - column_top]
        };
        let parquet_native: P = x.as_();
        buffer.extend_from_slice(parquet_native.to_bytes().as_ref())
    }
    buffer
}

fn encode_delta_notnull<T, P>(slice: &[T], column_top: usize) -> Vec<u8>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    T: Default + num_traits::AsPrimitive<P>,
{
    let iterator = (0..column_top + slice.len()).map(|i| {
        let x = if i < column_top {
            T::default()
        } else {
            slice[i - column_top]
        };
        let parquet_native: P = x.as_();
        let integer: i64 = parquet_native.as_();
        integer
    });
    let mut buffer = vec![];
    if size_of::<P>() <= 4 {
        encode_i32(iterator, &mut buffer);
    } else {
        encode(iterator, &mut buffer);
    }
    buffer
}

fn encode_plain_nullable<T, P>(slice: &[T], null_count: usize, mut buffer: Vec<u8>) -> Vec<u8>
where
    P: NativeType,
    T: Nullable + num_traits::AsPrimitive<P>,
{
    buffer.reserve(size_of::<P>() * (slice.len() - null_count));
    for x in slice.iter().filter(|x| !x.is_null()) {
        let parquet_native: P = x.as_();
        buffer.extend_from_slice(parquet_native.to_bytes().as_ref())
    }
    buffer
}

fn encode_delta_nullable<T, P>(slice: &[T], null_count: usize, mut buffer: Vec<u8>) -> Vec<u8>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    T: Nullable + num_traits::AsPrimitive<P>,
{
    let iterator = slice.iter().filter(|x| !x.is_null()).map(|x| {
        let parquet_native: P = x.as_();
        let integer: i64 = parquet_native.as_();
        integer
    });
    let iterator = ExactSizedIter::new(iterator, slice.len() - null_count);
    if size_of::<P>() <= 4 {
        encode_i32(iterator, &mut buffer);
    } else {
        encode(iterator, &mut buffer);
    }
    buffer
}

pub(crate) fn build_statistics<P: NativeType>(
    null_count: Option<i64>,
    statistics: MaxMin<P>,
    primitive_type: PrimitiveType,
) -> ParquetStatistics {
    let statistics = &PrimitiveStatistics::<P> {
        primitive_type,
        null_count,
        distinct_count: None,
        max_value: statistics.max,
        min_value: statistics.min,
    } as &dyn parquet2::statistics::Statistics;
    serialize_statistics(statistics)
}

use crate::parquet_write::simd::{
    encode_f32_def_levels, encode_f64_def_levels, encode_i32_def_levels, encode_i64_def_levels,
    pack_non_null_f32, pack_non_null_f64, pack_non_null_i32, pack_non_null_i64, DefLevelResult,
};

/// Trait for types that can be SIMD-encoded in Parquet pages.
pub trait SimdEncodable: NativeType {
    /// Encode definition levels using SIMD, returns null count and optional stats.
    fn encode_def_levels(
        buffer: &mut Vec<u8>,
        slice: &[Self],
        column_top: usize,
        compute_stats: bool,
        bloom_hashes: Option<&mut BloomFilterBuilder>,
    ) -> std::io::Result<DefLevelResult<Self>>;

    /// Compacts non-null values from `slice` as little-endian PLAIN bytes into `buffer`.
    fn pack_non_null(slice: &[Self], non_null_count: usize, buffer: &mut Vec<u8>);

    /// Check if a value represents null.
    fn is_null(&self) -> bool;

    /// Encode data with delta encoding. Override for types that support it.
    fn encode_delta(_slice: &[Self], _non_null_count: usize, _buffer: &mut Vec<u8>) -> bool {
        false // Not supported by default
    }

    /// Encode data with `BYTE_STREAM_SPLIT`. Override for floating-point types.
    fn encode_byte_stream_split(
        _slice: &[Self],
        _null_count: usize,
        _buffer: &mut Vec<u8>,
    ) -> bool {
        false // Not supported by default
    }

    /// Encode data values, dispatching to Plain or Delta based on encoding.
    fn encode_data(
        slice: &[Self],
        null_count: usize,
        encoding: Encoding,
        mut buffer: Vec<u8>,
    ) -> ParquetResult<Vec<u8>> {
        let non_null_count = slice.len() - null_count;

        match encoding {
            Encoding::Plain => {
                // An all-null page has no values to write. PLAIN reads the empty
                // values buffer back as zero values, driven by definition levels.
                if non_null_count == 0 {
                    return Ok(buffer);
                }
                buffer.reserve(size_of::<Self>() * non_null_count);
                if null_count == 0 {
                    // Fast path: no nulls, memcpy entire slice
                    // SAFETY: Reinterprets a contiguous `&[T]` as raw bytes. Valid because slices are
                    // contiguous and `u8` has no alignment requirement.
                    let bytes = unsafe {
                        std::slice::from_raw_parts(slice.as_ptr() as *const u8, size_of_val(slice))
                    };
                    buffer.extend_from_slice(bytes);
                } else {
                    // SIMD compaction path for nullable slices.
                    Self::pack_non_null(slice, non_null_count, &mut buffer);
                }
                Ok(buffer)
            }
            Encoding::DeltaBinaryPacked => {
                // Always emit a self-describing DELTA_BINARY_PACKED header, even
                // with zero non-null values: the empty-iterator encode still
                // writes block size, miniblock count, value_count=0 and
                // first_value=0. Returning an empty buffer instead would produce
                // a page the decoder cannot parse (block size decoded as 0).
                if Self::encode_delta(slice, non_null_count, &mut buffer) {
                    Ok(buffer)
                } else {
                    Err(fmt_err!(
                        Unsupported,
                        "delta encoding not supported for this type"
                    ))
                }
            }
            Encoding::ByteStreamSplit => {
                if Self::encode_byte_stream_split(slice, null_count, &mut buffer) {
                    Ok(buffer)
                } else {
                    Err(fmt_err!(
                        Unsupported,
                        "byte_stream_split encoding not supported for this type"
                    ))
                }
            }
            other => Err(fmt_err!(Unsupported, "unsupported encoding {other:?}")),
        }
    }

    fn min() -> Self;

    fn max() -> Self;
}

impl SimdEncodable for i64 {
    fn encode_def_levels(
        buffer: &mut Vec<u8>,
        slice: &[Self],
        column_top: usize,
        compute_stats: bool,
        bloom_hashes: Option<&mut BloomFilterBuilder>,
    ) -> std::io::Result<DefLevelResult<Self>> {
        encode_i64_def_levels(buffer, slice, column_top, compute_stats, bloom_hashes)
    }

    fn pack_non_null(slice: &[Self], non_null_count: usize, buffer: &mut Vec<u8>) {
        pack_non_null_i64(slice, non_null_count, buffer);
    }

    #[inline(always)]
    fn is_null(&self) -> bool {
        *self == nulls::LONG
    }

    fn encode_delta(slice: &[Self], non_null_count: usize, buffer: &mut Vec<u8>) -> bool {
        if non_null_count == 0 {
            // All-null page: emit the value_count=0 header directly. This is
            // byte-identical to encoding the filtered iterator (which yields
            // nothing) but skips the O(n) scan of the whole slice for non-null
            // values that do not exist.
            encode(std::iter::empty::<i64>(), buffer);
            return true;
        }
        let iterator = slice.iter().filter(|&&x| x != nulls::LONG).copied();
        let iterator = ExactSizedIter::new(iterator, non_null_count);
        encode(iterator, buffer);
        true
    }

    fn min() -> Self {
        i64::MIN
    }

    fn max() -> Self {
        i64::MAX
    }
}

impl SimdEncodable for i32 {
    fn encode_def_levels(
        buffer: &mut Vec<u8>,
        slice: &[Self],
        column_top: usize,
        compute_stats: bool,
        bloom_hashes: Option<&mut BloomFilterBuilder>,
    ) -> std::io::Result<DefLevelResult<Self>> {
        encode_i32_def_levels(buffer, slice, column_top, compute_stats, bloom_hashes)
    }

    fn pack_non_null(slice: &[Self], non_null_count: usize, buffer: &mut Vec<u8>) {
        pack_non_null_i32(slice, non_null_count, buffer);
    }

    #[inline(always)]
    fn is_null(&self) -> bool {
        *self == nulls::INT
    }

    fn encode_delta(slice: &[Self], non_null_count: usize, buffer: &mut Vec<u8>) -> bool {
        if non_null_count == 0 {
            // See the i64 impl: byte-identical to the empty filtered iterator,
            // without scanning the all-null slice.
            encode_i32(std::iter::empty::<i64>(), buffer);
            return true;
        }
        let iterator = slice
            .iter()
            .filter(|&&x| x != nulls::INT)
            .map(|&x| x as i64);
        let iterator = ExactSizedIter::new(iterator, non_null_count);
        encode_i32(iterator, buffer);
        true
    }

    fn min() -> Self {
        i32::MIN
    }

    fn max() -> Self {
        i32::MAX
    }
}

impl SimdEncodable for f64 {
    fn encode_def_levels(
        buffer: &mut Vec<u8>,
        slice: &[Self],
        column_top: usize,
        compute_stats: bool,
        bloom_hashes: Option<&mut BloomFilterBuilder>,
    ) -> std::io::Result<DefLevelResult<Self>> {
        encode_f64_def_levels(buffer, slice, column_top, compute_stats, bloom_hashes)
    }

    fn pack_non_null(slice: &[Self], non_null_count: usize, buffer: &mut Vec<u8>) {
        pack_non_null_f64(slice, non_null_count, buffer);
    }

    #[inline(always)]
    fn is_null(&self) -> bool {
        self.is_nan()
    }

    fn encode_byte_stream_split(slice: &[Self], null_count: usize, buffer: &mut Vec<u8>) -> bool {
        crate::parquet_write::encoders::byte_stream_split::encode_nullable_f64(
            slice, null_count, buffer,
        );
        true
    }

    fn min() -> Self {
        f64::MIN
    }

    fn max() -> Self {
        f64::MAX
    }
}

impl SimdEncodable for f32 {
    fn encode_def_levels(
        buffer: &mut Vec<u8>,
        slice: &[Self],
        column_top: usize,
        compute_stats: bool,
        bloom_hashes: Option<&mut BloomFilterBuilder>,
    ) -> std::io::Result<DefLevelResult<Self>> {
        encode_f32_def_levels(buffer, slice, column_top, compute_stats, bloom_hashes)
    }

    fn pack_non_null(slice: &[Self], non_null_count: usize, buffer: &mut Vec<u8>) {
        pack_non_null_f32(slice, non_null_count, buffer);
    }

    #[inline(always)]
    fn is_null(&self) -> bool {
        self.is_nan()
    }

    fn encode_byte_stream_split(slice: &[Self], null_count: usize, buffer: &mut Vec<u8>) -> bool {
        crate::parquet_write::encoders::byte_stream_split::encode_nullable_f32(
            slice, null_count, buffer,
        );
        true
    }

    fn min() -> Self {
        f32::MIN
    }

    fn max() -> Self {
        f32::MAX
    }
}

/// Generic SIMD-optimized page encoder for nullable columns.
pub fn slice_to_page_simd<T: SimdEncodable>(
    slice: &[T],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page> {
    if primitive_type.field_info.repetition != Repetition::Optional {
        return Err(fmt_err!(
            InvalidLayout,
            "nullable SIMD encoder requires Optional repetition, got {:?} for column {}",
            primitive_type.field_info.repetition,
            primitive_type.field_info.name
        ));
    }
    let num_rows = column_top + slice.len();

    let mut buffer = vec![];

    // For V1, write a 4-byte length prefix placeholder
    let def_levels_start = if matches!(options.version, parquet2::write::Version::V1) {
        buffer.extend_from_slice(&[0; 4]);
        4
    } else {
        0
    };

    let result = T::encode_def_levels(
        &mut buffer,
        slice,
        column_top,
        options.write_statistics,
        bloom_hashes,
    )
    .map_err(|e| {
        fmt_err!(
            Io(std::sync::Arc::new(e)),
            "failed to encode definition levels"
        )
    })?;

    // For V1, write the definition levels length
    if matches!(options.version, parquet2::write::Version::V1) {
        let def_levels_len = (buffer.len() - def_levels_start) as i32;
        buffer[0..4].copy_from_slice(&def_levels_len.to_le_bytes());
    }

    let definition_levels_byte_length = buffer.len();

    let buffer = T::encode_data(slice, result.null_count, encoding, buffer)?;

    let statistics = if options.write_statistics {
        Some(build_statistics(
            Some((column_top + result.null_count) as i64),
            MaxMin { max: result.max, min: result.min },
            primitive_type.clone(),
        ))
    } else {
        None
    };

    build_plain_page(
        buffer,
        num_rows,
        column_top + result.null_count,
        definition_levels_byte_length,
        statistics,
        primitive_type,
        options,
        encoding,
        false,
    )
    .map(Page::Data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::error::ParquetErrorReason;
    use crate::parquet_write::schema::column_type_to_parquet_type;
    use parquet2::compression::CompressionOptions;
    use parquet2::page::DataPageHeader;
    use parquet2::schema::types::{ParquetType, PrimitiveType};
    use parquet2::write::Version;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};

    fn write_options() -> WriteOptions {
        WriteOptions {
            write_statistics: true,
            version: Version::V2,
            compression: CompressionOptions::Uncompressed,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
        }
    }

    fn optional_type_for(tag: ColumnTypeTag) -> PrimitiveType {
        let column_type = ColumnType::new(tag, 0);
        let parquet_type =
            column_type_to_parquet_type(0, "col", column_type, false, false).expect("type");
        match parquet_type {
            ParquetType::PrimitiveType(pt) => pt,
            _ => panic!("expected primitive type"),
        }
    }

    fn required_type_for(tag: ColumnTypeTag) -> PrimitiveType {
        let column_type = ColumnType::new(tag, 0);
        let parquet_type =
            column_type_to_parquet_type(0, "col", column_type, true, false).expect("type");
        match parquet_type {
            ParquetType::PrimitiveType(pt) => pt,
            _ => panic!("expected primitive type"),
        }
    }

    fn v2_header(page: &Page) -> (i32, i32, i32) {
        match page {
            Page::Data(d) => match &d.header {
                DataPageHeader::V2(h) => (h.num_values, h.num_nulls, h.encoding.0),
                DataPageHeader::V1(_) => panic!("expected V2 header"),
            },
            _ => panic!("expected data page"),
        }
    }

    #[test]
    fn int_slice_to_page_nullable_plain() {
        use crate::parquet_write::IPv4;
        // IPv4 null sentinel is 0
        let data: Vec<IPv4> = vec![IPv4(1), IPv4(0), IPv4(3)];
        let pt = optional_type_for(ColumnTypeTag::IPv4);
        let page = int_slice_to_page_nullable::<IPv4, i32, true>(
            &data,
            0,
            write_options(),
            pt,
            Encoding::Plain,
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 3);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn int_slice_to_page_nullable_delta() {
        use crate::parquet_write::IPv4;
        let data: Vec<IPv4> = vec![IPv4(1), IPv4(0), IPv4(3)];
        let pt = optional_type_for(ColumnTypeTag::IPv4);
        let page = int_slice_to_page_nullable::<IPv4, i32, true>(
            &data,
            0,
            write_options(),
            pt,
            Encoding::DeltaBinaryPacked,
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 3);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn int_slice_to_page_nullable_unsupported_encoding() {
        use crate::parquet_write::GeoByte;
        let data: Vec<GeoByte> = vec![GeoByte(1)];
        let pt = optional_type_for(ColumnTypeTag::GeoByte);
        let err = int_slice_to_page_nullable::<GeoByte, i32, false>(
            &data,
            0,
            write_options(),
            pt,
            Encoding::RleDictionary,
            None,
        )
        .expect_err("expected error");
        assert!(matches!(err.reason(), ParquetErrorReason::Unsupported));
    }

    #[test]
    fn int_slice_to_page_nullable_no_stats() {
        use crate::parquet_write::GeoByte;
        let data: Vec<GeoByte> = vec![GeoByte(1), GeoByte(2)];
        let pt = optional_type_for(ColumnTypeTag::GeoByte);
        let opts = WriteOptions { write_statistics: false, ..write_options() };
        let page = int_slice_to_page_nullable::<GeoByte, i32, false>(
            &data,
            0,
            opts,
            pt,
            Encoding::Plain,
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 2);
        assert_eq!(num_nulls, 0);
    }

    #[test]
    fn int_slice_to_page_notnull_plain() {
        let data: Vec<i8> = vec![1, 2, 3, 4, 5];
        let pt = required_type_for(ColumnTypeTag::Byte);
        let page = int_slice_to_page_notnull::<i8, i32>(
            &data,
            0,
            write_options(),
            pt,
            Encoding::Plain,
            None,
        )
        .expect("encode");
        let (num_values, _, _) = v2_header(&page);
        assert_eq!(num_values, 5);
    }

    #[test]
    fn int_slice_to_page_notnull_delta() {
        let data: Vec<i8> = vec![1, 2, 3];
        let pt = required_type_for(ColumnTypeTag::Byte);
        let page = int_slice_to_page_notnull::<i8, i32>(
            &data,
            0,
            write_options(),
            pt,
            Encoding::DeltaBinaryPacked,
            None,
        )
        .expect("encode");
        let (num_values, _, _) = v2_header(&page);
        assert_eq!(num_values, 3);
    }

    #[test]
    fn int_slice_to_page_notnull_unsupported_encoding() {
        let data: Vec<i8> = vec![1];
        let pt = required_type_for(ColumnTypeTag::Byte);
        let err = int_slice_to_page_notnull::<i8, i32>(
            &data,
            0,
            write_options(),
            pt,
            Encoding::RleDictionary,
            None,
        )
        .expect_err("expected error");
        assert!(matches!(err.reason(), ParquetErrorReason::Unsupported));
    }

    #[test]
    fn int_slice_to_page_notnull_with_bloom_and_stats() {
        let data: Vec<i8> = vec![1, 2, 3];
        let pt = required_type_for(ColumnTypeTag::Byte);
        let mut bloom = BloomFilterBuilder::new();
        let page = int_slice_to_page_notnull::<i8, i32>(
            &data,
            0,
            write_options(),
            pt,
            Encoding::Plain,
            Some(&mut bloom),
        )
        .expect("encode");
        let (num_values, _, _) = v2_header(&page);
        assert_eq!(num_values, 3);
        assert_eq!(bloom.len(), 3);
    }

    #[test]
    fn int_slice_to_page_notnull_bloom_no_stats() {
        let data: Vec<i8> = vec![1, 2];
        let pt = required_type_for(ColumnTypeTag::Byte);
        let opts = WriteOptions { write_statistics: false, ..write_options() };
        let mut bloom = BloomFilterBuilder::new();
        let page = int_slice_to_page_notnull::<i8, i32>(
            &data,
            0,
            opts,
            pt,
            Encoding::Plain,
            Some(&mut bloom),
        )
        .expect("encode");
        let (num_values, _, _) = v2_header(&page);
        assert_eq!(num_values, 2);
        assert_eq!(bloom.len(), 2);
    }

    #[test]
    fn int_slice_to_page_notnull_no_bloom_no_stats() {
        let data: Vec<i8> = vec![1, 2];
        let pt = required_type_for(ColumnTypeTag::Byte);
        let opts = WriteOptions { write_statistics: false, ..write_options() };
        let page = int_slice_to_page_notnull::<i8, i32>(&data, 0, opts, pt, Encoding::Plain, None)
            .expect("encode");
        let (num_values, _, _) = v2_header(&page);
        assert_eq!(num_values, 2);
    }

    #[test]
    fn int_slice_to_page_notnull_with_column_top() {
        let data: Vec<i8> = vec![1, 2];
        let pt = required_type_for(ColumnTypeTag::Byte);
        let page = int_slice_to_page_notnull::<i8, i32>(
            &data,
            3,
            write_options(),
            pt,
            Encoding::Plain,
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 5);
        assert_eq!(num_nulls, 3);
        let Page::Data(dp) = &page else {
            panic!("expected DataPage");
        };
        let DataPageHeader::V2(hdr) = dp.header() else {
            panic!("expected V2 header");
        };
        let stats = hdr.statistics.as_ref().expect("statistics");
        assert_eq!(stats.null_count, Some(3));
        assert_eq!(stats.min_value.as_deref(), Some(&0i32.to_le_bytes()[..]));
        assert_eq!(stats.max_value.as_deref(), Some(&2i32.to_le_bytes()[..]));
    }

    #[test]
    fn int_slice_to_page_notnull_with_column_top_includes_default_in_bloom() {
        let data: Vec<i8> = vec![10, 20];
        let pt = required_type_for(ColumnTypeTag::Byte);
        let mut bloom = BloomFilterBuilder::new();
        let page = int_slice_to_page_notnull::<i8, i32>(
            &data,
            2,
            write_options(),
            pt,
            Encoding::Plain,
            Some(&mut bloom),
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 4);
        assert_eq!(num_nulls, 2);
        assert!(bloom.contains(&hash_native(0i32)));
        assert!(bloom.contains(&hash_native(10i32)));
        assert!(bloom.contains(&hash_native(20i32)));
    }

    #[test]
    fn slice_to_page_simd_plain_i64() {
        let data: Vec<i64> = vec![1, 2, i64::MIN, 4];
        let pt = optional_type_for(ColumnTypeTag::Long);
        let page = slice_to_page_simd(&data, 0, write_options(), pt, Encoding::Plain, None)
            .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 4);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn slice_to_page_simd_delta_i64() {
        let data: Vec<i64> = vec![1, 2, i64::MIN, 4];
        let pt = optional_type_for(ColumnTypeTag::Long);
        let page = slice_to_page_simd(
            &data,
            0,
            write_options(),
            pt,
            Encoding::DeltaBinaryPacked,
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 4);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn slice_to_page_simd_delta_i32() {
        let data: Vec<i32> = vec![1, 2, i32::MIN, 4];
        let pt = optional_type_for(ColumnTypeTag::Int);
        let page = slice_to_page_simd(
            &data,
            0,
            write_options(),
            pt,
            Encoding::DeltaBinaryPacked,
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 4);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn slice_to_page_simd_delta_f64_unsupported() {
        let data: Vec<f64> = vec![1.0];
        let pt = optional_type_for(ColumnTypeTag::Double);
        let err = slice_to_page_simd(
            &data,
            0,
            write_options(),
            pt,
            Encoding::DeltaBinaryPacked,
            None,
        )
        .expect_err("expected error");
        assert!(matches!(err.reason(), ParquetErrorReason::Unsupported));
    }

    #[test]
    fn slice_to_page_simd_unsupported_encoding() {
        let data: Vec<i64> = vec![1];
        let pt = optional_type_for(ColumnTypeTag::Long);
        let err = slice_to_page_simd(&data, 0, write_options(), pt, Encoding::RleDictionary, None)
            .expect_err("expected error");
        assert!(matches!(err.reason(), ParquetErrorReason::Unsupported));
    }

    #[test]
    fn slice_to_page_simd_no_stats() {
        let data: Vec<i64> = vec![1, 2, 3];
        let pt = optional_type_for(ColumnTypeTag::Long);
        let opts = WriteOptions { write_statistics: false, ..write_options() };
        let page = slice_to_page_simd(&data, 0, opts, pt, Encoding::Plain, None).expect("ok");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 3);
        assert_eq!(num_nulls, 0);
    }

    #[test]
    fn slice_to_page_simd_f32_round_trip() {
        // Exercises f32 SimdEncodable impl including min/max.
        let data: Vec<f32> = vec![1.0, f32::NAN, 3.0, -1.5];
        let pt = optional_type_for(ColumnTypeTag::Float);
        let page = slice_to_page_simd(&data, 0, write_options(), pt, Encoding::Plain, None)
            .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 4);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn slice_to_page_simd_with_column_top() {
        let data: Vec<i64> = vec![1, 2, 3];
        let pt = optional_type_for(ColumnTypeTag::Long);
        let page = slice_to_page_simd(&data, 5, write_options(), pt, Encoding::Plain, None)
            .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 8);
        assert_eq!(num_nulls, 5);
    }

    #[test]
    fn slice_to_page_simd_all_nulls() {
        let data: Vec<i64> = vec![i64::MIN; 5];
        let pt = optional_type_for(ColumnTypeTag::Long);
        let page = slice_to_page_simd(&data, 0, write_options(), pt, Encoding::Plain, None)
            .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&page);
        assert_eq!(num_values, 5);
        assert_eq!(num_nulls, 5);
    }

    #[test]
    fn encode_data_delta_all_null_writes_header() {
        // An all-null DELTA_BINARY_PACKED page (non_null_count == 0) must still
        // carry a self-describing header so the reader can parse it. Regression
        // for the suspended-table fuzz failure: this previously returned an
        // empty buffer that the decoder rejected with "block size must be
        // greater than zero". The full write->read round trip through QuestDB's
        // reader is covered in tests/encode_primitives.rs.
        let slice: Vec<i64> = vec![i64::MIN; 8];
        let buf = <i64 as SimdEncodable>::encode_data(
            &slice,
            slice.len(),
            Encoding::DeltaBinaryPacked,
            vec![],
        )
        .expect("encode delta");
        assert!(!buf.is_empty(), "all-null DELTA page must carry a header");

        // PLAIN, by contrast, legitimately writes an empty values buffer.
        let plain =
            <i64 as SimdEncodable>::encode_data(&slice, slice.len(), Encoding::Plain, vec![])
                .expect("encode plain");
        assert!(plain.is_empty());
    }

    /// The (min, max) of a page's statistics.
    fn page_bounds<T: NativeType>(page: &Page) -> (T, T) {
        let Page::Data(data) = page else {
            panic!("expected data page");
        };
        let stats = data
            .statistics()
            .expect("statistics present")
            .expect("statistics ok");
        let stats = stats
            .as_any()
            .downcast_ref::<PrimitiveStatistics<T>>()
            .expect("primitive statistics");
        (stats.min_value.expect("min"), stats.max_value.expect("max"))
    }

    #[test]
    fn test_float_page_statistics_write_zero_min_negative_and_zero_max_positive() {
        // Values, then the (min, max) parquet.thrift asks for: a zero min as -0.0 and a zero
        // max as +0.0. Without a null the page takes the RLE path, with one the bitpacked path.
        let cases: [(&[f64], (f64, f64)); 4] = [
            (&[0.0, 1.0], (-0.0, 1.0)),
            (&[-1.0, -0.0], (-1.0, 0.0)),
            (&[0.0, -0.0, 0.0], (-0.0, 0.0)),
            (&[0.0], (-0.0, 0.0)),
        ];
        for (values, (min, max)) in cases {
            for with_null in [false, true] {
                let mut doubles = values.to_vec();
                let mut floats: Vec<f32> = values.iter().map(|&v| v as f32).collect();
                if with_null {
                    doubles.push(f64::NAN);
                    floats.push(f32::NAN);
                }

                let page = slice_to_page_simd(
                    &doubles,
                    0,
                    write_options(),
                    optional_type_for(ColumnTypeTag::Double),
                    Encoding::Plain,
                    None,
                )
                .expect("encode DOUBLE");
                let (got_min, got_max) = page_bounds::<f64>(&page);
                assert_eq!(
                    (got_min.to_bits(), got_max.to_bits()),
                    (min.to_bits(), max.to_bits()),
                    "DOUBLE {doubles:?}: got ({got_min:?}, {got_max:?})"
                );

                let page = slice_to_page_simd(
                    &floats,
                    0,
                    write_options(),
                    optional_type_for(ColumnTypeTag::Float),
                    Encoding::Plain,
                    None,
                )
                .expect("encode FLOAT");
                let (got_min, got_max) = page_bounds::<f32>(&page);
                assert_eq!(
                    (got_min.to_bits(), got_max.to_bits()),
                    ((min as f32).to_bits(), (max as f32).to_bits()),
                    "FLOAT {floats:?}: got ({got_min:?}, {got_max:?})"
                );
            }
        }
    }

    #[test]
    fn test_encode_data_byte_stream_split_rejects_all_null_integers() {
        let all_null_i32 = [i32::MIN; 8];
        let err_i32 = <i32 as SimdEncodable>::encode_data(
            &all_null_i32,
            all_null_i32.len(),
            Encoding::ByteStreamSplit,
            vec![],
        );
        assert!(
            err_i32.is_err(),
            "all-NULL i32 must still reject Encoding::ByteStreamSplit"
        );

        let all_null_i64 = [i64::MIN; 8];
        let err_i64 = <i64 as SimdEncodable>::encode_data(
            &all_null_i64,
            all_null_i64.len(),
            Encoding::ByteStreamSplit,
            vec![],
        );
        assert!(
            err_i64.is_err(),
            "all-NULL i64 must still reject Encoding::ByteStreamSplit"
        );

        let all_null_f32 = [f32::NAN; 8];
        let ok_f32 = <f32 as SimdEncodable>::encode_data(
            &all_null_f32,
            all_null_f32.len(),
            Encoding::ByteStreamSplit,
            vec![],
        )
        .expect("all-NULL f32 ByteStreamSplit succeeds");
        assert!(ok_f32.is_empty());

        let all_null_f64 = [f64::NAN; 8];
        let ok_f64 = <f64 as SimdEncodable>::encode_data(
            &all_null_f64,
            all_null_f64.len(),
            Encoding::ByteStreamSplit,
            vec![],
        )
        .expect("all-NULL f64 ByteStreamSplit succeeds");
        assert!(ok_f64.is_empty());
    }
}
