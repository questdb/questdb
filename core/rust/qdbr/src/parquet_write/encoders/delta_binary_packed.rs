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
 ******************************************************************************/

//! Delta-binary-packed encoders for integer families.

use std::fmt::Debug;
use std::sync::{Arc, Mutex};

use parquet2::bloom_filter::{hash_native, BloomFilterBuilder};
use parquet2::encoding::delta_bitpacked;
use parquet2::encoding::Encoding;
use parquet2::page::Page;
use parquet2::schema::types::PrimitiveType;
use parquet2::schema::Repetition;
use parquet2::types::NativeType;

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::encoders::helpers::{
    column_chunk_row_count, lock_bloom_set, page_chunk_views, page_row_windows,
    rows_per_primitive_page, FlatValidity, PageRowWindow, PartitionChunkView,
};
use crate::parquet_write::encoders::numeric::{
    self, build_statistics, SimdEncodable, StatsUpdater,
};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::{Column, TimestampValues};
use crate::parquet_write::util::{build_plain_page, ExactSizedIter, MaxMin};
use crate::parquet_write::Nullable;

/// Encode SIMD-encodable integer types (Int, Long, Date, Timestamp) as
/// DeltaBinaryPacked pages, coalescing small partitions/slices into full pages
/// up to `rows_per_page`.
pub fn encode_simd<T>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>>
where
    T: SimdEncodable + num_traits::AsPrimitive<i64>,
{
    let total_rows = column_chunk_row_count(columns, first_partition_start, last_partition_end);
    if total_rows == 0 {
        return Ok(vec![]);
    }

    let rpp = rows_per_primitive_page(&options, primitive_type.physical_type);
    let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
    let mut bloom = bloom_guard.as_deref_mut();
    let mut pages = Vec::with_capacity(total_rows.div_ceil(rpp));
    for window in page_row_windows(total_rows, rpp) {
        pages.push(simd_segments_to_page::<T>(
            columns,
            first_partition_start,
            last_partition_end,
            window,
            options,
            primitive_type.clone(),
            bloom.as_deref_mut(),
        )?);
    }
    Ok(pages)
}

fn simd_segments_to_page<T>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    window: PageRowWindow,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page>
where
    T: SimdEncodable + num_traits::AsPrimitive<i64>,
{
    if primitive_type.field_info.repetition != Repetition::Optional {
        return Err(fmt_err!(
            InvalidLayout,
            "delta simd encoder requires Optional repetition, got {:?} for column {}",
            primitive_type.field_info.repetition,
            primitive_type.field_info.name
        ));
    }

    // SAFETY: Column data originates from JNI/Java memory-mapped buffers.
    let mut views = unsafe {
        page_chunk_views::<T>(columns, first_partition_start, last_partition_end, window)
    };
    let first = views.next().unwrap();

    match views.next() {
        None => numeric::slice_to_page_simd::<T>(
            first.slice,
            first.adjusted_column_top,
            options,
            primitive_type,
            Encoding::DeltaBinaryPacked,
            bloom_hashes,
        ),
        Some(second) => simd_multi_view_page(
            first,
            std::iter::once(second).chain(views),
            window,
            options,
            primitive_type,
            bloom_hashes,
        ),
    }
}

fn simd_multi_view_page<'a, T>(
    first: PartitionChunkView<'a, T>,
    remaining: impl Iterator<Item = PartitionChunkView<'a, T>>,
    window: PageRowWindow,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    mut bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page>
where
    T: SimdEncodable + num_traits::AsPrimitive<i64>,
{
    let num_rows = window.row_count;
    let views: Vec<PartitionChunkView<'a, T>> = std::iter::once(first).chain(remaining).collect();
    let mut validity = FlatValidity::new();
    validity.reset(num_rows);
    let mut statistics = MaxMin::<T>::new();

    for view in &views {
        for _ in 0..view.adjusted_column_top {
            validity.push_null();
        }
        for &value in view.slice {
            if value.is_null() {
                validity.push_null();
            } else {
                validity.push_present();
                if options.write_statistics {
                    statistics.update(value);
                }
                if let Some(ref mut h) = bloom_hashes {
                    h.insert(hash_native(value));
                }
            }
        }
    }

    let mut buffer = Vec::new();
    let def_levels = validity.encode_def_levels(&mut buffer, options.version)?;
    let null_count = def_levels.null_count;
    let definition_levels_byte_length = def_levels.definition_levels_byte_length;
    let non_null_count = num_rows - null_count;

    encode_delta_iter::<T>(
        views
            .iter()
            .flat_map(|v| v.slice.iter())
            .filter(|v| !v.is_null())
            .map(|&v| v.as_()),
        non_null_count,
        &mut buffer,
    );

    let stats = if options.write_statistics {
        Some(build_statistics(
            Some(null_count as i64),
            statistics,
            primitive_type.clone(),
        ))
    } else {
        None
    };

    build_plain_page(
        buffer,
        num_rows,
        null_count,
        definition_levels_byte_length,
        stats,
        primitive_type,
        options,
        Encoding::DeltaBinaryPacked,
        false,
    )
    .map(Page::Data)
}

#[inline]
fn encode_delta_iter<P>(iter: impl Iterator<Item = i64>, len: usize, buffer: &mut Vec<u8>) {
    if len == 0 {
        if std::mem::size_of::<P>() <= 4 {
            delta_bitpacked::encode_i32(std::iter::empty::<i64>(), buffer);
        } else {
            delta_bitpacked::encode(std::iter::empty::<i64>(), buffer);
        }
        return;
    }
    let exact = ExactSizedIter::new(iter, len);
    if std::mem::size_of::<P>() <= 4 {
        delta_bitpacked::encode_i32(exact, buffer);
    } else {
        delta_bitpacked::encode(exact, buffer);
    }
}

/// Delta-binary-packed encode a designated-timestamp column whose primary
/// data is a 16-byte-strided merge index: `[(i64 ts, i64 rowId); N]`. Used by
/// the QuestDB O3 commit paths to hand the merge index directly to the
/// encoder without an intermediate scatter to a flat `[i64]` vector.
///
/// Invariants (debug-asserted): single column per call, no column top, full
/// row range. Designated timestamps are Required and never have tops.
///
/// The inner page writer is monomorphized over the iterator type, so the
/// per-row loop sees a concrete `slice::Iter<[i64; 2]>::map(...)` and the
/// delta encoder a concrete `Clone`-able iterator with no enum dispatch.
pub fn encode_designated_timestamp_strided(
    columns: &[Column],
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>> {
    debug_assert_eq!(columns.len(), 1);
    let column = &columns[0];
    debug_assert!(column.strided_timestamp_16);
    debug_assert_eq!(column.column_top, 0);

    let slice: &[[i64; 2]] = match column.timestamp_values() {
        TimestampValues::Strided16(s) => s,
        TimestampValues::Contiguous(_) => {
            return Err(fmt_err!(
                InvalidLayout,
                "encode_designated_timestamp_strided called on contiguous column"
            ));
        }
    };

    let rows_per_page = rows_per_primitive_page(&options, primitive_type.physical_type).max(1);
    let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
    let mut bloom = bloom_guard.as_deref_mut();
    let mut pages = Vec::with_capacity(column.row_count.div_ceil(rows_per_page));

    for chunk in slice.chunks(rows_per_page) {
        pages.push(write_delta_i64_page(
            chunk.iter().map(|pair| pair[0]),
            options,
            primitive_type.clone(),
            bloom.as_deref_mut(),
        )?);
    }

    Ok(pages)
}

/// Encode one DeltaBinaryPacked page of Required i64 values. The iterator is
/// consumed twice — once for stats/bloom, once for the delta encoder — so
/// callers pass a `Clone`-able iterator. Both `slice::Iter<i64>::copied` and
/// `slice::Iter<[i64; 2]>::map(non-capturing fn)` satisfy that bound.
#[inline]
fn write_delta_i64_page<I>(
    values: I,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    mut bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page>
where
    I: Clone + ExactSizeIterator<Item = i64>,
{
    if primitive_type.field_info.repetition != Repetition::Required {
        return Err(fmt_err!(
            InvalidLayout,
            "write_delta_i64_page expected Required repetition type"
        ));
    }
    let num_rows = values.len();

    let write_stats = options.write_statistics;
    let need_stats_pass = write_stats || bloom_hashes.is_some();
    let stats = if need_stats_pass {
        if let Some(ref mut h) = bloom_hashes {
            h.reserve(num_rows);
        }
        let mut statistics = MaxMin::<i64>::new();
        for v in values.clone() {
            if write_stats {
                statistics.update(v);
            }
            if let Some(ref mut h) = bloom_hashes {
                h.insert(hash_native(v));
            }
        }
        if write_stats {
            Some(build_statistics(
                Some(0),
                statistics,
                primitive_type.clone(),
            ))
        } else {
            None
        }
    } else {
        None
    };

    let mut buffer = Vec::new();
    delta_bitpacked::encode(values, &mut buffer);

    build_plain_page(
        buffer,
        num_rows,
        0,
        0,
        stats,
        primitive_type,
        options,
        Encoding::DeltaBinaryPacked,
        true,
    )
    .map(Page::Data)
}

/// Encode notnull integer (Byte, Short, Char) as DeltaBinaryPacked pages,
/// coalescing small partitions/slices into full pages up to `rows_per_page`.
pub fn encode_int_notnull<T, P>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    T: Default + num_traits::AsPrimitive<P> + Debug + 'static,
{
    let total_rows = column_chunk_row_count(columns, first_partition_start, last_partition_end);
    if total_rows == 0 {
        return Ok(vec![]);
    }

    let rpp = rows_per_primitive_page(&options, primitive_type.physical_type);
    let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
    let mut bloom = bloom_guard.as_deref_mut();
    let mut pages = Vec::with_capacity(total_rows.div_ceil(rpp));
    for window in page_row_windows(total_rows, rpp) {
        pages.push(int_notnull_segments_to_page::<T, P>(
            columns,
            first_partition_start,
            last_partition_end,
            window,
            options,
            primitive_type.clone(),
            bloom.as_deref_mut(),
        )?);
    }
    Ok(pages)
}

fn int_notnull_segments_to_page<T, P>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    window: PageRowWindow,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    mut bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    T: Default + num_traits::AsPrimitive<P> + Debug + 'static,
{
    if primitive_type.field_info.repetition != Repetition::Required {
        return Err(fmt_err!(
            InvalidLayout,
            "delta notnull encoder requires Required repetition, got {:?} for column {}",
            primitive_type.field_info.repetition,
            primitive_type.field_info.name
        ));
    }

    // SAFETY: Column data originates from JNI/Java memory-mapped buffers.
    let mut views = unsafe {
        page_chunk_views::<T>(columns, first_partition_start, last_partition_end, window)
    };
    let first = views.next().unwrap();

    match views.next() {
        None => numeric::int_slice_to_page_notnull::<T, P>(
            first.slice,
            first.adjusted_column_top,
            options,
            primitive_type,
            Encoding::DeltaBinaryPacked,
            bloom_hashes,
        ),
        Some(second) => {
            let num_rows = window.row_count;
            let views: Vec<PartitionChunkView<'_, T>> = std::iter::once(first)
                .chain(std::iter::once(second))
                .chain(views)
                .collect();
            let default_val: P = T::default().as_();
            let mut statistics = MaxMin::<P>::new();
            let mut column_top = 0usize;
            for view in &views {
                column_top += view.adjusted_column_top;
                for value in view.slice {
                    let pv: P = value.as_();
                    if options.write_statistics {
                        statistics.update(pv);
                    }
                    if let Some(ref mut h) = bloom_hashes {
                        h.insert(hash_native(pv));
                    }
                }
            }
            if column_top > 0 {
                if options.write_statistics {
                    statistics.update(default_val);
                }
                if let Some(ref mut h) = bloom_hashes {
                    h.insert(hash_native(default_val));
                }
            }
            let default_i64: i64 = default_val.as_();
            let mut buffer = Vec::new();
            encode_delta_iter::<P>(
                views.iter().flat_map(|view| {
                    std::iter::repeat_n(default_i64, view.adjusted_column_top).chain(
                        view.slice.iter().map(|value| {
                            let pv: P = value.as_();
                            pv.as_()
                        }),
                    )
                }),
                num_rows,
                &mut buffer,
            );
            let stats = if options.write_statistics {
                Some(build_statistics(
                    Some(column_top as i64),
                    statistics,
                    primitive_type.clone(),
                ))
            } else {
                None
            };
            build_plain_page(
                buffer,
                num_rows,
                column_top,
                0,
                stats,
                primitive_type,
                options,
                Encoding::DeltaBinaryPacked,
                true,
            )
            .map(Page::Data)
        }
    }
}

/// Encode nullable integer (IPv4, GeoByte/Short/Int/Long) as DeltaBinaryPacked
/// pages, coalescing small partitions/slices into full pages up to `rows_per_page`.
pub fn encode_int_nullable<T, P, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    T: Nullable + num_traits::AsPrimitive<P> + Debug + 'static,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    let total_rows = column_chunk_row_count(columns, first_partition_start, last_partition_end);
    if total_rows == 0 {
        return Ok(vec![]);
    }

    let rpp = rows_per_primitive_page(&options, primitive_type.physical_type);
    let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
    let mut bloom = bloom_guard.as_deref_mut();
    let mut pages = Vec::with_capacity(total_rows.div_ceil(rpp));
    for window in page_row_windows(total_rows, rpp) {
        pages.push(int_nullable_segments_to_page::<T, P, UNSIGNED_STATS>(
            columns,
            first_partition_start,
            last_partition_end,
            window,
            options,
            primitive_type.clone(),
            bloom.as_deref_mut(),
        )?);
    }
    Ok(pages)
}

fn int_nullable_segments_to_page<T, P, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    window: PageRowWindow,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    mut bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    T: Nullable + num_traits::AsPrimitive<P> + Debug + 'static,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    if primitive_type.field_info.repetition != Repetition::Optional {
        return Err(fmt_err!(
            InvalidLayout,
            "delta nullable encoder requires Optional repetition, got {:?} for column {}",
            primitive_type.field_info.repetition,
            primitive_type.field_info.name
        ));
    }

    // SAFETY: Column data originates from JNI/Java memory-mapped buffers.
    let mut views = unsafe {
        page_chunk_views::<T>(columns, first_partition_start, last_partition_end, window)
    };
    let first = views.next().unwrap();

    match views.next() {
        None => numeric::int_slice_to_page_nullable::<T, P, UNSIGNED_STATS>(
            first.slice,
            first.adjusted_column_top,
            options,
            primitive_type,
            Encoding::DeltaBinaryPacked,
            bloom_hashes,
        ),
        Some(second) => {
            let num_rows = window.row_count;
            let views: Vec<PartitionChunkView<'_, T>> = std::iter::once(first)
                .chain(std::iter::once(second))
                .chain(views)
                .collect();
            let mut validity = FlatValidity::new();
            validity.reset(num_rows);
            let mut statistics = MaxMin::<P>::new();
            for view in &views {
                for _ in 0..view.adjusted_column_top {
                    validity.push_null();
                }
                for &value in view.slice {
                    if value.is_null() {
                        validity.push_null();
                    } else {
                        validity.push_present();
                        let pv: P = value.as_();
                        if options.write_statistics {
                            statistics.update_stats(pv);
                        }
                        if let Some(ref mut h) = bloom_hashes {
                            h.insert(hash_native(pv));
                        }
                    }
                }
            }
            let mut buffer = Vec::new();
            let def_levels = validity.encode_def_levels(&mut buffer, options.version)?;
            let null_count = def_levels.null_count;
            let definition_levels_byte_length = def_levels.definition_levels_byte_length;
            let non_null_count = num_rows - null_count;
            encode_delta_iter::<P>(
                views
                    .iter()
                    .flat_map(|v| v.slice.iter())
                    .filter(|v| !v.is_null())
                    .map(|value| {
                        let pv: P = value.as_();
                        pv.as_()
                    }),
                non_null_count,
                &mut buffer,
            );
            let stats = if options.write_statistics {
                Some(build_statistics(
                    Some(null_count as i64),
                    statistics,
                    primitive_type.clone(),
                ))
            } else {
                None
            };
            build_plain_page(
                buffer,
                num_rows,
                null_count,
                definition_levels_byte_length,
                stats,
                primitive_type,
                options,
                Encoding::DeltaBinaryPacked,
                false,
            )
            .map(Page::Data)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::schema::column_type_to_parquet_type;
    use crate::parquet_write::tests::make_column_with_top;
    use parquet2::compression::CompressionOptions;
    use parquet2::page::DataPageHeader;
    use parquet2::schema::types::ParquetType;
    use parquet2::statistics::PrimitiveStatistics;
    use parquet2::write::Version;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};
    use std::sync::{Arc, Mutex};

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

    fn primitive_type_for(tag: ColumnTypeTag) -> PrimitiveType {
        let column_type = ColumnType::new(tag, 0);
        match column_type_to_parquet_type(0, "col", column_type, false, false).expect("type") {
            ParquetType::PrimitiveType(pt) => pt,
            _ => panic!("expected primitive type for {:?}", tag),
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

    // ----- encode_simd: Int / Long -----

    #[test]
    fn encode_simd_int_delta_round_trip() {
        let data: Vec<i32> = (0..100i32).collect();
        let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let pages =
            encode_simd::<i32>(&[col], 0, data.len(), &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 100);
        assert_eq!(num_nulls, 0);
        // DELTA_BINARY_PACKED = 5
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_simd_long_delta_round_trip() {
        let data: Vec<i64> = (0..100i64).collect();
        let col = make_column_with_top("col", ColumnTypeTag::Long, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Long);
        let pages =
            encode_simd::<i64>(&[col], 0, data.len(), &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (_, _, enc) = v2_header(&pages[0]);
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_simd_long_descending_sequence() {
        // Strictly descending values exercise the negative-delta path.
        let data: Vec<i64> = (0..100i64).rev().collect();
        let col = make_column_with_top("col", ColumnTypeTag::Long, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Long);
        let pages =
            encode_simd::<i64>(&[col], 0, data.len(), &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, _, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 100);
    }

    #[test]
    fn encode_simd_multi_partition_delta_coalesces_pages() {
        // 4 small partitions × 25 rows i64 coalesce into 1 delta page under default page size,
        // and split across multiple pages when data_page_size is tight.
        let parts: Vec<Vec<i64>> = (0..4)
            .map(|p| ((p * 25)..(p * 25 + 25)).collect())
            .collect();
        let columns: Vec<Column> = parts
            .iter()
            .map(|d| make_column_with_top("col", ColumnTypeTag::Long, d, 0, 0))
            .collect();
        let pt = primitive_type_for(ColumnTypeTag::Long);
        let pages =
            encode_simd::<i64>(&columns, 0, 25, &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 100);
        assert_eq!(num_nulls, 0);
        assert_eq!(enc, 5);

        let tight_opts = WriteOptions { data_page_size: Some(256), ..write_options() };
        let split_pages =
            encode_simd::<i64>(&columns, 0, 25, &pt, tight_opts, None).expect("encode split");
        assert!(split_pages.len() >= 2, "tight data_page_size should split");
        let total: i32 = split_pages
            .iter()
            .map(|p| {
                let (nv, _, enc) = v2_header(p);
                assert_eq!(enc, 5);
                nv
            })
            .sum();
        assert_eq!(total, 100);
    }

    // ----- encode_int_nullable: Byte / Short / Char -----
    // Byte/Short/Char carry no in-band null sentinel but use Optional repetition
    // so column-top rows can be marked NULL via def-level=0. Production dispatch
    // routes these tags to encode_int_nullable; the data values themselves never
    // report null. See parquet_write/schema.rs and parquet_write/encode.rs.

    #[test]
    fn encode_int_notnull_byte_delta() {
        let data: Vec<i8> = (-50..50i8).collect();
        let col = make_column_with_top("col", ColumnTypeTag::Byte, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Byte);
        let pages = encode_int_nullable::<i8, i32, false>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 100);
        assert_eq!(num_nulls, 0);
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_int_notnull_short_delta() {
        let data: Vec<i16> = (0..100i16).collect();
        let col = make_column_with_top("col", ColumnTypeTag::Short, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Short);
        let pages = encode_int_nullable::<i16, i32, false>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, _, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 100);
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_int_notnull_char_delta() {
        let data: Vec<u16> = (0..100u16).collect();
        let col = make_column_with_top("col", ColumnTypeTag::Char, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Char);
        let pages = encode_int_nullable::<u16, i32, true>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, _, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 100);
        assert_eq!(enc, 5);
    }

    // ----- encode_int_nullable: IPv4 / Geo* (currently uncovered) -----

    #[test]
    fn encode_int_nullable_ipv4_delta() {
        let data: Vec<i32> = vec![1, 2, 3, 0 /* null */, 4, 5];
        let col = make_column_with_top("col", ColumnTypeTag::IPv4, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::IPv4);
        let pages = encode_int_nullable::<crate::parquet_write::IPv4, i32, true>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 6);
        assert_eq!(num_nulls, 1);
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_int_nullable_geobyte_delta() {
        let data: Vec<i8> = vec![1, 2, -1 /* null */, 3];
        let col = make_column_with_top("col", ColumnTypeTag::GeoByte, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::GeoByte);
        let pages = encode_int_nullable::<crate::parquet_write::GeoByte, i32, false>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 4);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn encode_int_nullable_geoshort_delta() {
        let data: Vec<i16> = vec![100, 200, -1, 300];
        let col = make_column_with_top("col", ColumnTypeTag::GeoShort, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::GeoShort);
        let pages = encode_int_nullable::<crate::parquet_write::GeoShort, i32, false>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 4);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn encode_int_nullable_geoint_delta() {
        let data: Vec<i32> = vec![1000, 2000, -1, 3000, 4000];
        let col = make_column_with_top("col", ColumnTypeTag::GeoInt, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::GeoInt);
        let pages = encode_int_nullable::<crate::parquet_write::GeoInt, i32, false>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 5);
        assert_eq!(num_nulls, 1);
    }

    #[test]
    fn encode_int_nullable_geolong_delta() {
        let data: Vec<i64> = vec![10_000, 20_000, -1, 30_000];
        let col = make_column_with_top("col", ColumnTypeTag::GeoLong, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::GeoLong);
        let pages = encode_int_nullable::<crate::parquet_write::GeoLong, i64, false>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 4);
        assert_eq!(num_nulls, 1);
    }

    // ----- column-top, empty, all-nulls edge cases -----

    #[test]
    fn encode_simd_int_with_column_top() {
        let data: Vec<i32> = (0..100).collect();
        let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 50, 0);
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let pages = encode_simd::<i32>(&[col], 0, 150, &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 150);
        assert_eq!(num_nulls, 50, "column top rows should appear as nulls");
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_simd_empty_partition_yields_zero_pages() {
        let data: Vec<i32> = vec![];
        let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let pages = encode_simd::<i32>(&[col], 0, 0, &pt, write_options(), None).expect("encode");
        assert!(pages.is_empty());
    }

    #[test]
    fn encode_simd_all_nulls_partition() {
        let data: Vec<i32> = vec![i32::MIN; 50];
        let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let pages = encode_simd::<i32>(&[col], 0, 50, &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 50);
        assert_eq!(num_nulls, 50);
    }

    #[test]
    fn encode_simd_single_value_repeated() {
        let data: Vec<i32> = vec![42; 100];
        let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let pages =
            encode_simd::<i32>(&[col], 0, data.len(), &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 100);
        assert_eq!(num_nulls, 0);
    }

    // ----- statistics verification -----

    fn page_i32_min_max(page: &Page) -> (i32, i32) {
        match page {
            Page::Data(d) => {
                let arc = d.statistics().expect("statistics present").expect("ok");
                let stats = arc
                    .as_any()
                    .downcast_ref::<PrimitiveStatistics<i32>>()
                    .expect("PrimitiveStatistics<i32>");
                (stats.min_value.unwrap(), stats.max_value.unwrap())
            }
            _ => panic!("expected data page"),
        }
    }

    fn page_i64_min_max(page: &Page) -> (i64, i64) {
        match page {
            Page::Data(d) => {
                let arc = d.statistics().expect("statistics present").expect("ok");
                let stats = arc
                    .as_any()
                    .downcast_ref::<PrimitiveStatistics<i64>>()
                    .expect("PrimitiveStatistics<i64>");
                (stats.min_value.unwrap(), stats.max_value.unwrap())
            }
            _ => panic!("expected data page"),
        }
    }

    #[test]
    fn encode_simd_int_page_stats() {
        let data: Vec<i32> = vec![500, 100, 300, 200, 400];
        let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let pages =
            encode_simd::<i32>(&[col], 0, data.len(), &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (min, max) = page_i32_min_max(&pages[0]);
        assert_eq!((min, max), (100, 500));
    }

    #[test]
    fn encode_simd_long_page_stats() {
        let data: Vec<i64> = vec![500, 100, 300, 200, 400];
        let col = make_column_with_top("col", ColumnTypeTag::Long, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Long);
        let pages =
            encode_simd::<i64>(&[col], 0, data.len(), &pt, write_options(), None).expect("encode");
        let (min, max) = page_i64_min_max(&pages[0]);
        assert_eq!((min, max), (100, 500));
    }

    // ----- bloom filter -----

    #[test]
    fn encode_simd_int_bloom_hashes() {
        let data: Vec<i32> = vec![10, 20, 30, 40, 50, 60];
        let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let bloom = Arc::new(Mutex::new(BloomFilterBuilder::new()));
        let _ = encode_simd::<i32>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            Some(bloom.clone()),
        )
        .expect("encode");
        let set = bloom.lock().expect("lock");
        assert_eq!(set.len(), 6);
    }

    // ----- multi-partition coalescing (M5) -----

    #[test]
    fn encode_simd_multi_partition_null_counts() {
        // Small partitions coalesce into one DELTA page (up to rows_per_page).
        let parts: Vec<Vec<i32>> = vec![
            vec![1, 2, 3, 4, 5],                      // 0 nulls
            vec![1, i32::MIN, 2, i32::MIN, 3],        // 2 nulls
            vec![i32::MIN, i32::MIN, i32::MIN, 1, 2], // 3 nulls
        ];
        let columns: Vec<Column> = parts
            .iter()
            .map(|d| make_column_with_top("col", ColumnTypeTag::Int, d, 0, 0))
            .collect();
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let pages = encode_simd::<i32>(&columns, 0, 5, &pt, write_options(), None).expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 15);
        assert_eq!(nulls, 5);
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_simd_coalesces_500_small_partitions_into_one_compact_delta_page() {
        // Mirrors new-pqwrite.md M5: 500 small hourly partitions of 12 rows each = 6,000 rows.
        let parts: Vec<Vec<i32>> = (0..500)
            .map(|p| (0..12).map(|r| (p * 12 + r) * 3).collect())
            .collect();
        let columns: Vec<Column> = parts
            .iter()
            .map(|d| make_column_with_top("col", ColumnTypeTag::Int, d, 0, 0))
            .collect();
        let pt = primitive_type_for(ColumnTypeTag::Int);
        let bloom = Arc::new(Mutex::new(BloomFilterBuilder::new()));
        let pages = encode_simd::<i32>(&columns, 0, 12, &pt, write_options(), Some(bloom.clone()))
            .expect("encode");
        assert_eq!(
            pages.len(),
            1,
            "500 small partitions must coalesce into 1 DELTA page"
        );
        let (num_values, num_nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 6_000);
        assert_eq!(num_nulls, 0);
        assert_eq!(enc, 5);
        if let Page::Data(d) = &pages[0] {
            // Constant delta (3) across 6,000 rows compresses to < 1 KiB (was > 24 KiB with 500 pages!).
            assert!(
                d.buffer.len() < 1024,
                "coalesced DELTA page should be compact, got {} bytes",
                d.buffer.len()
            );
        }
        assert_eq!(bloom.lock().unwrap().len(), 6_000);
    }

    // ----- notnull: column-top, multi-partition -----

    #[test]
    fn encode_int_notnull_byte_with_column_top() {
        let data: Vec<i8> = vec![5, 6, 7];
        let col = make_column_with_top("col", ColumnTypeTag::Byte, &data, 4, 0);
        let pt = primitive_type_for(ColumnTypeTag::Byte);
        let pages = encode_int_nullable::<i8, i32, false>(&[col], 0, 7, &pt, write_options(), None)
            .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 7);
        // Column-top rows are encoded as parquet NULL (def-level=0) under the
        // nullable path; data values never report null for Byte.
        assert_eq!(num_nulls, 4);
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_int_notnull_short_multi_partition() {
        let parts: Vec<Vec<i16>> = vec![vec![10, 20, 30], vec![40, 50, 60]];
        let columns: Vec<Column> = parts
            .iter()
            .map(|d| make_column_with_top("col", ColumnTypeTag::Short, d, 0, 0))
            .collect();
        let pt = primitive_type_for(ColumnTypeTag::Short);
        let pages =
            encode_int_nullable::<i16, i32, false>(&columns, 0, 3, &pt, write_options(), None)
                .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 6);
        assert_eq!(num_nulls, 0);
        assert_eq!(enc, 5);
    }

    // ----- nullable: all-nulls, column-top, multi-partition -----

    #[test]
    fn encode_int_nullable_ipv4_all_nulls() {
        let data: Vec<i32> = vec![0; 10]; // IPv4 null sentinel is 0
        let col = make_column_with_top("col", ColumnTypeTag::IPv4, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::IPv4);
        let pages = encode_int_nullable::<crate::parquet_write::IPv4, i32, true>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 10);
        assert_eq!(num_nulls, 10);
    }

    #[test]
    fn encode_int_nullable_ipv4_with_column_top() {
        let data: Vec<i32> = vec![1, 2, 3];
        let col = make_column_with_top("col", ColumnTypeTag::IPv4, &data, 5, 0);
        let pt = primitive_type_for(ColumnTypeTag::IPv4);
        let pages = encode_int_nullable::<crate::parquet_write::IPv4, i32, true>(
            &[col],
            0,
            8, // 5 column-top + 3 data
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 8);
        assert_eq!(num_nulls, 5, "column top rows should appear as nulls");
    }

    #[test]
    fn encode_int_nullable_multi_partition_null_counts() {
        // Small partitions coalesce into one DELTA page with combined null count.
        let parts: Vec<Vec<i32>> = vec![
            vec![1, 0, 3],    // 1 null (0 is IPv4 null)
            vec![0, 0, 0],    // 3 nulls
            vec![10, 20, 30], // 0 nulls
        ];
        let columns: Vec<Column> = parts
            .iter()
            .map(|d| make_column_with_top("col", ColumnTypeTag::IPv4, d, 0, 0))
            .collect();
        let pt = primitive_type_for(ColumnTypeTag::IPv4);
        let pages = encode_int_nullable::<crate::parquet_write::IPv4, i32, true>(
            &columns,
            0,
            3,
            &pt,
            write_options(),
            None,
        )
        .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, nulls, enc) = v2_header(&pages[0]);
        assert_eq!(num_values, 9);
        assert_eq!(nulls, 4);
        assert_eq!(enc, 5);
    }

    #[test]
    fn encode_int_nullable_geobyte_bloom_filter() {
        let data: Vec<i8> = vec![10, 20, -1, 30];
        let col = make_column_with_top("col", ColumnTypeTag::GeoByte, &data, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::GeoByte);
        let bloom = Arc::new(Mutex::new(BloomFilterBuilder::new()));
        let _ = encode_int_nullable::<crate::parquet_write::GeoByte, i32, false>(
            &[col],
            0,
            data.len(),
            &pt,
            write_options(),
            Some(bloom.clone()),
        )
        .expect("encode");
        let set = bloom.lock().expect("lock");
        // 3 non-null values should produce 3 bloom hashes
        assert_eq!(set.len(), 3);
    }

    #[test]
    fn encode_int_notnull_multi_partition_column_top_includes_default_in_stats_and_bloom() {
        let mut pt = primitive_type_for(ColumnTypeTag::Byte);
        pt.field_info.repetition = parquet2::schema::Repetition::Required;
        let part0: Vec<i8> = vec![5, 6];
        let part1: Vec<i8> = vec![7, 8];
        let mut col0 = make_column_with_top("col", ColumnTypeTag::Byte, &part0, 2, 0);
        col0.row_count = 2 + part0.len();
        let columns = vec![
            col0,
            make_column_with_top("col", ColumnTypeTag::Byte, &part1, 0, 0),
        ];
        let bloom = Arc::new(Mutex::new(BloomFilterBuilder::new()));
        let pages = encode_int_notnull::<i8, i32>(
            &columns,
            0,
            2,
            &pt,
            write_options(),
            Some(bloom.clone()),
        )
        .expect("encode");
        assert_eq!(pages.len(), 1);
        let (num_values, num_nulls, _) = v2_header(&pages[0]);
        assert_eq!(num_values, 6);
        assert_eq!(num_nulls, 2);
        let Page::Data(dp) = &pages[0] else {
            panic!("expected DataPage");
        };
        let parquet2::page::DataPageHeader::V2(hdr) = dp.header() else {
            panic!("expected V2 header");
        };
        let stats = hdr.statistics.as_ref().expect("statistics");
        assert_eq!(stats.null_count, Some(2));
        assert_eq!(stats.min_value.as_deref(), Some(&0i32.to_le_bytes()[..]));
        assert_eq!(stats.max_value.as_deref(), Some(&8i32.to_le_bytes()[..]));

        let set = bloom.lock().expect("lock");
        assert!(set.contains(&hash_native(0i32)));
        assert!(set.contains(&hash_native(5i32)));
        assert!(set.contains(&hash_native(8i32)));
    }
}
