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

//! Top-level dispatch for the writer-side encoders.
//!
//! Mirrors `parquet_read/decode.rs` by splitting per physical type into
//! focused dispatch functions. Each function matches `(encoding, column_tag)`
//! and constructs the right concrete encoder from `encoders::*`.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use parquet2::encoding::Encoding;
use parquet2::page::Page;
use parquet2::schema::types::{ParquetType, PhysicalType, PrimitiveType};
use parquet2::schema::Repetition;

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::array;
use crate::parquet_write::decimal::{
    Decimal128, Decimal16, Decimal256, Decimal32, Decimal64, Decimal8,
};
use crate::parquet_write::encoders::{
    adaptive, byte_stream_split, delta_binary_packed, delta_length_array,
    helpers::column_chunk_row_count, plain, rle_dictionary, symbol,
};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::Column;
use crate::parquet_write::util::transmute_slice;
use crate::parquet_write::{GeoByte, GeoInt, GeoLong, GeoShort, IPv4};
use qdb_core::col_type::ColumnTypeTag;

/// Encode a column chunk into Parquet pages, dispatching by physical type.
///
/// `columns` carries one Column per partition (length 1 for single-partition
/// row groups, N for multi-partition). Encoder families may emit one or more
/// data pages for the selected logical chunk depending on `data_page_size`;
/// dictionary paths still prepend a single dict page per chunk.
#[allow(clippy::too_many_arguments)]
pub fn encode_column_chunk(
    encoding: Encoding,
    parquet_type: &ParquetType,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    encode_column_chunk_checking_ascii(
        encoding,
        parquet_type,
        columns,
        first_partition_start,
        last_partition_end,
        options,
        bloom_set,
        false,
    )
    .map(|(pages, _)| pages)
}

/// [`encode_column_chunk`] that, with `check_ascii`, also returns whether the chunk is VARCHAR
/// and the bytes of every value it encoded are ASCII. Without `check_ascii` the VARCHAR encoders
/// check no byte and the flag is `false`: only a writer that keeps the flags pays for the check.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_column_chunk_checking_ascii(
    encoding: Encoding,
    parquet_type: &ParquetType,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    check_ascii: bool,
) -> ParquetResult<(Vec<Page>, bool)> {
    encode_column_chunk_inner(
        encoding,
        parquet_type,
        columns,
        first_partition_start,
        last_partition_end,
        options,
        bloom_set,
        check_ascii,
        false,
    )
}

/// [`encode_column_chunk_checking_ascii`] with optional whole-row-group adaptive
/// `RleDictionary` selection for columns using default encoding.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_column_chunk_adaptive_checking_ascii(
    encoding: Encoding,
    parquet_type: &ParquetType,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    check_ascii: bool,
    adaptive: bool,
) -> ParquetResult<(Vec<Page>, bool)> {
    encode_column_chunk_inner(
        encoding,
        parquet_type,
        columns,
        first_partition_start,
        last_partition_end,
        options,
        bloom_set,
        check_ascii,
        adaptive,
    )
}

#[allow(clippy::too_many_arguments)]
fn encode_column_chunk_inner(
    encoding: Encoding,
    parquet_type: &ParquetType,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    check_ascii: bool,
    adaptive: bool,
) -> ParquetResult<(Vec<Page>, bool)> {
    if columns.is_empty() {
        return Err(fmt_err!(
            InvalidLayout,
            "encode_column_chunk: columns slice cannot be empty"
        ));
    }

    let column_tag = columns[0].data_type.tag();

    let mut encoding = encoding;

    if adaptive {
        if let ParquetType::PrimitiveType(pt) = parquet_type {
            let total_rows =
                column_chunk_row_count(columns, first_partition_start, last_partition_end);
            if total_rows >= rle_dictionary::ADAPTIVE_MIN_ROWS {
                let limits = rle_dictionary::AdaptiveDictLimits::for_column(column_tag, total_rows);
                if let Some(result) = try_encode_adaptive_dict(
                    pt,
                    column_tag,
                    columns,
                    first_partition_start,
                    last_partition_end,
                    options,
                    bloom_set.clone(),
                    check_ascii,
                    limits,
                )? {
                    return Ok(result);
                }
                if let Some(selected) = adaptive::select_non_dict_encoding(
                    pt,
                    column_tag,
                    columns,
                    first_partition_start,
                    last_partition_end,
                    total_rows,
                    options.compression,
                ) {
                    encoding = selected;
                }
            }
        }
    }

    if let ParquetType::PrimitiveType(pt) = parquet_type {
        if pt.physical_type == PhysicalType::ByteArray && column_tag == ColumnTypeTag::Varchar {
            return encode_varchar_dispatch(
                encoding,
                pt,
                columns,
                first_partition_start,
                last_partition_end,
                options,
                bloom_set,
                check_ascii,
            );
        }
    }

    let pages = match parquet_type {
        ParquetType::PrimitiveType(pt) => match pt.physical_type {
            PhysicalType::Boolean => encode_boolean_dispatch(
                encoding,
                pt,
                column_tag,
                columns,
                first_partition_start,
                last_partition_end,
                options,
                bloom_set,
            ),
            PhysicalType::Int32 => encode_int32_dispatch(
                encoding,
                pt,
                column_tag,
                columns,
                first_partition_start,
                last_partition_end,
                options,
                bloom_set,
            ),
            PhysicalType::Int64 => encode_int64_dispatch(
                encoding,
                pt,
                column_tag,
                columns,
                first_partition_start,
                last_partition_end,
                options,
                bloom_set,
            ),
            PhysicalType::Float => encode_float_dispatch(
                encoding,
                pt,
                column_tag,
                columns,
                first_partition_start,
                last_partition_end,
                options,
                bloom_set,
            ),
            PhysicalType::Double => encode_double_dispatch(
                encoding,
                pt,
                column_tag,
                columns,
                first_partition_start,
                last_partition_end,
                options,
                bloom_set,
            ),
            PhysicalType::ByteArray => encode_byte_array_dispatch(
                encoding,
                pt,
                column_tag,
                columns,
                first_partition_start,
                last_partition_end,
                options,
                bloom_set,
            ),
            PhysicalType::FixedLenByteArray(_) => encode_fixed_len_dispatch(
                encoding,
                pt,
                column_tag,
                columns,
                first_partition_start,
                last_partition_end,
                options,
                bloom_set,
            ),
            PhysicalType::Int96 => Err(fmt_err!(
                Unsupported,
                "Int96 encoding not supported on the write path"
            )),
        },
        ParquetType::GroupType { .. } => encode_group_dispatch(
            parquet_type,
            columns,
            first_partition_start,
            last_partition_end,
            options,
            encoding,
        ),
    }?;
    Ok((pages, false))
}

#[allow(clippy::too_many_arguments)]
fn try_encode_adaptive_dict(
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    check_ascii: bool,
    limits: rle_dictionary::AdaptiveDictLimits,
) -> ParquetResult<Option<(Vec<Page>, bool)>> {
    use ColumnTypeTag::*;
    if pt.physical_type == PhysicalType::ByteArray && column_tag == Varchar {
        return rle_dictionary::encode_varchar_adaptive(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
            check_ascii,
            limits,
        );
    }

    let pages = match (pt.physical_type, column_tag) {
        (PhysicalType::Int32, Int) => rle_dictionary::encode_simd_adaptive::<i32, false>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
            limits,
        )?,
        (PhysicalType::Int32, Byte) => {
            if pt.field_info.repetition == Repetition::Required {
                rle_dictionary::encode_int_notnull_adaptive::<i8, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                    limits,
                )?
            } else {
                rle_dictionary::encode_int_nullable_adaptive::<i8, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                    limits,
                )?
            }
        }
        (PhysicalType::Int32, Short) => {
            if pt.field_info.repetition == Repetition::Required {
                rle_dictionary::encode_int_notnull_adaptive::<i16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                    limits,
                )?
            } else {
                rle_dictionary::encode_int_nullable_adaptive::<i16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                    limits,
                )?
            }
        }
        (PhysicalType::Int32, Char) => {
            if pt.field_info.repetition == Repetition::Required {
                rle_dictionary::encode_int_notnull_adaptive::<u16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                    limits,
                )?
            } else {
                rle_dictionary::encode_int_nullable_adaptive::<u16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                    limits,
                )?
            }
        }
        (PhysicalType::Int32, IPv4) => {
            rle_dictionary::encode_int_nullable_adaptive::<crate::parquet_write::IPv4, i32, true>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::Int32, GeoByte) => {
            rle_dictionary::encode_int_nullable_adaptive::<crate::parquet_write::GeoByte, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::Int32, GeoShort) => rle_dictionary::encode_int_nullable_adaptive::<
            crate::parquet_write::GeoShort,
            i32,
            false,
        >(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
            limits,
        )?,
        (PhysicalType::Int32, GeoInt) => {
            rle_dictionary::encode_int_nullable_adaptive::<crate::parquet_write::GeoInt, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::Int64, Long | Date) => rle_dictionary::encode_simd_adaptive::<i64, false>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
            limits,
        )?,
        (PhysicalType::Int64, Timestamp) if !columns[0].designated_timestamp => {
            rle_dictionary::encode_simd_adaptive::<i64, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::Int64, GeoLong) => {
            rle_dictionary::encode_int_nullable_adaptive::<crate::parquet_write::GeoLong, i64, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::Float, Float) => rle_dictionary::encode_simd_adaptive::<f32, false>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
            limits,
        )?,
        (PhysicalType::Double, Double) => rle_dictionary::encode_simd_adaptive::<f64, false>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
            limits,
        )?,
        (PhysicalType::ByteArray, String) => rle_dictionary::encode_string_adaptive(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
            limits,
        )?,
        (PhysicalType::ByteArray, Binary) => rle_dictionary::encode_binary_adaptive(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
            limits,
        )?,
        (PhysicalType::FixedLenByteArray(16), Long128) => {
            rle_dictionary::encode_fixed_len_bytes_adaptive::<16>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                false,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::FixedLenByteArray(16), Uuid) => {
            rle_dictionary::encode_fixed_len_bytes_adaptive::<16>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                true,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::FixedLenByteArray(32), Long256) => {
            rle_dictionary::encode_fixed_len_bytes_adaptive::<32>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                false,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::FixedLenByteArray(1), Decimal8) => {
            rle_dictionary::encode_decimal_adaptive::<crate::parquet_write::decimal::Decimal8>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::FixedLenByteArray(2), Decimal16) => {
            rle_dictionary::encode_decimal_adaptive::<crate::parquet_write::decimal::Decimal16>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::FixedLenByteArray(4), Decimal32) => {
            rle_dictionary::encode_decimal_adaptive::<crate::parquet_write::decimal::Decimal32>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::FixedLenByteArray(8), Decimal64) => {
            rle_dictionary::encode_decimal_adaptive::<crate::parquet_write::decimal::Decimal64>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::FixedLenByteArray(16), Decimal128) => {
            rle_dictionary::encode_decimal_adaptive::<crate::parquet_write::decimal::Decimal128>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        (PhysicalType::FixedLenByteArray(32), Decimal256) => {
            rle_dictionary::encode_decimal_adaptive::<crate::parquet_write::decimal::Decimal256>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
                limits,
            )?
        }
        _ => None,
    };

    Ok(pages.map(|p| (p, false)))
}

fn unsupported(encoding: Encoding, tag: ColumnTypeTag, physical: &str) -> ParquetResult<Vec<Page>> {
    Err(fmt_err!(
        Unsupported,
        "encoding {:?} for column type {:?} on {}",
        encoding,
        tag,
        physical
    ))
}

#[allow(clippy::too_many_arguments)]
fn encode_boolean_dispatch(
    encoding: Encoding,
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    match (encoding, column_tag) {
        // BOOLEAN is written Optional (column-top rows as def-level=0) on the current schema,
        // but legacy files (and update mode preserving their schema) carry Required pages.
        // Route by the schema's repetition so the page layout matches the footer; the notnull
        // encoder writes bit-packed values with no def levels, the nullable one adds def levels.
        (Encoding::Plain, ColumnTypeTag::Boolean) => {
            if pt.field_info.repetition == Repetition::Required {
                plain::encode_boolean(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                plain::encode_boolean_nullable(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        _ => unsupported(encoding, column_tag, "Boolean"),
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_int32_dispatch(
    encoding: Encoding,
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    use ColumnTypeTag::*;
    match (encoding, column_tag) {
        // Plain
        (Encoding::Plain, Int) => plain::encode_simd::<i32>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        // Byte/Short/Char have no in-band null sentinel but need Optional repetition
        // so column-top rows can be marked NULL via def-level=0. The Nullable impls
        // for i8/i16/u16 return false unconditionally, so only column-top rows take
        // the null branch; data values are never reported null. See schema.rs for
        // the matching is_notnull_type narrowing and parquet_write/mod.rs for the
        // Nullable impls.
        //
        // Files written before commit 247cb447cd carry Required repetition for
        // these tags. In update mode the legacy schema is preserved (see
        // ensure_schema_matches_columns), so the encoder dispatch picks
        // encode_int_notnull to match the schema. The matching encoder asserts
        // Required, so the Required branch is only safe when the schema actually
        // says Required.
        (Encoding::Plain, Byte) => {
            if pt.field_info.repetition == Repetition::Required {
                plain::encode_int_notnull::<i8, i32>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                plain::encode_int_nullable::<i8, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::Plain, Short) => {
            if pt.field_info.repetition == Repetition::Required {
                plain::encode_int_notnull::<i16, i32>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                plain::encode_int_nullable::<i16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::Plain, Char) => {
            if pt.field_info.repetition == Repetition::Required {
                plain::encode_int_notnull::<u16, i32>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                plain::encode_int_nullable::<u16, i32, true>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::Plain, IPv4) => {
            plain::encode_int_nullable::<crate::parquet_write::IPv4, i32, true>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::Plain, GeoByte) => {
            plain::encode_int_nullable::<crate::parquet_write::GeoByte, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::Plain, GeoShort) => {
            plain::encode_int_nullable::<crate::parquet_write::GeoShort, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::Plain, GeoInt) => {
            plain::encode_int_nullable::<crate::parquet_write::GeoInt, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }

        // DeltaBinaryPacked
        (Encoding::DeltaBinaryPacked, Int) => delta_binary_packed::encode_simd::<i32>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        // Byte/Short/Char need Optional repetition for column-top NULL preservation;
        // see the Plain arm above for rationale, including the legacy Required
        // schema fallback.
        (Encoding::DeltaBinaryPacked, Byte) => {
            if pt.field_info.repetition == Repetition::Required {
                delta_binary_packed::encode_int_notnull::<i8, i32>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                delta_binary_packed::encode_int_nullable::<i8, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::DeltaBinaryPacked, Short) => {
            if pt.field_info.repetition == Repetition::Required {
                delta_binary_packed::encode_int_notnull::<i16, i32>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                delta_binary_packed::encode_int_nullable::<i16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::DeltaBinaryPacked, Char) => {
            if pt.field_info.repetition == Repetition::Required {
                delta_binary_packed::encode_int_notnull::<u16, i32>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                delta_binary_packed::encode_int_nullable::<u16, i32, true>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::DeltaBinaryPacked, IPv4) => {
            delta_binary_packed::encode_int_nullable::<crate::parquet_write::IPv4, i32, true>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::DeltaBinaryPacked, GeoByte) => {
            delta_binary_packed::encode_int_nullable::<crate::parquet_write::GeoByte, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::DeltaBinaryPacked, GeoShort) => {
            delta_binary_packed::encode_int_nullable::<crate::parquet_write::GeoShort, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::DeltaBinaryPacked, GeoInt) => {
            delta_binary_packed::encode_int_nullable::<crate::parquet_write::GeoInt, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }

        // RleDictionary
        (Encoding::RleDictionary, Int) => rle_dictionary::encode_simd::<i32, false>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        // Byte/Short/Char need Optional repetition for column-top NULL preservation;
        // see the Plain arm above for rationale, including the legacy Required
        // schema fallback.
        (Encoding::RleDictionary, Byte) => {
            if pt.field_info.repetition == Repetition::Required {
                rle_dictionary::encode_int_notnull::<i8, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                rle_dictionary::encode_int_nullable::<i8, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::RleDictionary, Short) => {
            if pt.field_info.repetition == Repetition::Required {
                rle_dictionary::encode_int_notnull::<i16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                rle_dictionary::encode_int_nullable::<i16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::RleDictionary, Char) => {
            if pt.field_info.repetition == Repetition::Required {
                rle_dictionary::encode_int_notnull::<u16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                rle_dictionary::encode_int_nullable::<u16, i32, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::RleDictionary, IPv4) => {
            rle_dictionary::encode_int_nullable::<crate::parquet_write::IPv4, i32, true>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, GeoByte) => {
            rle_dictionary::encode_int_nullable::<crate::parquet_write::GeoByte, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, GeoShort) => {
            rle_dictionary::encode_int_nullable::<crate::parquet_write::GeoShort, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, GeoInt) => {
            rle_dictionary::encode_int_nullable::<crate::parquet_write::GeoInt, i32, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }

        _ => unsupported(encoding, column_tag, "Int32"),
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_int64_dispatch(
    encoding: Encoding,
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    use ColumnTypeTag::*;
    // Designated timestamp columns are NOT NULL — they need the Required
    // (notnull) encoder paths even though their column_tag is `Timestamp`.
    let is_designated_timestamp = column_tag == Timestamp && columns[0].designated_timestamp;

    match (encoding, column_tag) {
        // Plain
        (Encoding::Plain, Long) | (Encoding::Plain, Date) => plain::encode_simd::<i64>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::Plain, Timestamp) => {
            if is_designated_timestamp && columns[0].strided_timestamp_16 {
                // Strided merge-index layout from O3 commit. The encoder
                // monomorphizes its inner page writer per layout, so the
                // per-row loop has no branch on data layout.
                plain::encode_designated_timestamp_strided(columns, pt, options, bloom_set)
            } else if is_designated_timestamp {
                plain::encode_int_notnull::<i64, i64>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                plain::encode_simd::<i64>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::Plain, GeoLong) => {
            plain::encode_int_nullable::<crate::parquet_write::GeoLong, i64, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }

        // DeltaBinaryPacked
        (Encoding::DeltaBinaryPacked, Long) | (Encoding::DeltaBinaryPacked, Date) => {
            delta_binary_packed::encode_simd::<i64>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::DeltaBinaryPacked, Timestamp) => {
            if is_designated_timestamp && columns[0].strided_timestamp_16 {
                delta_binary_packed::encode_designated_timestamp_strided(
                    columns, pt, options, bloom_set,
                )
            } else if is_designated_timestamp {
                delta_binary_packed::encode_int_notnull::<i64, i64>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                delta_binary_packed::encode_simd::<i64>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::DeltaBinaryPacked, GeoLong) => {
            delta_binary_packed::encode_int_nullable::<crate::parquet_write::GeoLong, i64, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }

        // RleDictionary
        (Encoding::RleDictionary, Long) | (Encoding::RleDictionary, Date) => {
            rle_dictionary::encode_simd::<i64, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, Timestamp) => {
            if is_designated_timestamp && columns[0].strided_timestamp_16 {
                rle_dictionary::encode_designated_timestamp_strided(columns, pt, options, bloom_set)
            } else if is_designated_timestamp {
                // Designated timestamps are Required: use the notnull dict path
                // so the data page is built with Required repetition.
                rle_dictionary::encode_int_notnull::<i64, i64, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            } else {
                rle_dictionary::encode_simd::<i64, false>(
                    columns,
                    first_partition_start,
                    last_partition_end,
                    pt,
                    options,
                    bloom_set,
                )
            }
        }
        (Encoding::RleDictionary, GeoLong) => {
            rle_dictionary::encode_int_nullable::<crate::parquet_write::GeoLong, i64, false>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }

        _ => unsupported(encoding, column_tag, "Int64"),
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_float_dispatch(
    encoding: Encoding,
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    use ColumnTypeTag::*;
    match (encoding, column_tag) {
        (Encoding::Plain, Float) => plain::encode_simd::<f32>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::ByteStreamSplit, Float) => byte_stream_split::encode_simd::<f32>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::RleDictionary, Float) => rle_dictionary::encode_simd::<f32, false>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        _ => unsupported(encoding, column_tag, "Float"),
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_double_dispatch(
    encoding: Encoding,
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    use ColumnTypeTag::*;
    match (encoding, column_tag) {
        (Encoding::Plain, Double) => plain::encode_simd::<f64>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::ByteStreamSplit, Double) => byte_stream_split::encode_simd::<f64>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::RleDictionary, Double) => rle_dictionary::encode_simd::<f64, false>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        _ => unsupported(encoding, column_tag, "Double"),
    }
}

/// VARCHAR pages, and with `check_ascii` whether the bytes of every value are ASCII.
#[allow(clippy::too_many_arguments)]
fn encode_varchar_dispatch(
    encoding: Encoding,
    pt: &PrimitiveType,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    check_ascii: bool,
) -> ParquetResult<(Vec<Page>, bool)> {
    let encode = match encoding {
        Encoding::Plain => plain::encode_varchar,
        Encoding::DeltaLengthByteArray => delta_length_array::encode_varchar,
        Encoding::RleDictionary => rle_dictionary::encode_varchar,
        _ => return unsupported(encoding, ColumnTypeTag::Varchar, "ByteArray").map(|p| (p, false)),
    };
    encode(
        columns,
        first_partition_start,
        last_partition_end,
        pt,
        options,
        bloom_set,
        check_ascii,
    )
}

#[allow(clippy::too_many_arguments)]
fn encode_byte_array_dispatch(
    encoding: Encoding,
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    use ColumnTypeTag::*;
    match (encoding, column_tag) {
        // Plain
        (Encoding::Plain, String) => plain::encode_string(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::Plain, Binary) => plain::encode_binary(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),

        // DeltaLengthByteArray
        (Encoding::DeltaLengthByteArray, String) => delta_length_array::encode_string(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::DeltaLengthByteArray, Binary) => delta_length_array::encode_binary(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),

        // RleDictionary
        (Encoding::RleDictionary, Symbol) => symbol::encode(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::RleDictionary, String) => rle_dictionary::encode_string(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),
        (Encoding::RleDictionary, Binary) => rle_dictionary::encode_binary(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            bloom_set,
        ),

        // Raw-array encoding emits Array columns as PhysicalType::ByteArray.
        // Both Plain and DeltaLengthByteArray are accepted by `array_to_raw_page`.
        (Encoding::Plain, Array) | (Encoding::DeltaLengthByteArray, Array) => encode_array_raw(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            encoding,
        ),

        _ => unsupported(encoding, column_tag, "ByteArray"),
    }
}

fn encode_array_raw(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    pt: &PrimitiveType,
    options: WriteOptions,
    encoding: Encoding,
) -> ParquetResult<Vec<Page>> {
    use crate::parquet_write::encoders::helpers::{
        partition_slice_range, rows_per_group_page, PartitionPageSlices,
    };
    let num_partitions = columns.len();
    let rows_per_page = rows_per_group_page(&options, columns[0].data_type)?;
    let mut pages = Vec::new();
    for (part_idx, column) in columns.iter().enumerate() {
        let (chunk_offset, chunk_length) = partition_slice_range(
            part_idx,
            num_partitions,
            column.row_count,
            first_partition_start,
            last_partition_end,
        );
        // SAFETY: JNI-backed, page-aligned, valid `[u8; 16]` aux entries.
        let aux: &[[u8; 16]] = unsafe { transmute_slice(column.secondary_data) };
        for slice in PartitionPageSlices::new(column, chunk_offset, chunk_length, rows_per_page) {
            let page = array::array_to_raw_page(
                &aux[slice.lower_bound..slice.upper_bound],
                column.primary_data,
                slice.adjusted_column_top,
                options,
                pt.clone(),
                encoding,
            )?;
            pages.push(page);
        }
    }
    Ok(pages)
}

#[allow(clippy::too_many_arguments)]
fn encode_fixed_len_dispatch(
    encoding: Encoding,
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    use ColumnTypeTag::*;
    match (encoding, column_tag) {
        // Plain
        (Encoding::Plain, Long128) => plain::encode_fixed_len_bytes::<16>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            false,
            bloom_set,
        ),
        (Encoding::Plain, Uuid) => plain::encode_fixed_len_bytes::<16>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            true,
            bloom_set,
        ),
        (Encoding::Plain, Long256) => plain::encode_fixed_len_bytes::<32>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            false,
            bloom_set,
        ),
        (Encoding::Plain, Decimal8) => {
            plain::encode_decimal::<crate::parquet_write::decimal::Decimal8>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::Plain, Decimal16) => {
            plain::encode_decimal::<crate::parquet_write::decimal::Decimal16>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::Plain, Decimal32) => {
            plain::encode_decimal::<crate::parquet_write::decimal::Decimal32>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::Plain, Decimal64) => {
            plain::encode_decimal::<crate::parquet_write::decimal::Decimal64>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::Plain, Decimal128) => {
            plain::encode_decimal::<crate::parquet_write::decimal::Decimal128>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::Plain, Decimal256) => {
            plain::encode_decimal::<crate::parquet_write::decimal::Decimal256>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }

        // RleDictionary
        (Encoding::RleDictionary, Long128) => rle_dictionary::encode_fixed_len_bytes::<16>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            false,
            bloom_set,
        ),
        (Encoding::RleDictionary, Uuid) => rle_dictionary::encode_fixed_len_bytes::<16>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            true,
            bloom_set,
        ),
        (Encoding::RleDictionary, Long256) => rle_dictionary::encode_fixed_len_bytes::<32>(
            columns,
            first_partition_start,
            last_partition_end,
            pt,
            options,
            false,
            bloom_set,
        ),
        (Encoding::RleDictionary, Decimal8) => {
            rle_dictionary::encode_decimal::<crate::parquet_write::decimal::Decimal8>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, Decimal16) => {
            rle_dictionary::encode_decimal::<crate::parquet_write::decimal::Decimal16>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, Decimal32) => {
            rle_dictionary::encode_decimal::<crate::parquet_write::decimal::Decimal32>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, Decimal64) => {
            rle_dictionary::encode_decimal::<crate::parquet_write::decimal::Decimal64>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, Decimal128) => {
            rle_dictionary::encode_decimal::<crate::parquet_write::decimal::Decimal128>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }
        (Encoding::RleDictionary, Decimal256) => {
            rle_dictionary::encode_decimal::<crate::parquet_write::decimal::Decimal256>(
                columns,
                first_partition_start,
                last_partition_end,
                pt,
                options,
                bloom_set,
            )
        }

        _ => unsupported(encoding, column_tag, "FixedLenByteArray"),
    }
}

fn encode_group_dispatch(
    parquet_type: &ParquetType,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    options: WriteOptions,
    encoding: Encoding,
) -> ParquetResult<Vec<Page>> {
    use crate::parquet_write::encoders::helpers::{
        partition_slice_range, rows_per_group_page, PartitionPageSlices,
    };
    let num_partitions = columns.len();
    let column_tag = columns[0].data_type.tag();
    if column_tag != ColumnTypeTag::Array {
        return Err(fmt_err!(
            InvalidType,
            "encode_column_chunk: unsupported group type {:?}",
            column_tag
        ));
    }

    let primitive_type = match array_primitive_type(parquet_type) {
        Some(t) => t,
        None => {
            return Err(fmt_err!(
                InvalidType,
                "failed to find inner-most type for array column {}",
                columns[0].name
            ))
        }
    };
    let dim = columns[0].data_type.array_dimensionality()? as usize;
    let rows_per_page = rows_per_group_page(&options, columns[0].data_type)?;

    let mut pages = Vec::new();
    for (part_idx, column) in columns.iter().enumerate() {
        let (chunk_offset, chunk_length) = partition_slice_range(
            part_idx,
            num_partitions,
            column.row_count,
            first_partition_start,
            last_partition_end,
        );
        // SAFETY: Data originates from JNI/Java memory-mapped column data, which is
        // page-aligned. The byte content represents valid `[u8; 16]` aux entries.
        let aux: &[[u8; 16]] = unsafe { transmute_slice(column.secondary_data) };
        for slice in PartitionPageSlices::new(column, chunk_offset, chunk_length, rows_per_page) {
            let page = array::array_to_page(
                primitive_type.clone(),
                dim,
                &aux[slice.lower_bound..slice.upper_bound],
                column.primary_data,
                slice.adjusted_column_top,
                options,
                encoding,
            )?;
            pages.push(page);
        }
    }
    Ok(pages)
}

fn array_primitive_type(parquet_type: &ParquetType) -> Option<PrimitiveType> {
    let mut cur_type = parquet_type;
    let mut primitive_type = None;
    loop {
        match cur_type {
            ParquetType::PrimitiveType(t) => {
                primitive_type = Some(t);
                break;
            }
            ParquetType::GroupType { fields, .. } => {
                if fields.len() == 1 {
                    cur_type = &fields[0];
                } else {
                    break;
                }
            }
        }
    }
    primitive_type.cloned()
}

// Mark imports as intentionally available even though they are only used via
// fully-qualified paths above (the unused warnings would otherwise fire).
const _: () = {
    let _ = std::mem::size_of::<Decimal8>();
    let _ = std::mem::size_of::<Decimal16>();
    let _ = std::mem::size_of::<Decimal32>();
    let _ = std::mem::size_of::<Decimal64>();
    let _ = std::mem::size_of::<Decimal128>();
    let _ = std::mem::size_of::<Decimal256>();
    let _ = std::mem::size_of::<IPv4>();
    let _ = std::mem::size_of::<GeoByte>();
    let _ = std::mem::size_of::<GeoShort>();
    let _ = std::mem::size_of::<GeoInt>();
    let _ = std::mem::size_of::<GeoLong>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::schema::column_type_to_parquet_type;
    use crate::parquet_write::tests::make_column_with_top;
    use parquet2::compression::CompressionOptions;
    use parquet2::write::Version;
    use qdb_core::col_type::ColumnType;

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

    /// Build a Column for the given tag with 100 minimal-but-valid rows.
    /// Returns the Column plus a Box owning the underlying Vec, which the
    /// caller must keep alive for the duration of the Column.
    fn build_column(tag: ColumnTypeTag) -> (Column, Box<dyn std::any::Any>) {
        match tag {
            ColumnTypeTag::Boolean => {
                let data: Vec<u8> = (0..100u8).map(|i| i % 2).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Byte => {
                let data: Vec<i8> = (0..100i8).map(|i| i.wrapping_add(1)).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Short => {
                let data: Vec<i16> = (0..100i16).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Char => {
                let data: Vec<u16> = (0..100u16).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Int => {
                let data: Vec<i32> = (0..100i32).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp => {
                let data: Vec<i64> = (0..100i64).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Float => {
                let data: Vec<f32> = (0..100).map(|i| i as f32).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Double => {
                let data: Vec<f64> = (0..100).map(|i| i as f64).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::IPv4 => {
                // Avoid the null sentinel (0).
                let data: Vec<i32> = (1..=100i32).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::GeoByte => {
                let data: Vec<i8> = (0..100i8).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::GeoShort => {
                let data: Vec<i16> = (0..100i16).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::GeoInt => {
                let data: Vec<i32> = (0..100i32).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::GeoLong => {
                let data: Vec<i64> = (0..100i64).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Long128 | ColumnTypeTag::Uuid => {
                let data: Vec<[u8; 16]> = (1u128..=100u128).map(|v| v.to_le_bytes()).collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            ColumnTypeTag::Long256 => {
                let data: Vec<[u8; 32]> = (1u128..=100u128)
                    .map(|v| {
                        let mut x = [0u8; 32];
                        x[..16].copy_from_slice(&v.to_le_bytes());
                        x
                    })
                    .collect();
                let col = make_column_with_top("col", tag, &data, 0, 0);
                (col, Box::new(data))
            }
            _ => panic!("unsupported tag in build_column: {:?}", tag),
        }
    }

    fn build_decimal_column(precision: u8, scale: u8) -> (Column, Box<dyn std::any::Any>) {
        // Use Decimal256 (largest width); it works for any precision/scale.
        let column_type = ColumnType::new_decimal(precision, scale).expect("decimal");
        let data: Vec<Decimal256> = (1..=100i64).map(|v| Decimal256(v, 0, 0, 0)).collect();
        let col = Column::from_raw_data(
            0,
            "col",
            column_type.code(),
            0,
            data.len(),
            data.as_ptr() as *const u8,
            data.len() * std::mem::size_of::<Decimal256>(),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        (col, Box::new(data))
    }

    fn parquet_type_for(tag: ColumnTypeTag) -> ParquetType {
        let column_type = ColumnType::new(tag, 0);
        column_type_to_parquet_type(0, "col", column_type, false, false).expect("type")
    }

    /// Verify the dispatch supports a given (encoding, tag) pair: build a
    /// 100-row column, call `encode_column_chunk`, and assert it returns at
    /// least one page without erroring.
    fn assert_dispatch_supported(encoding: Encoding, tag: ColumnTypeTag) {
        let parquet_type = parquet_type_for(tag);
        let (col, _own) = build_column(tag);
        let pages = encode_column_chunk(
            encoding,
            &parquet_type,
            &[col],
            0,
            100,
            write_options(),
            None,
        )
        .unwrap_or_else(|e| panic!("dispatch ({:?}, {:?}) failed: {:?}", encoding, tag, e));
        assert!(
            !pages.is_empty(),
            "dispatch ({:?}, {:?}) returned no pages",
            encoding,
            tag
        );
    }

    fn assert_dispatch_decimal_supported(encoding: Encoding, precision: u8, scale: u8) {
        let column_type = ColumnType::new_decimal(precision, scale).expect("decimal");
        let parquet_type =
            column_type_to_parquet_type(0, "col", column_type, false, false).expect("type");
        let (col, _own) = build_decimal_column(precision, scale);
        let pages = encode_column_chunk(
            encoding,
            &parquet_type,
            &[col],
            0,
            100,
            write_options(),
            None,
        )
        .unwrap_or_else(|e| {
            panic!(
                "dispatch ({:?}, decimal({}, {})) failed: {:?}",
                encoding, precision, scale, e
            )
        });
        assert!(!pages.is_empty());
    }

    #[test]
    fn encode_column_chunk_dispatch_table() {
        // (encoding, column_tag) pairs the dispatch supports. Each entry
        // exercises one match arm in encode.rs's per-physical-type dispatchers.
        let cases: &[(Encoding, ColumnTypeTag)] = &[
            // Plain
            (Encoding::Plain, ColumnTypeTag::Boolean),
            (Encoding::Plain, ColumnTypeTag::Byte),
            (Encoding::Plain, ColumnTypeTag::Short),
            (Encoding::Plain, ColumnTypeTag::Char),
            (Encoding::Plain, ColumnTypeTag::Int),
            (Encoding::Plain, ColumnTypeTag::Long),
            (Encoding::Plain, ColumnTypeTag::Date),
            (Encoding::Plain, ColumnTypeTag::Timestamp),
            (Encoding::Plain, ColumnTypeTag::Float),
            (Encoding::Plain, ColumnTypeTag::Double),
            (Encoding::Plain, ColumnTypeTag::IPv4),
            (Encoding::Plain, ColumnTypeTag::GeoByte),
            (Encoding::Plain, ColumnTypeTag::GeoShort),
            (Encoding::Plain, ColumnTypeTag::GeoInt),
            (Encoding::Plain, ColumnTypeTag::GeoLong),
            (Encoding::Plain, ColumnTypeTag::Long128),
            (Encoding::Plain, ColumnTypeTag::Uuid),
            (Encoding::Plain, ColumnTypeTag::Long256),
            // DeltaBinaryPacked
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Byte),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Short),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Char),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Int),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Long),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Date),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Timestamp),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::IPv4),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::GeoByte),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::GeoShort),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::GeoInt),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::GeoLong),
            // RleDictionary
            (Encoding::RleDictionary, ColumnTypeTag::Byte),
            (Encoding::RleDictionary, ColumnTypeTag::Short),
            (Encoding::RleDictionary, ColumnTypeTag::Char),
            (Encoding::RleDictionary, ColumnTypeTag::Int),
            (Encoding::RleDictionary, ColumnTypeTag::Long),
            (Encoding::RleDictionary, ColumnTypeTag::Date),
            (Encoding::RleDictionary, ColumnTypeTag::Timestamp),
            (Encoding::RleDictionary, ColumnTypeTag::Float),
            (Encoding::RleDictionary, ColumnTypeTag::Double),
            (Encoding::RleDictionary, ColumnTypeTag::IPv4),
            (Encoding::RleDictionary, ColumnTypeTag::GeoByte),
            (Encoding::RleDictionary, ColumnTypeTag::GeoShort),
            (Encoding::RleDictionary, ColumnTypeTag::GeoInt),
            (Encoding::RleDictionary, ColumnTypeTag::GeoLong),
            (Encoding::RleDictionary, ColumnTypeTag::Long128),
            (Encoding::RleDictionary, ColumnTypeTag::Uuid),
            (Encoding::RleDictionary, ColumnTypeTag::Long256),
        ];
        for &(encoding, tag) in cases {
            assert_dispatch_supported(encoding, tag);
        }

        // Decimal arms (parameterised separately because they need precision/scale).
        for &(precision, scale) in &[(2u8, 0u8), (4, 1), (9, 2), (18, 3), (30, 4), (60, 6)] {
            assert_dispatch_decimal_supported(Encoding::Plain, precision, scale);
            assert_dispatch_decimal_supported(Encoding::RleDictionary, precision, scale);
        }
    }

    #[test]
    fn encode_column_chunk_unsupported_combinations_error() {
        // Combinations that should return Err(Unsupported).
        // For each, build a representative column and verify the dispatch
        // rejects it.
        let cases: &[(Encoding, ColumnTypeTag)] = &[
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Boolean),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Float),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Double),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Long128),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Uuid),
            (Encoding::DeltaBinaryPacked, ColumnTypeTag::Long256),
            (Encoding::RleDictionary, ColumnTypeTag::Boolean),
            (Encoding::DeltaLengthByteArray, ColumnTypeTag::Int),
            (Encoding::DeltaLengthByteArray, ColumnTypeTag::Long),
            (Encoding::DeltaLengthByteArray, ColumnTypeTag::Boolean),
        ];
        for &(encoding, tag) in cases {
            let parquet_type = parquet_type_for(tag);
            let (col, _own) = build_column(tag);
            let result = encode_column_chunk(
                encoding,
                &parquet_type,
                &[col],
                0,
                100,
                write_options(),
                None,
            );
            assert!(
                result.is_err(),
                "expected Err for ({:?}, {:?}) but got Ok",
                encoding,
                tag
            );
        }
    }

    /// Build a 5-row String column whose UTF-16 payload sits in `data_buf`
    /// and whose i64 offsets sit in `offsets`. Returns the column plus boxed
    /// owners that the caller must keep alive for the duration of the column.
    fn build_string_column() -> (Column, Box<dyn std::any::Any>) {
        let strings = ["alpha", "beta", "gamma", "delta", "epsilon"];
        let mut data: Vec<u8> = Vec::new();
        let mut offsets: Vec<i64> = Vec::new();
        for s in strings {
            let utf16: Vec<u16> = s.encode_utf16().collect();
            offsets.push(data.len() as i64);
            data.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
            // SAFETY: contiguous &[u16] reinterpreted as &[u8] for serialisation.
            let bytes: &[u8] = unsafe {
                std::slice::from_raw_parts(
                    utf16.as_ptr() as *const u8,
                    utf16.len() * std::mem::size_of::<u16>(),
                )
            };
            data.extend_from_slice(bytes);
        }
        let col = Column::from_raw_data(
            0,
            "col",
            ColumnType::new(ColumnTypeTag::String, 0).code(),
            0,
            offsets.len(),
            data.as_ptr(),
            data.len(),
            offsets.as_ptr() as *const u8,
            offsets.len() * std::mem::size_of::<i64>(),
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        (col, Box::new((data, offsets)))
    }

    /// Build a 5-row Binary column. Layout matches QuestDB's binary aux/data
    /// pair: an i64 length header followed by raw bytes.
    fn build_binary_column() -> (Column, Box<dyn std::any::Any>) {
        let values: [&[u8]; 5] = [b"abc", b"defgh", b"ij", b"k", b"lmnop"];
        let mut data: Vec<u8> = Vec::new();
        let mut offsets: Vec<i64> = Vec::new();
        for v in values {
            offsets.push(data.len() as i64);
            data.extend_from_slice(&(v.len() as i64).to_le_bytes());
            data.extend_from_slice(v);
        }
        let col = Column::from_raw_data(
            0,
            "col",
            ColumnType::new(ColumnTypeTag::Binary, 0).code(),
            0,
            offsets.len(),
            data.as_ptr(),
            data.len(),
            offsets.as_ptr() as *const u8,
            offsets.len() * std::mem::size_of::<i64>(),
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        (col, Box::new((data, offsets)))
    }

    /// Build a 5-row Varchar column with three inlined entries.
    fn build_varchar_column() -> (Column, Box<dyn std::any::Any>) {
        fn inlined(value: &[u8]) -> [u8; 16] {
            assert!(value.len() <= 9);
            let mut entry = [0u8; 16];
            entry[0] = ((value.len() as u8) << 4) | 0b11;
            entry[1..1 + value.len()].copy_from_slice(value);
            entry
        }
        let aux: Vec<[u8; 16]> = vec![
            inlined(b"hi"),
            inlined(b"world"),
            inlined(b"abcdefghi"),
            inlined(b"q"),
            inlined(b"zz"),
        ];
        let data: Vec<u8> = Vec::new();
        let col = Column::from_raw_data(
            0,
            "col",
            ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
            0,
            aux.len(),
            data.as_ptr(),
            data.len(),
            aux.as_ptr() as *const u8,
            aux.len() * 16,
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        (col, Box::new((data, aux)))
    }

    /// Build a 5-row Symbol column. Symbol columns store i32 keys in
    /// `primary_data`, the symbol char data in `secondary_data`, and the
    /// symbol offsets table in `symbol_offsets`.
    fn build_symbol_column() -> (Column, Box<dyn std::any::Any>) {
        let keys: Vec<i32> = vec![0, 1, 2, 1, 0];
        let mut chars: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = Vec::new();
        for sym in ["foo", "bar", "baz"] {
            let utf16: Vec<u16> = sym.encode_utf16().collect();
            offsets.push(chars.len() as u64);
            chars.extend_from_slice(&(utf16.len() as u32).to_le_bytes());
            // SAFETY: contiguous &[u16] reinterpreted as &[u8] for serialisation.
            let bytes: &[u8] = unsafe {
                std::slice::from_raw_parts(
                    utf16.as_ptr() as *const u8,
                    utf16.len() * std::mem::size_of::<u16>(),
                )
            };
            chars.extend_from_slice(bytes);
        }
        let col = Column::from_raw_data(
            0,
            "col",
            ColumnType::new(ColumnTypeTag::Symbol, 0).code(),
            0,
            keys.len(),
            keys.as_ptr() as *const u8,
            keys.len() * std::mem::size_of::<i32>(),
            chars.as_ptr(),
            chars.len(),
            offsets.as_ptr(),
            offsets.len(),
            false,
            false,
            0,
        )
        .unwrap();
        (col, Box::new((keys, chars, offsets)))
    }

    fn assert_byte_array_dispatch_supported(encoding: Encoding, tag: ColumnTypeTag, col: Column) {
        let parquet_type = parquet_type_for(tag);
        let pages =
            encode_column_chunk(encoding, &parquet_type, &[col], 0, 5, write_options(), None)
                .unwrap_or_else(|e| panic!("dispatch ({:?}, {:?}) failed: {:?}", encoding, tag, e));
        assert!(
            !pages.is_empty(),
            "dispatch ({:?}, {:?}) returned no pages",
            encoding,
            tag
        );
    }

    #[test]
    fn encode_column_chunk_byte_array_dispatch() {
        // Cover the byte-array dispatch arms that the primitive-only
        // dispatch_table test cannot reach (String, Binary, Varchar, Symbol).
        // Each constructor is called fresh per case so the column owns its
        // own buffers.
        for &encoding in &[
            Encoding::Plain,
            Encoding::DeltaLengthByteArray,
            Encoding::RleDictionary,
        ] {
            // String
            let (col, _own) = build_string_column();
            assert_byte_array_dispatch_supported(encoding, ColumnTypeTag::String, col);
            let _own = _own;

            // Binary
            let (col, _own) = build_binary_column();
            assert_byte_array_dispatch_supported(encoding, ColumnTypeTag::Binary, col);
            let _own = _own;

            // Varchar
            let (col, _own) = build_varchar_column();
            assert_byte_array_dispatch_supported(encoding, ColumnTypeTag::Varchar, col);
            let _own = _own;
        }

        // Symbol only supports RleDictionary on the dispatch.
        let (col, _own) = build_symbol_column();
        assert_byte_array_dispatch_supported(Encoding::RleDictionary, ColumnTypeTag::Symbol, col);
        let _own = _own;
    }

    #[test]
    fn encode_column_chunk_empty_columns_errors() {
        // The dispatch must reject an empty columns slice; downstream code
        // would otherwise panic on indexing.
        let parquet_type = parquet_type_for(ColumnTypeTag::Int);
        let result = encode_column_chunk(
            Encoding::Plain,
            &parquet_type,
            &[],
            0,
            0,
            write_options(),
            None,
        );
        let err = result.expect_err("expected error");
        assert!(
            matches!(
                err.reason(),
                crate::parquet::error::ParquetErrorReason::InvalidLayout
            ),
            "expected InvalidLayout, got {:?}",
            err.reason()
        );
        assert!(err.to_string().contains("cannot be empty"), "got: {err}");
    }

    #[test]
    fn encode_column_chunk_int96_unsupported() {
        // Int96 has no write-side encoder; the dispatch should report
        // Unsupported rather than fall through to a panic.
        let pt = PrimitiveType::from_physical("col".to_string(), PhysicalType::Int96);
        let parquet_type = ParquetType::PrimitiveType(pt);
        // Build any column - the dispatch errors before touching it.
        let (col, _own) = build_column(ColumnTypeTag::Long);
        let result = encode_column_chunk(
            Encoding::Plain,
            &parquet_type,
            &[col],
            0,
            100,
            write_options(),
            None,
        );
        let err = result.expect_err("expected error");
        assert!(
            matches!(
                err.reason(),
                crate::parquet::error::ParquetErrorReason::Unsupported
            ),
            "expected Unsupported, got {:?}",
            err.reason()
        );
        assert!(err.to_string().contains("Int96"), "got: {err}");
    }

    #[test]
    fn encode_column_chunk_group_non_array_errors() {
        // The group dispatch only knows how to handle Array columns.
        // Hand it a non-Array column inside a synthetic GroupType to
        // exercise the InvalidType error arm.
        use parquet2::schema::Repetition;
        let inner_pt = PrimitiveType::from_physical("element".to_string(), PhysicalType::Int32);
        let group = ParquetType::from_group(
            "col".to_string(),
            Repetition::Optional,
            None,
            None,
            vec![ParquetType::PrimitiveType(inner_pt)],
            None,
        );
        let (col, _own) = build_column(ColumnTypeTag::Int);
        let result = encode_column_chunk(
            Encoding::Plain,
            &group,
            &[col],
            0,
            100,
            write_options(),
            None,
        );
        let err = result.expect_err("expected error");
        assert!(
            matches!(
                err.reason(),
                crate::parquet::error::ParquetErrorReason::InvalidType
            ),
            "expected InvalidType, got {:?}",
            err.reason()
        );
        assert!(
            err.to_string().contains("unsupported group type"),
            "got: {err}"
        );
    }

    #[test]
    fn array_primitive_type_multi_field_returns_none() {
        // The traversal should bail with None as soon as it sees a group
        // with more than one child field, since multi-field groups can't be
        // unambiguously projected to a primitive Array element type.
        use parquet2::schema::Repetition;
        let f1 = ParquetType::PrimitiveType(PrimitiveType::from_physical(
            "f1".to_string(),
            PhysicalType::Int32,
        ));
        let f2 = ParquetType::PrimitiveType(PrimitiveType::from_physical(
            "f2".to_string(),
            PhysicalType::Int32,
        ));
        let group = ParquetType::from_group(
            "g".to_string(),
            Repetition::Optional,
            None,
            None,
            vec![f1, f2],
            None,
        );
        assert!(super::array_primitive_type(&group).is_none());
    }

    /// A VARCHAR column of `values` whose per-value ASCII bits all say `is_marked_ascii`, whatever
    /// the bytes are. A value longer than 9 bytes goes to the data vector; `None` is NULL.
    fn varchar_column_marked(
        values: &[Option<&str>],
        is_marked_ascii: bool,
    ) -> (Column, Box<dyn std::any::Any>) {
        let ascii_bit = (is_marked_ascii as u8) << 1;
        let mut aux: Vec<[u8; 16]> = Vec::with_capacity(values.len());
        let mut data: Vec<u8> = Vec::new();
        for value in values {
            let mut entry = [0u8; 16];
            let offset = data.len();
            match value {
                None => entry[0] = 0b100,
                Some(value) if value.len() <= 9 => {
                    entry[0] = ((value.len() as u8) << 4) | 0b01 | ascii_bit;
                    entry[1..1 + value.len()].copy_from_slice(value.as_bytes());
                }
                Some(value) => {
                    let header = ((value.len() as u32) << 4) | ascii_bit as u32;
                    entry[0..4].copy_from_slice(&header.to_le_bytes());
                    entry[4..10].copy_from_slice(&value.as_bytes()[..6]);
                    data.extend_from_slice(value.as_bytes());
                }
            }
            entry[10..12].copy_from_slice(&(offset as u16).to_le_bytes());
            entry[12..16].copy_from_slice(&((offset >> 16) as u32).to_le_bytes());
            aux.push(entry);
        }
        let col = Column::from_raw_data(
            0,
            "v",
            ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
            0,
            aux.len(),
            data.as_ptr(),
            data.len(),
            aux.as_ptr() as *const u8,
            aux.len() * 16,
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        (col, Box::new((data, aux)))
    }

    const VARCHAR_ENCODINGS: [Encoding; 3] = [
        Encoding::Plain,
        Encoding::DeltaLengthByteArray,
        Encoding::RleDictionary,
    ];

    /// Encodes rows `[first_partition_start, last_partition_end)` of `columns` and returns the
    /// number of data pages and the ASCII flag.
    fn encode_varchar_flag(
        encoding: Encoding,
        columns: &[Column],
        first_partition_start: usize,
        last_partition_end: usize,
        options: WriteOptions,
    ) -> (usize, bool) {
        let (pages, is_ascii) = encode_column_chunk_checking_ascii(
            encoding,
            &parquet_type_for(ColumnTypeTag::Varchar),
            columns,
            first_partition_start,
            last_partition_end,
            options,
            None,
            true,
        )
        .unwrap();
        let data_pages = pages.iter().filter(|p| matches!(p, Page::Data(_))).count();
        (data_pages, is_ascii)
    }

    #[test]
    fn encode_column_chunk_flags_varchar_by_the_bytes_of_its_values() {
        // (values, the per-value ASCII bit of every value, expected flag)
        let cases: [(&[Option<&str>], bool, bool); 7] = [
            (&[Some("a"), None, Some("abcdefghijk")], true, true),
            // ASCII bytes behind a cleared bit
            (&[Some("a"), None, Some("abcdefghijk")], false, true),
            // non-ASCII bytes behind a set bit: inlined, then past the prefix a split value keeps
            // in its aux entry
            (
                &[Some("a"), Some("\u{e9}"), Some("abcdefghijk")],
                true,
                false,
            ),
            (&[Some("a"), Some("abcdefghij\u{e9}")], true, false),
            (&[Some("a"), Some("abcdefghij\u{e9}")], false, false),
            // no value at all
            (&[None, None], true, true),
            // the last value of many
            (
                &[
                    Some("a"),
                    Some("b"),
                    Some("c"),
                    Some("d"),
                    Some("e"),
                    Some("\u{e9}"),
                ],
                true,
                false,
            ),
        ];
        // one page per row, so that a value on a later page counts too
        let paged = WriteOptions { data_page_size: Some(1), ..write_options() };
        for encoding in VARCHAR_ENCODINGS {
            for (values, is_marked_ascii, expected) in cases {
                let (col, _keep) = varchar_column_marked(values, is_marked_ascii);
                for options in [write_options(), paged] {
                    let (data_pages, is_ascii) =
                        encode_varchar_flag(encoding, &[col], 0, values.len(), options);
                    assert_eq!(
                        is_ascii, expected,
                        "{encoding:?}, {values:?} marked ASCII {is_marked_ascii}, page size {:?}",
                        options.data_page_size
                    );
                    if options.data_page_size.is_some() {
                        assert_eq!(data_pages, values.len(), "{encoding:?}, {values:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn encode_column_chunk_flags_varchar_by_the_rows_it_encodes() {
        // a row group of rows 1..3 of the first partition and 0..1 of the second
        let (first, _keep_first) =
            varchar_column_marked(&[Some("\u{e9}"), Some("a"), Some("abcdefghijk")], true);
        let (second, _keep_second) =
            varchar_column_marked(&[Some("b"), Some("abcdefghij\u{e9}")], true);
        for encoding in VARCHAR_ENCODINGS {
            assert!(encode_varchar_flag(encoding, &[first, second], 1, 1, write_options()).1);
            // the non-ASCII value of the second partition, then the one of the first
            assert!(!encode_varchar_flag(encoding, &[first, second], 1, 2, write_options()).1);
            assert!(!encode_varchar_flag(encoding, &[first, second], 0, 1, write_options()).1);
        }
    }

    #[test]
    fn encode_column_chunk_checks_varchar_bytes_only_when_asked() {
        use crate::parquet_write::varchar::ARE_BYTES_ASCII_CALLS;
        // ASCII bytes behind cleared ASCII bits: only a check of the bytes can flag them
        let values = [Some("a"), None, Some("abcdefghijk")];
        let (col, _keep) = varchar_column_marked(&values, false);
        let page_bytes = |pages: &[Page]| -> Vec<Vec<u8>> {
            pages
                .iter()
                .map(|page| match page {
                    Page::Data(page) => page.buffer.clone(),
                    Page::Dict(page) => page.buffer.clone(),
                })
                .collect()
        };
        // All three VARCHAR encodings scan bytes via SIMD are_bytes_ascii / are_slices_ascii
        // only when check_ascii is true.
        let calls = || ARE_BYTES_ASCII_CALLS.with(|calls| calls.get());
        for encoding in VARCHAR_ENCODINGS {
            let encode = |check_ascii| {
                let before = calls();
                let (pages, is_ascii) = encode_column_chunk_checking_ascii(
                    encoding,
                    &parquet_type_for(ColumnTypeTag::Varchar),
                    &[col],
                    0,
                    values.len(),
                    write_options(),
                    None,
                    check_ascii,
                )
                .unwrap();
                (pages, is_ascii, calls() - before)
            };
            let (unchecked_pages, is_unchecked_ascii, unchecked_calls) = encode(false);
            let (checked_pages, is_checked_ascii, checked_calls) = encode(true);
            assert!(!is_unchecked_ascii, "{encoding:?}");
            assert!(is_checked_ascii, "{encoding:?}");
            assert_eq!(unchecked_calls, 0, "{encoding:?}");
            assert!(checked_calls > 0, "{encoding:?}");
            // the check reads the pages and never changes them
            assert_eq!(
                page_bytes(&unchecked_pages),
                page_bytes(&checked_pages),
                "{encoding:?}"
            );
        }
        // encode_column_chunk() returns no flag, so it checks nothing
        let before = calls();
        encode_column_chunk(
            Encoding::DeltaLengthByteArray,
            &parquet_type_for(ColumnTypeTag::Varchar),
            &[col],
            0,
            values.len(),
            write_options(),
            None,
        )
        .unwrap();
        assert_eq!(calls(), before);
    }

    #[test]
    fn encode_column_chunk_rejects_unsupported_varchar_encoding() {
        let (col, _keep) = varchar_column_marked(&[Some("a")], true);
        let err = encode_column_chunk_checking_ascii(
            Encoding::DeltaByteArray,
            &parquet_type_for(ColumnTypeTag::Varchar),
            &[col],
            0,
            1,
            write_options(),
            None,
            true,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Varchar"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn encode_column_chunk_flags_no_other_type_ascii() {
        let (col, _keep) = build_string_column();
        let (_, is_ascii) = encode_column_chunk_checking_ascii(
            Encoding::Plain,
            &parquet_type_for(ColumnTypeTag::String),
            &[col],
            0,
            col.row_count,
            write_options(),
            None,
            true,
        )
        .unwrap();
        assert!(!is_ascii);
    }
}
