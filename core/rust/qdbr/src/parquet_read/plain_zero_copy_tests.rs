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

//! Exhaustive unit tests for P2 uncompressed `PLAIN` fixed-width zero-copy direct read.

use crate::parquet::tests::ColumnTypeTagExt;
use crate::parquet_read::FilePageIndex;
use std::io::Cursor;
use std::slice;
use std::sync::Arc;

use parquet::basic::{
    Compression as P1Compression, Encoding as P1Encoding, Repetition as P1Repetition,
    Type as P1Type,
};
use parquet::data_type::Int64Type;
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::file::writer::SerializedFileWriter;
use parquet::format::KeyValue;
use parquet::schema::types::Type;
use parquet2::compression::Compression;
use parquet2::metadata::Descriptor;
use parquet2::schema::types::{FieldInfo, PhysicalType, PrimitiveType};
use parquet2::schema::Repetition;
use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
use parquet_format_safe::{
    DataPageHeader as ThriftDataPageHeaderV1, DataPageHeaderV2 as ThriftDataPageHeaderV2,
    Encoding as ThriftEncoding, PageHeader as ThriftPageHeader, PageType as ThriftPageType,
};
use qdb_core::col_type::{
    nulls, ColumnType, ColumnTypeTag, Long128, Long256, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG,
};

use crate::allocator::{AcVec, TestAllocatorState};
use crate::parquet::error::ParquetResult;
use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol};
use crate::parquet_metadata::column_chunk::ColumnChunkRaw;
use crate::parquet_metadata::reader::ParquetMetaReader;
use crate::parquet_metadata::row_group::RowGroupBlockBuilder;
use crate::parquet_metadata::types::{Codec, ColumnFlags, FieldRepetition, StatFlags};
use crate::parquet_metadata::writer::ParquetMetaWriter;
use crate::parquet_read::column_chunk::tests::ReadFile;
use crate::parquet_read::column_chunk::{ChunkBytes, ColumnChunk};
use crate::parquet_read::decode_column::{
    decode_column_chunk_with_options, decode_column_chunk_with_params, is_single_rle_all_ones,
    DecodeColumnOptions,
};

#[allow(clippy::too_many_arguments)]
fn decode_column_chunk_with_borrow(
    ctx: &mut DecodeContext,
    bufs: &mut ColumnChunkBuffers,
    chunk: ColumnChunk<'_>,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
    column_name: &str,
    row_group_index: usize,
    reset_bufs: bool,
    records_top_rows: bool,
    window: Option<WindowDecode<'_>>,
    offset_index: Option<&ValidatedOffsetIndex>,
    page_index: Option<&FilePageIndex>,
    col_index: usize,
    allow_borrowed_data: bool,
) -> ParquetResult<usize> {
    let allow_borrowed_varchar = ctx.allow_borrowed_data;
    decode_column_chunk_with_options(
        ctx,
        bufs,
        chunk,
        col_info,
        DecodeColumnOptions {
            row_lo,
            row_hi,
            column_name,
            row_group_index,
            reset_bufs,
            records_top_rows,
            window,
            offset_index,
            page_index,
            col_index,
            allow_borrowed_data,
            allow_borrowed_varchar,
            want_dict_codes: false,
            want_aux_only: false,
            defer_varchar_slice_fixup: false,
            is_returning_chunk_rows: false,
        },
    )
}
use crate::parquet_read::decode_progress::{DecodeProgress, WantedRows, WindowDecode, WindowPages};
use crate::parquet_read::page_index::{ValidatedOffsetIndex, ValidatedPageLocation};
use crate::parquet_read::parquet_meta_decode::{
    decode_row_group as pm_decode_row_group,
    decode_row_group_filtered as pm_decode_row_group_filtered,
    decode_row_group_range as pm_decode_row_group_range, list_missing, ColumnChunkSource,
};
use crate::parquet_read::row_groups::ExternalColumnView;
use crate::parquet_read::{ColumnChunkBuffers, DecodeContext, ParquetDecoder, RowGroupBuffers};

#[derive(Clone, Copy, Debug)]
enum PageMode {
    V1Required,
    V1RleAllOnes,
    V2ZeroNulls,
}

fn encode_uleb128(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

/// Builds a single uncompressed PLAIN Parquet data page with optional custom def levels,
/// returning `(full_page_bytes, values_byte_offset_within_page)`.
fn build_plain_page(
    mode: PageMode,
    num_values: usize,
    raw_values: &[u8],
    custom_v1_def_levels: Option<&[u8]>,
    v2_num_nulls: i32,
) -> (Vec<u8>, usize) {
    let mut payload = Vec::new();
    let header = match mode {
        PageMode::V1Required => {
            payload.extend_from_slice(raw_values);
            ThriftPageHeader {
                type_: ThriftPageType::DATA_PAGE,
                uncompressed_page_size: payload.len() as i32,
                compressed_page_size: payload.len() as i32,
                crc: None,
                data_page_header: Some(ThriftDataPageHeaderV1 {
                    num_values: num_values as i32,
                    encoding: ThriftEncoding::PLAIN,
                    definition_level_encoding: ThriftEncoding::RLE,
                    repetition_level_encoding: ThriftEncoding::RLE,
                    statistics: None,
                }),
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: None,
            }
        }
        PageMode::V1RleAllOnes => {
            let mut def = Vec::new();
            if let Some(custom) = custom_v1_def_levels {
                def.extend_from_slice(custom);
            } else {
                encode_uleb128((num_values as u64) << 1, &mut def);
                def.push(1);
            }
            payload.extend_from_slice(&(def.len() as u32).to_le_bytes());
            payload.extend_from_slice(&def);
            payload.extend_from_slice(raw_values);
            ThriftPageHeader {
                type_: ThriftPageType::DATA_PAGE,
                uncompressed_page_size: payload.len() as i32,
                compressed_page_size: payload.len() as i32,
                crc: None,
                data_page_header: Some(ThriftDataPageHeaderV1 {
                    num_values: num_values as i32,
                    encoding: ThriftEncoding::PLAIN,
                    definition_level_encoding: ThriftEncoding::RLE,
                    repetition_level_encoding: ThriftEncoding::RLE,
                    statistics: None,
                }),
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: None,
            }
        }
        PageMode::V2ZeroNulls => {
            let mut def = Vec::new();
            if v2_num_nulls == 0 {
                encode_uleb128((num_values as u64) << 1, &mut def);
                def.push(1);
            } else {
                // First `v2_num_nulls` values are NULL (0), rest are present (1).
                let present = num_values - v2_num_nulls as usize;
                encode_uleb128((v2_num_nulls as u64) << 1, &mut def);
                def.push(0);
                if present > 0 {
                    encode_uleb128((present as u64) << 1, &mut def);
                    def.push(1);
                }
            }
            let def_len = def.len();
            payload.extend_from_slice(&def);
            payload.extend_from_slice(raw_values);
            ThriftPageHeader {
                type_: ThriftPageType::DATA_PAGE_V2,
                uncompressed_page_size: payload.len() as i32,
                compressed_page_size: payload.len() as i32,
                crc: None,
                data_page_header: None,
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: Some(ThriftDataPageHeaderV2 {
                    num_values: num_values as i32,
                    num_nulls: v2_num_nulls,
                    num_rows: num_values as i32,
                    encoding: ThriftEncoding::PLAIN,
                    definition_levels_byte_length: def_len as i32,
                    repetition_levels_byte_length: 0,
                    is_compressed: Some(false),
                    statistics: None,
                }),
            }
        }
    };

    let mut page = Vec::new();
    {
        let mut prot = TCompactOutputProtocol::new(&mut page);
        header.write_to_out_protocol(&mut prot).unwrap();
    }
    let header_len = page.len();
    let values_offset = header_len + (payload.len() - raw_values.len());
    page.extend_from_slice(&payload);
    (page, values_offset)
}

/// Allocates a buffer holding `page` such that `(page_start + values_offset) % 8 == desired_mod8`.
fn place_with_mod8(page: &[u8], values_offset: usize, desired_mod8: usize) -> (Vec<u8>, usize) {
    let mut backing = vec![0u8; page.len() + 16];
    let base = backing.as_ptr() as usize;
    let cur = (base + values_offset) % 8;
    let pad = (desired_mod8 + 8 - cur) % 8;
    backing[pad..pad + page.len()].copy_from_slice(page);
    debug_assert_eq!(
        (backing.as_ptr() as usize + pad + values_offset) % 8,
        desired_mod8
    );
    (backing, pad)
}

fn make_descriptor(
    physical_type: PhysicalType,
    max_def_level: i16,
    max_rep_level: i16,
) -> Descriptor {
    Descriptor {
        primitive_type: PrimitiveType {
            field_info: FieldInfo {
                name: "col".to_string(),
                repetition: if max_def_level == 0 {
                    Repetition::Required
                } else {
                    Repetition::Optional
                },
                id: None,
            },
            logical_type: None,
            converted_type: None,
            physical_type,
        },
        max_def_level,
        max_rep_level,
    }
}

fn decoded_bytes(bufs: &ColumnChunkBuffers) -> Vec<u8> {
    if bufs.data_size == 0 {
        return Vec::new();
    }
    // SAFETY: `bufs.data_ptr` is valid for `bufs.data_size` bytes while caller holds backing storage.
    unsafe { slice::from_raw_parts(bufs.data_ptr, bufs.data_size) }.to_vec()
}

fn phys_u8_and_len(pt: PhysicalType) -> (u8, i32) {
    match pt {
        PhysicalType::Boolean => (0, 0),
        PhysicalType::Int32 => (1, 0),
        PhysicalType::Int64 => (2, 0),
        PhysicalType::Int96 => (3, 0),
        PhysicalType::Float => (4, 0),
        PhysicalType::Double => (5, 0),
        PhysicalType::ByteArray => (6, 0),
        PhysicalType::FixedLenByteArray(n) => (7, n as i32),
    }
}

/// Builds a synthetic `_pm` metadata blob pointing to a single column chunk at `chunk_start..chunk_start+chunk_len`
/// inside a backing byte buffer.
#[allow(clippy::too_many_arguments)]
fn build_single_col_pm(
    col_type: ColumnType,
    physical_type: PhysicalType,
    max_def_level: u8,
    codec: Codec,
    chunk_start: usize,
    chunk_len: usize,
    num_rows: usize,
    null_count: Option<u64>,
) -> ParquetResult<(Vec<u8>, u64)> {
    let (phys_u8, fixed_len) = phys_u8_and_len(physical_type);
    let rep = if max_def_level == 0 {
        FieldRepetition::Required
    } else {
        FieldRepetition::Optional
    };
    let mut writer = ParquetMetaWriter::new();
    writer
        .add_column(
            "col",
            0,
            col_type.code(),
            ColumnFlags::new().with_repetition(rep),
            fixed_len,
            phys_u8,
            0,
            max_def_level,
        )
        .parquet_footer(0, 0);

    let mut rg = RowGroupBlockBuilder::new(1);
    rg.set_num_rows(num_rows as u64);
    let mut chunk = ColumnChunkRaw::zeroed();
    chunk.codec = codec as u8;
    chunk.num_values = num_rows as u64;
    chunk.byte_range_start = chunk_start as u64;
    chunk.total_compressed = chunk_len as u64;
    if let Some(nc) = null_count {
        chunk.stat_flags = StatFlags::new().with_null_count().0;
        chunk.null_count = nc;
    }
    rg.set_column_chunk(0, chunk)?;
    writer.add_row_group(rg);
    Ok(writer.finish()?)
}

#[test]
fn zero_copy_all_13_eligible_types_v1_and_v2_and_null_sentinels() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let rows = 16usize;

    let mut int32_vals = Vec::with_capacity(rows * 4);
    for i in 0..rows {
        let v: i32 = match i {
            0 => nulls::INT, // i32::MIN sentinel must pass through bit-for-bit
            1 => i32::MIN + 1,
            2 => -1,
            3 => 0,
            4 => 1,
            5 => i32::MAX,
            _ => (i as i32) * 1_000_003 - 42,
        };
        int32_vals.extend_from_slice(&v.to_le_bytes());
    }

    let mut int64_vals = Vec::with_capacity(rows * 8);
    for i in 0..rows {
        let v: i64 = match i {
            0 => nulls::LONG, // i64::MIN sentinel must pass through bit-for-bit
            1 => i64::MIN + 1,
            2 => -1,
            3 => 0,
            4 => 1,
            5 => i64::MAX,
            _ => (i as i64) * 1_000_000_007 - 99,
        };
        int64_vals.extend_from_slice(&v.to_le_bytes());
    }

    let mut float_vals = Vec::with_capacity(rows * 4);
    for i in 0..rows {
        let v: f32 = match i {
            0 => f32::NAN,
            1 => -0.0f32,
            2 => f32::INFINITY,
            3 => f32::NEG_INFINITY,
            4 => f32::MIN_POSITIVE,
            5 => f32::MAX,
            _ => (i as f32) * 1.25 - 7.5,
        };
        float_vals.extend_from_slice(&v.to_le_bytes());
    }

    let mut double_vals = Vec::with_capacity(rows * 8);
    for i in 0..rows {
        let v: f64 = match i {
            0 => f64::NAN,
            1 => -0.0f64,
            2 => f64::INFINITY,
            3 => f64::NEG_INFINITY,
            4 => f64::MIN_POSITIVE,
            5 => f64::MAX,
            _ => (i as f64) * 1.125 - 123.456,
        };
        double_vals.extend_from_slice(&v.to_le_bytes());
    }

    let mut l128_vals = Vec::with_capacity(rows * 16);
    for i in 0..rows {
        let v = if i == 0 {
            Long128::NULL
        } else {
            Long128 { lo: i as i64 * 17, hi: -(i as i64) * 31 }
        };
        l128_vals.extend_from_slice(&v.lo.to_le_bytes());
        l128_vals.extend_from_slice(&v.hi.to_le_bytes());
    }

    let mut l256_vals = Vec::with_capacity(rows * 32);
    for i in 0..rows {
        let v = if i == 0 {
            Long256::NULL
        } else {
            Long256 {
                l0: i as i64,
                l1: (i as i64) * 3,
                l2: -(i as i64) * 5,
                l3: (i as i64) * 7,
            }
        };
        l256_vals.extend_from_slice(&v.l0.to_le_bytes());
        l256_vals.extend_from_slice(&v.l1.to_le_bytes());
        l256_vals.extend_from_slice(&v.l2.to_le_bytes());
        l256_vals.extend_from_slice(&v.l3.to_le_bytes());
    }

    let cases: &[(&str, PhysicalType, ColumnType, usize, &[u8])] = &[
        (
            "INT",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Int, 0),
            4,
            &int32_vals,
        ),
        (
            "IPV4",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::IPv4, 0),
            4,
            &int32_vals,
        ),
        (
            "GEOINT",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::GeoInt, 0),
            4,
            &int32_vals,
        ),
        (
            "DECIMAL32",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Decimal32, 0),
            4,
            &int32_vals,
        ),
        (
            "FLOAT",
            PhysicalType::Float,
            ColumnType::new(ColumnTypeTag::Float, 0),
            4,
            &float_vals,
        ),
        (
            "LONG",
            PhysicalType::Int64,
            ColumnType::new(ColumnTypeTag::Long, 0),
            8,
            &int64_vals,
        ),
        (
            "TIMESTAMP_US",
            PhysicalType::Int64,
            ColumnType::new(ColumnTypeTag::Timestamp, 0),
            8,
            &int64_vals,
        ),
        (
            "TIMESTAMP_NS",
            PhysicalType::Int64,
            ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG),
            8,
            &int64_vals,
        ),
        (
            "DATE_I64",
            PhysicalType::Int64,
            ColumnType::new(ColumnTypeTag::Date, 0),
            8,
            &int64_vals,
        ),
        (
            "GEOLONG",
            PhysicalType::Int64,
            ColumnType::new(ColumnTypeTag::GeoLong, 0),
            8,
            &int64_vals,
        ),
        (
            "DECIMAL64",
            PhysicalType::Int64,
            ColumnType::new(ColumnTypeTag::Decimal64, 0),
            8,
            &int64_vals,
        ),
        (
            "DOUBLE",
            PhysicalType::Double,
            ColumnType::new(ColumnTypeTag::Double, 0),
            8,
            &double_vals,
        ),
        (
            "LONG128",
            PhysicalType::FixedLenByteArray(16),
            ColumnType::new(ColumnTypeTag::Long128, 0),
            16,
            &l128_vals,
        ),
        (
            "LONG256",
            PhysicalType::FixedLenByteArray(32),
            ColumnType::new(ColumnTypeTag::Long256, 0),
            32,
            &l256_vals,
        ),
    ];

    for &(name, phys, col_type, width, raw) in cases {
        for mode in [
            PageMode::V1Required,
            PageMode::V1RleAllOnes,
            PageMode::V2ZeroNulls,
        ] {
            let max_def = match mode {
                PageMode::V1Required => 0u8,
                PageMode::V1RleAllOnes | PageMode::V2ZeroNulls => 1u8,
            };
            let (page_bytes, values_offset) = build_plain_page(mode, rows, raw, None, 0);
            let (backing, pad) = place_with_mod8(&page_bytes, values_offset, 0);
            let chunk_len = page_bytes.len();
            let (pm_bytes, pm_fo) = build_single_col_pm(
                col_type,
                phys,
                max_def,
                Codec::Uncompressed,
                pad,
                chunk_len,
                rows,
                Some(0),
            )?;
            let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_fo)?;

            for &(lo, hi) in &[(0usize, rows), (3usize, 11usize), (0, 1), (rows - 1, rows)] {
                // 1. Reference decode (allow_borrowed_data = false)
                let mut ref_ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
                let mut ref_bufs = RowGroupBuffers::new(allocator.clone());
                pm_decode_row_group(
                    &mut ref_ctx,
                    &mut ref_bufs,
                    ColumnChunkSource::File(&backing),
                    &pm_reader,
                    &[(0, col_type)],
                    0,
                    lo,
                    hi,
                )?;
                assert!(
                    !ref_bufs.is_mmap_referenced(),
                    "{name} {mode:?} ref must not borrow"
                );
                assert!(!ref_bufs.column_bufs[0].borrowed_data);
                let expected = decoded_bytes(&ref_bufs.column_bufs[0]);
                assert_eq!(
                    expected,
                    &raw[lo * width..hi * width],
                    "{name} {mode:?} ref mismatch"
                );

                // 2. Zero-copy mmap (`ColumnChunkSource::File`) decode
                let mut zc_ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
                zc_ctx.allow_borrowed_data = true;
                let mut zc_bufs = RowGroupBuffers::new(allocator.clone());
                pm_decode_row_group(
                    &mut zc_ctx,
                    &mut zc_bufs,
                    ColumnChunkSource::File(&backing),
                    &pm_reader,
                    &[(0, col_type)],
                    0,
                    lo,
                    hi,
                )?;
                let col = &zc_bufs.column_bufs[0];
                let chunk_base = backing.as_ptr() as usize + pad;
                let chunk_end = chunk_base + chunk_len;
                let ptr = col.data_ptr as usize;
                assert!(
                    zc_bufs.is_mmap_referenced(),
                    "{name} {mode:?} [{lo},{hi}) mmap_referenced"
                );
                assert!(
                    col.borrowed_data,
                    "{name} {mode:?} [{lo},{hi}) borrowed_data"
                );
                assert_eq!(
                    col.data_vec.capacity(),
                    0,
                    "{name} {mode:?} must not allocate data_vec"
                );
                assert!(
                    ptr >= chunk_base && ptr + col.data_size <= chunk_end,
                    "{name} {mode:?} ptr {ptr:#x}..+{:#x} outside chunk {chunk_base:#x}..{chunk_end:#x}",
                    col.data_size
                );
                assert_eq!(ptr % width.min(8), 0, "{name} {mode:?} alignment");
                assert_eq!(col.data_size, (hi - lo) * width);
                assert_eq!(zc_bufs.row_bytes(), (hi - lo) * width);
                assert_eq!(zc_bufs.retained_capacity(false), 0);
                assert_eq!(
                    decoded_bytes(col),
                    expected,
                    "{name} {mode:?} bit-exact parity"
                );

                // 3. Zero-copy explicit IO (`ColumnChunkSource::Extents` + DecodeProgress)
                let mut read_file = ReadFile::new(&backing, 0);
                let mut progress = DecodeProgress::default();
                progress.begin(false);
                let mut io_ctx = DecodeContext::new(std::ptr::null(), 0);
                io_ctx.progress = &mut progress;
                io_ctx.allow_borrowed_data = true;
                loop {
                    list_missing(
                        &mut io_ctx,
                        &allocator,
                        read_file.extents(),
                        &pm_reader,
                        &[(0, col_type)],
                        0,
                        &WantedRows::Range(lo..hi),
                    )?;
                    if !read_file.read_missing() {
                        break;
                    }
                }
                let mut io_bufs = RowGroupBuffers::new(allocator.clone());
                pm_decode_row_group(
                    &mut io_ctx,
                    &mut io_bufs,
                    ColumnChunkSource::Extents(read_file.extents()),
                    &pm_reader,
                    &[(0, col_type)],
                    0,
                    lo,
                    hi,
                )?;
                let io_col = &io_bufs.column_bufs[0];
                // ReadFile's heap Vec<u8> may have a different base address mod 8 than `backing`.
                let ext_chunk_base = read_file.memory_addr() + pad;
                let ext_values_aligned =
                    (ext_chunk_base + values_offset).is_multiple_of(width.min(8));
                if ext_values_aligned {
                    assert!(
                        read_file.is_referenced(),
                        "{name} {mode:?} IO extent must be referenced"
                    );
                    assert!(
                        io_bufs.is_mmap_referenced(),
                        "{name} {mode:?} IO mmap_referenced"
                    );
                    assert!(io_col.borrowed_data, "{name} {mode:?} IO borrowed_data");
                    assert_eq!(io_col.data_vec.capacity(), 0);
                    let io_ptr = io_col.data_ptr as usize;
                    assert!(
                        io_ptr >= ext_chunk_base
                            && io_ptr + io_col.data_size <= ext_chunk_base + chunk_len
                    );
                }
                assert_eq!(
                    decoded_bytes(io_col),
                    expected,
                    "{name} {mode:?} IO bit-exact parity"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn zero_copy_io_extents_explicitly_aligned_and_misaligned() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let rows = 12usize;
    let raw: Vec<u8> = (0..rows as i64)
        .flat_map(|v| (v * 111 - 7).to_le_bytes())
        .collect();
    let (page_bytes, values_offset) = build_plain_page(PageMode::V2ZeroNulls, rows, &raw, None, 0);

    // Search pad 0..8 until ReadFile's internal extent address yields an 8-byte aligned value start,
    // and another pad yielding a misaligned value start.
    let mut saw_aligned = false;
    let mut saw_misaligned = false;
    for pad in 0..8usize {
        let mut backing = vec![0u8; pad + page_bytes.len()];
        backing[pad..].copy_from_slice(&page_bytes);
        let mut read_file = ReadFile::new(&backing, 0);
        let ext_chunk_base = read_file.memory_addr() + pad;
        let is_aligned = (ext_chunk_base + values_offset).is_multiple_of(8);

        let (pm_bytes, pm_fo) = build_single_col_pm(
            ColumnType::new(ColumnTypeTag::Long, 0),
            PhysicalType::Int64,
            1,
            Codec::Uncompressed,
            pad,
            page_bytes.len(),
            rows,
            Some(0),
        )?;
        let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_fo)?;
        let mut progress = DecodeProgress::default();
        progress.begin(false);
        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        ctx.progress = &mut progress;
        ctx.allow_borrowed_data = true;
        loop {
            list_missing(
                &mut ctx,
                &allocator,
                read_file.extents(),
                &pm_reader,
                &[(0, ColumnType::new(ColumnTypeTag::Long, 0))],
                0,
                &WantedRows::Range(2..10),
            )?;
            if !read_file.read_missing() {
                break;
            }
        }
        let mut bufs = RowGroupBuffers::new(allocator.clone());
        pm_decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::Extents(read_file.extents()),
            &pm_reader,
            &[(0, ColumnType::new(ColumnTypeTag::Long, 0))],
            0,
            2,
            10,
        )?;
        let col = &bufs.column_bufs[0];
        assert_eq!(decoded_bytes(col), &raw[2 * 8..10 * 8]);
        if is_aligned {
            saw_aligned = true;
            assert!(read_file.is_referenced());
            assert!(bufs.is_mmap_referenced());
            assert!(col.borrowed_data);
            assert_eq!(col.data_vec.capacity(), 0);
            let ptr = col.data_ptr as usize;
            assert_eq!(ptr, ext_chunk_base + values_offset + 2 * 8);
        } else {
            saw_misaligned = true;
            assert!(!read_file.is_referenced());
            assert!(!bufs.is_mmap_referenced());
            assert!(!col.borrowed_data);
            assert!(col.data_vec.capacity() >= 8 * 8);
        }
    }
    assert!(saw_aligned && saw_misaligned);
    Ok(())
}

#[test]
fn zero_copy_check9_alignment_all_residues_widths_4_8_16_32() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 8usize;

    let cases: &[(PhysicalType, ColumnType, usize)] = &[
        (
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Int, 0),
            4,
        ),
        (
            PhysicalType::Int64,
            ColumnType::new(ColumnTypeTag::Long, 0),
            8,
        ),
        (
            PhysicalType::FixedLenByteArray(16),
            ColumnType::new(ColumnTypeTag::Long128, 0),
            16,
        ),
        (
            PhysicalType::FixedLenByteArray(32),
            ColumnType::new(ColumnTypeTag::Long256, 0),
            32,
        ),
    ];

    for &(phys, col_type, width) in cases {
        let raw: Vec<u8> = (0..(rows * width)).map(|i| (i * 37 + 5) as u8).collect();
        let (page_bytes, values_offset) =
            build_plain_page(PageMode::V1Required, rows, &raw, None, 0);
        let align = width.min(8);

        for mod8 in 0..8usize {
            let (backing, pad) = place_with_mod8(&page_bytes, values_offset, mod8);
            let chunk = ColumnChunk {
                bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
                compression: Compression::Uncompressed,
                descriptor: make_descriptor(phys, 0, 0),
                num_values: rows as i64,
            };
            let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
            ctx.allow_borrowed_data = true;
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: col_type,
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_column_chunk_with_borrow(
                &mut ctx,
                &mut bufs,
                chunk,
                col_info,
                1,
                rows - 1,
                "c",
                0,
                true,
                false,
                None,
                None,
                None,
                0,
                true,
            )?;
            let expect_borrow = mod8 % align == 0;
            assert_eq!(
                bufs.borrowed_data, expect_borrow,
                "width={width} mod8={mod8} align={align}"
            );
            if expect_borrow {
                assert_eq!(bufs.data_vec.capacity(), 0);
                assert_eq!((bufs.data_ptr as usize) % align, 0);
            } else {
                assert!(bufs.data_vec.capacity() >= (rows - 2) * width);
            }
            assert_eq!(decoded_bytes(&bufs), &raw[width..(rows - 1) * width]);
        }
    }
    Ok(())
}

#[test]
fn zero_copy_check6_v1_rle_def_levels_validation_and_hostile_bytes() -> ParquetResult<()> {
    // Unit-test is_single_rle_all_ones directly on valid and hostile inputs.
    assert!(is_single_rle_all_ones(&[0x10, 0x01], 8)); // run_len = 8, val = 1
    assert!(is_single_rle_all_ones(&[0x10, 0x01], 1)); // run_len = 8 >= 1
    assert!(!is_single_rle_all_ones(&[0x10, 0x01], 9)); // run_len = 8 < 9
    assert!(!is_single_rle_all_ones(&[], 1)); // empty
    assert!(!is_single_rle_all_ones(&[0x02], 1)); // missing value byte
    assert!(!is_single_rle_all_ones(&[0x10, 0x00], 8)); // all zeros (nulls)
    assert!(!is_single_rle_all_ones(&[0x10, 0x02], 8)); // invalid def level 2
    assert!(!is_single_rle_all_ones(&[0x03, 0xFF], 8)); // bit-packed run (bit 0 == 1)
    assert!(!is_single_rle_all_ones(&[0x08, 0x01, 0x08, 0x01], 8)); // multi-run
    assert!(!is_single_rle_all_ones(&[0x10, 0x01, 0x00], 8)); // trailing garbage
    assert!(!is_single_rle_all_ones(&[0x80, 0x80], 1)); // unterminated varint
    assert!(!is_single_rle_all_ones(
        &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02, 0x01],
        1
    )); // shift=63 overflow (byte > 1)
    assert!(!is_single_rle_all_ones(
        &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00, 0x01],
        1
    )); // 11-byte varint overflow

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 8usize;
    let raw: Vec<u8> = (0..rows as i32)
        .flat_map(|v| (v + 100).to_le_bytes())
        .collect();

    // V1 with bit-packed all-1s def levels: valid page, MUST fall back to normal decode (no borrow).
    let bitpacked_all_ones = [0x03u8, 0xFF];
    let (bp_page, bp_off) = build_plain_page(
        PageMode::V1RleAllOnes,
        rows,
        &raw,
        Some(&bitpacked_all_ones),
        0,
    );
    let (bp_buf, bp_pad) = place_with_mod8(&bp_page, bp_off, 0);
    let mut ctx = DecodeContext::new(bp_buf.as_ptr(), bp_buf.len() as u64);
    ctx.allow_borrowed_data = true;
    let mut bufs = ColumnChunkBuffers::new(allocator.clone());
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut bufs,
        ColumnChunk {
            bytes: ChunkBytes::from(&bp_buf[bp_pad..bp_pad + bp_page.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int32, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Int, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        rows,
        "c",
        0,
        true,
        false,
        None,
        None,
        None,
        0,
        true,
    )?;
    assert!(
        !bufs.borrowed_data,
        "bit-packed def levels must not zero-copy borrow"
    );
    assert_eq!(decoded_bytes(&bufs), raw);

    // V1 with RLE nulls (4 nulls + 4 present): MUST fall back and emit 4 INT_NULLs + 4 values.
    let mut mixed_def = Vec::new();
    encode_uleb128(4 << 1, &mut mixed_def);
    mixed_def.push(0);
    encode_uleb128(4 << 1, &mut mixed_def);
    mixed_def.push(1);
    let (null_page, null_off) = build_plain_page(
        PageMode::V1RleAllOnes,
        rows,
        &raw[..4 * 4],
        Some(&mixed_def),
        0,
    );
    let (null_buf, null_pad) = place_with_mod8(&null_page, null_off, 0);
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut bufs,
        ColumnChunk {
            bytes: ChunkBytes::from(&null_buf[null_pad..null_pad + null_page.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int32, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Int, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        rows,
        "c",
        0,
        true,
        false,
        None,
        None,
        None,
        0,
        true,
    )?;
    assert!(!bufs.borrowed_data, "V1 page with nulls must not borrow");
    let got = decoded_bytes(&bufs);
    for i in 0..4 {
        let v = i32::from_le_bytes(got[i * 4..(i + 1) * 4].try_into().unwrap());
        assert_eq!(v, nulls::INT);
    }
    for i in 4..8 {
        let v = i32::from_le_bytes(got[i * 4..(i + 1) * 4].try_into().unwrap());
        assert_eq!(v, 100 + (i as i32 - 4));
    }

    // V2 with num_nulls > 0: MUST fall back.
    let (v2_null_page, v2_off) =
        build_plain_page(PageMode::V2ZeroNulls, rows, &raw[..5 * 4], None, 3);
    let (v2_buf, v2_pad) = place_with_mod8(&v2_null_page, v2_off, 0);
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut bufs,
        ColumnChunk {
            bytes: ChunkBytes::from(&v2_buf[v2_pad..v2_pad + v2_null_page.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int32, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Int, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        rows,
        "c",
        0,
        true,
        false,
        None,
        None,
        None,
        0,
        true,
    )?;
    assert!(
        !bufs.borrowed_data,
        "V2 page with num_nulls > 0 must not borrow"
    );
    let got_v2 = decoded_bytes(&bufs);
    for i in 0..3 {
        assert_eq!(
            i32::from_le_bytes(got_v2[i * 4..(i + 1) * 4].try_into().unwrap()),
            nulls::INT
        );
    }
    for i in 3..8 {
        assert_eq!(
            i32::from_le_bytes(got_v2[i * 4..(i + 1) * 4].try_into().unwrap()),
            100 + (i as i32 - 3)
        );
    }

    // V1 hostile/truncated def-level bytes: must fall back cleanly to normal decode (no panic).
    let hostile_def = [0x80u8, 0x80];
    let (bad_page, bad_off) =
        build_plain_page(PageMode::V1RleAllOnes, rows, &raw, Some(&hostile_def), 0);
    let (bad_buf, bad_pad) = place_with_mod8(&bad_page, bad_off, 0);
    let _ = decode_column_chunk_with_borrow(
        &mut ctx,
        &mut bufs,
        ColumnChunk {
            bytes: ChunkBytes::from(&bad_buf[bad_pad..bad_pad + bad_page.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int32, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Int, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        rows,
        "c",
        0,
        true,
        false,
        None,
        None,
        None,
        0,
        true,
    );
    assert!(!bufs.borrowed_data, "hostile def levels must never borrow");

    // Check #6: max_rep_level > 0 must NOT borrow.
    let (rep_page, rep_off) = build_plain_page(PageMode::V1Required, rows, &raw, None, 0);
    let (rep_buf, rep_pad) = place_with_mod8(&rep_page, rep_off, 0);
    let _ = decode_column_chunk_with_borrow(
        &mut ctx,
        &mut bufs,
        ColumnChunk {
            bytes: ChunkBytes::from(&rep_buf[rep_pad..rep_pad + rep_page.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int32, 0, 1),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Int, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        rows,
        "c",
        0,
        true,
        false,
        None,
        None,
        None,
        0,
        true,
    );
    assert!(!bufs.borrowed_data, "max_rep_level > 0 must never borrow");

    // Check #7: empty slice [4, 4) must NOT borrow or allocate.
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut bufs,
        ColumnChunk {
            bytes: ChunkBytes::from(&rep_buf[rep_pad..rep_pad + rep_page.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int32, 0, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Int, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        4,
        4,
        "c",
        0,
        true,
        false,
        None,
        None,
        None,
        0,
        true,
    )?;
    assert!(!bufs.borrowed_data, "empty range must not borrow");
    assert_eq!(bufs.data_size, 0);

    // Check #8: truncated values buffer (only 7 values for 8 rows) must NOT borrow and must error cleanly.
    let (short_page, short_off) =
        build_plain_page(PageMode::V2ZeroNulls, rows, &raw[..7 * 4], None, 0);
    let (short_buf, short_pad) = place_with_mod8(&short_page, short_off, 0);
    let res = decode_column_chunk_with_borrow(
        &mut ctx,
        &mut bufs,
        ColumnChunk {
            bytes: ChunkBytes::from(&short_buf[short_pad..short_pad + short_page.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int32, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Int, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        rows,
        "c",
        0,
        true,
        false,
        None,
        None,
        None,
        0,
        true,
    );
    assert!(
        res.is_err(),
        "truncated PLAIN values buffer must fail cleanly"
    );
    assert!(!bufs.borrowed_data);
    Ok(())
}

#[test]
fn zero_copy_check5_excluded_types_all_fallback() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 8usize;

    let int32_raw: Vec<u8> = (1..=rows as i32).flat_map(|v| v.to_le_bytes()).collect();
    let bool_raw = vec![0xAAu8; 1]; // 8 bits
    let flba4_raw: Vec<u8> = (1..=rows as i32).flat_map(|v| v.to_be_bytes()).collect();
    let flba8_raw: Vec<u8> = (1..=rows as i64).flat_map(|v| v.to_be_bytes()).collect();
    let flba16_raw: Vec<u8> = (1..=rows as u128).flat_map(|v| v.to_be_bytes()).collect();
    let flba32_raw: Vec<u8> = (0..rows)
        .flat_map(|i| {
            let mut b = [0u8; 32];
            b[31] = (i + 1) as u8;
            b
        })
        .collect();
    let mut var_raw = Vec::new();
    for i in 0..rows {
        let s = format!("v{i}");
        var_raw.extend_from_slice(&(s.len() as u32).to_le_bytes());
        var_raw.extend_from_slice(s.as_bytes());
    }

    let excluded: &[(&str, PhysicalType, ColumnType, &[u8])] = &[
        (
            "BYTE",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Byte, 0),
            &int32_raw,
        ),
        (
            "GEOBYTE",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::GeoByte, 0),
            &int32_raw,
        ),
        (
            "DECIMAL8",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Decimal8, 0),
            &int32_raw,
        ),
        (
            "SHORT",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Short, 0),
            &int32_raw,
        ),
        (
            "CHAR",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Char, 0),
            &int32_raw,
        ),
        (
            "GEOSHORT",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::GeoShort, 0),
            &int32_raw,
        ),
        (
            "DECIMAL16",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Decimal16, 0),
            &int32_raw,
        ),
        (
            "DATE_INT32",
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Date, 0),
            &int32_raw,
        ),
        (
            "BOOLEAN",
            PhysicalType::Boolean,
            ColumnType::new(ColumnTypeTag::Boolean, 0),
            &bool_raw,
        ),
        (
            "UUID",
            PhysicalType::FixedLenByteArray(16),
            ColumnType::new(ColumnTypeTag::Uuid, 0),
            &flba16_raw,
        ),
        (
            "DECIMAL32_FLBA",
            PhysicalType::FixedLenByteArray(4),
            ColumnType::new(ColumnTypeTag::Decimal32, 0),
            &flba4_raw,
        ),
        (
            "DECIMAL64_FLBA",
            PhysicalType::FixedLenByteArray(8),
            ColumnType::new(ColumnTypeTag::Decimal64, 0),
            &flba8_raw,
        ),
        (
            "DECIMAL128",
            PhysicalType::FixedLenByteArray(16),
            ColumnType::new(ColumnTypeTag::Decimal128, 0),
            &flba16_raw,
        ),
        (
            "DECIMAL256",
            PhysicalType::FixedLenByteArray(32),
            ColumnType::new(ColumnTypeTag::Decimal256, 0),
            &flba32_raw,
        ),
        (
            "VARCHAR",
            PhysicalType::ByteArray,
            ColumnType::new(ColumnTypeTag::Varchar, 0),
            &var_raw,
        ),
        (
            "STRING",
            PhysicalType::ByteArray,
            ColumnType::new(ColumnTypeTag::String, 0),
            &var_raw,
        ),
        (
            "BINARY",
            PhysicalType::ByteArray,
            ColumnType::new(ColumnTypeTag::Binary, 0),
            &var_raw,
        ),
    ];

    for &(name, phys, col_type, raw) in excluded {
        let (page_bytes, values_offset) =
            build_plain_page(PageMode::V1Required, rows, raw, None, 0);
        let (backing, pad) = place_with_mod8(&page_bytes, values_offset, 0);
        let chunk = ColumnChunk {
            bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(phys, 0, 0),
            num_values: rows as i64,
        };
        let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
        ctx.allow_borrowed_data = true;
        let mut bufs = ColumnChunkBuffers::new(allocator.clone());
        decode_column_chunk_with_borrow(
            &mut ctx,
            &mut bufs,
            chunk,
            QdbMetaCol {
                column_type: col_type,
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            },
            0,
            rows,
            name,
            0,
            true,
            false,
            None,
            None,
            None,
            0,
            true,
        )?;
        assert!(
            !bufs.borrowed_data,
            "excluded type {name} must never zero-copy borrow"
        );
    }
    Ok(())
}

#[test]
fn zero_copy_disqualifiers_1_2_3_4_7_and_lifecycle_reset() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let rows = 16usize;
    let raw: Vec<u8> = (0..rows as i64)
        .flat_map(|v| (v * 10 + 3).to_le_bytes())
        .collect();
    let (page_bytes, values_offset) = build_plain_page(PageMode::V2ZeroNulls, rows, &raw, None, 0);
    let (backing, pad) = place_with_mod8(&page_bytes, values_offset, 0);
    let col_type = ColumnType::new(ColumnTypeTag::Long, 0);
    let (pm_bytes, pm_fo) = build_single_col_pm(
        col_type,
        PhysicalType::Int64,
        1,
        Codec::Uncompressed,
        pad,
        page_bytes.len(),
        rows,
        Some(0),
    )?;
    let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_fo)?;

    // Check #1: ColumnChunkSource::Buffers must NOT borrow even with allow_borrowed_data = true.
    let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
    ctx.allow_borrowed_data = true;
    let mut bufs = RowGroupBuffers::new(allocator.clone());
    let chunk_desc = [
        (backing.as_ptr() as usize + pad) as u64,
        page_bytes.len() as u64,
    ];
    pm_decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::Buffers(&chunk_desc),
        &pm_reader,
        &[(0, col_type)],
        0,
        0,
        rows,
    )?;
    assert!(!bufs.is_mmap_referenced(), "Buffers source must not borrow");
    assert!(!bufs.column_bufs[0].borrowed_data);
    assert_eq!(decoded_bytes(&bufs.column_bufs[0]), raw);

    // Check #1: decode_row_group_range must NOT borrow even with allow_borrowed_data = true.
    pm_decode_row_group_range(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &[(0, col_type)],
        0,
        0,
    )?;
    assert!(
        !bufs.is_mmap_referenced(),
        "decode_row_group_range must not borrow"
    );
    assert!(!bufs.column_bufs[0].borrowed_data);
    assert_eq!(decoded_bytes(&bufs.column_bufs[0]), raw);

    // Check #1: decode_column_chunk_with_params must NOT borrow even with allow_borrowed_data = true.
    let mut cbuf = ColumnChunkBuffers::new(allocator.clone());
    decode_column_chunk_with_params(
        &mut ctx,
        &mut cbuf,
        ColumnChunk {
            bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int64, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: col_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        rows,
        "col",
        0,
        true,
        false,
        None,
    )?;
    assert!(
        !cbuf.borrowed_data,
        "decode_column_chunk_with_params must not borrow"
    );

    // Check #2: Filtered decode (both FILL_NULLS = false and FILL_NULLS = true) must NOT borrow.
    // First do a borrowed decode so we verify filtered decode with column_offset == 0 clears mmap_referenced.
    let mut fresh_bufs = RowGroupBuffers::new(allocator.clone());
    pm_decode_row_group(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &[(0, col_type)],
        0,
        0,
        rows,
    )?;
    assert!(fresh_bufs.is_mmap_referenced());
    assert!(fresh_bufs.column_bufs[0].borrowed_data);
    assert_eq!(fresh_bufs.column_bufs[0].data_vec.capacity(), 0);

    // Subsequent filtered decode at column_offset = 1 preserves mmap_referenced from slot 0.
    pm_decode_row_group_filtered::<false>(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        1,
        &[(0, col_type)],
        0,
        0,
        rows,
        &[1, 3, 5],
    )?;
    assert!(
        fresh_bufs.is_mmap_referenced(),
        "column_offset > 0 must preserve mmap_referenced from slot 0"
    );
    assert!(!fresh_bufs.column_bufs[1].borrowed_data);

    // Filtered decode at column_offset = 0 clears mmap_referenced and resets borrowed_data.
    pm_decode_row_group_filtered::<false>(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        0,
        &[(0, col_type)],
        0,
        0,
        rows,
        &[1, 3, 5],
    )?;
    assert!(!fresh_bufs.is_mmap_referenced());
    assert!(!fresh_bufs.column_bufs[0].borrowed_data);

    pm_decode_row_group_filtered::<true>(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        0,
        &[(0, col_type)],
        0,
        0,
        rows,
        &[1, 3, 5],
    )?;
    assert!(!fresh_bufs.is_mmap_referenced());
    assert!(!fresh_bufs.column_bufs[0].borrowed_data);

    // Check #2: reset_bufs = false must not borrow, and appending onto a borrowed buffer errors cleanly.
    let mut append_buf = ColumnChunkBuffers::new(allocator.clone());
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut append_buf,
        ColumnChunk {
            bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int64, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: col_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        4,
        "col",
        0,
        false,
        false,
        None,
        None,
        None,
        0,
        true,
    )?;
    assert!(
        !append_buf.borrowed_data,
        "reset_bufs = false must not borrow"
    );
    // Now borrow first, then verify appending with reset_bufs = false returns Err.
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut append_buf,
        ColumnChunk {
            bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int64, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: col_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        0,
        4,
        "col",
        0,
        true,
        false,
        None,
        None,
        None,
        0,
        true,
    )?;
    assert!(append_buf.borrowed_data);
    let append_err = decode_column_chunk_with_borrow(
        &mut ctx,
        &mut append_buf,
        ColumnChunk {
            bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int64, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: col_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        4,
        8,
        "col",
        0,
        false,
        false,
        None,
        None,
        None,
        0,
        true,
    );
    assert!(
        append_err.is_err(),
        "appending into borrowed buffer must fail cleanly"
    );

    // Check #4: type conversion (LONG -> DOUBLE, TIMESTAMP -> TIMESTAMP_NS) must NOT borrow.
    pm_decode_row_group(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &[(0, ColumnType::new(ColumnTypeTag::Double, 0))],
        0,
        0,
        rows,
    )?;
    assert!(
        !fresh_bufs.is_mmap_referenced(),
        "type conversion must not borrow"
    );
    assert!(!fresh_bufs.column_bufs[0].borrowed_data);

    // Check #4: col_top > 0 (null_count > 0 in _pm) must NOT borrow.
    let (pm_top_bytes, pm_top_fo) = build_single_col_pm(
        col_type,
        PhysicalType::Int64,
        1,
        Codec::Uncompressed,
        pad,
        page_bytes.len(),
        rows,
        Some(1), // col_top == 1
    )?;
    let pm_top_reader = ParquetMetaReader::from_file_size(&pm_top_bytes, pm_top_fo)?;
    pm_decode_row_group(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_top_reader,
        &[(0, col_type)],
        0,
        0,
        rows,
    )?;
    assert!(
        !fresh_bufs.is_mmap_referenced(),
        "col_top > 0 must not borrow"
    );
    assert!(!fresh_bufs.column_bufs[0].borrowed_data);
    assert_eq!(decoded_bytes(&fresh_bufs.column_bufs[0]), raw);

    // Check #7: Multi-page span must NOT borrow, while single-page slice inside a 2-page chunk DOES borrow
    // across sequential, DecodeProgress windowed, AND OffsetIndex direct-seek paths!
    let half = 8usize;
    let raw0 = &raw[..half * 8];
    let raw1 = &raw[half * 8..];
    let (p0, off0) = build_plain_page(PageMode::V2ZeroNulls, half, raw0, None, 0);
    let (p1, off1) = build_plain_page(PageMode::V2ZeroNulls, half, raw1, None, 0);
    assert_eq!(off0 % 8, off1 % 8);
    // Only if p0.len() is a multiple of 8 will p1 also be 8-byte aligned when concatenated;
    // pick a tiny custom padding? Even simpler: check page 0 aligned via place_with_mod8!
    let mut two_pages = Vec::with_capacity(p0.len() + p1.len());
    two_pages.extend_from_slice(&p0);
    two_pages.extend_from_slice(&p1);
    let (two_buf, two_pad) = place_with_mod8(&two_pages, off0, 0);
    let two_chunk_slice = &two_buf[two_pad..two_pad + two_pages.len()];

    let mut oi_pages = AcVec::new_in(allocator.clone());
    oi_pages.push(ValidatedPageLocation {
        rel_offset: 0,
        compressed_size: p0.len(),
        first_row_index: 0,
        row_count: half,
    })?;
    oi_pages.push(ValidatedPageLocation {
        rel_offset: p0.len(),
        compressed_size: p1.len(),
        first_row_index: half,
        row_count: half,
    })?;
    let oi = ValidatedOffsetIndex {
        pages: oi_pages,
        dict_range: None,
        rg_row_count: rows,
    };

    // Spanning pages [4, 12): MUST NOT borrow (sequential, OffsetIndex, and DecodeProgress).
    let mut span_buf = ColumnChunkBuffers::new(allocator.clone());
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut span_buf,
        ColumnChunk {
            bytes: ChunkBytes::from(two_chunk_slice),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int64, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: col_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        4,
        12,
        "col",
        0,
        true,
        false,
        None,
        Some(&oi),
        None,
        0,
        true,
    )?;
    assert!(!span_buf.borrowed_data, "multi-page span must not borrow");
    assert_eq!(decoded_bytes(&span_buf), &raw[4 * 8..12 * 8]);

    // Single-page slice [1, 6) inside page 0 via OffsetIndex direct-seek: MUST borrow!
    let mut oi_buf = ColumnChunkBuffers::new(allocator.clone());
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut oi_buf,
        ColumnChunk {
            bytes: ChunkBytes::from(two_chunk_slice),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int64, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: col_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        1,
        6,
        "col",
        0,
        true,
        false,
        None,
        Some(&oi),
        None,
        0,
        true,
    )?;
    assert!(
        oi_buf.borrowed_data,
        "OffsetIndex single-page slice must borrow"
    );
    assert_eq!(oi_buf.data_vec.capacity(), 0);
    assert_eq!(decoded_bytes(&oi_buf), &raw[8..6 * 8]);

    // Single-page slice [1, 6) via DecodeProgress windowed path: MUST borrow!
    let mut progress = DecodeProgress::default();
    progress.begin(false);
    let mut wp = WindowPages::default();
    let mut win_buf = ColumnChunkBuffers::new(allocator.clone());
    decode_column_chunk_with_borrow(
        &mut ctx,
        &mut win_buf,
        ColumnChunk {
            bytes: ChunkBytes::from(two_chunk_slice),
            compression: Compression::Uncompressed,
            descriptor: make_descriptor(PhysicalType::Int64, 1, 0),
            num_values: rows as i64,
        },
        QdbMetaCol {
            column_type: col_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        },
        1,
        6,
        "col",
        0,
        true,
        false,
        Some(WindowDecode { progress: progress.chunk(0), pages: &mut wp }),
        Some(&oi),
        None,
        0,
        true,
    )?;
    assert!(
        win_buf.borrowed_data,
        "DecodeProgress single-page window must borrow"
    );
    assert_eq!(win_buf.data_vec.capacity(), 0);
    assert_eq!(decoded_bytes(&win_buf), &raw[8..6 * 8]);

    // Lifecycle: subsequent normal decode (`allow_borrowed_data = false`) on SAME `RowGroupBuffers`
    // cleanly resets `borrowed_data` and `mmap_referenced` and populates `data_vec`.
    ctx.allow_borrowed_data = true;
    pm_decode_row_group(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &[(0, col_type)],
        0,
        0,
        rows,
    )?;
    assert!(fresh_bufs.is_mmap_referenced());
    assert!(fresh_bufs.column_bufs[0].borrowed_data);

    ctx.allow_borrowed_data = false;
    pm_decode_row_group(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &[(0, col_type)],
        0,
        0,
        rows,
    )?;
    assert!(!fresh_bufs.is_mmap_referenced());
    assert!(!fresh_bufs.column_bufs[0].borrowed_data);
    assert_eq!(
        fresh_bufs.column_bufs[0].data_ptr as *const u8,
        fresh_bufs.column_bufs[0].data_vec.as_ptr()
    );
    assert_eq!(decoded_bytes(&fresh_bufs.column_bufs[0]), raw);

    // RowGroupBuffers::reset() after borrowed decode clears both flags and pointers.
    ctx.allow_borrowed_data = true;
    pm_decode_row_group(
        &mut ctx,
        &mut fresh_bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &[(0, col_type)],
        0,
        0,
        rows,
    )?;
    assert!(fresh_bufs.is_mmap_referenced());
    fresh_bufs.reset();
    assert!(!fresh_bufs.is_mmap_referenced());
    assert!(!fresh_bufs.column_bufs[0].borrowed_data);
    assert!(fresh_bufs.column_bufs[0].data_ptr.is_null());
    assert_eq!(fresh_bufs.column_bufs[0].data_size, 0);

    Ok(())
}

#[test]
fn zero_copy_check3_compressed_and_non_plain_and_footer_col_top() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 64usize;
    let vals: Vec<i64> = (0..rows as i64).map(|i| i * 3 + 7).collect();

    // Helper to write a single-column Parquet file with specified codec, encoding, dictionary, and qdb col_top.
    let write_file =
        |compression: P1Compression, encoding: P1Encoding, dict: bool, col_top: usize| -> Vec<u8> {
            let schema = Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![Arc::new(
                        Type::primitive_type_builder("x", P1Type::INT64)
                            .with_repetition(P1Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    )])
                    .build()
                    .unwrap(),
            );
            let mut qdb_meta = QdbMeta::new(1);
            qdb_meta.schema.insert(
                0,
                QdbMetaCol {
                    column_type: ColumnType::new(ColumnTypeTag::Long, 0),
                    column_top: col_top,
                    format: None,
                    ascii: None,
                    id: Some(0),
                },
            );
            let props = Arc::new(
                WriterProperties::builder()
                    .set_writer_version(WriterVersion::PARQUET_2_0)
                    .set_compression(compression)
                    .set_dictionary_enabled(dict)
                    .set_encoding(encoding)
                    .set_key_value_metadata(Some(vec![KeyValue::new(
                        "questdb".to_string(),
                        qdb_meta.serialize().unwrap(),
                    )]))
                    .build(),
            );
            let mut buf = Vec::new();
            let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            let defs = vec![1i16; rows];
            col.typed::<Int64Type>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            col.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
            buf
        };

    let cases: &[(&str, P1Compression, P1Encoding, bool, usize)] = &[
        ("SNAPPY", P1Compression::SNAPPY, P1Encoding::PLAIN, false, 0),
        (
            "ZSTD",
            P1Compression::ZSTD(Default::default()),
            P1Encoding::PLAIN,
            false,
            0,
        ),
        (
            "LZ4_RAW",
            P1Compression::LZ4_RAW,
            P1Encoding::PLAIN,
            false,
            0,
        ),
        (
            "RLE_DICT",
            P1Compression::UNCOMPRESSED,
            P1Encoding::PLAIN,
            true,
            0,
        ),
        (
            "DELTA",
            P1Compression::UNCOMPRESSED,
            P1Encoding::DELTA_BINARY_PACKED,
            false,
            0,
        ),
        (
            "COL_TOP",
            P1Compression::UNCOMPRESSED,
            P1Encoding::PLAIN,
            false,
            5,
        ),
    ];

    for &(label, codec, enc, dict, col_top) in cases {
        let bytes = write_file(codec, enc, dict, col_top);
        let mut cursor = Cursor::new(bytes.as_slice());
        let decoder = ParquetDecoder::read(allocator.clone(), &mut cursor, bytes.len() as u64)?;
        let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
        ctx.allow_borrowed_data = true;
        let mut bufs = RowGroupBuffers::new(allocator.clone());
        decoder.decode_row_group(
            &mut ctx,
            &mut bufs,
            &[(0, ColumnType::new(ColumnTypeTag::Long, 0))],
            0,
            0,
            rows as u32,
        )?;
        assert!(
            !bufs.is_mmap_referenced(),
            "{label} must not zero-copy borrow"
        );
        assert!(
            !bufs.column_bufs[0].borrowed_data,
            "{label} borrowed_data must be false"
        );
        let got_bytes = decoded_bytes(&bufs.column_bufs[0]);
        let expected_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_eq!(got_bytes, expected_bytes, "{label} decoded values mismatch");
    }

    // Also verify ParquetDecoder (footer path) DOES borrow when uncompressed PLAIN, col_top=0, aligned!
    let plain_bytes = write_file(P1Compression::UNCOMPRESSED, P1Encoding::PLAIN, false, 0);
    let mut cursor = Cursor::new(plain_bytes.as_slice());
    let decoder = ParquetDecoder::read(allocator.clone(), &mut cursor, plain_bytes.len() as u64)?;
    let (chunk_start, _chunk_len) = decoder.metadata.row_groups[0].columns()[0].byte_range();
    // Place the parquet file in a backing buffer at whichever offset mod 8 aligns the page values.
    let mut borrowed_at_some_offset = false;
    for shift in 0..8usize {
        let mut shifted = vec![0u8; plain_bytes.len() + shift];
        shifted[shift..].copy_from_slice(&plain_bytes);
        let file_slice = &shifted[shift..];
        let mut ctx = DecodeContext::new(file_slice.as_ptr(), file_slice.len() as u64);
        ctx.allow_borrowed_data = true;
        let mut bufs = RowGroupBuffers::new(allocator.clone());
        decoder.decode_row_group(
            &mut ctx,
            &mut bufs,
            &[(0, ColumnType::new(ColumnTypeTag::Long, 0))],
            0,
            4,
            20,
        )?;
        let expected_bytes: Vec<u8> = vals[4..20].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_eq!(decoded_bytes(&bufs.column_bufs[0]), expected_bytes);
        if bufs.is_mmap_referenced() {
            borrowed_at_some_offset = true;
            let col = &bufs.column_bufs[0];
            assert!(col.borrowed_data);
            assert_eq!(col.data_vec.capacity(), 0);
            let file_base = file_slice.as_ptr() as usize;
            let ptr = col.data_ptr as usize;
            assert!(
                ptr >= file_base + chunk_start as usize
                    && ptr + col.data_size <= file_base + file_slice.len()
            );
            assert_eq!(ptr % 8, 0);
        }
    }
    assert!(
        borrowed_at_some_offset,
        "ParquetDecoder footer path must borrow when aligned"
    );
    Ok(())
}

/// Builds a synthetic multi-column `_pm` metadata blob for one row group.
fn build_multi_col_pm(
    cols: &[(ColumnType, PhysicalType, u8, Codec, usize, usize)],
    num_rows: usize,
) -> ParquetResult<(Vec<u8>, u64)> {
    let mut writer = ParquetMetaWriter::new();
    for (idx, &(col_type, physical_type, max_def_level, _, _, _)) in cols.iter().enumerate() {
        let (phys_u8, fixed_len) = phys_u8_and_len(physical_type);
        let rep = if max_def_level == 0 {
            FieldRepetition::Required
        } else {
            FieldRepetition::Optional
        };
        let name = format!("c{idx}");
        writer.add_column(
            &name,
            idx as i32,
            col_type.code(),
            ColumnFlags::new().with_repetition(rep),
            fixed_len,
            phys_u8,
            0,
            max_def_level,
        );
    }
    writer.parquet_footer(0, 0);

    let mut rg = RowGroupBlockBuilder::new(cols.len() as u32);
    rg.set_num_rows(num_rows as u64);
    for (idx, &(_, _, _, codec, chunk_start, chunk_len)) in cols.iter().enumerate() {
        let mut chunk = ColumnChunkRaw::zeroed();
        chunk.codec = codec as u8;
        chunk.num_values = num_rows as u64;
        chunk.byte_range_start = chunk_start as u64;
        chunk.total_compressed = chunk_len as u64;
        chunk.stat_flags = StatFlags::new().with_null_count().0;
        chunk.null_count = 0;
        rg.set_column_chunk(idx, chunk)?;
    }
    writer.add_row_group(rg);
    Ok(writer.finish()?)
}

#[test]
fn zero_copy_check6_max_def_level_2_v1_rle_rejected() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 8usize;
    let raw: Vec<u8> = (1..=rows as i32)
        .flat_map(|v| (v * 11).to_le_bytes())
        .collect();

    // [0x10, 0x01] is a single RLE run of 8 values equal to 1.
    // With max_def_level == 2, def level 1 means NULL (only def level 2 is present),
    // so zero-copy MUST reject it rather than treating the page as all-present.
    for def_stream in [&[0x10u8, 0x01][..], &[0x10u8, 0x02][..]] {
        let (page_bytes, values_offset) =
            build_plain_page(PageMode::V1RleAllOnes, rows, &raw, Some(def_stream), 0);
        let (backing, pad) = place_with_mod8(&page_bytes, values_offset, 0);
        let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
        ctx.allow_borrowed_data = true;
        let mut ref_bufs = ColumnChunkBuffers::new(allocator.clone());
        let ref_res = decode_column_chunk_with_borrow(
            &mut ctx,
            &mut ref_bufs,
            ColumnChunk {
                bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
                compression: Compression::Uncompressed,
                descriptor: make_descriptor(PhysicalType::Int32, 2, 0),
                num_values: rows as i64,
            },
            QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Int, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            },
            0,
            rows,
            "c",
            0,
            true,
            false,
            None,
            None,
            None,
            0,
            false,
        );
        let mut bufs = ColumnChunkBuffers::new(allocator.clone());
        let res = decode_column_chunk_with_borrow(
            &mut ctx,
            &mut bufs,
            ColumnChunk {
                bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
                compression: Compression::Uncompressed,
                descriptor: make_descriptor(PhysicalType::Int32, 2, 0),
                num_values: rows as i64,
            },
            QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Int, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            },
            0,
            rows,
            "c",
            0,
            true,
            false,
            None,
            None,
            None,
            0,
            true,
        );
        assert!(
            !bufs.borrowed_data,
            "max_def_level == 2 must reject zero-copy for def stream {def_stream:?}"
        );
        assert_eq!(res.is_ok(), ref_res.is_ok());
        if res.is_ok() {
            assert_eq!(decoded_bytes(&bufs), decoded_bytes(&ref_bufs));
            assert!(bufs.data_vec.capacity() >= rows * 4);
        }
    }
    Ok(())
}

#[test]
fn zero_copy_check3_v2_compressed_codec_with_is_compressed_false_rejected() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 16usize;
    let raw: Vec<u8> = (0..rows as i64)
        .flat_map(|v| (v * 13 - 5).to_le_bytes())
        .collect();
    // build_plain_page(V2ZeroNulls) emits DataPageHeaderV2 with is_compressed = Some(false).
    let (page_bytes, values_offset) = build_plain_page(PageMode::V2ZeroNulls, rows, &raw, None, 0);
    let (backing, pad) = place_with_mod8(&page_bytes, values_offset, 0);
    let col_type = ColumnType::new(ColumnTypeTag::Long, 0);

    for compression in [Compression::Snappy, Compression::Lz4Raw, Compression::Zstd] {
        let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
        ctx.allow_borrowed_data = true;
        let mut bufs = ColumnChunkBuffers::new(allocator.clone());
        let decoded = decode_column_chunk_with_borrow(
            &mut ctx,
            &mut bufs,
            ColumnChunk {
                bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
                compression,
                descriptor: make_descriptor(PhysicalType::Int64, 1, 0),
                num_values: rows as i64,
            },
            QdbMetaCol {
                column_type: col_type,
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            },
            0,
            rows,
            "c",
            0,
            true,
            false,
            None,
            None,
            None,
            0,
            true,
        )?;
        assert_eq!(decoded, rows);
        assert!(
            !bufs.borrowed_data,
            "DataPageV2 with compression {compression:?} and is_compressed=Some(false) must not borrow"
        );
        assert!(bufs.data_vec.capacity() >= rows * 8);
        assert_eq!(decoded_bytes(&bufs), raw);
    }
    Ok(())
}

#[test]
fn zero_copy_reset_trailing_slots_on_narrower_reuse() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 16usize;
    let col_type = ColumnType::new(ColumnTypeTag::Long, 0);

    let raws: [Vec<u8>; 3] = [
        (0..rows as i64)
            .flat_map(|v| (v + 100).to_le_bytes())
            .collect(),
        (0..rows as i64)
            .flat_map(|v| (v + 200).to_le_bytes())
            .collect(),
        (0..rows as i64)
            .flat_map(|v| (v + 300).to_le_bytes())
            .collect(),
    ];

    // Pack 3 separate aligned V2ZeroNulls pages into one backing buffer so each chunk's values
    // start on an 8-byte boundary.
    let mut pages = Vec::with_capacity(3);
    for raw in &raws {
        pages.push(build_plain_page(PageMode::V2ZeroNulls, rows, raw, None, 0));
    }
    let total_len: usize = pages.iter().map(|(p, _)| p.len() + 16).sum();
    let mut backing = vec![0u8; total_len + 16];
    let base_addr = backing.as_ptr() as usize;
    let mut cursor = 0usize;
    let mut chunk_spans = [(0usize, 0usize); 3];
    for (idx, (page, val_off)) in pages.iter().enumerate() {
        let rem = (base_addr + cursor + *val_off) % 8;
        let pad = (8 - rem) % 8;
        let start = cursor + pad;
        backing[start..start + page.len()].copy_from_slice(page);
        assert_eq!((base_addr + start + *val_off) % 8, 0);
        chunk_spans[idx] = (start, page.len());
        cursor = start + page.len();
    }

    let (pm_bytes, pm_fo) = build_multi_col_pm(
        &[
            (
                col_type,
                PhysicalType::Int64,
                1,
                Codec::Uncompressed,
                chunk_spans[0].0,
                chunk_spans[0].1,
            ),
            (
                col_type,
                PhysicalType::Int64,
                1,
                Codec::Uncompressed,
                chunk_spans[1].0,
                chunk_spans[1].1,
            ),
            (
                col_type,
                PhysicalType::Int64,
                1,
                Codec::Uncompressed,
                chunk_spans[2].0,
                chunk_spans[2].1,
            ),
        ],
        rows,
    )?;
    let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_fo)?;
    let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
    let mut bufs = RowGroupBuffers::new(allocator.clone());

    let three_cols = [(0, col_type), (1, col_type), (2, col_type)];
    let one_col = [(0, col_type)];

    // 1) 3-column borrowed decode followed by 1-column non-borrowed decode on the SAME RowGroupBuffers.
    ctx.allow_borrowed_data = true;
    pm_decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &three_cols,
        0,
        0,
        rows,
    )?;
    assert!(bufs.is_mmap_referenced());
    assert_eq!(bufs.column_bufs.len(), 3);
    for i in 0..3 {
        assert!(bufs.column_bufs[i].borrowed_data);
        assert_eq!(bufs.column_bufs[i].data_size, rows * 8);
        assert_eq!(bufs.column_bufs[i].data_vec.capacity(), 0);
    }
    assert_eq!(bufs.row_bytes(), 3 * rows * 8);

    ctx.allow_borrowed_data = false;
    pm_decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &one_col,
        0,
        0,
        rows,
    )?;
    assert!(!bufs.is_mmap_referenced());
    assert!(!bufs.column_bufs[0].borrowed_data);
    assert_eq!(decoded_bytes(&bufs.column_bufs[0]), raws[0]);
    for i in 1..3 {
        assert!(
            !bufs.column_bufs[i].borrowed_data,
            "trailing slot {i} borrowed_data must be reset"
        );
        assert_eq!(
            bufs.column_bufs[i].data_size, 0,
            "trailing slot {i} data_size must be 0"
        );
        assert!(
            bufs.column_bufs[i].data_ptr.is_null(),
            "trailing slot {i} data_ptr must be null"
        );
    }
    assert_eq!(
        bufs.row_bytes(),
        rows * 8,
        "row_bytes() must reflect only the 1-column decode"
    );

    // 2) Verify owned data_vec capacities on trailing slots are preserved across reset_trailing_slots.
    ctx.allow_borrowed_data = false;
    pm_decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &three_cols,
        0,
        0,
        rows,
    )?;
    let cap1 = bufs.column_bufs[1].data_vec.capacity();
    let cap2 = bufs.column_bufs[2].data_vec.capacity();
    assert!(cap1 >= rows * 8 && cap2 >= rows * 8);

    ctx.allow_borrowed_data = true;
    pm_decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &one_col,
        0,
        0,
        rows,
    )?;
    assert!(bufs.is_mmap_referenced());
    assert!(bufs.column_bufs[0].borrowed_data);
    assert_eq!(bufs.row_bytes(), rows * 8);
    assert_eq!(bufs.column_bufs[1].data_vec.capacity(), cap1);
    assert_eq!(bufs.column_bufs[2].data_vec.capacity(), cap2);
    assert_eq!(bufs.column_bufs[1].data_size, 0);
    assert_eq!(bufs.column_bufs[2].data_size, 0);

    // 3) Verify decode_row_group_range clears trailing borrowed slots.
    ctx.allow_borrowed_data = true;
    pm_decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &three_cols,
        0,
        0,
        rows,
    )?;
    assert!(bufs.is_mmap_referenced());
    pm_decode_row_group_range(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &one_col,
        0,
        0,
    )?;
    assert!(!bufs.is_mmap_referenced());
    assert_eq!(bufs.row_bytes(), rows * 8);
    for i in 1..3 {
        assert!(!bufs.column_bufs[i].borrowed_data);
        assert_eq!(bufs.column_bufs[i].data_size, 0);
        assert!(bufs.column_bufs[i].data_ptr.is_null());
    }

    // 4) Verify decode_row_group_filtered (column_offset == 0) clears trailing borrowed slots.
    pm_decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &three_cols,
        0,
        0,
        rows,
    )?;
    assert!(bufs.is_mmap_referenced());
    pm_decode_row_group_filtered::<false>(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        0,
        &one_col,
        0,
        0,
        rows,
        &[1, 3, 5, 7],
    )?;
    assert!(!bufs.is_mmap_referenced());
    assert_eq!(bufs.row_bytes(), 4 * 8);
    for i in 1..3 {
        assert!(!bufs.column_bufs[i].borrowed_data);
        assert_eq!(bufs.column_bufs[i].data_size, 0);
        assert!(bufs.column_bufs[i].data_ptr.is_null());
    }

    // 5) Verify install_external_views (column_offset == 0) clears trailing borrowed slots.
    pm_decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&backing),
        &pm_reader,
        &three_cols,
        0,
        0,
        rows,
    )?;
    assert!(bufs.is_mmap_referenced());
    let ext_view = ExternalColumnView {
        data_ptr: raws[0].as_ptr() as *mut u8,
        data_size: raws[0].len(),
        aux_ptr: std::ptr::null_mut(),
        aux_size: 0,
    };
    bufs.install_external_views(0, &[ext_view])?;
    assert!(!bufs.is_mmap_referenced());
    for i in 1..3 {
        assert!(!bufs.column_bufs[i].borrowed_data);
        assert_eq!(bufs.column_bufs[i].data_size, 0);
        assert!(bufs.column_bufs[i].data_ptr.is_null());
    }

    // 6) Verify ParquetDecoder footer path (decode_row_group & decode_row_group_filtered with
    //    both non-empty and empty filter) clears trailing slots.
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(vec![
                Arc::new(
                    Type::primitive_type_builder("a", P1Type::INT64)
                        .with_repetition(P1Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("b", P1Type::INT64)
                        .with_repetition(P1Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("c", P1Type::INT64)
                        .with_repetition(P1Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                ),
            ])
            .build()
            .unwrap(),
    );
    let mut qdb_meta = QdbMeta::new(3);
    for i in 0..3 {
        qdb_meta.schema.insert(
            i,
            QdbMetaCol {
                column_type: col_type,
                column_top: 0,
                format: None,
                ascii: None,
                id: Some(i as i32),
            },
        );
    }
    let props = Arc::new(
        WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_compression(P1Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_encoding(P1Encoding::PLAIN)
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "questdb".to_string(),
                qdb_meta.serialize().unwrap(),
            )]))
            .build(),
    );
    let mut file_bytes = Vec::new();
    {
        let mut writer = SerializedFileWriter::new(&mut file_bytes, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let defs = vec![1i16; rows];
        for col_i in 0..3i64 {
            let vals: Vec<i64> = (0..rows as i64).map(|r| r + col_i * 1000).collect();
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<Int64Type>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            col.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
    }
    let mut cur = Cursor::new(file_bytes.as_slice());
    let decoder = ParquetDecoder::read(allocator.clone(), &mut cur, file_bytes.len() as u64)?;
    let mut fctx = DecodeContext::new(file_bytes.as_ptr(), file_bytes.len() as u64);
    let mut fbufs = RowGroupBuffers::new(allocator.clone());

    fctx.allow_borrowed_data = true;
    decoder.decode_row_group(&mut fctx, &mut fbufs, &three_cols, 0, 0, rows as u32)?;
    assert_eq!(fbufs.row_bytes(), 3 * rows * 8);

    fctx.allow_borrowed_data = false;
    decoder.decode_row_group(&mut fctx, &mut fbufs, &one_col, 0, 0, rows as u32)?;
    assert!(!fbufs.is_mmap_referenced());
    assert_eq!(fbufs.row_bytes(), rows * 8);
    for i in 1..3 {
        assert!(!fbufs.column_bufs[i].borrowed_data);
        assert_eq!(fbufs.column_bufs[i].data_size, 0);
        assert!(fbufs.column_bufs[i].data_ptr.is_null());
    }

    decoder.decode_row_group(&mut fctx, &mut fbufs, &three_cols, 0, 0, rows as u32)?;
    decoder.decode_row_group_filtered::<false>(
        &mut fctx,
        &mut fbufs,
        0,
        &one_col,
        0,
        0,
        rows as u32,
        &[0, 2, 4],
    )?;
    assert_eq!(fbufs.row_bytes(), 3 * 8);
    for i in 1..3 {
        assert_eq!(fbufs.column_bufs[i].data_size, 0);
        assert!(fbufs.column_bufs[i].data_ptr.is_null());
    }

    // Empty filter early-return branch on decode_row_group_filtered::<false>
    decoder.decode_row_group(&mut fctx, &mut fbufs, &three_cols, 0, 0, rows as u32)?;
    decoder.decode_row_group_filtered::<false>(
        &mut fctx,
        &mut fbufs,
        0,
        &one_col,
        0,
        0,
        rows as u32,
        &[],
    )?;
    assert!(!fbufs.is_mmap_referenced());
    assert_eq!(fbufs.row_bytes(), 0);
    for i in 0..3 {
        assert!(!fbufs.column_bufs[i].borrowed_data);
        assert_eq!(fbufs.column_bufs[i].data_size, 0);
        assert!(fbufs.column_bufs[i].data_ptr.is_null());
    }

    Ok(())
}

#[test]
fn zero_copy_mid_rg_failure_after_col0_borrows_corrupt_and_oom() -> ParquetResult<()> {
    let col_type = ColumnType::new(ColumnTypeTag::Long, 0);
    let rows = 256usize;
    let raw0: Vec<u8> = (0..rows as i64)
        .flat_map(|v| (v * 7 + 1).to_le_bytes())
        .collect();
    let raw1: Vec<u8> = (0..rows as i64)
        .flat_map(|v| (v * 11 + 2).to_le_bytes())
        .collect();
    let (page0, off0) = build_plain_page(PageMode::V2ZeroNulls, rows, &raw0, None, 0);
    let (page1, off1) = build_plain_page(PageMode::V2ZeroNulls, rows, &raw1, None, 0);

    // Subcase A: Col 0 borrows (aligned), Col 1 is corrupt bytes -> error, 0 leak, clean reuse.
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        let corrupt = [0xffu8, 0xff, 0xff, 0xff];

        let mut backing = vec![0u8; page0.len() + corrupt.len() + 32];
        let base = backing.as_ptr() as usize;
        let pad0 = (8 - ((base + off0) % 8)) % 8;
        backing[pad0..pad0 + page0.len()].copy_from_slice(&page0);
        let start1 = pad0 + page0.len();
        backing[start1..start1 + corrupt.len()].copy_from_slice(&corrupt);

        let (pm_bytes, pm_fo) = build_multi_col_pm(
            &[
                (
                    col_type,
                    PhysicalType::Int64,
                    1,
                    Codec::Uncompressed,
                    pad0,
                    page0.len(),
                ),
                (
                    col_type,
                    PhysicalType::Int64,
                    1,
                    Codec::Uncompressed,
                    start1,
                    corrupt.len(),
                ),
            ],
            rows,
        )?;
        let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_fo)?;

        {
            let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
            ctx.allow_borrowed_data = true;
            let mut bufs = RowGroupBuffers::new(allocator.clone());

            let err = pm_decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&backing),
                &pm_reader,
                &[(0, col_type), (1, col_type)],
                0,
                0,
                rows,
            );
            assert!(err.is_err(), "corrupt col 1 must fail mid-RG decode");
            assert!(bufs.column_bufs[0].borrowed_data);

            // Clean subsequent decode on the same RowGroupBuffers (non-borrowed then borrowed).
            ctx.allow_borrowed_data = false;
            let n = pm_decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&backing),
                &pm_reader,
                &[(0, col_type)],
                0,
                0,
                rows,
            )?;
            assert_eq!(n, rows);
            assert!(!bufs.is_mmap_referenced());
            assert_eq!(decoded_bytes(&bufs.column_bufs[0]), raw0);
            assert_eq!(bufs.row_bytes(), rows * 8);

            ctx.allow_borrowed_data = true;
            let n2 = pm_decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&backing),
                &pm_reader,
                &[(0, col_type)],
                0,
                0,
                rows,
            )?;
            assert_eq!(n2, rows);
            assert!(bufs.is_mmap_referenced());
            assert_eq!(decoded_bytes(&bufs.column_bufs[0]), raw0);
            assert_eq!(bufs.row_bytes(), rows * 8);

            // Also verify corrupt col 1 over ColumnChunkSource::Extents.
            let mut read_file = ReadFile::new(&backing, 0);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut io_ctx = DecodeContext::new(std::ptr::null(), 0);
            io_ctx.progress = &mut progress;
            io_ctx.allow_borrowed_data = true;
            loop {
                let res = list_missing(
                    &mut io_ctx,
                    &allocator,
                    read_file.extents(),
                    &pm_reader,
                    &[(0, col_type), (1, col_type)],
                    0,
                    &WantedRows::Range(0..rows),
                );
                if res.is_err() || !read_file.read_missing() {
                    break;
                }
            }
            let io_err = pm_decode_row_group(
                &mut io_ctx,
                &mut bufs,
                ColumnChunkSource::Extents(read_file.extents()),
                &pm_reader,
                &[(0, col_type), (1, col_type)],
                0,
                0,
                rows,
            );
            assert!(io_err.is_err(), "corrupt col 1 over Extents must fail");
        }
        assert_eq!(
            tas.tracker_used(),
            0,
            "corrupt mid-RG must leak 0 tracked bytes"
        );
        assert_eq!(
            tas.rss_mem_used(),
            0,
            "corrupt mid-RG must leak 0 RSS bytes"
        );
    }

    // Subcase B: Col 0 borrows (0 heap bytes), Col 1 is misaligned and hits OOM on data_vec alloc.
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();

        let mut backing = vec![0u8; page0.len() + page1.len() + 32];
        let base = backing.as_ptr() as usize;
        let pad0 = (8 - ((base + off0) % 8)) % 8;
        backing[pad0..pad0 + page0.len()].copy_from_slice(&page0);
        // Deliberately misalign Col 1 values (mod 8 == 1) so Col 1 MUST allocate 2048B in data_vec.
        let after0 = pad0 + page0.len();
        let cur1 = (base + after0 + off1) % 8;
        let pad1 = (1 + 8 - cur1) % 8;
        let start1 = after0 + pad1;
        backing[start1..start1 + page1.len()].copy_from_slice(&page1);
        assert_eq!((base + pad0 + off0) % 8, 0);
        assert_eq!((base + start1 + off1) % 8, 1);

        let (pm_bytes, pm_fo) = build_multi_col_pm(
            &[
                (
                    col_type,
                    PhysicalType::Int64,
                    1,
                    Codec::Uncompressed,
                    pad0,
                    page0.len(),
                ),
                (
                    col_type,
                    PhysicalType::Int64,
                    1,
                    Codec::Uncompressed,
                    start1,
                    page1.len(),
                ),
            ],
            rows,
        )?;
        let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_fo)?;

        {
            let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
            ctx.allow_borrowed_data = true;
            let mut bufs = RowGroupBuffers::new(allocator.clone());
            // Pre-allocate the 2 column buffer descriptors so only Col 1's 2048B data_vec triggers OOM.
            bufs.ensure_n_columns(2)?;
            let baseline = tas.tracker_used();
            tas.set_tracker_limit(baseline + 64);

            let oom_err = pm_decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&backing),
                &pm_reader,
                &[(0, col_type), (1, col_type)],
                0,
                0,
                rows,
            );
            assert!(
                oom_err.is_err(),
                "Col 1 allocation must hit OOM under tight tracker limit"
            );
            assert!(
                bufs.column_bufs[0].borrowed_data,
                "Col 0 borrowed before Col 1 hit OOM"
            );

            // Even under the tight limit, a subsequent 1-column borrowed decode of Col 0 succeeds
            // and resets trailing slot 1 cleanly.
            let n = pm_decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&backing),
                &pm_reader,
                &[(0, col_type)],
                0,
                0,
                rows,
            )?;
            assert_eq!(n, rows);
            assert!(bufs.is_mmap_referenced());
            assert!(bufs.column_bufs[0].borrowed_data);
            assert_eq!(bufs.column_bufs[1].data_size, 0);
            assert_eq!(bufs.row_bytes(), rows * 8);
            assert_eq!(decoded_bytes(&bufs.column_bufs[0]), raw0);

            // Lift the limit and verify full 2-column decode succeeds cleanly on the same RowGroupBuffers.
            tas.set_tracker_limit(usize::MAX);
            let n_full = pm_decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&backing),
                &pm_reader,
                &[(0, col_type), (1, col_type)],
                0,
                0,
                rows,
            )?;
            assert_eq!(n_full, rows);
            assert!(bufs.is_mmap_referenced());
            assert!(bufs.column_bufs[0].borrowed_data);
            assert!(!bufs.column_bufs[1].borrowed_data);
            assert_eq!(decoded_bytes(&bufs.column_bufs[0]), raw0);
            assert_eq!(decoded_bytes(&bufs.column_bufs[1]), raw1);
            assert_eq!(bufs.row_bytes(), 2 * rows * 8);
        }
        assert_eq!(
            tas.tracker_used(),
            0,
            "OOM mid-RG must leak 0 tracked bytes"
        );
        assert_eq!(tas.rss_mem_used(), 0, "OOM mid-RG must leak 0 RSS bytes");
    }

    Ok(())
}

fn read_varchar_slice_entry(entry: &[u8]) -> Option<String> {
    let header = u32::from_le_bytes(entry[0..4].try_into().unwrap());
    if header == 4 {
        return None;
    }
    let len = (header >> 4) as usize;
    let ptr = u64::from_le_bytes(entry[8..16].try_into().unwrap()) as *const u8;
    // SAFETY: Caller ensures the backing buffer or copied data_vec outlives this read.
    let bytes = unsafe { slice::from_raw_parts(ptr, len) };
    Some(String::from_utf8(bytes.to_vec()).unwrap())
}

fn write_varchar_test_parquet(
    rows: usize,
    page_rows: usize,
    compression: P1Compression,
    encoding: Option<P1Encoding>,
    is_repeated: bool,
) -> (Vec<u8>, Vec<u8>, u64) {
    use crate::parquet::qdb_metadata::QDB_META_KEY;
    use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet2::read::read_metadata_with_size;

    let mut qdb_meta = QdbMeta::new(2);
    for tag in [ColumnTypeTag::Long, ColumnTypeTag::Varchar] {
        qdb_meta.schema.push(QdbMetaCol {
            column_type: tag.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        });
    }
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(vec![
                Arc::new(
                    Type::primitive_type_builder("l", P1Type::INT64)
                        .with_id(Some(0))
                        .with_repetition(P1Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    Type::primitive_type_builder("v", P1Type::BYTE_ARRAY)
                        .with_id(Some(1))
                        .with_repetition(P1Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                ),
            ])
            .build()
            .unwrap(),
    );
    let mut props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(compression)
        .set_data_page_row_count_limit(page_rows)
        .set_write_batch_size(page_rows)
        .set_dictionary_enabled(encoding.is_none())
        .set_key_value_metadata(Some(vec![KeyValue::new(
            QDB_META_KEY.to_string(),
            qdb_meta.serialize().unwrap(),
        )]));
    if let Some(enc) = encoding {
        props = props.set_column_encoding("v".into(), enc);
    }
    let mut cursor = Cursor::new(Vec::new());
    let mut writer =
        SerializedFileWriter::new(&mut cursor, schema, Arc::new(props.build())).unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let longs: Vec<i64> = (0..rows).filter(|r| r % 7 != 0).map(|r| r as i64).collect();
    let long_defs: Vec<i16> = (0..rows).map(|r| i16::from(r % 7 != 0)).collect();
    let mut c0 = rg.next_column().unwrap().unwrap();
    c0.typed::<Int64Type>()
        .write_batch(&longs, Some(&long_defs), None)
        .unwrap();
    c0.close().unwrap();

    let varchars: Vec<ByteArray> = (0..rows)
        .filter(|r| r % 5 != 0)
        .map(|r| ByteArray::from(test_varchar_value(r, is_repeated).as_str()))
        .collect();
    let v_defs: Vec<i16> = (0..rows).map(|r| i16::from(r % 5 != 0)).collect();
    let mut c1 = rg.next_column().unwrap().unwrap();
    c1.typed::<ByteArrayType>()
        .write_batch(&varchars, Some(&v_defs), None)
        .unwrap();
    c1.close().unwrap();
    rg.close().unwrap();
    writer.close().unwrap();
    let parquet = cursor.into_inner();
    let metadata =
        read_metadata_with_size(&mut Cursor::new(&parquet), parquet.len() as u64).unwrap();
    let (pm_bytes, pm_size) =
        convert_from_parquet(&metadata, Some(&qdb_meta), 0, 0, &NoBloomFilterSource, None).unwrap();
    (parquet, pm_bytes, pm_size)
}

fn test_varchar_value(row: usize, is_repeated: bool) -> String {
    if row % 17 == 1 {
        String::new()
    } else if row % 17 == 2 {
        format!("s{}", row % 9)
    } else if is_repeated {
        format!("repeated-dictionary-value-long-string-{}", row % 11)
    } else {
        format!(
            "uncompressed-varchar-payload-{row:05}-{}",
            "z".repeat(row % 19)
        )
    }
}

/// M5-C1: Uncompressed `VarcharSlice` decoding across PLAIN, DELTA_LENGTH_BYTE_ARRAY, and
/// RLE_DICTIONARY (non-LAYOUT_DICT) must:
/// 1) set `borrowed_varchar_bytes` and `bufs.is_mmap_referenced()` when borrowing from mmap
///    (`allow_borrowed_data = true`, `copies_varchar_slices = false`),
/// 2) copy uncompressed bytes when `allow_borrowed_data = false` (e.g. unpinned `read_parquet()`)
///    OR `copies_varchar_slices = true`, leaving `borrowed_varchar_bytes == false` and
///    `is_mmap_referenced() == false`, so decoded slices survive overwriting & dropping the
///    source buffer without use-after-unmap.
#[test]
fn uncompressed_varchar_slice_borrowing_and_unpinned_copy_safety() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 300usize;
    let v_col = [(1i32, ColumnTypeTag::VarcharSlice.into_type())];
    let filter_rows: Vec<i64> = (0..rows as i64).step_by(3).collect();

    for (label, encoding, is_repeated) in [
        ("PLAIN", Some(P1Encoding::PLAIN), false),
        (
            "DELTA_LENGTH_BYTE_ARRAY",
            Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
            false,
        ),
        ("RLE_DICTIONARY", None, true),
    ] {
        let (parquet, pm_bytes, pm_size) = write_varchar_test_parquet(
            rows,
            60,
            P1Compression::UNCOMPRESSED,
            encoding,
            is_repeated,
        );
        let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size)?;
        let expected_all: Vec<Option<String>> = (0..rows)
            .map(|r| (r % 5 != 0).then(|| test_varchar_value(r, is_repeated)))
            .collect();
        let expected_filtered: Vec<Option<String>> = filter_rows
            .iter()
            .map(|&r| (r % 5 != 0).then(|| test_varchar_value(r as usize, is_repeated)))
            .collect();

        // 1. Pinned mmap (`allow_borrowed_data = true`): borrows directly & reports mmap_referenced.
        for use_progress in [false, true] {
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            ctx.allow_borrowed_data = true;
            if use_progress {
                ctx.progress = &mut progress as *mut DecodeProgress;
            }
            let mut bufs = RowGroupBuffers::new(allocator.clone());
            pm_decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&parquet),
                &pm_reader,
                &v_col,
                0,
                0,
                rows,
            )?;
            assert!(
                bufs.column_bufs[0].borrowed_varchar_bytes,
                "{label} progress={use_progress}: expected borrowed_varchar_bytes"
            );
            assert!(
                bufs.is_mmap_referenced(),
                "{label} progress={use_progress}: expected mmap_referenced"
            );
            let actual: Vec<Option<String>> = bufs.column_bufs[0]
                .aux_vec
                .as_chunks::<16>()
                .0
                .iter()
                .map(|e| read_varchar_slice_entry(e))
                .collect();
            assert_eq!(actual, expected_all, "{label} borrowed contiguous parity");

            // Filtered pinned borrow
            let mut f_bufs = RowGroupBuffers::new(allocator.clone());
            pm_decode_row_group_filtered::<false>(
                &mut ctx,
                &mut f_bufs,
                ColumnChunkSource::File(&parquet),
                &pm_reader,
                0,
                &v_col,
                0,
                0,
                rows,
                &filter_rows,
            )?;
            assert!(
                f_bufs.column_bufs[0].borrowed_varchar_bytes,
                "{label} progress={use_progress}: filtered expected borrowed_varchar_bytes"
            );
            assert!(
                f_bufs.is_mmap_referenced(),
                "{label} progress={use_progress}: filtered expected mmap_referenced"
            );
            let f_actual: Vec<Option<String>> = f_bufs.column_bufs[0]
                .aux_vec
                .as_chunks::<16>()
                .0
                .iter()
                .map(|e| read_varchar_slice_entry(e))
                .collect();
            assert_eq!(
                f_actual, expected_filtered,
                "{label} borrowed filtered parity"
            );
        }

        // 2. Unpinned `ParquetDecoder` (`read_parquet()`, `allow_borrowed_data = false`),
        // 2. Borrow-disallowed paths: `ColumnChunkSource::File` with `allow_borrowed_data = false`,
        //    `_pm` transient `ColumnChunkSource::Buffers`, explicit `copies_varchar_slices = true`,
        //    and Legacy `ParquetDecoder` (`read_parquet()`).
        //    Poison & drop backing Vec before reading every decoded VarcharSlice!
        for &(allow_borrowed, copies_varchar) in &[(false, false), (true, true)] {
            for use_progress in [false, true] {
                let mut ephemeral = parquet.clone();
                let mut progress = DecodeProgress::default();
                progress.begin(false);
                let mut ctx = DecodeContext::new(ephemeral.as_ptr(), ephemeral.len() as u64);
                ctx.allow_borrowed_data = allow_borrowed;
                ctx.copies_varchar_slices = copies_varchar;
                if use_progress {
                    ctx.progress = &mut progress as *mut DecodeProgress;
                }
                let mut bufs = RowGroupBuffers::new(allocator.clone());
                let mut f_bufs = RowGroupBuffers::new(allocator.clone());
                let mut f_null_bufs = RowGroupBuffers::new(allocator.clone());
                let mut buf_src_bufs = RowGroupBuffers::new(allocator.clone());
                pm_decode_row_group(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&ephemeral),
                    &pm_reader,
                    &v_col,
                    0,
                    0,
                    rows,
                )?;
                pm_decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut f_bufs,
                    ColumnChunkSource::File(&ephemeral),
                    &pm_reader,
                    0,
                    &v_col,
                    0,
                    0,
                    rows,
                    &filter_rows,
                )?;
                if !use_progress && !copies_varchar {
                    pm_decode_row_group_filtered::<true>(
                        &mut ctx,
                        &mut f_null_bufs,
                        ColumnChunkSource::File(&ephemeral),
                        &pm_reader,
                        0,
                        &v_col,
                        0,
                        0,
                        rows,
                        &filter_rows,
                    )?;
                }
                if !copies_varchar {
                    let c1 = pm_reader.row_group(0)?.column_chunk(1)?;
                    let chunk_ptr =
                        unsafe { ephemeral.as_ptr().add(c1.byte_range_start as usize) } as u64;
                    let chunks_pair = [chunk_ptr, c1.total_compressed];
                    let mut buf_ctx = DecodeContext::new(std::ptr::null(), 0);
                    pm_decode_row_group(
                        &mut buf_ctx,
                        &mut buf_src_bufs,
                        ColumnChunkSource::Buffers(&chunks_pair),
                        &pm_reader,
                        &v_col,
                        0,
                        0,
                        rows,
                    )?;
                }

                // Legacy ParquetDecoder path (no _pm, as used by read_parquet()).
                let decoder = ParquetDecoder::read(
                    allocator.clone(),
                    &mut Cursor::new(&ephemeral),
                    ephemeral.len() as u64,
                )?;
                let mut leg_progress = DecodeProgress::default();
                leg_progress.begin(false);
                let mut leg_ctx = DecodeContext::new(ephemeral.as_ptr(), ephemeral.len() as u64);
                leg_ctx.allow_borrowed_data = allow_borrowed;
                leg_ctx.copies_varchar_slices = copies_varchar;
                if use_progress {
                    leg_ctx.progress = &mut leg_progress as *mut DecodeProgress;
                }
                let mut leg_bufs = RowGroupBuffers::new(allocator.clone());
                decoder.decode_row_group(&mut leg_ctx, &mut leg_bufs, &v_col, 0, 0, rows as u32)?;
                let mut leg_f_bufs = RowGroupBuffers::new(allocator.clone());
                decoder.decode_row_group_filtered::<false>(
                    &mut leg_ctx,
                    &mut leg_f_bufs,
                    0,
                    &v_col,
                    0,
                    0,
                    rows as u32,
                    &filter_rows,
                )?;

                // Poison & drop backing buffer before reading ANY decoded slice!
                ephemeral.fill(0xDE);
                drop(ephemeral);
                drop(decoder);
                progress.forget();
                leg_progress.forget();

                let expected_fill_nulls: Vec<Option<String>> = (0..rows)
                    .map(|r| {
                        if filter_rows.binary_search(&(r as i64)).is_ok() {
                            expected_all[r].clone()
                        } else {
                            None
                        }
                    })
                    .collect();
                let mut to_check: Vec<(&str, &RowGroupBuffers, &Vec<Option<String>>)> = vec![
                    ("pm-contig", &bufs, &expected_all),
                    ("pm-filtered", &f_bufs, &expected_filtered),
                    ("legacy-contig", &leg_bufs, &expected_all),
                    ("legacy-filtered", &leg_f_bufs, &expected_filtered),
                ];
                if !use_progress && !copies_varchar {
                    to_check.push(("pm-filtered-fill-nulls", &f_null_bufs, &expected_fill_nulls));
                }
                if !copies_varchar {
                    to_check.push(("pm-buffers", &buf_src_bufs, &expected_all));
                }

                for (tag, b, exp) in to_check {
                    assert!(
                        !b.column_bufs[0].borrowed_varchar_bytes,
                        "{label} {tag} allow={allow_borrowed} copies={copies_varchar} prog={use_progress}: must not borrow varchar"
                    );
                    assert!(
                        !b.is_mmap_referenced(),
                        "{label} {tag} allow={allow_borrowed} copies={copies_varchar} prog={use_progress}: must not reference mmap"
                    );
                    let actual: Vec<Option<String>> = b.column_bufs[0]
                        .aux_vec
                        .as_chunks::<16>()
                        .0
                        .iter()
                        .map(|e| read_varchar_slice_entry(e))
                        .collect();
                    assert_eq!(
                        actual, *exp,
                        "{label} {tag} allow={allow_borrowed} copies={copies_varchar} prog={use_progress}: corrupted after backing drop"
                    );
                }
            }
        }
    }
    Ok(())
}

/// M5-M5: Non-windowed filtered decode (`ctx.progress == null`) with a valid `OffsetIndex` must
/// seek directly to target pages (skipping poisoned earlier pages) for both `FILL_NULLS = false`
/// and `FILL_NULLS = true`, across PLAIN, RLE_DICTIONARY, `LAYOUT_DICT`, and uncompressed
/// `VarcharSlice`, and fall back silently on a corrupt `OffsetIndex`.
#[test]
fn non_windowed_filtered_offset_index_direct_seek_matches_sequential() -> ParquetResult<()> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
    use parquet_format_safe::{
        ColumnChunk as TColumnChunk, FileMetaData as TFileMetaData, OffsetIndex as TOffsetIndex,
        PageLocation as TPageLocation, RowGroup as TRowGroup,
    };

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 1000usize;
    let cols = [
        (0i32, ColumnTypeTag::Long.into_type()),
        (1i32, ColumnTypeTag::VarcharSlice.into_type()),
    ];
    let sparse_rows: Vec<i64> = vec![550, 551, 612, 749, 888, 999];

    for compression in [P1Compression::UNCOMPRESSED, P1Compression::LZ4_RAW] {
        for (encoding, is_repeated, want_dict_codes) in [
            (None, true, false),
            (None, true, true),
            (Some(P1Encoding::PLAIN), false, false),
        ] {
            let (parquet, pm_bytes, pm_size) =
                write_varchar_test_parquet(rows, 100, compression, encoding, is_repeated);
            let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size)?;
            let reader = SerializedFileReader::new(bytes::Bytes::from(parquet.clone())).unwrap();
            let meta = reader.metadata();
            let rg_meta = meta.row_group(0);

            // Extract real page locations from the file's OffsetIndex via parquet crate.
            let mut oi_blobs: Vec<(u64, Vec<u8>)> = Vec::new();
            let mut t_cols = Vec::new();
            let mut next_off = parquet.len() as u64;
            let mut poison_ranges: Vec<std::ops::Range<usize>> = Vec::new();
            let mut col_bounds: Vec<(u64, u64)> = Vec::new();
            for c in 0..2usize {
                let cm = rg_meta.column(c);
                let (c_start, c_len) = cm.byte_range();
                col_bounds.push((c_start, c_len));
                let oi_off = cm.offset_index_offset().unwrap() as usize;
                let oi_len = cm.offset_index_length().unwrap() as usize;
                let raw_oi = parquet[oi_off..oi_off + oi_len].to_vec();
                oi_blobs.push((next_off, raw_oi.clone()));
                t_cols.push(TColumnChunk {
                    file_path: None,
                    file_offset: 0,
                    meta_data: None,
                    offset_index_offset: Some(next_off as i64),
                    offset_index_length: Some(oi_len as i32),
                    column_index_offset: None,
                    column_index_length: None,
                    crypto_metadata: None,
                    encrypted_column_metadata: None,
                });
                next_off += oi_len as u64;
            }
            let fake_meta = TFileMetaData {
                version: 1,
                schema: vec![],
                num_rows: rows as i64,
                row_groups: vec![TRowGroup {
                    columns: t_cols,
                    total_byte_size: parquet.len() as i64,
                    num_rows: rows as i64,
                    sorting_columns: None,
                    file_offset: None,
                    total_compressed_size: None,
                    ordinal: None,
                }],
                key_value_metadata: None,
                created_by: None,
                column_orders: None,
                encryption_algorithm: None,
                footer_signing_key_metadata: None,
            };
            let mut footer_bytes = Vec::new();
            {
                let mut proto = TCompactOutputProtocol::new(&mut footer_bytes);
                fake_meta.write_to_out_protocol(&mut proto).unwrap();
            }
            let pi =
                FilePageIndex::from_thrift_footer(&footer_bytes, 1, 2, allocator.clone()).unwrap();
            let blob_refs: Vec<(u64, &[u8])> =
                oi_blobs.iter().map(|(o, b)| (*o, b.as_slice())).collect();
            pi.load_offset_indexes_from_buffers(0, &[0, 1], next_off, rows, &blob_refs, |c| {
                Some(col_bounds[c])
            });

            // Poison pages 0..5 of both columns (rows < 500) so only direct seek can succeed!
            for (c, &(c_start, _)) in col_bounds.iter().enumerate() {
                let oi = pi.get_cached_offset_index(0, c).unwrap();
                assert!(oi.pages.len() >= 10);
                for p in 0..5 {
                    let s = c_start as usize + oi.pages[p].rel_offset;
                    let e = s + oi.pages[p].compressed_size;
                    poison_ranges.push(s..e);
                }
            }
            let mut poisoned = parquet.clone();
            for r in &poison_ranges {
                poisoned[r.clone()].fill(0xEE);
            }

            let dict_word = [if want_dict_codes { 0b10u64 } else { 0u64 }];
            let expected_long = |global_row: usize| -> i64 {
                if global_row.is_multiple_of(7) {
                    i64::MIN
                } else {
                    global_row as i64
                }
            };
            let expected_varchar = |global_row: usize| -> Option<String> {
                if global_row.is_multiple_of(5) {
                    None
                } else {
                    Some(test_varchar_value(global_row, is_repeated))
                }
            };

            // (fill_nulls, row_lo, row_hi, row_lo-relative filter offsets)
            // Includes full [500, 1000) with empty-filter page 7 ([700, 800)) AND a mid-page
            // window [520, 950) exercising lo > 0 and hi < loc.row_count.
            let cases: &[(bool, usize, usize, &[i64])] = &[
                (false, 0, rows, &sparse_rows),
                (true, 500, rows, &[50, 51, 112, 388, 499]),
                (true, 520, 950, &[30, 31, 92, 368, 429]),
            ];
            for &(fill_nulls, case_lo, case_hi, case_filter) in cases {
                // Baseline sequential decode on unpoisoned file (no page_index).
                let mut seq_ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
                seq_ctx.allow_borrowed_data = true;
                if want_dict_codes {
                    seq_ctx.dict_columns_ptr = dict_word.as_ptr();
                    seq_ctx.dict_columns_words = 1;
                }
                let mut seq_bufs = RowGroupBuffers::new(allocator.clone());
                let seq_n = if fill_nulls {
                    pm_decode_row_group_filtered::<true>(
                        &mut seq_ctx,
                        &mut seq_bufs,
                        ColumnChunkSource::File(&parquet),
                        &pm_reader,
                        0,
                        &cols,
                        0,
                        case_lo,
                        case_hi,
                        case_filter,
                    )?
                } else {
                    pm_decode_row_group_filtered::<false>(
                        &mut seq_ctx,
                        &mut seq_bufs,
                        ColumnChunkSource::File(&parquet),
                        &pm_reader,
                        0,
                        &cols,
                        0,
                        case_lo,
                        case_hi,
                        case_filter,
                    )?
                };

                // Direct-seek non-windowed decode on POISONED file (ctx.progress == null, page_index set).
                let mut seek_ctx = DecodeContext::new(poisoned.as_ptr(), poisoned.len() as u64);
                seek_ctx.allow_borrowed_data = true;
                seek_ctx.page_index = Arc::as_ptr(&pi);
                if want_dict_codes {
                    seek_ctx.dict_columns_ptr = dict_word.as_ptr();
                    seek_ctx.dict_columns_words = 1;
                }
                let mut seek_bufs = RowGroupBuffers::new(allocator.clone());
                let seek_n = if fill_nulls {
                    pm_decode_row_group_filtered::<true>(
                        &mut seek_ctx,
                        &mut seek_bufs,
                        ColumnChunkSource::File(&poisoned),
                        &pm_reader,
                        0,
                        &cols,
                        0,
                        case_lo,
                        case_hi,
                        case_filter,
                    )?
                } else {
                    pm_decode_row_group_filtered::<false>(
                        &mut seek_ctx,
                        &mut seek_bufs,
                        ColumnChunkSource::File(&poisoned),
                        &pm_reader,
                        0,
                        &cols,
                        0,
                        case_lo,
                        case_hi,
                        case_filter,
                    )?
                };
                assert_eq!(seek_n, seq_n, "row count parity fill_nulls={fill_nulls}");
                assert_eq!(
                    decoded_bytes(&seek_bufs.column_bufs[0]),
                    decoded_bytes(&seq_bufs.column_bufs[0]),
                    "col 0 (Long) parity fill_nulls={fill_nulls} [{case_lo}..{case_hi})"
                );
                // Non-vacuous exact value assertions on every matched AND unmatched slot!
                let long_vals = unsafe {
                    slice::from_raw_parts(seek_bufs.column_bufs[0].data_ptr as *const i64, seek_n)
                };
                if fill_nulls {
                    assert_eq!(seek_n, case_hi - case_lo);
                    let mut matched_non_null = 0usize;
                    for (slot, &val) in long_vals.iter().enumerate() {
                        let is_matched = case_filter.binary_search(&(slot as i64)).is_ok();
                        let exp = if is_matched {
                            expected_long(case_lo + slot)
                        } else {
                            i64::MIN
                        };
                        if is_matched && exp != i64::MIN {
                            matched_non_null += 1;
                        }
                        assert_eq!(
                            val, exp,
                            "Long fill_nulls slot {slot} [{case_lo}..{case_hi})"
                        );
                    }
                    assert!(
                        matched_non_null > 0,
                        "fill_nulls test must match non-null rows"
                    );
                }
                if want_dict_codes {
                    assert_ne!(
                        seek_bufs.column_bufs[1].dict_id, 0,
                        "LAYOUT_DICT direct seek must produce non-zero dict_id"
                    );
                    assert_eq!(
                        decoded_bytes(&seek_bufs.column_bufs[1]),
                        decoded_bytes(&seq_bufs.column_bufs[1]),
                        "LAYOUT_DICT code parity fill_nulls={fill_nulls}"
                    );
                    if fill_nulls {
                        let codes = unsafe {
                            slice::from_raw_parts(
                                seek_bufs.column_bufs[1].data_ptr as *const i32,
                                seek_n,
                            )
                        };
                        let mut non_null_codes = 0usize;
                        for (slot, &code) in codes.iter().enumerate() {
                            let is_matched = case_filter.binary_search(&(slot as i64)).is_ok();
                            if !is_matched {
                                assert_eq!(code, -1, "unmatched dict code must be -1");
                            } else if expected_varchar(case_lo + slot).is_some() {
                                assert!(code >= 0, "matched non-null dict code must be >= 0");
                                non_null_codes += 1;
                            }
                        }
                        assert!(non_null_codes > 0);
                    }
                } else {
                    let seq_v: Vec<Option<String>> = seq_bufs.column_bufs[1]
                        .aux_vec
                        .as_chunks::<16>()
                        .0
                        .iter()
                        .map(|e| read_varchar_slice_entry(e))
                        .collect();
                    let seek_v: Vec<Option<String>> = seek_bufs.column_bufs[1]
                        .aux_vec
                        .as_chunks::<16>()
                        .0
                        .iter()
                        .map(|e| read_varchar_slice_entry(e))
                        .collect();
                    assert_eq!(
                        seek_v, seq_v,
                        "col 1 (VarcharSlice) parity fill_nulls={fill_nulls} [{case_lo}..{case_hi})"
                    );
                    if fill_nulls {
                        let mut matched_non_null = 0usize;
                        for (slot, actual_val) in seek_v.iter().enumerate() {
                            let is_matched = case_filter.binary_search(&(slot as i64)).is_ok();
                            let exp = if is_matched {
                                expected_varchar(case_lo + slot)
                            } else {
                                None
                            };
                            if exp.is_some() {
                                matched_non_null += 1;
                            }
                            assert_eq!(
                                *actual_val, exp,
                                "VarcharSlice fill_nulls slot {slot} [{case_lo}..{case_hi})"
                            );
                        }
                        assert!(matched_non_null > 0);
                    }
                }
            }

            // M5-R2-M2: FILL_NULLS = true with empty page_filter skips decompression and retains
            // zero persistent page_buffers for completely skipped VarcharSlice pages!
            {
                let mut empty_seek_ctx =
                    DecodeContext::new(poisoned.as_ptr(), poisoned.len() as u64);
                empty_seek_ctx.allow_borrowed_data = false;
                empty_seek_ctx.page_index = Arc::as_ptr(&pi);
                if want_dict_codes {
                    empty_seek_ctx.dict_columns_ptr = dict_word.as_ptr();
                    empty_seek_ctx.dict_columns_words = 1;
                }
                let mut empty_seek_bufs = RowGroupBuffers::new(allocator.clone());
                let n_empty = pm_decode_row_group_filtered::<true>(
                    &mut empty_seek_ctx,
                    &mut empty_seek_bufs,
                    ColumnChunkSource::File(&poisoned),
                    &pm_reader,
                    0,
                    &cols,
                    0,
                    500,
                    rows,
                    &[],
                )?;
                assert_eq!(n_empty, rows - 500);
                // Every Long slot is NULL, and zero persistent VarcharSlice data page buffers retained.
                let empty_longs = unsafe {
                    slice::from_raw_parts(
                        empty_seek_bufs.column_bufs[0].data_ptr as *const i64,
                        n_empty,
                    )
                };
                assert!(empty_longs.iter().all(|&v| v == i64::MIN));
                if want_dict_codes {
                    let empty_codes = unsafe {
                        slice::from_raw_parts(
                            empty_seek_bufs.column_bufs[1].data_ptr as *const i32,
                            n_empty,
                        )
                    };
                    assert!(empty_codes.iter().all(|&c| c == -1));
                } else {
                    let empty_vc: Vec<Option<String>> = empty_seek_bufs.column_bufs[1]
                        .aux_vec
                        .as_chunks::<16>()
                        .0
                        .iter()
                        .map(|e| read_varchar_slice_entry(e))
                        .collect();
                    assert_eq!(empty_vc.len(), n_empty);
                    assert!(empty_vc.iter().all(Option::is_none));
                    if encoding == Some(P1Encoding::PLAIN) {
                        assert!(
                            empty_seek_bufs.column_bufs[1].page_buffers.is_empty(),
                            "empty-filter PLAIN VarcharSlice must retain 0 page_buffers"
                        );
                    }
                }

                // Single-page hit ([51], page 5 only; row 551 is non-null since 551 % 5 != 0)
                // in non-dict PLAIN must retain ONLY 1 page buffer (not 5!).
                if encoding == Some(P1Encoding::PLAIN) && !want_dict_codes {
                    for use_seek in [false, true] {
                        let buf_src = if use_seek { &poisoned } else { &parquet };
                        let mut one_ctx =
                            DecodeContext::new(buf_src.as_ptr(), buf_src.len() as u64);
                        one_ctx.allow_borrowed_data = false;
                        if use_seek {
                            one_ctx.page_index = Arc::as_ptr(&pi);
                        }
                        let mut one_bufs = RowGroupBuffers::new(allocator.clone());
                        let n_one = pm_decode_row_group_filtered::<true>(
                            &mut one_ctx,
                            &mut one_bufs,
                            ColumnChunkSource::File(buf_src),
                            &pm_reader,
                            0,
                            &cols,
                            0,
                            500,
                            rows,
                            &[51],
                        )?;
                        assert_eq!(n_one, rows - 500);
                        assert_eq!(
                            one_bufs.column_bufs[1].page_buffers.len(),
                            1,
                            "only the single matched page must retain a page_buffer (use_seek={use_seek})"
                        );
                        let got = read_varchar_slice_entry(
                            &one_bufs.column_bufs[1].aux_vec[51 * 16..52 * 16],
                        );
                        assert!(got.is_some());
                        assert_eq!(got, expected_varchar(551));
                    }
                }
            }

            // Also verify corrupt OffsetIndex falls back silently to sequential filtered decode.
            if compression == P1Compression::LZ4_RAW && encoding.is_none() && !want_dict_codes {
                let (c0_start, c0_len) = col_bounds[0];
                let bad_oi_locs = vec![TPageLocation::new(
                    (c0_start + 3) as i64,
                    (c0_len - 3) as i32,
                    0,
                )];
                let mut bad_oi_bytes = Vec::new();
                {
                    let mut proto = TCompactOutputProtocol::new(&mut bad_oi_bytes);
                    TOffsetIndex::new(bad_oi_locs)
                        .write_to_out_protocol(&mut proto)
                        .unwrap();
                }
                let bad_off = parquet.len() as u64;
                let bad_meta = TFileMetaData {
                    version: 1,
                    schema: vec![],
                    num_rows: rows as i64,
                    row_groups: vec![TRowGroup {
                        columns: vec![
                            TColumnChunk {
                                file_path: None,
                                file_offset: 0,
                                meta_data: None,
                                offset_index_offset: Some(bad_off as i64),
                                offset_index_length: Some(bad_oi_bytes.len() as i32),
                                column_index_offset: None,
                                column_index_length: None,
                                crypto_metadata: None,
                                encrypted_column_metadata: None,
                            },
                            TColumnChunk {
                                file_path: None,
                                file_offset: 0,
                                meta_data: None,
                                offset_index_offset: None,
                                offset_index_length: None,
                                column_index_offset: None,
                                column_index_length: None,
                                crypto_metadata: None,
                                encrypted_column_metadata: None,
                            },
                        ],
                        total_byte_size: parquet.len() as i64,
                        num_rows: rows as i64,
                        sorting_columns: None,
                        file_offset: None,
                        total_compressed_size: None,
                        ordinal: None,
                    }],
                    key_value_metadata: None,
                    created_by: None,
                    column_orders: None,
                    encryption_algorithm: None,
                    footer_signing_key_metadata: None,
                };
                let mut bad_footer = Vec::new();
                {
                    let mut proto = TCompactOutputProtocol::new(&mut bad_footer);
                    bad_meta.write_to_out_protocol(&mut proto).unwrap();
                }
                let bad_pi =
                    FilePageIndex::from_thrift_footer(&bad_footer, 1, 2, allocator.clone())
                        .unwrap();
                bad_pi.load_offset_indexes_from_buffers(
                    0,
                    &[0],
                    bad_off + bad_oi_bytes.len() as u64,
                    rows,
                    &[(bad_off, bad_oi_bytes.as_slice())],
                    |c| Some(col_bounds[c]),
                );
                let mut fb_ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
                fb_ctx.page_index = Arc::as_ptr(&bad_pi);
                let mut fb_bufs = RowGroupBuffers::new(allocator.clone());
                let fb_n = pm_decode_row_group_filtered::<false>(
                    &mut fb_ctx,
                    &mut fb_bufs,
                    ColumnChunkSource::File(&parquet),
                    &pm_reader,
                    0,
                    &[(0, ColumnTypeTag::Long.into_type())],
                    0,
                    0,
                    rows,
                    &sparse_rows,
                )?;
                assert_eq!(fb_n, sparse_rows.len());
                assert!(
                    bad_pi.get_cached_offset_index(0, 0).is_none(),
                    "corrupt OffsetIndex must be marked absent after filtered fallback"
                );
                let vals = unsafe {
                    slice::from_raw_parts(
                        fb_bufs.column_bufs[0].data_ptr as *const i64,
                        sparse_rows.len(),
                    )
                };
                for (i, &r) in sparse_rows.iter().enumerate() {
                    let exp = if r % 7 == 0 { i64::MIN } else { r };
                    assert_eq!(vals[i], exp);
                }
            }
        }
    }
    Ok(())
}

/// M5-R2-M1: Multi-window `DecodeProgress` scan of an uncompressed `VarcharSlice` page when
/// `!allow_borrowed_varchar` must copy the page ONCE and share the same `Arc<SharedPage>`
/// across all non-frugal windows covering that page, surviving backing buffer drop.
#[test]
fn decode_window_shares_single_copy_for_uncompressed_varchar_slice_when_borrowing_disallowed(
) -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 200usize;
    let (mut parquet, pm_bytes, pm_size) = write_varchar_test_parquet(
        rows,
        rows,
        P1Compression::UNCOMPRESSED,
        Some(P1Encoding::PLAIN),
        false,
    );
    let pm_reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size)?;
    let v_col = [(1i32, ColumnTypeTag::VarcharSlice.into_type())];

    let mut progress = DecodeProgress::default();
    progress.begin(false);
    let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
    ctx.allow_borrowed_data = false;
    ctx.copies_varchar_slices = false;
    ctx.progress = &mut progress as *mut DecodeProgress;

    let windows: &[(usize, usize)] = &[(0, 50), (50, 100), (100, 150), (150, 200)];
    let mut window_bufs = Vec::with_capacity(windows.len());
    for &(lo, hi) in windows {
        let mut bufs = RowGroupBuffers::new(allocator.clone());
        let decoded = pm_decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet),
            &pm_reader,
            &v_col,
            0,
            lo,
            hi,
        )?;
        assert_eq!(decoded, hi - lo);
        assert_eq!(bufs.column_bufs[0].aux_vec.len() / 16, hi - lo);
        assert!(!bufs.column_bufs[0].borrowed_varchar_bytes);
        assert!(!bufs.is_mmap_referenced());
        window_bufs.push(bufs);
    }

    // All 4 windows read the same single page and must share the exact same Arc<SharedPage>.
    let first_arc = window_bufs[0].window_pages[0].pages()[0].clone();
    for (idx, bufs) in window_bufs.iter().enumerate() {
        let pages = bufs.window_pages[0].pages();
        assert_eq!(
            pages.len(),
            1,
            "window {idx} must retain exactly 1 SharedPage"
        );
        assert!(
            Arc::ptr_eq(&first_arc, &pages[0]),
            "window {idx} re-copied uncompressed VarcharSlice page instead of sharing Arc<SharedPage>"
        );
    }

    // Poison and drop the backing file before reading every decoded slice across all 4 windows.
    parquet.fill(0xDE);
    drop(parquet);
    progress.forget();

    for (&(lo, hi), bufs) in windows.iter().zip(&window_bufs) {
        let actual: Vec<Option<String>> = bufs.column_bufs[0]
            .aux_vec
            .as_chunks::<16>()
            .0
            .iter()
            .map(|e| read_varchar_slice_entry(e))
            .collect();
        let expected: Vec<Option<String>> = (lo..hi)
            .map(|r| {
                if r.is_multiple_of(5) {
                    None
                } else {
                    Some(test_varchar_value(r, false))
                }
            })
            .collect();
        assert_eq!(
            actual, expected,
            "window [{lo}..{hi}) corrupted after backing drop"
        );
    }
    Ok(())
}

/// A file of one LONG column without a dictionary in pages of `page_rows` rows.
fn write_longs(
    values: &[Option<i64>],
    page_rows: usize,
    version: WriterVersion,
    compression: P1Compression,
) -> (Vec<u8>, Vec<u8>, u64) {
    use crate::parquet::qdb_metadata::QDB_META_KEY;
    use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
    use parquet2::read::read_metadata_with_size;

    let mut qdb_meta = QdbMeta::new(1);
    qdb_meta.schema.push(QdbMetaCol {
        column_type: ColumnTypeTag::Long.into_type(),
        column_top: 0,
        format: None,
        ascii: None,
        id: None,
    });
    let field = Type::primitive_type_builder("x", P1Type::INT64)
        .with_id(Some(0))
        .with_repetition(P1Repetition::OPTIONAL)
        .build()
        .unwrap();
    let schema = Type::group_type_builder("schema")
        .with_fields(vec![Arc::new(field)])
        .build()
        .unwrap();
    let props = WriterProperties::builder()
        .set_writer_version(version)
        .set_compression(compression)
        .set_data_page_row_count_limit(page_rows)
        .set_write_batch_size(page_rows)
        .set_dictionary_enabled(false)
        .set_encoding(P1Encoding::PLAIN)
        .set_key_value_metadata(Some(vec![KeyValue::new(
            QDB_META_KEY.to_string(),
            qdb_meta.serialize().unwrap(),
        )]))
        .build();
    let mut cursor = Cursor::new(Vec::new());
    let mut writer =
        SerializedFileWriter::new(&mut cursor, Arc::new(schema), Arc::new(props)).unwrap();
    let mut row_group = writer.next_row_group().unwrap();
    let mut column = row_group.next_column().unwrap().unwrap();
    let present: Vec<i64> = values.iter().copied().flatten().collect();
    let levels: Vec<i16> = values.iter().map(|v| i16::from(v.is_some())).collect();
    column
        .typed::<Int64Type>()
        .write_batch(&present, Some(&levels), None)
        .unwrap();
    column.close().unwrap();
    row_group.close().unwrap();
    writer.close().unwrap();
    let parquet = cursor.into_inner();
    let metadata =
        read_metadata_with_size(&mut Cursor::new(&parquet), parquet.len() as u64).unwrap();
    let (meta, meta_size) =
        convert_from_parquet(&metadata, Some(&qdb_meta), 0, 0, &NoBloomFilterSource, None).unwrap();
    (parquet, meta, meta_size)
}

/// A window whose rows lie in one decompressed page that stays for other windows takes them from the
/// page instead of a copy: those of a plain page of a chunk without NULLs, whose values start at a
/// multiple of 8 bytes. The page lives as long as the buffers of the last window that has rows of it.
#[test]
fn windows_borrow_the_rows_of_a_decompressed_page() -> ParquetResult<()> {
    const ROWS: usize = 20_000;
    const WINDOWS: [(usize, usize); 5] = [
        (0, 4_000),
        (4_000, 8_000),
        // of two pages
        (8_000, 12_000),
        (12_000, 12_001),
        (12_001, 20_000),
    ];
    let longs = |null: Option<usize>| -> Vec<Option<i64>> {
        (0..ROWS)
            .map(|row| (Some(row) != null).then_some(row as i64 * 1_000_003))
            .collect()
    };
    let (v1, v2) = (WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0);
    // The levels of a page without NULLs are one run: its length takes 3 bytes from 8,192 rows on
    // and the level 1 byte, after the 4 bytes of their size in a page of version 1.
    for (page_rows, version, null, is_borrowed) in [
        (10_000, v1, None, [true, true, false, true, true]),
        (10_000, v1, Some(500), [false; 5]),
        (5_000, v1, None, [false; 5]),
        (10_000, v2, None, [false; 5]),
    ] {
        for codec in [
            P1Compression::LZ4_RAW,
            P1Compression::SNAPPY,
            P1Compression::ZSTD(Default::default()),
        ] {
            let case = format!("{page_rows} rows a page, {version:?}, NULL {null:?}, {codec:?}");
            let values = longs(null);
            let (parquet, meta, meta_size) = write_longs(&values, page_rows, version, codec);
            let reader = ParquetMetaReader::from_file_size(&meta, meta_size)?;
            let columns = [(0i32, ColumnTypeTag::Long.into_type())];
            for allow_borrowed_data in [true, false] {
                let tas = TestAllocatorState::new().with_memory_tracker();
                let mut progress = DecodeProgress::default();
                progress.begin(false);
                let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
                ctx.allow_borrowed_data = allow_borrowed_data;
                ctx.progress = &mut progress as *mut DecodeProgress;
                let mut windows = Vec::new();
                for (lo, hi) in WINDOWS {
                    let mut bufs = RowGroupBuffers::new(tas.allocator());
                    pm_decode_row_group(
                        &mut ctx,
                        &mut bufs,
                        ColumnChunkSource::File(&parquet),
                        &reader,
                        &columns,
                        0,
                        lo,
                        hi,
                    )?;
                    windows.push(bufs);
                }
                assert_eq!((ROWS / page_rows) as u64, progress.decompressed_pages());
                drop(progress);
                for (at, (lo, hi)) in WINDOWS.into_iter().enumerate() {
                    let case = format!("{case}, borrow {allow_borrowed_data}, rows {lo}..{hi}");
                    let bufs = &windows[at];
                    let column = &bufs.column_bufs[0];
                    let is_borrowed = allow_borrowed_data && is_borrowed[at];
                    assert_eq!(is_borrowed, column.borrowed_data, "{case}");
                    assert!(!bufs.is_mmap_referenced(), "{case}");
                    assert_eq!((hi - lo) * 8, bufs.row_bytes(), "{case}");
                    let (own, pages) = match is_borrowed {
                        true => (0, 1),
                        false => ((hi - lo) * 8, 0),
                    };
                    assert_eq!(own, column.data_vec.capacity(), "{case}");
                    assert_eq!(pages, bufs.pages().count(), "{case}");
                    // SAFETY: a decode leaves the address and the size of the values, which the
                    // buffers or their pages keep.
                    let actual = unsafe {
                        slice::from_raw_parts(column.data_ptr as *const i64, column.data_size / 8)
                    };
                    let expected: Vec<_> = values[lo..hi]
                        .iter()
                        .map(|v| v.unwrap_or(i64::MIN))
                        .collect();
                    assert_eq!(expected, actual, "{case}");
                }
                if allow_borrowed_data && is_borrowed[0] {
                    let page = |at: usize| Arc::as_ptr(&windows[at].window_pages[0].pages()[0]);
                    assert_eq!(page(0), page(1), "{case}");
                }
                // the next decode lets go of the page
                for bufs in windows.iter_mut() {
                    bufs.reset();
                    assert_eq!(0, bufs.pages().count(), "{case}");
                }
                drop(windows);
                assert_eq!(0, tas.tracker_used(), "{case}");
            }
        }
    }
    Ok(())
}

/// The rows of a window hold a whole page as long as they wait for their consumer, for which a query
/// with a small memory limit has no room: its windows copy their rows.
#[test]
fn windows_of_a_small_limit_copy_the_rows_of_a_decompressed_page() -> ParquetResult<()> {
    const ROWS: usize = 20_000;
    const PAGE_ROWS: usize = 10_000;
    let values: Vec<Option<i64>> = (0..ROWS as i64).map(|row| Some(row * 7)).collect();
    let (v1, codec) = (WriterVersion::PARQUET_1_0, P1Compression::LZ4_RAW);
    let (parquet, meta, meta_size) = write_longs(&values, PAGE_ROWS, v1, codec);
    let reader = ParquetMetaReader::from_file_size(&meta, meta_size)?;
    let columns = [(0i32, ColumnTypeTag::Long.into_type())];
    // the values of a page after its levels: the size of these, and a run with its value
    let page_bytes = PAGE_ROWS * 8 + 8;
    for (limit, is_borrowed) in [
        (0, true),
        (page_bytes * 512, true),
        (page_bytes * 512 - 1, false),
        (page_bytes * 4, false),
    ] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let mut progress = DecodeProgress::default();
        progress.begin(false);
        let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
        ctx.allow_borrowed_data = true;
        ctx.progress = &mut progress as *mut DecodeProgress;
        let mut bufs = RowGroupBuffers::new(tas.allocator());
        for (lo, hi) in [(0, 4_000), (4_000, 6_000)] {
            let file = ColumnChunkSource::File(&parquet);
            pm_decode_row_group(&mut ctx, &mut bufs, file, &reader, &columns, 0, lo, hi)?;
            let column = &bufs.column_bufs[0];
            assert_eq!(
                is_borrowed, column.borrowed_data,
                "{limit}, rows {lo}..{hi}"
            );
            assert_eq!(is_borrowed as usize, bufs.pages().count(), "{limit}");
            let expected: Vec<_> = (lo as i64..hi as i64)
                .flat_map(|row| (row * 7).to_le_bytes())
                .collect();
            assert_eq!(expected, decoded_bytes(column), "{limit}, rows {lo}..{hi}");
        }
        // the page of the last window goes with the progress, unless the rows of the window need it
        assert_eq!(1, progress.decompressed_pages(), "{limit}");
        let used = tas.tracker_used();
        drop(progress);
        let is_page_freed = tas.tracker_used() + page_bytes <= used;
        assert_eq!(!is_borrowed, is_page_freed, "{limit}");
    }
    Ok(())
}

/// When a caller explicitly opts into `allow_unaligned_borrowed_data`, uncompressed PLAIN
/// fixed-width pages (mmap, IO extents, and decompressed shared pages) borrow zero-copy at every
/// byte alignment mod 8, while the default `allow_unaligned_borrowed_data = false` preserves
/// `width.min(8)` alignment for callers such as legacy C++ and `FrameReader`.
#[test]
fn zero_copy_unaligned_opt_in_borrows_all_residues_and_windows() -> ParquetResult<()> {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let rows = 8usize;

    let cases: &[(PhysicalType, ColumnType, usize)] = &[
        (
            PhysicalType::Int32,
            ColumnType::new(ColumnTypeTag::Int, 0),
            4,
        ),
        (
            PhysicalType::Int64,
            ColumnType::new(ColumnTypeTag::Long, 0),
            8,
        ),
        (
            PhysicalType::FixedLenByteArray(16),
            ColumnType::new(ColumnTypeTag::Long128, 0),
            16,
        ),
        (
            PhysicalType::FixedLenByteArray(32),
            ColumnType::new(ColumnTypeTag::Long256, 0),
            32,
        ),
    ];

    for &(phys, col_type, width) in cases {
        let raw: Vec<u8> = (0..(rows * width)).map(|i| (i * 37 + 5) as u8).collect();
        let (page_bytes, values_offset) =
            build_plain_page(PageMode::V1Required, rows, &raw, None, 0);
        let align = width.min(8);

        for mod8 in 0..8usize {
            let (backing, pad) = place_with_mod8(&page_bytes, values_offset, mod8);
            for allow_unaligned in [false, true] {
                let chunk = ColumnChunk {
                    bytes: ChunkBytes::from(&backing[pad..pad + page_bytes.len()]),
                    compression: Compression::Uncompressed,
                    descriptor: make_descriptor(phys, 0, 0),
                    num_values: rows as i64,
                };
                let mut ctx = DecodeContext::new(backing.as_ptr(), backing.len() as u64);
                ctx.allow_borrowed_data = true;
                ctx.allow_unaligned_borrowed_data = allow_unaligned;
                let mut bufs = ColumnChunkBuffers::new(allocator.clone());
                let col_info = QdbMetaCol {
                    column_type: col_type,
                    column_top: 0,
                    format: None,
                    ascii: None,
                    id: None,
                };
                decode_column_chunk_with_borrow(
                    &mut ctx,
                    &mut bufs,
                    chunk,
                    col_info,
                    1,
                    rows - 1,
                    "c",
                    0,
                    true,
                    false,
                    None,
                    None,
                    None,
                    0,
                    true,
                )?;
                let expect_borrow = allow_unaligned || (mod8 % align == 0);
                assert_eq!(
                    bufs.borrowed_data, expect_borrow,
                    "width={width} mod8={mod8} allow_unaligned={allow_unaligned}"
                );
                if expect_borrow {
                    assert_eq!(bufs.data_vec.capacity(), 0);
                    assert_eq!((bufs.data_ptr as usize) % 8, (mod8 + width) % 8);
                } else {
                    assert!(bufs.data_vec.capacity() >= (rows - 2) * width);
                    assert_eq!((bufs.data_ptr as usize) % align, 0);
                }
                assert_eq!(decoded_bytes(&bufs), &raw[width..(rows - 1) * width]);
            }
        }
    }

    // IO Extents: verify explicit opt-in borrows misaligned extents while default copies.
    let io_rows = 16usize;
    let io_raw: Vec<u8> = (0..(io_rows * 8)).map(|i| (i * 19 + 3) as u8).collect();
    let (io_page, io_val_off) = build_plain_page(PageMode::V2ZeroNulls, io_rows, &io_raw, None, 0);
    let mut saw_misaligned = false;
    for pad in 0..8usize {
        let mut backing = vec![0u8; pad + io_page.len()];
        backing[pad..pad + io_page.len()].copy_from_slice(&io_page);
        let mut read_file = ReadFile::new(&backing, 0);
        let ext_chunk_base = read_file.memory_addr() + pad;
        let is_aligned = (ext_chunk_base + io_val_off).is_multiple_of(8);
        if is_aligned {
            continue;
        }
        saw_misaligned = true;

        let (pm_bytes, pm_fo) = build_single_col_pm(
            ColumnType::new(ColumnTypeTag::Long, 0),
            PhysicalType::Int64,
            1,
            Codec::Uncompressed,
            pad,
            io_page.len(),
            io_rows,
            Some(0),
        )?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_fo)?;
        let cols = [(0i32, ColumnType::new(ColumnTypeTag::Long, 0))];

        // Default (allow_unaligned_borrowed_data = false) must NOT borrow misaligned extent.
        let mut progress_a = DecodeProgress::default();
        progress_a.begin(false);
        let mut ctx_aligned = DecodeContext::new(std::ptr::null(), 0);
        ctx_aligned.progress = &mut progress_a;
        ctx_aligned.allow_borrowed_data = true;
        loop {
            list_missing(
                &mut ctx_aligned,
                &allocator,
                read_file.extents(),
                &reader,
                &cols,
                0,
                &WantedRows::Range(2..10),
            )?;
            if !read_file.read_missing() {
                break;
            }
        }
        let mut bufs_aligned = RowGroupBuffers::new(allocator.clone());
        pm_decode_row_group(
            &mut ctx_aligned,
            &mut bufs_aligned,
            ColumnChunkSource::Extents(read_file.extents()),
            &reader,
            &cols,
            0,
            2,
            10,
        )?;
        assert!(!bufs_aligned.column_bufs[0].borrowed_data);
        assert!(!read_file.is_referenced());
        assert_eq!(
            decoded_bytes(&bufs_aligned.column_bufs[0]),
            &io_raw[2 * 8..10 * 8]
        );

        // Opt-in (allow_unaligned_borrowed_data = true) borrows misaligned extent zero-copy.
        let mut progress_u = DecodeProgress::default();
        progress_u.begin(false);
        let mut ctx_unaligned = DecodeContext::new(std::ptr::null(), 0);
        ctx_unaligned.progress = &mut progress_u;
        ctx_unaligned.allow_borrowed_data = true;
        ctx_unaligned.allow_unaligned_borrowed_data = true;
        let mut bufs_unaligned = RowGroupBuffers::new(allocator.clone());
        pm_decode_row_group(
            &mut ctx_unaligned,
            &mut bufs_unaligned,
            ColumnChunkSource::Extents(read_file.extents()),
            &reader,
            &cols,
            0,
            2,
            10,
        )?;
        let col = &bufs_unaligned.column_bufs[0];
        assert!(col.borrowed_data);
        assert!(read_file.is_referenced());
        assert!(bufs_unaligned.is_mmap_referenced());
        assert_eq!(col.data_vec.capacity(), 0);
        assert_eq!(col.data_ptr as usize, ext_chunk_base + io_val_off + 2 * 8);
        assert_eq!(decoded_bytes(col), &io_raw[2 * 8..10 * 8]);
    }
    assert!(saw_misaligned);

    // Decompressed shared pages (5_000-row v1 and 10_000-row v2 have unaligned value offsets):
    // opt-in borrows single-page windows without NULLs and frees every page cleanly.
    const W_ROWS: usize = 20_000;
    const WINDOWS: [(usize, usize); 5] = [
        (0, 4_000),
        (4_000, 8_000),
        (8_000, 12_000),
        (12_000, 12_001),
        (12_001, 20_000),
    ];
    let values: Vec<Option<i64>> = (0..W_ROWS)
        .map(|row| Some(row as i64 * 1_000_003))
        .collect();
    let (v1, v2) = (WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0);
    for (page_rows, version, expected_borrowed) in [
        (5_000, v1, [true, false, false, true, false]),
        (10_000, v2, [true, true, false, true, true]),
    ] {
        for codec in [
            P1Compression::LZ4_RAW,
            P1Compression::SNAPPY,
            P1Compression::ZSTD(Default::default()),
        ] {
            let (parquet, meta, meta_size) = write_longs(&values, page_rows, version, codec);
            let reader = ParquetMetaReader::from_file_size(&meta, meta_size)?;
            let columns = [(0i32, ColumnTypeTag::Long.into_type())];
            let tracker_state = TestAllocatorState::new().with_memory_tracker();
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            ctx.allow_borrowed_data = true;
            ctx.allow_unaligned_borrowed_data = true;
            ctx.progress = &mut progress as *mut DecodeProgress;
            let mut windows = Vec::new();
            for (lo, hi) in WINDOWS {
                let mut bufs = RowGroupBuffers::new(tracker_state.allocator());
                pm_decode_row_group(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&parquet),
                    &reader,
                    &columns,
                    0,
                    lo,
                    hi,
                )?;
                windows.push(bufs);
            }
            drop(progress);
            for (at, (lo, hi)) in WINDOWS.into_iter().enumerate() {
                let col = &windows[at].column_bufs[0];
                assert_eq!(
                    expected_borrowed[at], col.borrowed_data,
                    "page_rows={page_rows} {version:?} {codec:?} window={at}"
                );
                if expected_borrowed[at] {
                    assert_eq!(col.data_vec.capacity(), 0);
                    assert_eq!(windows[at].pages().count(), 1);
                }
                let actual: Vec<i64> = decoded_bytes(col)
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|&b| i64::from_le_bytes(b))
                    .collect();
                let expected: Vec<i64> = values[lo..hi].iter().map(|v| v.unwrap()).collect();
                assert_eq!(expected, actual);
            }
            drop(windows);
            assert_eq!(0, tracker_state.tracker_used());
        }
    }
    Ok(())
}
