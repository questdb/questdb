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

//! Row group filter pushdown against `_pm` metadata. This is qdbr-only
//! because it delegates comparison and bloom filter probing to
//! `crate::parquet_read::row_groups::ParquetDecoder`.

use std::slice;

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_metadata::reader::ParquetMetaReader;
use crate::parquet_metadata::types::{decode_stat_sizes, StatFlags};
use crate::parquet_read::row_groups::ParquetDecoder;
use crate::parquet_read::{
    ColumnFilterPacked, ColumnFilterValues, FILTER_OP_BETWEEN, FILTER_OP_EQ, FILTER_OP_GE,
    FILTER_OP_GT, FILTER_OP_IS_NOT_NULL, FILTER_OP_IS_NULL, FILTER_OP_LE, FILTER_OP_LT,
};
use parquet2::schema::types::PhysicalType;
use qdb_core::col_type::ColumnTypeTag;

/// Row group filter pushdown using `_pm` metadata for both statistics and
/// bloom filters. Bloom filter bitsets are stored inline in the `_pm`
/// out-of-line region, so this routine reads everything from the `_pm`
/// slice and never touches the parquet data file.
pub fn can_skip_row_group(
    reader: &ParquetMetaReader<'_>,
    row_group_index: usize,
    filters: &[ColumnFilterPacked],
    filter_buf_end: u64,
) -> ParquetResult<bool> {
    if row_group_index >= reader.row_group_count() as usize {
        return Err(fmt_err!(
            InvalidType,
            "row group index {} out of range [0,{})",
            row_group_index,
            reader.row_group_count()
        ));
    }

    let rg_block = reader.row_group(row_group_index)?;
    let col_count = reader.column_count() as usize;

    for packed_filter in filters {
        let count = packed_filter.count();
        let op = packed_filter.operation_type();

        if count > 0 && packed_filter.ptr == 0 {
            return Err(fmt_err!(
                InvalidType,
                "invalid filter payload: null pointer with non-zero count"
            ));
        }
        let column_idx = packed_filter.column_index() as usize;
        if column_idx >= col_count {
            continue;
        }

        let chunk = rg_block.column_chunk(column_idx)?;
        let stat_flags = StatFlags(chunk.stat_flags);
        // `_pm` records the null count unsigned. A corrupt one past i64::MAX must read as "no
        // information" rather than wrap to a negative count, which has_nulls below would then
        // report as null-free and let a NULL-sentinel filter prune a row group holding nulls. The
        // parquet-file path drops a negative count for the same reason - see
        // ParquetDecoder::can_skip_row_group.
        let null_count = if stat_flags.has_null_count() {
            i64::try_from(chunk.null_count).ok()
        } else {
            None
        };
        let num_values = Some(chunk.num_values as i64);
        let qdb_column_type = packed_filter.qdb_column_type();

        if op == FILTER_OP_IS_NOT_NULL {
            // See ParquetDecoder::is_null_free_type: a row group wholly inside a BYTE or SHORT
            // column top reports every value null, but those rows decode to 0 and IS NOT NULL is a
            // constant TRUE over them.
            if !ParquetDecoder::is_null_free_type(qdb_column_type) {
                if let (Some(nc), Some(nv)) = (null_count, num_values) {
                    if nc == nv {
                        return Ok(true);
                    }
                }
            }
            continue;
        }
        if op == FILTER_OP_IS_NULL && null_count != Some(0) {
            continue;
        }

        let col_desc = reader.column_descriptor(column_idx)?;
        let physical_type = match col_desc.physical_type {
            0 => PhysicalType::Boolean,
            1 => PhysicalType::Int32,
            2 => PhysicalType::Int64,
            3 => PhysicalType::Int96,
            4 => PhysicalType::Float,
            5 => PhysicalType::Double,
            6 => PhysicalType::ByteArray,
            7 => PhysicalType::FixedLenByteArray(col_desc.fixed_byte_len as usize),
            _ => continue,
        };

        // Inline stats hold parquet bytes verbatim at parquet physical type
        // width: the convert path writes them this way and the comparison
        // helpers below decode them as parquet-native LE values (i32 for
        // INT32, i64 for INT64, etc., with parquet-aware overlays like
        // is_date * MILLIS_PER_DAY).
        let phys_size = match physical_type {
            PhysicalType::Boolean => 1,
            PhysicalType::Int32 | PhysicalType::Float => 4,
            PhysicalType::Int64 | PhysicalType::Double => 8,
            PhysicalType::Int96 => 0, // not inlined
            PhysicalType::ByteArray => 0,
            PhysicalType::FixedLenByteArray(len) => len,
        };

        let ool = rg_block.out_of_line_region();

        // Inline size: for types with known physical width (Int32, Int64, etc.),
        // use phys_size clamped to 8. For ByteArray (phys_size=0), use stat_sizes
        // nibble since the value width varies (e.g., Symbol stores short strings inline).
        let (min_stat_sz, max_stat_sz) = decode_stat_sizes(chunk.stat_sizes);
        let min_inline_size = if phys_size > 0 {
            phys_size.min(8)
        } else {
            (min_stat_sz as usize).min(8)
        };
        let max_inline_size = if phys_size > 0 {
            phys_size.min(8)
        } else {
            (max_stat_sz as usize).min(8)
        };

        // Decode an OOL stat reference: `(offset << 16) | length`
        // (offset = high 48 bits, length = low 16 bits).
        let decode_ool = |encoded: u64| -> Option<&[u8]> {
            let ool_off = (encoded >> 16) as usize;
            let ool_len = (encoded & 0xFFFF) as usize;
            if ool_len == 0 {
                return None;
            }
            ool.get(ool_off..ool_off + ool_len)
        };

        let min_bytes: Option<&[u8]> = if stat_flags.has_min_stat() {
            if stat_flags.is_min_inlined() && min_inline_size > 0 {
                Some(unsafe {
                    slice::from_raw_parts(
                        &chunk.min_stat as *const u64 as *const u8,
                        min_inline_size,
                    )
                })
            } else if !stat_flags.is_min_inlined() {
                decode_ool(chunk.min_stat)
            } else {
                None
            }
        } else {
            None
        };

        let max_bytes: Option<&[u8]> = if stat_flags.has_max_stat() {
            if stat_flags.is_max_inlined() && max_inline_size > 0 {
                Some(unsafe {
                    slice::from_raw_parts(
                        &chunk.max_stat as *const u64 as *const u8,
                        max_inline_size,
                    )
                })
            } else if !stat_flags.is_max_inlined() {
                decode_ool(chunk.max_stat)
            } else {
                None
            }
        } else {
            None
        };

        let has_no_sql_nulls = ParquetDecoder::has_no_sql_nulls(
            qdb_column_type,
            &physical_type,
            null_count,
            min_bytes,
            max_bytes,
            reader.footer().feature_flags().is_written_by_questdb(),
        );
        if op == FILTER_OP_IS_NULL {
            if has_no_sql_nulls {
                return Ok(true);
            }
            continue;
        }
        if packed_filter.is_null_matching() && !has_no_sql_nulls {
            continue;
        }

        let filter_desc = ColumnFilterValues {
            count,
            ptr: packed_filter.ptr,
            buf_end: filter_buf_end,
        };
        let has_parquet_nulls = null_count.is_none_or(|c| c > 0);
        let has_sql_nulls = !has_no_sql_nulls;
        let col_type_tag = qdb_column_type & 0xFF;
        let decimal_size = ParquetDecoder::decimal_filter_size(qdb_column_type);

        // See ParquetDecoder::has_matchable_zero_nulls: a BYTE, SHORT or CHAR column top decodes
        // back to a plain 0 that neither the statistics nor the bloom set record.
        let has_implicit_zeros =
            ParquetDecoder::has_matchable_zero_nulls(qdb_column_type, has_parquet_nulls);
        let mut zero_widened_min = [0u8; 4];
        let mut zero_widened_max = [0u8; 4];
        let (min_bytes, max_bytes) = if has_implicit_zeros {
            ParquetDecoder::widen_int32_stats_to_include_zero(
                min_bytes,
                max_bytes,
                &mut zero_widened_min,
                &mut zero_widened_max,
            )
        } else {
            (min_bytes, max_bytes)
        };

        let is_ipv4 = col_type_tag == ColumnTypeTag::IPv4 as i32;
        let is_date = col_type_tag == ColumnTypeTag::Date as i32;
        let is_qdb_unsigned = is_ipv4 || col_type_tag == ColumnTypeTag::Char as i32;
        // Skip min/max filtering for third-party unsigned types (not IPv4 or Char).
        // QuestDB doesn't support unsigned integers, so filter values are signed
        // but third-party Parquet statistics are unsigned - comparison would be incorrect.
        let is_third_party_unsigned = !is_qdb_unsigned && col_desc.flags().is_unsigned_int();

        match op {
            FILTER_OP_EQ => {
                // Bloom filter bitset lookup via footer feature section.
                let bitset: &[u8] = if reader.has_bloom_filters() {
                    if let Some(pos) = reader.bloom_filter_position(column_idx as u32) {
                        if reader.has_bloom_filters_external() {
                            // External mode: bitsets are in the parquet file, not
                            // available from the _pm reader alone. Skip.
                            &[]
                        } else {
                            let off = reader
                                .bloom_filter_offset_in_pm(row_group_index, pos)
                                .unwrap_or(0);
                            if off > 0 && (off as usize) + 4 <= reader.data().len() {
                                let bf_data = &reader.data()[off as usize..];
                                let bf_len_raw =
                                    i32::from_le_bytes(bf_data[..4].try_into().unwrap_or_default());
                                // A split-block bloom filter is a whole number of 32-byte blocks,
                                // and `is_in_set` indexes one whole block without bounds checks -
                                // a shorter or unaligned bitset panics, which aborts the JVM
                                // through JNI. parquet2's `read_from_slice_at_offset` rejects the
                                // same lengths on the parquet-file path; a `_pm` sidecar reaches
                                // the probe without passing through it, and its writer records
                                // whatever length it was handed. Decline the bloom for this row
                                // group instead: pruning is an optimisation, so dropping it only
                                // costs a scan.
                                match usize::try_from(bf_len_raw) {
                                    Ok(bf_len) if bf_len >= 32 && bf_len.is_multiple_of(32) => {
                                        bf_data.get(4..4 + bf_len).unwrap_or(&[])
                                    }
                                    _ => &[],
                                }
                            } else {
                                &[]
                            }
                        }
                    } else {
                        &[]
                    }
                } else {
                    &[]
                };
                if !bitset.is_empty() {
                    let all_absent = ParquetDecoder::all_values_absent_from_bloom(
                        bitset,
                        &physical_type,
                        &filter_desc,
                        has_sql_nulls,
                        has_implicit_zeros,
                        qdb_column_type,
                    )?;
                    if all_absent {
                        return Ok(true);
                    }
                }

                if !is_third_party_unsigned {
                    if let (Some(min_b), Some(max_b)) = (min_bytes, max_bytes) {
                        if ParquetDecoder::all_values_outside_min_max_with_stats(
                            &physical_type,
                            &filter_desc,
                            has_sql_nulls,
                            decimal_size,
                            is_ipv4,
                            is_date,
                            Some(min_b),
                            Some(max_b),
                        )? {
                            return Ok(true);
                        }
                    }
                }
            }
            FILTER_OP_LT | FILTER_OP_LE | FILTER_OP_GT | FILTER_OP_GE | FILTER_OP_BETWEEN
                if !is_third_party_unsigned =>
            {
                if let (Some(min_b), Some(max_b)) = (min_bytes, max_bytes) {
                    if ParquetDecoder::value_outside_range(
                        &physical_type,
                        &filter_desc,
                        decimal_size,
                        is_ipv4,
                        is_date,
                        op,
                        Some(min_b),
                        Some(max_b),
                    )? {
                        return Ok(true);
                    }
                }
            }
            _ => {}
        }
    }

    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_metadata::column_chunk::ColumnChunkRaw;
    use crate::parquet_metadata::row_group::RowGroupBlockBuilder;
    use crate::parquet_metadata::types::{encode_stat_sizes, Codec, ColumnFlags, FieldRepetition};
    use crate::parquet_metadata::writer::ParquetMetaWriter;
    use crate::parquet_read::FILTER_OP_NULL_MATCHING_FLAG;
    use qdb_core::col_type::ColumnType;

    /// Physical type ordinal for Int32 in the `_pm` format.
    const PHYS_INT32: u8 = 1;

    /// Physical type ordinal for Int64 in the `_pm` format.
    const PHYS_INT64: u8 = 2;

    /// Physical type ordinal for Float in the `_pm` format.
    const PHYS_FLOAT: u8 = 4;

    /// Physical type ordinal for Double in the `_pm` format.
    const PHYS_DOUBLE: u8 = 5;

    /// Physical type ordinal for ByteArray in the `_pm` format.
    const PHYS_BYTE_ARRAY: u8 = 6;

    /// Physical type ordinal for FixedLenByteArray in the `_pm` format.
    const PHYS_FLBA: u8 = 7;

    /// Build a `_pm` file with one Int64 column and configurable stats per row group.
    /// Each entry: `(num_rows, null_count, min, max, has_stats)`.
    fn build_long_parquet_meta(
        row_groups: &[(u64, u64, i64, i64, bool)],
    ) -> ParquetResult<(Vec<u8>, u64)> {
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(-1)
            .add_column(
                "val",
                0,
                ColumnTypeTag::Long as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Optional),
                0,
                PHYS_INT64,
                0,
                1, // max_def_level = 1 for optional
            )
            .parquet_footer(0, 0);

        for &(num_rows, null_count, min, max, has_stats) in row_groups {
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(num_rows);

            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.codec = Codec::Uncompressed as u8;
            chunk.num_values = num_rows;
            chunk.null_count = null_count;

            if has_stats {
                chunk.stat_flags = StatFlags::new()
                    .with_min(true, true)
                    .with_max(true, true)
                    .with_null_count()
                    .0;
                chunk.stat_sizes = encode_stat_sizes(8, 8);
                chunk.min_stat = min as u64;
                chunk.max_stat = max as u64;
            } else {
                chunk.stat_flags = StatFlags::new().with_null_count().0;
            }
            rg.set_column_chunk(0, chunk)?;

            writer.add_row_group(rg);
        }

        Ok(writer.finish()?)
    }

    /// Build a `_pm` file with one FLBA(16) UUID column and OOL stats.
    fn build_uuid_parquet_meta(
        row_groups: &[(u64, u64, [u8; 16], [u8; 16])],
    ) -> ParquetResult<(Vec<u8>, u64)> {
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(-1)
            .add_column(
                "val",
                0,
                ColumnTypeTag::Uuid as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Optional),
                16, // fixed_byte_len for FLBA(16)
                PHYS_FLBA,
                0,
                1, // max_def_level = 1 for optional
            )
            .parquet_footer(0, 0);

        for &(num_rows, null_count, ref min, ref max) in row_groups {
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(num_rows);

            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.codec = Codec::Uncompressed as u8;
            chunk.num_values = num_rows;
            chunk.null_count = null_count;
            // OOL stats: is_min_inlined=false
            chunk.stat_flags = StatFlags::new()
                .with_min(false, true)
                .with_max(false, true)
                .with_null_count()
                .0;
            rg.set_column_chunk(0, chunk)?;
            rg.add_out_of_line_stat(0, true, min)?;
            rg.add_out_of_line_stat(0, false, max)?;

            writer.add_row_group(rg);
        }

        Ok(writer.finish()?)
    }

    /// Build a `_pm` file with one Int64 column, wide stats and an inlined bloom filter over
    /// `values`. `bitset_len` sets the length of the bitset handed to the writer, so a caller can
    /// reproduce a structurally invalid one. `insert` addresses a whole 32-byte block, so a bitset
    /// below that size is written empty rather than partially filled.
    fn build_long_parquet_meta_with_bloom(
        values: &[i64],
        bitset_len: usize,
    ) -> ParquetResult<(Vec<u8>, u64)> {
        let mut bitset = vec![0u8; bitset_len];
        if bitset_len >= 32 {
            // insert() indexes a whole block, so only feed it a block-aligned prefix.
            let aligned = bitset_len - bitset_len % 32;
            let blocks = &mut bitset[..aligned];
            for &v in values {
                parquet2::bloom_filter::insert(blocks, parquet2::bloom_filter::hash_native(v));
            }
        }

        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(-1)
            .add_column(
                "val",
                0,
                ColumnTypeTag::Long as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Optional),
                0,
                PHYS_INT64,
                0,
                1, // max_def_level = 1 for optional
            )
            .parquet_footer(0, 0);

        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(1000);
        let mut chunk = ColumnChunkRaw::zeroed();
        chunk.codec = Codec::Uncompressed as u8;
        chunk.num_values = 1000;
        chunk.null_count = 0;
        // Stats span every probe below, so only the bloom filter can prune.
        chunk.stat_flags = StatFlags::new()
            .with_min(true, true)
            .with_max(true, true)
            .with_null_count()
            .0;
        chunk.stat_sizes = encode_stat_sizes(8, 8);
        chunk.min_stat = 0u64;
        chunk.max_stat = 1000u64;
        rg.set_column_chunk(0, chunk)?;
        writer.add_row_group(rg);
        writer.add_bloom_filter_to_last_row_group(0, &bitset)?;

        Ok(writer.finish()?)
    }

    /// Overwrite the 4-byte length prefix of the inlined bloom bitset of row group 0.
    fn patch_bloom_length(
        parquet_meta: &mut [u8],
        file_offset: u64,
        bf_len: i32,
    ) -> ParquetResult<()> {
        let reader = ParquetMetaReader::from_file_size(parquet_meta, file_offset)?;
        let pos = reader
            .bloom_filter_position(0)
            .expect("column 0 has a bloom filter");
        let off = reader.bloom_filter_offset_in_pm(0, pos)? as usize;
        parquet_meta[off..off + 4].copy_from_slice(&bf_len.to_le_bytes());
        Ok(())
    }

    fn assert_eq_probe(
        parquet_meta: &[u8],
        file_offset: u64,
        value: i64,
        expected_skip: bool,
        message: &str,
    ) -> ParquetResult<()> {
        let reader = ParquetMetaReader::from_file_size(parquet_meta, file_offset)?;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        assert_eq!(
            can_skip_row_group(&reader, 0, &[filter], buf_end)?,
            expected_skip,
            "{message}"
        );
        Ok(())
    }

    fn make_filter(
        column_index: u32,
        count: u32,
        op: u8,
        ptr: u64,
        col_type: i32,
    ) -> ColumnFilterPacked {
        ColumnFilterPacked {
            col_idx_and_count: (column_index as u64)
                | (((count as u64) & 0x00FF_FFFF) << 32)
                | ((op as u64) << 56),
            ptr,
            column_type: col_type as u64,
        }
    }

    #[test]
    fn skip_is_null_when_no_nulls() -> ParquetResult<()> {
        //                  (rows, nulls, min, max, has_stats)
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 0, 10, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let filter = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Long as i32);
        assert!(can_skip_row_group(&reader, 0, &[filter], 0)?);
        Ok(())
    }

    #[test]
    fn no_skip_is_null_when_nulls_present() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 5, 10, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let filter = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Long as i32);
        assert!(!can_skip_row_group(&reader, 0, &[filter], 0)?);
        Ok(())
    }

    #[test]
    fn skip_is_not_null_when_all_nulls() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 100, 0, 0, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let filter = make_filter(0, 0, FILTER_OP_IS_NOT_NULL, 0, ColumnTypeTag::Long as i32);
        assert!(can_skip_row_group(&reader, 0, &[filter], 0)?);
        Ok(())
    }

    #[test]
    fn no_skip_is_not_null_when_some_non_nulls() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 50, 10, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let filter = make_filter(0, 0, FILTER_OP_IS_NOT_NULL, 0, ColumnTypeTag::Long as i32);
        assert!(!can_skip_row_group(&reader, 0, &[filter], 0)?);
        Ok(())
    }

    #[test]
    fn no_skip_is_null_when_sql_nulls_are_not_ruled_out() -> ParquetResult<()> {
        // CHAR's NULL is `(char) 0` (def-level 1 even in QuestDB's writer), and FLOAT/DOUBLE
        // infinities and external NaNs are uncounted too. `IS NULL` must consult `has_no_sql_nulls`
        // rather than `null_count == 0` alone.

        // CHAR holding stored (char) 0: must not skip even when written by QuestDB.
        let (pm, fo) = build_stats_parquet_meta(
            ColumnTypeTag::Char as i32,
            PHYS_INT32,
            0,
            0,
            &0i32.to_le_bytes(),
            &65i32.to_le_bytes(),
            true,
        )?;
        let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
        let filter = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Char as i32);
        assert!(!can_skip_row_group(&reader, 0, &[filter], 0)?);

        // CHAR holding strictly positive u16 values [65, 66]: proven null-free, skips IS NULL.
        let (pm, fo) = build_stats_parquet_meta(
            ColumnTypeTag::Char as i32,
            PHYS_INT32,
            0,
            0,
            &65i32.to_le_bytes(),
            &66i32.to_le_bytes(),
            true,
        )?;
        let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
        assert!(can_skip_row_group(&reader, 0, &[filter], 0)?);

        // FLOAT / DOUBLE: external files must never skip IS NULL or EQ NaN (NaN uncounted);
        // QuestDB-written files skip iff bounds are finite, and keep groups holding +/-Infinity.
        for (tag, phys, lo_fin, hi_fin, inf, nan) in [
            (
                ColumnTypeTag::Float,
                PHYS_FLOAT,
                1.0f32.to_le_bytes().to_vec(),
                2.0f32.to_le_bytes().to_vec(),
                f32::INFINITY.to_le_bytes().to_vec(),
                f32::NAN.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Double,
                PHYS_DOUBLE,
                1.0f64.to_le_bytes().to_vec(),
                2.0f64.to_le_bytes().to_vec(),
                f64::INFINITY.to_le_bytes().to_vec(),
                f64::NAN.to_le_bytes().to_vec(),
            ),
        ] {
            let is_null_filter = make_filter(0, 0, FILTER_OP_IS_NULL, 0, tag as i32);
            let eq_nan_filter = make_filter(0, 1, FILTER_OP_EQ, nan.as_ptr() as u64, tag as i32);
            let nan_end = nan.as_ptr_range().end as u64;

            // External file with finite bounds -> must NOT skip IS NULL or EQ NaN.
            let (pm, fo) =
                build_stats_parquet_meta(tag as i32, phys, 0, 0, &lo_fin, &hi_fin, false)?;
            let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
            assert!(!can_skip_row_group(&reader, 0, &[is_null_filter], 0)?);
            assert!(!can_skip_row_group(&reader, 0, &[eq_nan_filter], nan_end)?);

            // QuestDB file with +Infinity in bounds -> must NOT skip IS NULL or EQ NaN.
            let (pm, fo) = build_stats_parquet_meta(tag as i32, phys, 0, 0, &lo_fin, &inf, true)?;
            let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
            assert!(!can_skip_row_group(&reader, 0, &[is_null_filter], 0)?);
            assert!(!can_skip_row_group(&reader, 0, &[eq_nan_filter], nan_end)?);

            // QuestDB file with finite bounds -> proven null-free, skips IS NULL and EQ NaN.
            let (pm, fo) =
                build_stats_parquet_meta(tag as i32, phys, 0, 0, &lo_fin, &hi_fin, true)?;
            let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
            assert!(can_skip_row_group(&reader, 0, &[is_null_filter], 0)?);
            assert!(can_skip_row_group(&reader, 0, &[eq_nan_filter], nan_end)?);
        }

        // BYTE has no NULL at all, so a zero count is the truth for it and IS NULL skips.
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 0, 10, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;
        let filter = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Byte as i32);
        assert!(
            can_skip_row_group(&reader, 0, &[filter], 0)?,
            "BYTE has no NULL, so IS NULL should still skip"
        );
        Ok(())
    }

    #[test]
    fn no_skip_is_not_null_over_column_top_of_null_free_type() -> ParquetResult<()> {
        // The `_pm` twin of
        // parquet_read::tests::no_skip_row_group_is_not_null_over_column_top_of_null_free_type.
        // A row group lying wholly inside a BOOLEAN, BYTE or SHORT column top reports
        // null_count == num_values, yet those rows decode back as 0/false and `IS NOT NULL` is a
        // constant TRUE over them. See ParquetDecoder::is_null_free_type.
        //
        // This test is the guard's only coverage on this arm. PushdownFilterExtractor
        // .isNullOpPushable refuses IS NOT NULL for these three types, so no SQL query reaches it.
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 100, 0, 0, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        for tag in [
            ColumnTypeTag::Boolean,
            ColumnTypeTag::Byte,
            ColumnTypeTag::Short,
        ] {
            let filter = make_filter(0, 0, FILTER_OP_IS_NOT_NULL, 0, tag as i32);
            assert!(
                !can_skip_row_group(&reader, 0, &[filter], 0)?,
                "{tag:?}: IS NOT NULL must not skip a group lying wholly inside a column top"
            );
        }

        // CHAR shares the zero decoding, but `(char) 0` genuinely IS its NULL, so an all-null group
        // really does hold no matching row - skip_is_not_null_when_all_nulls carries the LONG
        // control.
        let filter = make_filter(0, 0, FILTER_OP_IS_NOT_NULL, 0, ColumnTypeTag::Char as i32);
        assert!(
            can_skip_row_group(&reader, 0, &[filter], 0)?,
            "a CHAR column top IS a NULL, so IS NOT NULL should still skip"
        );
        Ok(())
    }

    #[test]
    fn skip_eq_outside_min_max() -> ParquetResult<()> {
        // Range [100, 200], search for 300.
        let (parquet_meta, fo) = build_long_parquet_meta(&[(1000, 0, 100, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let value: i64 = 300;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        assert!(can_skip_row_group(&reader, 0, &[filter], buf_end)?);
        Ok(())
    }

    #[test]
    fn no_skip_eq_inside_min_max() -> ParquetResult<()> {
        // Range [100, 200], search for 150.
        let (parquet_meta, fo) = build_long_parquet_meta(&[(1000, 0, 100, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let value: i64 = 150;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        assert!(!can_skip_row_group(&reader, 0, &[filter], buf_end)?);
        Ok(())
    }

    #[test]
    fn skip_gt_above_max() -> ParquetResult<()> {
        // Range [100, 200], GT 200 → all values <= 200 so skip.
        let (parquet_meta, fo) = build_long_parquet_meta(&[(1000, 0, 100, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let value: i64 = 200;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_GT,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        assert!(can_skip_row_group(&reader, 0, &[filter], buf_end)?);
        Ok(())
    }

    #[test]
    fn skip_lt_below_min() -> ParquetResult<()> {
        // Range [100, 200], LT 100 → all values >= 100 so skip.
        let (parquet_meta, fo) = build_long_parquet_meta(&[(1000, 0, 100, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let value: i64 = 100;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_LT,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        assert!(can_skip_row_group(&reader, 0, &[filter], buf_end)?);
        Ok(())
    }

    #[test]
    fn decimal_bound_compares_against_int64_stats() -> ParquetResult<()> {
        // An attached external file stores DECIMAL(20,2) as INT64 [-200, 200]; the bound arrives
        // big-endian at DECIMAL128 width.
        let (parquet_meta, fo) = build_long_parquet_meta(&[(1000, 0, -200, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;
        let decimal128 = ColumnType::new_decimal(20, 2).unwrap().code();
        for (op, bound, expected_skip) in [
            (FILTER_OP_GT, 200i128, true),
            (FILTER_OP_GT, 199, false),
            (FILTER_OP_LT, -200, true),
            (FILTER_OP_LT, -199, false),
            (FILTER_OP_EQ, 300, true),
            (FILTER_OP_EQ, -150, false),
        ] {
            let value = bound.to_be_bytes();
            let filter = make_filter(0, 1, op, value.as_ptr() as u64, decimal128);
            let buf_end = value.as_ptr() as u64 + value.len() as u64;
            assert_eq!(
                can_skip_row_group(&reader, 0, &[filter], buf_end)?,
                expected_skip,
                "op {op} bound {bound}"
            );
        }
        Ok(())
    }

    #[test]
    fn no_skip_without_stats() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_long_parquet_meta(&[(1000, 0, 0, 0, false)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        let value: i64 = 9999;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        // No stats → conservative, cannot skip.
        assert!(!can_skip_row_group(&reader, 0, &[filter], buf_end)?);
        Ok(())
    }

    #[test]
    fn skip_rg_index_out_of_range() {
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 0, 10, 200, true)]).unwrap();
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo).unwrap();

        let err = can_skip_row_group(&reader, 5, &[], 0);
        assert!(err.is_err());
        assert!(err
            .unwrap_err()
            .to_string()
            .contains("row group index 5 out of range"));
    }

    #[test]
    fn skip_column_index_out_of_range_continues() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 0, 10, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        // Column index 99 doesn't exist → filter is ignored, no skip.
        let filter = make_filter(99, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Long as i32);
        assert!(!can_skip_row_group(&reader, 0, &[filter], 0)?);
        Ok(())
    }

    #[test]
    fn skip_empty_filters() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 0, 10, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        assert!(!can_skip_row_group(&reader, 0, &[], 0)?);
        Ok(())
    }

    #[test]
    fn no_skip_eq_null_when_pm_null_count_wraps() -> ParquetResult<()> {
        // `_pm` holds the null count unsigned. Reading it as a wrapped i64 made every count past
        // i64::MAX look negative, so has_nulls reported null-free and the NULL sentinel - which
        // has no statistic of its own - was pruned against [10, 200]. The row group may well hold
        // nulls, so those rows would simply disappear.
        for null_count in [u64::MAX, 1u64 << 63, (i64::MAX as u64) + 1] {
            let (parquet_meta, fo) = build_long_parquet_meta(&[(100, null_count, 10, 200, true)])?;
            let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

            let value: i64 = i64::MIN; // the LONG null sentinel
            let filter = make_filter(
                0,
                1,
                FILTER_OP_EQ,
                &value as *const i64 as u64,
                ColumnTypeTag::Long as i32,
            );
            let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
            assert!(
                !can_skip_row_group(&reader, 0, &[filter], buf_end)?,
                "an unreadable null count must not read as null-free [null_count={null_count}]"
            );
            // IS NULL and IS NOT NULL take the same count and must stay conservative too.
            let filter = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Long as i32);
            assert!(!can_skip_row_group(&reader, 0, &[filter], 0)?);
            let filter = make_filter(0, 0, FILTER_OP_IS_NOT_NULL, 0, ColumnTypeTag::Long as i32);
            assert!(!can_skip_row_group(&reader, 0, &[filter], 0)?);
        }

        // Control: an honest zero count really is null-free, so the sentinel still prunes.
        let (parquet_meta, fo) = build_long_parquet_meta(&[(100, 0, 10, 200, true)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;
        let value: i64 = i64::MIN;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        assert!(
            can_skip_row_group(&reader, 0, &[filter], buf_end)?,
            "a zero null count must keep pruning the NULL sentinel"
        );
        Ok(())
    }

    #[test]
    fn skip_eq_absent_from_pm_bloom() -> ParquetResult<()> {
        // One 32-byte block holding 100, 101 and 102. Statistics span [0, 1000], so only the
        // bloom filter can answer, which keeps every case below about the bloom path.
        let (parquet_meta, fo) = build_long_parquet_meta_with_bloom(&[100, 101, 102], 32)?;
        assert_eq_probe(
            &parquet_meta,
            fo,
            300,
            true,
            "a value absent from the bloom set must prune the row group",
        )?;
        assert_eq_probe(
            &parquet_meta,
            fo,
            101,
            false,
            "a value present in the bloom set must not prune the row group",
        )?;
        Ok(())
    }

    #[test]
    fn no_skip_pm_bloom_shorter_than_one_block() -> ParquetResult<()> {
        // `is_in_set` reads a whole 32-byte block, so lengths 1..31 indexed out of bounds and
        // panicked - and a Rust panic across JNI aborts the JVM. The `_pm` writer records any
        // length it is handed, so this needs no on-disk corruption to reach.
        for len in [1usize, 8, 16, 31] {
            let (parquet_meta, fo) = build_long_parquet_meta_with_bloom(&[100], len)?;
            assert_eq_probe(
                &parquet_meta,
                fo,
                300,
                false,
                "a bitset shorter than one block must decline the bloom, not prune",
            )?;
        }
        Ok(())
    }

    #[test]
    fn no_skip_pm_bloom_not_block_aligned() -> ParquetResult<()> {
        // 33 and 63 bytes hold one whole block plus a partial one. Indexing stayed in bounds by
        // luck (the trailing bytes are simply never addressed), but the probe read a set the
        // writer never filled that way, so the answer is not trustworthy either.
        for len in [33usize, 63] {
            let (parquet_meta, fo) = build_long_parquet_meta_with_bloom(&[100], len)?;
            assert_eq_probe(
                &parquet_meta,
                fo,
                300,
                false,
                "an unaligned bitset must decline the bloom, not prune",
            )?;
        }
        Ok(())
    }

    #[test]
    fn no_skip_pm_bloom_length_past_end_of_sidecar() -> ParquetResult<()> {
        // A declared length that runs past the sidecar, and a negative one, both have to decline.
        // A no-regression pin rather than a regression test: the checked range lookup and the old
        // `bf_len_raw <= 0` guard already answered "no prune" for every length here. It is the two
        // tests above that redden without the block-alignment guard.
        for bf_len in [i32::MAX, 1 << 20, -32, -1, 0] {
            let (mut parquet_meta, fo) = build_long_parquet_meta_with_bloom(&[100], 32)?;
            patch_bloom_length(&mut parquet_meta, fo, bf_len)?;
            assert_eq_probe(
                &parquet_meta,
                fo,
                300,
                false,
                "a corrupt bloom length must decline the bloom, not prune",
            )?;
        }
        Ok(())
    }

    #[test]
    fn skip_eq_outside_uuid_ool_stats() -> ParquetResult<()> {
        // UUID range [0x11..11, 0x33..33], search for 0xFF..FF → outside range.
        let min = [0x11u8; 16];
        let max = [0x33u8; 16];
        let (parquet_meta, fo) = build_uuid_parquet_meta(&[(100, 0, min, max)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        // Filter value: 0xFF..FF (16 bytes), outside the range.
        let filter_value = [0xFFu8; 16];
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            filter_value.as_ptr() as u64,
            ColumnTypeTag::Uuid as i32,
        );
        let buf_end = unsafe { filter_value.as_ptr().add(16) } as u64;
        assert!(
            can_skip_row_group(&reader, 0, &[filter], buf_end)?,
            "should skip row group when filter value is outside OOL stat range"
        );
        Ok(())
    }

    /// Build a `_pm` file with one column and one row group whose statistics are `min` and `max`,
    /// inlined up to 8 bytes and stored out of line past that, as the converter stores them.
    fn build_stats_parquet_meta(
        col_type: i32,
        physical_type: u8,
        fixed_byte_len: i32,
        null_count: u64,
        min: &[u8],
        max: &[u8],
        is_written_by_questdb: bool,
    ) -> ParquetResult<(Vec<u8>, u64)> {
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(-1)
            .add_column(
                "val",
                0,
                col_type,
                ColumnFlags::new().with_repetition(FieldRepetition::Optional),
                fixed_byte_len,
                physical_type,
                0,
                1,
            )
            .parquet_footer(0, 0)
            .written_by_questdb(is_written_by_questdb);

        let inline = |v: &[u8]| {
            let mut buf = [0u8; 8];
            buf[..v.len()].copy_from_slice(v);
            u64::from_le_bytes(buf)
        };
        let is_min_inlined = min.len() <= 8;
        let is_max_inlined = max.len() <= 8;
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(100);
        let mut chunk = ColumnChunkRaw::zeroed();
        chunk.codec = Codec::Uncompressed as u8;
        chunk.num_values = 100;
        chunk.null_count = null_count;
        chunk.stat_flags = StatFlags::new()
            .with_min(is_min_inlined, true)
            .with_max(is_max_inlined, true)
            .with_null_count()
            .0;
        if is_min_inlined {
            chunk.min_stat = inline(min);
        }
        if is_max_inlined {
            chunk.max_stat = inline(max);
        }
        chunk.stat_sizes = encode_stat_sizes(
            if is_min_inlined { min.len() as u8 } else { 0 },
            if is_max_inlined { max.len() as u8 } else { 0 },
        );
        rg.set_column_chunk(0, chunk)?;
        if !is_min_inlined {
            rg.add_out_of_line_stat(0, true, min)?;
        }
        if !is_max_inlined {
            rg.add_out_of_line_stat(0, false, max)?;
        }
        writer.add_row_group(rg);
        Ok(writer.finish()?)
    }

    /// Asserts that a plain `col > bound` prunes the row group, and a null-matching one, which
    /// NULL rows satisfy as well, prunes it exactly when it holds no SQL NULL.
    fn assert_null_matching_skip(
        parquet_meta: &[u8],
        file_offset: u64,
        col_type: i32,
        bound: &[u8],
        has_no_sql_nulls: bool,
    ) -> ParquetResult<()> {
        let reader = ParquetMetaReader::from_file_size(parquet_meta, file_offset)?;
        let buf_end = bound.as_ptr_range().end as u64;
        let plain = make_filter(0, 1, FILTER_OP_GT, bound.as_ptr() as u64, col_type);
        assert!(can_skip_row_group(&reader, 0, &[plain], buf_end)?);
        let null_matching = make_filter(
            0,
            1,
            FILTER_OP_GT | FILTER_OP_NULL_MATCHING_FLAG,
            bound.as_ptr() as u64,
            col_type,
        );
        assert_eq!(
            has_no_sql_nulls,
            can_skip_row_group(&reader, 0, &[null_matching], buf_end)?
        );
        Ok(())
    }

    #[test]
    fn null_matching_filter_prunes_only_row_groups_without_sql_nulls() -> ParquetResult<()> {
        let bound = 300i64.to_le_bytes();
        for (null_count, min, has_no_sql_nulls) in
            [(0, 10, true), (5, 10, false), (0, i64::MIN, false)]
        {
            let (parquet_meta, fo) = build_long_parquet_meta(&[(100, null_count, min, 200, true)])?;
            assert_null_matching_skip(
                &parquet_meta,
                fo,
                ColumnTypeTag::Long as i32,
                &bound,
                has_no_sql_nulls,
            )?;
        }
        Ok(())
    }

    #[test]
    fn null_matching_filter_reads_date_days() -> ParquetResult<()> {
        // DATE stored as INT32 days reads back as days * 86,400,000 milliseconds, which never
        // reaches LONG's minimum, whatever the bounds.
        let bound = (20_000i64 * 86_400_000).to_le_bytes();
        for (null_count, has_no_sql_nulls) in [(0, true), (1, false)] {
            let (parquet_meta, fo) = build_stats_parquet_meta(
                ColumnTypeTag::Date as i32,
                PHYS_INT32,
                0,
                null_count,
                &i32::MIN.to_le_bytes(),
                &19_000i32.to_le_bytes(),
                false,
            )?;
            assert_null_matching_skip(
                &parquet_meta,
                fo,
                ColumnTypeTag::Date as i32,
                &bound,
                has_no_sql_nulls,
            )?;
        }
        Ok(())
    }

    #[test]
    fn null_matching_filter_reads_decimals_in_every_physical_type() -> ParquetResult<()> {
        let decimal32 = ColumnType::new_decimal(9, 0).unwrap().code();
        let decimal64 = ColumnType::new_decimal(18, 0).unwrap().code();
        let decimal128 = ColumnType::new_decimal(20, 0).unwrap().code();
        let int32 = |v: i32| v.to_le_bytes().to_vec();
        let int64 = |v: i64| v.to_le_bytes().to_vec();
        let be8 = |v: i64| v.to_be_bytes().to_vec();
        let be16 = |v: i128| v.to_be_bytes().to_vec();
        // (type, physical type, fixed length, min, max, bounds within the precision)
        let cases = [
            (
                decimal32,
                PHYS_INT32,
                0,
                int32(-999_999_999),
                int32(999_999_999),
                true,
            ),
            (
                decimal32,
                PHYS_INT32,
                0,
                int32(-1_000_000_000),
                int32(10),
                false,
            ),
            (decimal64, PHYS_INT64, 0, int64(-10), int64(10), true),
            (decimal64, PHYS_INT64, 0, int64(i64::MIN), int64(10), false),
            (decimal64, PHYS_FLBA, 8, be8(-10), be8(10), true),
            (decimal64, PHYS_FLBA, 8, be8(i64::MIN), be8(10), false),
            (decimal64, PHYS_BYTE_ARRAY, 0, vec![0xF6], vec![0x0A], true),
            (
                decimal64,
                PHYS_BYTE_ARRAY,
                0,
                be8(i64::MIN),
                vec![0x0A],
                false,
            ),
            (decimal128, PHYS_FLBA, 16, be16(-10), be16(10), true),
            (decimal128, PHYS_FLBA, 16, be16(i128::MIN), be16(10), false),
        ];
        for (col_type, physical_type, fixed_byte_len, min, max, is_within_precision) in cases {
            let bound = match ParquetDecoder::decimal_filter_size(col_type) {
                Some(4) => i32::MAX.to_be_bytes().to_vec(),
                Some(8) => i64::MAX.to_be_bytes().to_vec(),
                _ => i128::MAX.to_be_bytes().to_vec(),
            };
            // QuestDB's writer writes a decimal NULL as a Parquet null, so its zero null count
            // needs no bounds.
            for is_written_by_questdb in [false, true] {
                let (parquet_meta, fo) = build_stats_parquet_meta(
                    col_type,
                    physical_type,
                    fixed_byte_len,
                    0,
                    &min,
                    &max,
                    is_written_by_questdb,
                )?;
                assert_null_matching_skip(
                    &parquet_meta,
                    fo,
                    col_type,
                    &bound,
                    is_within_precision || is_written_by_questdb,
                )?;
            }
        }
        Ok(())
    }

    #[test]
    fn no_skip_is_null_and_eq_null_on_external_sentinel_values() -> ParquetResult<()> {
        // External INT column holding i32::MIN as an ordinary value (null_count=0).
        let (pm, fo) = build_stats_parquet_meta(
            ColumnTypeTag::Int as i32,
            PHYS_INT32,
            0,
            0,
            &i32::MIN.to_le_bytes(),
            &10i32.to_le_bytes(),
            false,
        )?;
        let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
        let is_null = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Int as i32);
        assert!(!can_skip_row_group(&reader, 0, &[is_null], 0)?);
        let eq_vals = [999i32, i32::MIN];
        let eq_filter = make_filter(
            0,
            2,
            FILTER_OP_EQ,
            eq_vals.as_ptr() as u64,
            ColumnTypeTag::Int as i32,
        );
        assert!(!can_skip_row_group(
            &reader,
            0,
            &[eq_filter],
            eq_vals.as_ptr_range().end as u64,
        )?);

        // External LONG column holding i64::MIN as an ordinary value (null_count=0).
        let (pm, fo) = build_long_parquet_meta(&[(100, 0, i64::MIN, 10, true)])?;
        let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
        let is_null = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Long as i32);
        assert!(!can_skip_row_group(&reader, 0, &[is_null], 0)?);
        let eq_vals = [999i64, i64::MIN];
        let eq_filter = make_filter(
            0,
            2,
            FILTER_OP_EQ,
            eq_vals.as_ptr() as u64,
            ColumnTypeTag::Long as i32,
        );
        assert!(!can_skip_row_group(
            &reader,
            0,
            &[eq_filter],
            eq_vals.as_ptr_range().end as u64,
        )?);

        // External LONG column with bloom filter where min=i64::MIN and 999 is absent from bloom:
        // EQ [999, i64::MIN] must not prune via bloom either.
        let mut bitset = vec![0u8; 32];
        parquet2::bloom_filter::insert(&mut bitset, parquet2::bloom_filter::hash_native(10i64));
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(-1)
            .add_column(
                "val",
                0,
                ColumnTypeTag::Long as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Optional),
                0,
                PHYS_INT64,
                0,
                1,
            )
            .parquet_footer(0, 0)
            .written_by_questdb(false);
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(2);
        let mut chunk = ColumnChunkRaw::zeroed();
        chunk.codec = Codec::Uncompressed as u8;
        chunk.num_values = 2;
        chunk.null_count = 0;
        chunk.stat_flags = StatFlags::new()
            .with_min(true, true)
            .with_max(true, true)
            .with_null_count()
            .0;
        chunk.stat_sizes = encode_stat_sizes(8, 8);
        chunk.min_stat = i64::MIN as u64;
        chunk.max_stat = 10u64;
        rg.set_column_chunk(0, chunk)?;
        writer.add_row_group(rg);
        writer.add_bloom_filter_to_last_row_group(0, &bitset)?;
        let (pm, fo) = writer.finish()?;
        let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
        assert!(!can_skip_row_group(
            &reader,
            0,
            &[eq_filter],
            eq_vals.as_ptr_range().end as u64,
        )?);

        // External IPv4 column holding 0.0.0.0 as an ordinary value (null_count=0).
        let (pm, fo) = build_stats_parquet_meta(
            ColumnTypeTag::IPv4 as i32,
            PHYS_INT32,
            0,
            0,
            &0i32.to_le_bytes(),
            &10i32.to_le_bytes(),
            false,
        )?;
        let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
        let is_null = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::IPv4 as i32);
        assert!(!can_skip_row_group(&reader, 0, &[is_null], 0)?);
        let ip_vals = [999u32, 0u32];
        let ip_eq = make_filter(
            0,
            2,
            FILTER_OP_EQ,
            ip_vals.as_ptr() as u64,
            ColumnTypeTag::IPv4 as i32,
        );
        assert!(!can_skip_row_group(
            &reader,
            0,
            &[ip_eq],
            ip_vals.as_ptr_range().end as u64,
        )?);

        // Without min/max stats, QuestDB-written Long with null_count=0 still skips IS NULL,
        // while an external Long without stats declines.
        for is_qdb in [false, true] {
            let mut writer = ParquetMetaWriter::new();
            writer
                .designated_timestamp(-1)
                .add_column(
                    "val",
                    0,
                    ColumnTypeTag::Long as i32,
                    ColumnFlags::new().with_repetition(FieldRepetition::Optional),
                    0,
                    PHYS_INT64,
                    0,
                    1,
                )
                .parquet_footer(0, 0)
                .written_by_questdb(is_qdb);
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(10);
            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.codec = Codec::Uncompressed as u8;
            chunk.num_values = 10;
            chunk.null_count = 0;
            chunk.stat_flags = StatFlags::new().with_null_count().0;
            rg.set_column_chunk(0, chunk)?;
            writer.add_row_group(rg);
            let (pm, fo) = writer.finish()?;
            let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
            let is_null = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Long as i32);
            assert_eq!(can_skip_row_group(&reader, 0, &[is_null], 0)?, is_qdb);
        }
        Ok(())
    }

    #[test]
    fn third_party_unsigned_flag_declines_eq_and_range_pruning_in_pm() -> ParquetResult<()> {
        let build_col = |col_type: i32, phys: u8, flags: ColumnFlags, min: u64, max: u64| {
            let mut writer = ParquetMetaWriter::new();
            writer
                .designated_timestamp(-1)
                .add_column("val", 0, col_type, flags, 0, phys, 0, 1)
                .parquet_footer(0, 0);
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(100);
            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.codec = Codec::Uncompressed as u8;
            chunk.num_values = 100;
            chunk.null_count = 0;
            let sz = if phys == PHYS_INT32 { 4 } else { 8 };
            chunk.stat_flags = StatFlags::new()
                .with_min(true, true)
                .with_max(true, true)
                .with_null_count()
                .0;
            chunk.stat_sizes = encode_stat_sizes(sz, sz);
            chunk.min_stat = min;
            chunk.max_stat = max;
            rg.set_column_chunk(0, chunk)?;
            writer.add_row_group(rg);
            writer.finish()
        };

        // Third-party UINT_64 read as Long: even with ordered [10, 20] bounds, UNSIGNED_INT_BIT
        // must decline EQ and all range ops.
        let (pm, fo) = build_col(
            ColumnTypeTag::Long as i32,
            PHYS_INT64,
            ColumnFlags::new()
                .with_repetition(FieldRepetition::Optional)
                .with_unsigned_int(),
            10,
            20,
        )?;
        let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
        let v_hi: i64 = 100;
        let v_lo: i64 = 5;
        let v_pair: [i64; 2] = [100, 200];
        for (op, ptr, count, end) in
            [
                (FILTER_OP_EQ, &v_hi as *const i64 as u64, 1, unsafe {
                    (&v_hi as *const i64).add(1)
                }
                    as u64),
                (FILTER_OP_GT, &v_hi as *const i64 as u64, 1, unsafe {
                    (&v_hi as *const i64).add(1)
                }
                    as u64),
                (FILTER_OP_GE, &v_hi as *const i64 as u64, 1, unsafe {
                    (&v_hi as *const i64).add(1)
                }
                    as u64),
                (FILTER_OP_LT, &v_lo as *const i64 as u64, 1, unsafe {
                    (&v_lo as *const i64).add(1)
                }
                    as u64),
                (FILTER_OP_LE, &v_lo as *const i64 as u64, 1, unsafe {
                    (&v_lo as *const i64).add(1)
                }
                    as u64),
                (
                    FILTER_OP_BETWEEN,
                    v_pair.as_ptr() as u64,
                    2,
                    v_pair.as_ptr_range().end as u64,
                ),
            ]
        {
            let filter = make_filter(0, count, op, ptr, ColumnTypeTag::Long as i32);
            assert!(
                !can_skip_row_group(&reader, 0, &[filter], end)?,
                "third-party unsigned Long must decline op {op}"
            );
        }

        // QuestDB unsigned types (IPv4 and Char) with UNSIGNED_INT_BIT set still prune normally.
        for (tag, min, max, probe) in [
            (ColumnTypeTag::IPv4, 10u64, 20u64, 100i32),
            (ColumnTypeTag::Char, 65u64, 70u64, 100i32),
        ] {
            let (pm, fo) = build_col(
                tag as i32,
                PHYS_INT32,
                ColumnFlags::new()
                    .with_repetition(FieldRepetition::Optional)
                    .with_unsigned_int(),
                min,
                max,
            )?;
            let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
            let end = unsafe { (&probe as *const i32).add(1) } as u64;
            let eq = make_filter(0, 1, FILTER_OP_EQ, &probe as *const i32 as u64, tag as i32);
            let gt = make_filter(0, 1, FILTER_OP_GT, &probe as *const i32 as u64, tag as i32);
            assert!(can_skip_row_group(&reader, 0, &[eq], end)?, "{tag:?} EQ");
            assert!(can_skip_row_group(&reader, 0, &[gt], end)?, "{tag:?} GT");
        }

        // Defense-in-depth for pre-existing `_pm` files without UNSIGNED_INT_BIT whose stats
        // straddle the sign boundary (min=1, max=-1 in signed order): must never prune.
        let (pm, fo) = build_col(
            ColumnTypeTag::Long as i32,
            PHYS_INT64,
            ColumnFlags::new().with_repetition(FieldRepetition::Optional),
            1u64,
            (-1i64) as u64,
        )?;
        let reader = ParquetMetaReader::from_file_size(&pm, fo)?;
        for (op, ptr, count, end) in
            [
                (FILTER_OP_EQ, &v_lo as *const i64 as u64, 1, unsafe {
                    (&v_lo as *const i64).add(1)
                }
                    as u64),
                (FILTER_OP_GT, &v_lo as *const i64 as u64, 1, unsafe {
                    (&v_lo as *const i64).add(1)
                }
                    as u64),
                (FILTER_OP_LT, &v_lo as *const i64 as u64, 1, unsafe {
                    (&v_lo as *const i64).add(1)
                }
                    as u64),
                (
                    FILTER_OP_BETWEEN,
                    v_pair.as_ptr() as u64,
                    2,
                    v_pair.as_ptr_range().end as u64,
                ),
            ]
        {
            let filter = make_filter(0, count, op, ptr, ColumnTypeTag::Long as i32);
            assert!(
                !can_skip_row_group(&reader, 0, &[filter], end)?,
                "inverted bounds in legacy _pm must decline op {op}"
            );
        }
        Ok(())
    }
}
