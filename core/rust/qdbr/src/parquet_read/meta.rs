use crate::allocator::{AcVec, QdbAllocator};
use crate::parquet::error::{ParquetError, ParquetErrorReason, ParquetResult};
use crate::parquet::qdb_metadata::{
    column_top_evidence, extract_qdb_meta, ColumnTopEvidence, QdbMeta,
};
use crate::parquet_read::{ColumnMeta, ParquetDecoder};
use nonmax::NonMaxU32;
use parquet2::metadata::{ColumnDescriptor, FileMetaData};
use parquet2::read::{deserialize_metadata, read_metadata_with_size};
use parquet2::schema::Repetition;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};
use qdb_parquet_meta::convert::resolve_column_id;
use std::io::{Read, Seek};

pub use qdb_parquet_meta::infer_column_type;

/// Upper bound on Thrift footer length accepted by [`ParquetDecoder::read_from_footer`], matching
/// Java's `ParquetFile.MAX_THRIFT_FOOTER_BYTES`.
pub const MAX_FOOTER_BYTES: usize = 128 * 1024 * 1024;

impl ParquetDecoder {
    pub fn read<R: Read + Seek>(
        allocator: QdbAllocator,
        reader: &mut R,
        file_size: u64,
    ) -> ParquetResult<Self> {
        let metadata = read_metadata_with_size(reader, file_size)?;
        Self::from_metadata(allocator, metadata)
    }

    /// Parses Parquet metadata directly from raw Thrift-encoded footer bytes without mapping the
    /// whole file.
    pub fn read_from_footer(allocator: QdbAllocator, footer_bytes: &[u8]) -> ParquetResult<Self> {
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
        // Mirror parquet2::read::read_metadata_with_size's Thrift allocation guard.
        let max_size = footer_bytes.len().saturating_mul(2).saturating_add(1024);
        let metadata = deserialize_metadata(footer_bytes, max_size)?;
        Self::from_metadata(allocator, metadata)
    }

    fn from_metadata(allocator: QdbAllocator, metadata: FileMetaData) -> ParquetResult<Self> {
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

        let mut accumulated_size = 0;
        for row_group in metadata.row_groups.iter() {
            row_group_sizes_acc.push(accumulated_size)?;
            let row_group_size = row_group.num_rows();
            row_group_sizes.push(row_group_size as u32)?;
            accumulated_size += row_group_size;
        }

        if accumulated_size != metadata.num_rows {
            let mut err = ParquetError::new(ParquetErrorReason::Layout);
            err.add_context("row group sizes do not sum to total row count");
            return Err(err);
        }

        let mut timestamp_index: Option<NonMaxU32> = None;

        for (index, column) in metadata.schema_descr.columns().iter().enumerate() {
            // Arrays have column name and id stored in the base group type.
            // Primitive type fields have the same primitive type as the base type.
            // That's why we're using the base type.

            let base_field = column.base_type.get_field_info();
            let name_str = &base_field.name;
            let mut name = AcVec::with_capacity_in(name_str.len() * 2, allocator.clone())?;
            name.extend(name_str.encode_utf16())?;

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
                    name_size: name.len() as i32,
                    name_ptr: name.as_ptr(),
                    name_vec: name,
                })?;
            } else {
                // The column is not supported, Java code will have to skip it.
                columns.push(ColumnMeta {
                    column_type: None,
                    id: -1,
                    name_size: name.len() as i32,
                    name_ptr: name.as_ptr(),
                    name_vec: name,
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
            page_index: std::sync::OnceLock::new(),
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
}
