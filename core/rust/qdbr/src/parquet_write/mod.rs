use num_traits::AsPrimitive;
use qdb_core::col_type::nulls;

pub mod array;
pub(crate) mod decimal;
pub mod dedup_sort;
#[cfg(feature = "batch-engine")]
pub mod direct_sink;
pub(crate) mod encode;
pub(crate) mod encoders;
pub(crate) mod file;
pub use file::{
    compression_from_i64, compute_row_group_ranges, encode_single_column_chunk, version_from_i32,
    writer_compression_from_i64, ChunkedWriter, ColumnEncodeConfig, EncodedColumnChunk,
    ParquetWriter, WriteOptions, WriterCompression, AUTO_ZSTD_MIN_CHUNK_BYTES,
};
#[cfg(feature = "jni-exports")]
pub(crate) mod frames;
#[cfg(feature = "jni-exports")]
mod jni;
pub mod schema;
pub mod simd;
pub(crate) mod sizing;
pub use sizing::{DEFAULT_ROW_GROUP_MAX_BYTES, DEFAULT_ROW_GROUP_SIZE};
#[cfg(feature = "jni-exports")]
pub(crate) mod update;
mod util;
pub mod varchar;

#[doc(hidden)]
pub mod bench {
    // Curated page-level helpers kept for the existing micro-benchmarks.
    pub use super::array::array_to_raw_page;
    pub use super::encoders::numeric::{
        int_slice_to_page_notnull, int_slice_to_page_nullable, slice_to_page_simd,
    };
    pub use super::encoders::plain::boolean_to_page;
    pub use super::encoders::plain::{
        binary_to_page, bytes_to_page, string_to_page, varchar_to_page,
    };
    pub use super::encoders::symbol::symbol_to_pages;
    pub use super::file::WriteOptions;

    // Multi-partition benches use the top-level writer entrypoint and row-group helpers.
    pub use super::encode::encode_column_chunk;
    pub use super::file::{create_row_group_from_partitions, DEFAULT_BLOOM_FILTER_FPP};
    pub use super::schema::{to_compressions, to_encodings, to_parquet_schema, Column, Partition};
}

/// Trait for detecting QuestDB's in-band null sentinel values in fixed-size columns.
///
/// QuestDB does not use a separate validity bitmap for columnar data. Instead, each
/// fixed-size type reserves a specific sentinel value to represent NULL. The canonical
/// definitions live in [`qdb_core::col_type::nulls`].
///
/// ## Sentinel values by type
///
/// | QuestDB type    | Rust type | Sentinel                   |
/// |-----------------|-----------|----------------------------|
/// | Int             | `i32`     | `i32::MIN`                 |
/// | Long / Timestamp| `i64`     | `i64::MIN`                 |
/// | Float           | `f32`     | `NaN`                      |
/// | Double          | `f64`     | `NaN`                      |
/// | GeoHash(byte)   | `i8`      | `-1`                       |
/// | GeoHash(short)  | `i16`     | `-1`                       |
/// | GeoHash(int)    | `i32`     | `-1`                       |
/// | GeoHash(long)   | `i64`     | `-1`                       |
/// | IPv4            | `i32`     | `0`                        |
/// | Decimal128      | `(i64, u64)` | `(i64::MIN, 0)`        |
/// | Decimal256      | 4×i64     | `(i64::MIN, 0, 0, 0)`     |
///
/// **Non-nullable types** (Boolean, Byte, Short, Char) use `Repetition::Required`
/// in the Parquet schema and do not implement this trait.
///
/// **Variable-size types** (String, Binary, Varchar) detect nulls via length-based
/// checks rather than sentinel values, so they also do not implement this trait.
pub trait Nullable {
    fn is_null(&self) -> bool;
}

impl Nullable for i32 {
    fn is_null(&self) -> bool {
        *self == nulls::INT
    }
}

// SHORT, BYTE and CHAR have no in-band null sentinel in QuestDB — every bit
// pattern is a valid value. They use the OPTIONAL parquet schema solely so
// that rows in the column-top region can be marked as parquet-NULL via
// def-level = 0; data values themselves never report null.
impl Nullable for i8 {
    #[inline(always)]
    fn is_null(&self) -> bool {
        false
    }
}

impl Nullable for i16 {
    #[inline(always)]
    fn is_null(&self) -> bool {
        false
    }
}

impl Nullable for u16 {
    #[inline(always)]
    fn is_null(&self) -> bool {
        false
    }
}

impl Nullable for i64 {
    fn is_null(&self) -> bool {
        *self == nulls::LONG
    }
}

impl Nullable for f32 {
    fn is_null(&self) -> bool {
        self.is_nan()
    }
}

impl Nullable for f64 {
    fn is_null(&self) -> bool {
        self.is_nan()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct GeoByte(i8);

impl Nullable for GeoByte {
    fn is_null(&self) -> bool {
        self.0 == nulls::GEOHASH_BYTE
    }
}

impl AsPrimitive<i32> for GeoByte {
    fn as_(self) -> i32 {
        self.0 as i32
    }
}

#[derive(Clone, Copy, Debug)]
pub struct GeoShort(i16);

impl Nullable for GeoShort {
    fn is_null(&self) -> bool {
        self.0 == nulls::GEOHASH_SHORT
    }
}

impl AsPrimitive<i32> for GeoShort {
    fn as_(self) -> i32 {
        self.0 as i32
    }
}

#[derive(Clone, Copy, Debug)]
pub struct GeoInt(i32);

impl Nullable for GeoInt {
    fn is_null(&self) -> bool {
        self.0 == nulls::GEOHASH_INT
    }
}

impl AsPrimitive<i32> for GeoInt {
    fn as_(self) -> i32 {
        self.0
    }
}

#[derive(Clone, Copy, Debug)]
pub struct GeoLong(i64);

impl Nullable for GeoLong {
    fn is_null(&self) -> bool {
        self.0 == nulls::GEOHASH_LONG
    }
}

impl AsPrimitive<i64> for GeoLong {
    fn as_(self) -> i64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug)]
pub struct IPv4(i32);

impl Nullable for IPv4 {
    fn is_null(&self) -> bool {
        self.0 == nulls::IPV4
    }
}

impl AsPrimitive<i32> for IPv4 {
    fn as_(self) -> i32 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_write::file::ParquetWriter;
    use crate::parquet_write::schema;
    use crate::parquet_write::schema::{Column, Partition};
    use arrow::array::Array;
    use arrow::datatypes::ToByteSlice;
    use bytes::Bytes;
    use num_traits::Float;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet2::deserialize::{HybridEncoded, HybridRleIter};
    use parquet2::encoding::{hybrid_rle, uleb128};
    use parquet2::metadata::SortingColumn;
    use parquet2::page::CompressedPage;
    use parquet2::types;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};
    use qdb_parquet_meta::SeqTxn;
    use std::env;
    use std::fs::File;
    use std::io::{Cursor, Write};
    use std::mem::size_of;
    use std::ptr::null;
    use std::time::Instant;

    #[test]
    fn test_write_parquet_2m_rows() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        #[cfg(miri)]
        let row_count = 1_024;
        #[cfg(not(miri))]
        let row_count = 1_000_000;
        let fix_col_count = 3;
        let column_names = ["col0", "col1", "col2"];

        let buffers: Vec<Vec<i32>> = (0..fix_col_count)
            .map(|_| (0..row_count).collect())
            .collect();

        let columns: Vec<Column> = buffers
            .iter()
            .enumerate()
            .map(|(i, buffer)| {
                Column::from_raw_data(
                    i as i32,
                    column_names[i],
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    row_count as usize,
                    buffer.as_ptr() as *const u8,
                    buffer.len() * size_of::<i32>(),
                    null(),
                    0,
                    null(),
                    0,
                    false,
                    false,
                    0,
                )
                .expect("column")
            })
            .collect();

        let partition = Partition { table: "test_table".to_string(), columns };

        // Measure the start time
        let start = Instant::now();
        ParquetWriter::new(&mut buf)
            .with_statistics(false)
            .with_row_group_size(Some(1048576))
            .with_data_page_size(Some(1048576))
            .finish(partition)
            .expect("parquet writer");

        // Measure the end time
        let duration = start.elapsed();
        println!("finished writing in: {:?}", duration);

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        save_to_file(bytes);
    }

    #[test]
    fn test_write_parquet_with_symbol_column() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = vec![0, 1, i32::MIN, 2, 4];
        let (col_chars, offsets) =
            serialize_as_symbols(vec!["foo", "bar", "baz", "notused", "plus"]);

        serialize_to_parquet(&mut buf, col1, col_chars, offsets);
        let expected = vec![Some("foo"), Some("bar"), None, Some("baz"), Some("plus")];

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let symbol_array = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("Failed to downcast");
            let collected: Vec<_> = symbol_array.iter().collect();
            assert_eq!(collected, expected);
        }

        save_to_file(bytes);
    }

    #[test]
    fn test_write_parquet_with_symbol_column_all_values_nulls() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = vec![i32::MIN, i32::MIN, i32::MIN, i32::MIN, i32::MIN];
        let (col_chars, offsets) = serialize_as_symbols(vec![]);

        serialize_to_parquet(&mut buf, col1, col_chars, offsets);

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let symbol_array = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("Failed to downcast");
            let collected: Vec<_> = symbol_array.iter().collect();
            let expected = vec![None, None, None, None, None];
            assert_eq!(collected, expected);
        }

        save_to_file(bytes);
    }

    #[test]
    fn test_symbol_column_populates_dictionary_page_offset() {
        // Regression guard: a dict-encoded (symbol) column must declare
        // dictionary_page_offset, with data_page_offset pointing past it.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = vec![0, 1, i32::MIN, 2, 4];
        let (col_chars, offsets) =
            serialize_as_symbols(vec!["foo", "bar", "baz", "notused", "plus"]);
        serialize_to_parquet(&mut buf, col1, col_chars, offsets);

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");

        let col_meta = metadata.row_groups[0].columns()[0].metadata();
        let dict_offset = col_meta
            .dictionary_page_offset
            .expect("symbol column must declare dictionary_page_offset");
        assert!(
            col_meta.data_page_offset > dict_offset,
            "data_page_offset {} must be past dictionary_page_offset {}",
            col_meta.data_page_offset,
            dict_offset
        );
    }

    fn serialize_to_parquet(
        mut buf: &mut Cursor<Vec<u8>>,
        col1: Vec<i32>,
        col_chars: Vec<u8>,
        offsets: Vec<u64>,
    ) {
        assert_eq!(
            ColumnTypeTag::Symbol,
            ColumnType::try_from(12).expect("fail").tag()
        );
        let col1_w = Column::from_raw_data(
            0,
            "col1",
            12,
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i32>(),
            col_chars.as_ptr(),
            col_chars.len(),
            offsets.as_ptr(),
            offsets.len(),
            false,
            false,
            0,
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: [col1_w].to_vec(),
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(false)
            .finish(partition)
            .expect("parquet writer");
    }

    fn save_to_file(bytes: Bytes) {
        if let Ok(path) = env::var("OUT_PARQUET_FILE") {
            let mut file = File::create(path).expect("file create failed");
            file.write_all(bytes.to_byte_slice())
                .expect("file write failed");
        };
    }

    pub(crate) fn serialize_as_symbols(symbol_chars: Vec<&str>) -> (Vec<u8>, Vec<u64>) {
        let mut chars = vec![];
        let mut offsets = vec![];

        for s in symbol_chars {
            let sym_chars: Vec<_> = s.encode_utf16().collect();
            let len = sym_chars.len();
            offsets.push(chars.len() as u64);
            chars.extend_from_slice(&(len as u32).to_le_bytes());
            // SAFETY: Reinterprets a contiguous `&[u16]` as raw bytes for testing.
            // Valid because slices are contiguous and `u8` has no alignment requirement.
            let encoded: &[u8] = unsafe {
                std::slice::from_raw_parts(
                    sym_chars.as_ptr() as *const u8,
                    sym_chars.len() * size_of::<u16>(),
                )
            };
            chars.extend_from_slice(encoded);
        }

        (chars, offsets)
    }

    #[test]
    fn test_write_parquet_with_fixed_sized_columns() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1i32, 2, i32::MIN, 3];
        let expected1 = [Some(1i32), Some(2), None, Some(3)];
        let col2 = [0.5f32, 0.001, f32::nan(), 3.15];
        let expected2 = [Some(0.5f32), Some(0.001), None, Some(3.15)];

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            5,
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let col2_w = Column::from_raw_data(
            0,
            "col2",
            9,
            0,
            col2.len(),
            col2.as_ptr() as *const u8,
            col2.len() * size_of::<f32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: [col1_w, col2_w].to_vec(),
        };

        ParquetWriter::new(&mut buf)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let i32array = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .expect("Failed to downcast");
            let collected: Vec<_> = i32array.iter().collect();
            assert_eq!(collected, expected1);
            let f32array = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .expect("Failed to downcast");
            let collected: Vec<_> = f32array.iter().collect();
            assert_eq!(collected, expected2);
        }
    }

    #[test]
    fn test_write_parquet_row_group_size_data_page_size() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let row_count = 100_000usize;
        let row_group_size = 500usize;
        let page_size_bytes = 256usize;
        let col1: Vec<i64> = (0..row_count).map(|v| v as i64).collect();
        let col1_w = Column::from_raw_data(
            0,
            "col1",
            6,
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: [col1_w].to_vec(),
        };

        ParquetWriter::new(&mut buf)
            .with_row_group_size(Some(row_group_size))
            .with_data_page_size(Some(page_size_bytes))
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let mut reader = Cursor::new(bytes.clone());
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        let mut expected = 0;
        for batch in parquet_reader.flatten() {
            let i64array = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("Failed to downcast");
            for v in i64array.iter() {
                assert!(v.is_some());
                let v = v.unwrap();
                assert_eq!(expected, v);
                expected += 1;
            }
        }
        assert_eq!(expected, row_count as i64);

        let meta = parquet2::read::read_metadata(&mut reader).expect("metadata");
        assert_eq!(row_count, meta.num_rows);
        assert_eq!(row_count / row_group_size, meta.row_groups.len());
        assert_eq!(row_group_size, meta.row_groups[0].num_rows());

        let chunk_meta = &meta.row_groups[0].columns()[0];
        let max_page_size = page_size_bytes + 20;
        let pages =
            parquet2::read::get_page_iterator(chunk_meta, reader, None, vec![], max_page_size)
                .expect("pages iter");
        for page in pages {
            let page = page.expect("page");
            match page {
                CompressedPage::Data(data) => {
                    let uncompressed = data.uncompressed_size();
                    assert!(uncompressed <= max_page_size);
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn encode_column_tops() {
        let def_level_count: usize = 113_000_000;
        let mut buffer = vec![];
        let mut bb = [0u8; 10];
        let len = uleb128::encode((def_level_count << 1) as u64, &mut bb);
        buffer.extend_from_slice(&bb[..len]);
        buffer.extend_from_slice(&[1u8]);

        // assert!(encode_iter(&mut buffer, std::iter::repeat(true).take(def_level_count), Version::V1).is_ok());

        let iter = hybrid_rle::Decoder::new(buffer.as_slice(), 1);
        let iter = HybridRleIter::new(iter, def_level_count);
        for el in iter {
            assert!(el.is_ok());
            let he = el.unwrap();
            match he {
                HybridEncoded::Repeated(val, len) => {
                    assert!(val);
                    assert_eq!(len, def_level_count);
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn decode_len() {
        let data = [
            1u8, 0, 0, 0, 65, 0, 1, 0, 0, 0, 67, 0, 1, 0, 0, 0, 67, 0, 1, 0, 0, 0, 65, 0, 1, 0, 0,
            0, 67, 0, 1, 0, 0, 0, 65, 0, 1, 0, 0, 0, 65, 0, 1, 0, 0, 0, 65, 0, 1, 0, 0, 0, 66, 0,
            1, 0, 0, 0, 65, 0,
        ];
        let len = types::decode::<i32>(&data[0..4]);
        assert_eq!(len, 1);
    }

    #[test]
    fn test_write_parquet_with_designated_timestamp_descending() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let timestamps: Vec<i64> = vec![1000, 2000, 3000, 4000, 5000];
        let row_count = timestamps.len();
        let ts_col = Column::from_raw_data(
            0,
            "timestamp",
            ColumnTypeTag::Timestamp.into_type().code(),
            0,
            row_count,
            timestamps.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            true,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![ts_col],
        };

        // An unspecified designated timestamp defaults to delta_binary_packed
        // regardless of sort direction.
        assert_eq!(
            crate::parquet_write::schema::to_encodings(&partition)[0],
            parquet2::encoding::Encoding::DeltaBinaryPacked,
        );

        let sorting_columns = Some(vec![SortingColumn::new(0, true, false)]); // descending=true
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_sorting_columns(sorting_columns)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let mut reader = Cursor::new(bytes);
        let meta = parquet2::read::read_metadata(&mut reader).expect("metadata");

        assert!(!meta.row_groups.is_empty());
        let sorting_cols = meta.row_groups[0].sorting_columns();
        assert!(
            sorting_cols.is_some(),
            "Expected sorting columns in metadata"
        );
        let sorting_cols = sorting_cols.as_ref().unwrap();
        assert_eq!(sorting_cols.len(), 1);
        assert_eq!(sorting_cols[0].column_idx, 0);
        assert!(
            sorting_cols[0].descending,
            "Expected descending=true for timestamp column"
        );
        assert!(!sorting_cols[0].nulls_first);
    }

    #[test]
    fn test_write_parquet_with_designated_timestamp_ascending() {
        use parquet2::metadata::SortingColumn;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let timestamps: Vec<i64> = vec![1000, 2000, 3000, 4000, 5000];
        let row_count = timestamps.len();

        let ts_col = Column::from_raw_data(
            0,
            "timestamp",
            ColumnTypeTag::Timestamp.into_type().code(),
            0,
            row_count,
            timestamps.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            true,
            true,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![ts_col],
        };

        // An unspecified designated timestamp defaults to delta_binary_packed.
        assert_eq!(
            crate::parquet_write::schema::to_encodings(&partition)[0],
            parquet2::encoding::Encoding::DeltaBinaryPacked,
        );

        let sorting_columns = Some(vec![SortingColumn::new(0, false, false)]); // descending=false
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_sorting_columns(sorting_columns)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let mut reader = Cursor::new(bytes);
        let meta = parquet2::read::read_metadata(&mut reader).expect("metadata");

        assert!(!meta.row_groups.is_empty());
        let sorting_cols = meta.row_groups[0].sorting_columns();
        assert!(
            sorting_cols.is_some(),
            "Expected sorting columns in metadata"
        );
        let sorting_cols = sorting_cols.as_ref().unwrap();
        assert_eq!(sorting_cols.len(), 1);
        assert_eq!(sorting_cols[0].column_idx, 0);
        assert!(
            !sorting_cols[0].descending,
            "Expected descending=false for ascending timestamp"
        );
        assert!(!sorting_cols[0].nulls_first);
    }

    #[test]
    fn designated_timestamp_explicit_encoding_overrides_delta_default() {
        use crate::parquet_write::schema::{to_encodings, ParquetEncodingConfig};

        // ENCODING id 1 == PLAIN (matching the Java ParquetEncoding.ENCODING_*
        // ids). An explicit user encoding must win over the delta_binary_packed
        // default applied to an unencoded designated timestamp.
        let explicit_plain = ParquetEncodingConfig::new(1, 0, -1).raw();
        let timestamps: Vec<i64> = vec![1000, 2000, 3000];
        let ts_col = Column::from_raw_data(
            0,
            "timestamp",
            ColumnTypeTag::Timestamp.into_type().code(),
            0,
            timestamps.len(),
            timestamps.as_ptr() as *const u8,
            timestamps.len() * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            true, // designated timestamp
            true, // ascending
            explicit_plain,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![ts_col],
        };

        assert_eq!(
            to_encodings(&partition)[0],
            parquet2::encoding::Encoding::Plain,
        );
    }

    #[test]
    fn test_write_row_group_from_partitions_symbol_non_parallel() {
        test_write_row_group_from_partitions_symbol(false);
    }

    #[test]
    fn test_write_row_group_from_partitions_symbol_parallel() {
        test_write_row_group_from_partitions_symbol(true);
    }

    fn test_write_row_group_from_partitions_symbol(parallel: bool) {
        use crate::parquet_write::schema::{to_encodings, to_parquet_schema};
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let (col_chars, offsets) =
            serialize_as_symbols(vec!["apple", "banana", "cherry", "date", "elderberry"]);

        // Partition 1: keys [0, 1, 2] -> "apple", "banana", "cherry"
        let keys1 = [0i32, 1, 2];
        // Partition 2: keys [null, 3, 4] -> null, "date", "elderberry"
        let keys2 = [i32::MIN, 3, 4];
        // Partition 3: keys [1, null, 0] -> "banana", null, "apple"
        let keys3 = [1i32, i32::MIN, 0];
        let col1 = Column::from_raw_data(
            0,
            "sym",
            12,
            0,
            keys1.len(),
            keys1.as_ptr() as *const u8,
            keys1.len() * size_of::<i32>(),
            col_chars.as_ptr(),
            col_chars.len(),
            offsets.as_ptr(),
            offsets.len(),
            false,
            false,
            0,
        )
        .unwrap();

        let col2 = Column::from_raw_data(
            0,
            "sym",
            12,
            0,
            keys2.len(),
            keys2.as_ptr() as *const u8,
            keys2.len() * size_of::<i32>(),
            col_chars.as_ptr(),
            col_chars.len(),
            offsets.as_ptr(),
            offsets.len(),
            false,
            false,
            0,
        )
        .unwrap();

        let col3 = Column::from_raw_data(
            0,
            "sym",
            12,
            0,
            keys3.len(),
            keys3.as_ptr() as *const u8,
            keys3.len() * size_of::<i32>(),
            col_chars.as_ptr(),
            col_chars.len(),
            offsets.as_ptr(),
            offsets.len(),
            false,
            false,
            0,
        )
        .unwrap();

        let partition1 = Partition {
            table: "test_table".to_string(),
            columns: vec![col1],
        };
        let partition2 = Partition {
            table: "test_table".to_string(),
            columns: vec![col2],
        };
        let partition3 = Partition {
            table: "test_table".to_string(),
            columns: vec![col3],
        };

        let (schema, additional_meta) =
            to_parquet_schema(&partition1, false, -1, SeqTxn::UNSET).unwrap();
        let encodings = to_encodings(&partition1);

        let mut chunked = ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_parallel(parallel)
            .chunked(schema, encodings)
            .unwrap();

        let partitions: Vec<&Partition> = vec![&partition1, &partition2, &partition3];
        chunked
            .write_row_group_from_partitions(&partitions, 0, keys3.len())
            .unwrap();
        chunked.finish(additional_meta).unwrap();

        // Verify output
        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        let expected = vec![
            Some("apple"),
            Some("banana"),
            Some("cherry"),
            None,
            Some("date"),
            Some("elderberry"),
            Some("banana"),
            None,
            Some("apple"),
        ];

        for batch in parquet_reader.flatten() {
            let symbol_array = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("Failed to downcast");
            let collected: Vec<_> = symbol_array.iter().collect();
            assert_eq!(collected, expected);
        }
    }

    #[test]
    fn test_per_column_encoding_config() {
        // Create two int columns: one with default encoding (Plain), one with DeltaBinaryPacked
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1_data: Vec<i32> = (0..100).collect();
        let col2_data: Vec<i32> = (0..100).collect();

        // Pack config: encoding=4 (DeltaBinaryPacked), compression=0, level=0, explicit flag set
        let delta_binary_config = schema::ParquetEncodingConfig::new(4, 0, 0).raw();

        let col1 = Column::from_raw_data(
            0,
            "col_plain",
            ColumnTypeTag::Int.into_type().code(),
            0,
            100,
            col1_data.as_ptr() as *const u8,
            col1_data.len() * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0, // default encoding
        )
        .unwrap();

        let col2 = Column::from_raw_data(
            1,
            "col_delta",
            ColumnTypeTag::Int.into_type().code(),
            0,
            100,
            col2_data.as_ptr() as *const u8,
            col2_data.len() * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            delta_binary_config,
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1, col2],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        // Read back and verify encodings
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");

        let row_group = &metadata.row_groups[0];

        // col_plain should use Plain encoding (default for Int)
        let col0_chunk = &row_group.columns()[0];
        let col0_encoding = col0_chunk.column_encoding();
        // parquet_format_safe::Encoding uses i32 constants: PLAIN=0, DELTA_BINARY_PACKED=5
        assert!(
            col0_encoding.iter().any(|e| e.0 == 0), // PLAIN = 0
            "col_plain should use Plain encoding, got: {:?}",
            col0_encoding
        );

        // col_delta should use DeltaBinaryPacked encoding
        let col1_chunk = &row_group.columns()[1];
        let col1_encoding = col1_chunk.column_encoding();
        assert!(
            col1_encoding.iter().any(|e| e.0 == 5), // DELTA_BINARY_PACKED = 5
            "col_delta should use DeltaBinaryPacked encoding, got: {:?}",
            col1_encoding
        );

        // Verify data is correct by reading with arrow
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr0 = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .expect("downcast");
            let collected: Vec<_> = arr0.iter().collect();
            let expected: Vec<_> = (0..100).map(Some).collect();
            assert_eq!(collected, expected);
        }
    }

    #[test]
    fn test_per_column_compression_config() {
        // Create two double columns: one uncompressed, one with Snappy compression
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1_data: Vec<f64> = (0..1000).map(|i| i as f64 * 0.1).collect();
        let col2_data: Vec<f64> = (0..1000).map(|i| i as f64 * 0.1).collect();

        // Pack config: encoding=0 (default), compression=2 (Snappy), level=0, explicit flag set
        let snappy_config = schema::ParquetEncodingConfig::new(0, 2, 0).raw();

        let col1 = Column::from_raw_data(
            0,
            "col_uncompressed",
            ColumnTypeTag::Double.into_type().code(),
            0,
            1000,
            col1_data.as_ptr() as *const u8,
            col1_data.len() * size_of::<f64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0, // default (uncompressed, since global is uncompressed)
        )
        .unwrap();

        let col2 = Column::from_raw_data(
            1,
            "col_snappy",
            ColumnTypeTag::Double.into_type().code(),
            0,
            1000,
            col2_data.as_ptr() as *const u8,
            col2_data.len() * size_of::<f64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            snappy_config,
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1, col2],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        // Read metadata and verify compression
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");

        let row_group = &metadata.row_groups[0];

        // col_uncompressed should use no compression
        let col0_compression = row_group.columns()[0].compression();
        assert_eq!(
            col0_compression,
            parquet2::compression::Compression::Uncompressed,
            "col_uncompressed should be uncompressed"
        );

        // col_snappy should use Snappy compression
        let col1_compression = row_group.columns()[1].compression();
        assert_eq!(
            col1_compression,
            parquet2::compression::Compression::Snappy,
            "col_snappy should use Snappy compression"
        );

        // Verify data is correct
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr0 = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .expect("downcast");
            assert_eq!(arr0.len(), 1000);
            // Check first few values
            for i in 0..10 {
                assert!((arr0.value(i) - i as f64 * 0.1).abs() < 1e-10);
            }
        }
    }

    /// Helper: pack RleDictionary encoding config (encoding=2, explicit flag set)
    pub(crate) fn rle_dict_config() -> i32 {
        2 | (1 << 24)
    }

    #[test]
    fn test_dict_encoding_int_column() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1i32, 2, i32::MIN, 3, 1, 2, 3, i32::MIN, 1, 2];
        let expected: Vec<Option<i32>> = col1
            .iter()
            .map(|&v| if v == i32::MIN { None } else { Some(v) })
            .collect();

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::Int.into_type().code(),
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        // Verify encoding is RLE_DICTIONARY
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let col_encoding = metadata.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_encoding.iter().any(|e| e.0 == 8), // RLE_DICTIONARY = 8
            "expected RLE_DICTIONARY encoding, got: {:?}",
            col_encoding
        );

        // Verify data is correct
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .expect("downcast");
            let collected: Vec<_> = arr.iter().collect();
            assert_eq!(collected, expected);
        }
    }

    #[test]
    fn test_dict_encoding_long_column() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [100i64, 200, i64::MIN, 300, 100, 200];
        let expected: Vec<Option<i64>> = col1
            .iter()
            .map(|&v| if v == i64::MIN { None } else { Some(v) })
            .collect();

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::Long.into_type().code(),
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("downcast");
            let collected: Vec<_> = arr.iter().collect();
            assert_eq!(collected, expected);
        }
    }

    #[test]
    fn test_dict_encoding_double_column() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1.5f64, 2.5, f64::NAN, 3.5, 1.5, 2.5];
        let expected_some = [Some(1.5), Some(2.5), None, Some(3.5), Some(1.5), Some(2.5)];

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::Double.into_type().code(),
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<f64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .expect("downcast");
            for (i, expected) in expected_some.iter().enumerate() {
                match expected {
                    Some(v) => {
                        assert!(!arr.is_null(i));
                        assert!((arr.value(i) - v).abs() < 1e-10);
                    }
                    None => {
                        assert!(arr.is_null(i));
                    }
                }
            }
        }
    }

    #[test]
    fn test_dict_encoding_byte_notnull_column() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i8> = vec![1, 2, 3, 1, 2, 3, 4, 5];
        let expected: Vec<Option<i8>> = col1.iter().map(|&v| Some(v)).collect();

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::Byte.into_type().code(),
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i8>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int8Array>()
                .expect("downcast");
            let collected: Vec<_> = arr.iter().collect();
            assert_eq!(collected, expected);
        }
    }

    #[test]
    fn test_dict_encoding_all_nulls() {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [i32::MIN, i32::MIN, i32::MIN, i32::MIN];

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::Int.into_type().code(),
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .expect("downcast");
            let collected: Vec<_> = arr.iter().collect();
            assert_eq!(collected, vec![None, None, None, None]);
        }
    }

    #[test]
    fn test_taking_bloom_bitsets_preserves_parquet_output() {
        let values = [10i64, 20];
        let partition = Partition {
            table: "test".into(),
            columns: vec![make_column_with_top(
                "val",
                ColumnTypeTag::Long,
                &values,
                0,
                0,
            )],
        };
        let (schema, metadata) =
            schema::to_parquet_schema(&partition, false, -1, SeqTxn::UNSET).unwrap();
        let mut outputs = Vec::new();
        for take_bitsets in [false, true] {
            let mut bytes = Vec::new();
            let mut writer = ParquetWriter::new(&mut bytes)
                .with_bloom_filter_columns([0].into_iter().collect())
                .chunked(schema.clone(), schema::to_encodings(&partition))
                .unwrap();
            for group_count in 1..=2 {
                writer.write_chunk(&partition).unwrap();
                if take_bitsets {
                    let groups = writer.take_bloom_bitsets();
                    assert_eq!(groups.len(), 1);
                    assert_eq!(groups[0].len(), 1);
                    assert!(groups[0][0].as_ref().is_some_and(|bits| !bits.is_empty()));
                    assert!(writer.bloom_bitsets().is_empty());
                }
                assert_eq!(writer.row_groups().len(), group_count);
            }
            writer.finish(metadata.clone()).unwrap();
            outputs.push(bytes);
        }
        assert_eq!(outputs[0], outputs[1]);
    }

    #[test]
    fn test_bloom_filter_roundtrip_i64() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnTypeTag;
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i64> = (100..110).collect();
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        // Read it back with parquet2 and verify bloom filter works
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        // Values NOT in the data: should skip
        let absent_vals: Vec<i64> = vec![0, 1, 50, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (absent_vals.len() as u64) << 32,
            ptr: absent_vals.as_ptr() as u64,
            column_type: 0,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(
            can_skip,
            "should skip: none of the filter values are in the row group"
        );

        // Values IN the data: should not skip
        let present_vals: Vec<i64> = vec![0, 105, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (present_vals.len() as u64) << 32,
            ptr: present_vals.as_ptr() as u64,
            column_type: 0,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 105 is in the row group");
    }

    #[test]
    fn test_bloom_filter_roundtrip_i32() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnTypeTag;
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i32> = (200..210).collect();
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Int.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        // Verify metadata has bloom filter offset
        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let col_meta = meta.row_groups[0].columns()[0].metadata();
        let bf_offset = col_meta.bloom_filter_offset;
        assert!(
            bf_offset.is_some(),
            "bloom filter offset should be present in metadata"
        );
        let bf_length = col_meta.bloom_filter_length;
        assert!(
            bf_length.is_some(),
            "bloom filter length should be present in metadata"
        );
        assert!(
            bf_length.unwrap() > 0,
            "bloom filter length should be positive"
        );

        // Values not in the data
        let absent_vals: Vec<i64> = vec![0, 1, 50, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (absent_vals.len() as u64) << 32,
            ptr: absent_vals.as_ptr() as u64,
            column_type: 0,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(
            can_skip,
            "should skip: none of the filter values are in the row group"
        );

        let present_vals: Vec<i64> = vec![200, 205];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (present_vals.len() as u64) << 32,
            ptr: present_vals.as_ptr() as u64,
            column_type: 0,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(
            !can_skip,
            "should NOT skip: filter values are present in the row group"
        );
    }

    #[test]
    fn test_bloom_filter_not_written_for_unselected_columns() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i64> = (0..10).collect();
        let col2: Vec<i32> = (0..10).collect();
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::Long.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let col2_w = Column::from_raw_data(
            1,
            "col2",
            ColumnTypeTag::Int.into_type().code(),
            0,
            row_count,
            col2.as_ptr() as *const u8,
            row_count * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w, col2_w],
        };

        // Only enable bloom filter for column 0
        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let bf_offset_col0 = meta.row_groups[0].columns()[0]
            .metadata()
            .bloom_filter_offset;
        let bf_offset_col1 = meta.row_groups[0].columns()[1]
            .metadata()
            .bloom_filter_offset;

        assert!(bf_offset_col0.is_some(), "col0 should have bloom filter");
        assert!(
            bf_offset_col1.is_none(),
            "col1 should not have bloom filter"
        );
    }

    fn i64_to_be_bytes_vec(values: &[i64]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_be_bytes()).collect()
    }

    fn i32_to_be_bytes_vec(values: &[i32]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_be_bytes()).collect()
    }

    fn i16_to_be_bytes_vec(values: &[i16]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_be_bytes()).collect()
    }

    fn i8_to_be_bytes_vec(values: &[i8]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_be_bytes()).collect()
    }

    #[test]
    fn test_bloom_filter_roundtrip_decimal8() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i8> = (10i8..20).collect();
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(2, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i8>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let absent_vals_be = i8_to_be_bytes_vec(&[0, 1, 5, 99]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: absent_vals_be.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(
            can_skip,
            "should skip: none of the filter values are in the row group"
        );

        let present_vals_be = i8_to_be_bytes_vec(&[0, 15, 99]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: present_vals_be.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 15 is in the row group");
    }

    #[test]
    fn test_bloom_filter_roundtrip_decimal16() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i16> = (100i16..110).collect();
        let row_count = col1.len();

        // Decimal16 requires precision 3-4
        let decimal_type = ColumnType::new_decimal(4, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i16>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let absent_vals_be = i16_to_be_bytes_vec(&[0, 1, 50, 999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: absent_vals_be.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(
            can_skip,
            "should skip: none of the filter values are in the row group"
        );

        let present_vals_be = i16_to_be_bytes_vec(&[0, 105, 999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: present_vals_be.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 105 is in the row group");
    }

    #[test]
    fn test_bloom_filter_roundtrip_decimal32() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i32> = (10000i32..10010).collect();
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(9, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let absent_vals_be = i32_to_be_bytes_vec(&[0, 1, 5000, 99999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: absent_vals_be.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(
            can_skip,
            "should skip: none of the filter values are in the row group"
        );

        let present_vals_be = i32_to_be_bytes_vec(&[0, 10005, 99999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: present_vals_be.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 10005 is in the row group");
    }

    #[test]
    fn test_bloom_filter_roundtrip_decimal64() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i64> = (100i64..110).collect();
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(18, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let absent_vals_be = i64_to_be_bytes_vec(&[0, 1, 50, 999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: absent_vals_be.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(
            can_skip,
            "should skip: none of the filter values are in the row group"
        );

        let present_vals_be = i64_to_be_bytes_vec(&[0, 105, 999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: present_vals_be.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 105 is in the row group");
    }

    // Decimal128 memory layout: (hi: i64, lo: u64) in native byte order
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct TestDecimal128(i64, u64);

    #[test]
    fn test_bloom_filter_roundtrip_decimal128() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<TestDecimal128> = (100u64..110).map(|v| TestDecimal128(0, v)).collect();
        let row_count = col1.len();

        let decimal_type = ColumnType::new_decimal(38, 0).unwrap();
        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * 16,
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        // Helper to create 128-bit big-endian bytes for filter values
        // This matches Decimal128.to_bytes() which outputs hi.to_be_bytes() + lo.to_be_bytes()
        let to_be_128 = |hi: i64, lo: u64| -> [u8; 16] {
            let mut bytes = [0u8; 16];
            bytes[0..8].copy_from_slice(&hi.to_be_bytes());
            bytes[8..16].copy_from_slice(&lo.to_be_bytes());
            bytes
        };

        let absent_vals: Vec<[u8; 16]> = [0u64, 1, 50, 999]
            .iter()
            .map(|&v| to_be_128(0, v))
            .collect();
        let absent_vals_flat: Vec<u8> =
            absent_vals.iter().flat_map(|b| b.iter().copied()).collect();
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: absent_vals_flat.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(
            can_skip,
            "should skip: none of the filter values are in the row group"
        );

        let present_vals: Vec<[u8; 16]> =
            [0u64, 105, 999].iter().map(|&v| to_be_128(0, v)).collect();
        let present_vals_flat: Vec<u8> = present_vals
            .iter()
            .flat_map(|b| b.iter().copied())
            .collect();
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: present_vals_flat.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 105 is in the row group");
    }

    #[test]
    fn test_min_max_skip_decimal8() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Data range: 10..20 (min=10, max=19)
        let col1: Vec<i8> = (10i8..20).collect();
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(2, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i8>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        // No bloom filter, only statistics
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        // All values outside [10, 19] - should skip
        let outside_vals = i8_to_be_bytes_vec(&[0, 5, 25, 99]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: outside_vals.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(can_skip, "should skip: all values outside [10, 19]");

        // One value inside [10, 19] - should not skip
        let inside_vals = i8_to_be_bytes_vec(&[0, 15, 99]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: inside_vals.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 15 is inside [10, 19]");
    }

    #[test]
    fn test_min_max_skip_decimal16() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i16> = (100i16..110).collect();
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(4, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i16>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        // All values outside [100, 109]
        let outside_vals = i16_to_be_bytes_vec(&[0, 50, 200, 999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: outside_vals.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(can_skip, "should skip: all values outside [100, 109]");

        // One value inside [100, 109]
        let inside_vals = i16_to_be_bytes_vec(&[0, 105, 999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: inside_vals.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 105 is inside [100, 109]");
    }

    #[test]
    fn test_min_max_skip_decimal32() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i32> = (10000i32..10010).collect();
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(9, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        // All values outside [10000, 10009]
        let outside_vals = i32_to_be_bytes_vec(&[0, 5000, 20000, 99999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: outside_vals.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(can_skip, "should skip: all values outside [10000, 10009]");

        // One value inside [10000, 10009]
        let inside_vals = i32_to_be_bytes_vec(&[0, 10005, 99999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: inside_vals.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 10005 is inside [10000, 10009]");
    }

    #[test]
    fn test_min_max_skip_decimal64() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i64> = (100i64..110).collect();
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(18, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        // All values outside [100, 109]
        let outside_vals = i64_to_be_bytes_vec(&[0, 50, 200, 999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: outside_vals.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(can_skip, "should skip: all values outside [100, 109]");

        // One value inside [100, 109]
        let inside_vals = i64_to_be_bytes_vec(&[0, 105, 999]);
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: inside_vals.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 105 is inside [100, 109]");
    }

    #[test]
    fn test_min_max_skip_decimal128() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use qdb_core::col_type::ColumnType;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Data range: 100..110 (hi=0, lo=100..110)
        let col1: Vec<TestDecimal128> = (100u64..110).map(|v| TestDecimal128(0, v)).collect();
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(38, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * 16,
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("column");

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let data = buf.into_inner();

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let to_be_128 = |hi: i64, lo: u64| -> [u8; 16] {
            let mut bytes = [0u8; 16];
            bytes[0..8].copy_from_slice(&hi.to_be_bytes());
            bytes[8..16].copy_from_slice(&lo.to_be_bytes());
            bytes
        };

        // All values outside [100, 109]
        let outside_vals: Vec<[u8; 16]> = [0u64, 50, 200, 999]
            .iter()
            .map(|&v| to_be_128(0, v))
            .collect();
        let outside_vals_flat: Vec<u8> = outside_vals
            .iter()
            .flat_map(|b| b.iter().copied())
            .collect();
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 4u64 << 32,
            ptr: outside_vals_flat.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(can_skip, "should skip: all values outside [100, 109]");

        // One value inside [100, 109]
        let inside_vals: Vec<[u8; 16]> =
            [0u64, 105, 999].iter().map(|&v| to_be_128(0, v)).collect();
        let inside_vals_flat: Vec<u8> =
            inside_vals.iter().flat_map(|b| b.iter().copied()).collect();
        let filters = [ColumnFilterPacked {
            col_idx_and_count: 3u64 << 32,
            ptr: inside_vals_flat.as_ptr() as u64,
            column_type: decimal_type.code() as u64,
        }];
        let can_skip = decoder
            .can_skip_row_group(0, &data, &filters, u64::MAX)
            .expect("can_skip");
        assert!(!can_skip, "should not skip: 105 is inside [100, 109]");
    }

    #[test]
    fn test_per_column_compression_multi_partition() {
        // Write a multi-partition file with per-column compression overrides.
        // Covers column_compression() in multi-partition context (file.rs line 481-482).
        use crate::parquet_write::schema::{to_compressions, to_encodings, to_parquet_schema};

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());

        // Two columns: col_uncompressed (default) and col_snappy (Snappy)
        let snappy_config = schema::ParquetEncodingConfig::new(0, 2, 0).raw();

        let data1_a: Vec<i64> = (0..50).collect();
        let data1_b: Vec<i64> = (50..100).collect();
        let data2_a: Vec<f64> = (0..50).map(|i| i as f64 * 0.5).collect();
        let data2_b: Vec<f64> = (50..100).map(|i| i as f64 * 0.5).collect();

        let col1_a = Column::from_raw_data(
            0,
            "col_uncompressed",
            ColumnTypeTag::Long.into_type().code(),
            0,
            data1_a.len(),
            data1_a.as_ptr() as *const u8,
            data1_a.len() * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let col2_a = Column::from_raw_data(
            1,
            "col_snappy",
            ColumnTypeTag::Double.into_type().code(),
            0,
            data2_a.len(),
            data2_a.as_ptr() as *const u8,
            data2_a.len() * size_of::<f64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            snappy_config,
        )
        .unwrap();

        let col1_b = Column::from_raw_data(
            0,
            "col_uncompressed",
            ColumnTypeTag::Long.into_type().code(),
            0,
            data1_b.len(),
            data1_b.as_ptr() as *const u8,
            data1_b.len() * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let col2_b = Column::from_raw_data(
            1,
            "col_snappy",
            ColumnTypeTag::Double.into_type().code(),
            0,
            data2_b.len(),
            data2_b.as_ptr() as *const u8,
            data2_b.len() * size_of::<f64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            snappy_config,
        )
        .unwrap();

        let partition_a = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_a, col2_a],
        };
        let partition_b = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_b, col2_b],
        };

        let (schema, additional_meta) =
            to_parquet_schema(&partition_a, false, -1, SeqTxn::UNSET).unwrap();
        let encodings = to_encodings(&partition_a);
        let compressions = to_compressions(&partition_a);

        let mut chunked = ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .chunked_with_compressions(schema, encodings, compressions)
            .unwrap();

        let partitions: Vec<&Partition> = vec![&partition_a, &partition_b];
        chunked
            .write_row_group_from_partitions(&partitions, 0, data1_b.len())
            .unwrap();
        chunked.finish(additional_meta).unwrap();

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");

        let row_group = &metadata.row_groups[0];
        let col0_compression = row_group.columns()[0].compression();
        assert_eq!(
            col0_compression,
            parquet2::compression::Compression::Uncompressed,
            "col_uncompressed should be uncompressed in multi-partition"
        );

        let col1_compression = row_group.columns()[1].compression();
        assert_eq!(
            col1_compression,
            parquet2::compression::Compression::Snappy,
            "col_snappy should use Snappy in multi-partition"
        );

        // Verify data correctness
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr0 = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("downcast");
            assert_eq!(arr0.len(), 100);
            for i in 0..100 {
                assert_eq!(arr0.value(i), i as i64);
            }
        }
    }

    #[test]
    fn test_write_with_min_compression_ratio() {
        // Verify with_min_compression_ratio() flows through correctly.
        // With a very high ratio and Snappy compression, pages that don't compress well
        // are stored uncompressed. The file should still be readable.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());

        // Random-ish data that compresses poorly
        let col_data: Vec<i64> = (0..500).map(|i| i * 7 + (i % 13) * 1000).collect();
        let row_count = col_data.len();

        let col = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long.into_type().code(),
            0,
            row_count,
            col_data.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Snappy)
            .with_min_compression_ratio(100.0) // very high: force fallback to uncompressed
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        // Verify metadata: compression should have fallen back to Uncompressed
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let row_group = &metadata.row_groups[0];
        assert_eq!(
            row_group.columns()[0].compression(),
            parquet2::compression::Compression::Uncompressed,
            "high min_compression_ratio should force fallback to uncompressed"
        );

        // Verify the file is readable and data is correct
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("downcast");
            assert_eq!(arr.len(), 500);
            for i in 0..500 {
                let expected = i as i64 * 7 + (i as i64 % 13) * 1000;
                assert_eq!(arr.value(i), expected);
            }
        }
    }

    #[test]
    fn test_min_compression_ratio_met() {
        // All-zeros data compresses very well with Snappy.
        // With a modest ratio threshold, compression should be kept.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());

        let col_data: Vec<i64> = vec![0i64; 500];
        let row_count = col_data.len();

        // Explicit PLAIN ensures the page payload is Snappy-compressible (default adaptive
        // RleDictionary already collapses 500 identical zeros to 13 bytes, which Snappy cannot shrink).
        let col = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long.into_type().code(),
            0,
            row_count,
            col_data.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            crate::parquet_write::schema::ParquetEncodingConfig::new(1, 0, -1).raw(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Snappy)
            .with_min_compression_ratio(1.2) // modest ratio, easily met by all-zeros
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let row_group = &metadata.row_groups[0];
        assert_eq!(
            row_group.columns()[0].compression(),
            parquet2::compression::Compression::Snappy,
            "compression should be kept when ratio threshold is met"
        );

        // Verify data correctness
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("downcast");
            assert_eq!(arr.len(), 500);
            for i in 0..500 {
                assert_eq!(arr.value(i), 0);
            }
        }
    }

    #[test]
    fn test_min_compression_ratio_boundary_one() {
        // ratio=1.0 is trivially met for any compressible data.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());

        let col_data: Vec<i64> = vec![0i64; 500];
        let row_count = col_data.len();

        // Explicit PLAIN ensures the page payload is Snappy-compressible (default adaptive
        // RleDictionary already collapses 500 identical zeros to 13 bytes, which Snappy cannot shrink).
        let col = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long.into_type().code(),
            0,
            row_count,
            col_data.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            crate::parquet_write::schema::ParquetEncodingConfig::new(1, 0, -1).raw(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Snappy)
            .with_min_compression_ratio(1.0) // boundary: ratio=1.0
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let row_group = &metadata.row_groups[0];
        assert_eq!(
            row_group.columns()[0].compression(),
            parquet2::compression::Compression::Snappy,
            "ratio=1.0 should be trivially met for compressible data"
        );

        // Verify data correctness
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("downcast");
            assert_eq!(arr.len(), 500);
            for i in 0..500 {
                assert_eq!(arr.value(i), 0);
            }
        }
    }

    #[test]
    fn test_min_compression_ratio_zero_disabled() {
        // ratio=0.0 disables the check entirely (streaming mode).
        // Compression should always be kept regardless of data compressibility.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());

        let col_data: Vec<i64> = (0..500).map(|i| i * 7 + (i % 13) * 1000).collect();
        let row_count = col_data.len();

        let col = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long.into_type().code(),
            0,
            row_count,
            col_data.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Snappy)
            .with_min_compression_ratio(0.0) // disabled
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let row_group = &metadata.row_groups[0];
        assert_eq!(
            row_group.columns()[0].compression(),
            parquet2::compression::Compression::Snappy,
            "ratio=0.0 should disable the check, keeping compression"
        );

        // Verify data correctness
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("downcast");
            assert_eq!(arr.len(), 500);
            for i in 0..500 {
                let expected = i as i64 * 7 + (i as i64 % 13) * 1000;
                assert_eq!(arr.value(i), expected);
            }
        }
    }

    #[test]
    fn test_min_compression_ratio_negative() {
        // Negative ratio should be treated the same as disabled (0.0).
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());

        let col_data: Vec<i64> = (0..500).map(|i| i * 7 + (i % 13) * 1000).collect();
        let row_count = col_data.len();

        let col = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long.into_type().code(),
            0,
            row_count,
            col_data.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Snappy)
            .with_min_compression_ratio(-1.0) // negative: treated as disabled
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let row_group = &metadata.row_groups[0];
        assert_eq!(
            row_group.columns()[0].compression(),
            parquet2::compression::Compression::Snappy,
            "negative ratio should be treated as disabled, keeping compression"
        );

        // Verify data correctness
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("downcast");
            assert_eq!(arr.len(), 500);
            for i in 0..500 {
                let expected = i as i64 * 7 + (i as i64 % 13) * 1000;
                assert_eq!(arr.value(i), expected);
            }
        }
    }

    #[test]
    fn test_dict_encoding_short_notnull_column() {
        // Dict encode a Short (non-nullable) column via int_slice_to_dict_pages_notnull.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i16> = vec![10, 20, 30, 10, 20, 30, 40, 50];
        let expected: Vec<Option<i16>> = col1.iter().map(|&v| Some(v)).collect();

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::Short.into_type().code(),
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i16>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        // Verify encoding is RLE_DICTIONARY
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let col_encoding = metadata.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_encoding.iter().any(|e| e.0 == 8), // RLE_DICTIONARY = 8
            "expected RLE_DICTIONARY encoding for Short, got: {:?}",
            col_encoding
        );

        // Verify data (Short has Int16 logical type, Arrow reads as Int16Array)
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int16Array>()
                .expect("downcast");
            let collected: Vec<_> = arr.iter().collect();
            assert_eq!(collected, expected);
        }
    }

    #[test]
    fn test_dict_encoding_float_column() {
        // Dict encode a Float column via slice_to_dict_pages_simd for f32.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1.5f32, 2.5, f32::NAN, 3.5, 1.5, 2.5];
        let expected_some = [
            Some(1.5f32),
            Some(2.5),
            None,
            Some(3.5),
            Some(1.5),
            Some(2.5),
        ];

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::Float.into_type().code(),
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<f32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        // Verify encoding is RLE_DICTIONARY
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let col_encoding = metadata.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_encoding.iter().any(|e| e.0 == 8), // RLE_DICTIONARY = 8
            "expected RLE_DICTIONARY encoding for Float, got: {:?}",
            col_encoding
        );

        // Verify data
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .expect("downcast");
            for (i, expected) in expected_some.iter().enumerate() {
                match expected {
                    Some(v) => {
                        assert!(!arr.is_null(i));
                        assert!((arr.value(i) - v).abs() < 1e-6);
                    }
                    None => {
                        assert!(arr.is_null(i));
                    }
                }
            }
        }
    }

    #[test]
    fn test_dict_encoding_ipv4_column() {
        // Dict encode an IPv4 column via int_slice_to_dict_pages_nullable.
        // IPv4 null sentinel is 0.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1: Vec<i32> = vec![
            0x0A000001i32, // 10.0.0.1
            0x0A000002i32, // 10.0.0.2
            0,             // null
            0x0A000001i32, // 10.0.0.1
            0x0A000003i32, // 10.0.0.3
            0,             // null
        ];
        // IPv4 has UInt32 logical type in Parquet; Arrow reads as UInt32Array
        let expected: Vec<Option<u32>> = col1
            .iter()
            .map(|&v| if v == 0 { None } else { Some(v as u32) })
            .collect();

        let col1_w = Column::from_raw_data(
            0,
            "col1",
            ColumnTypeTag::IPv4.into_type().code(),
            0,
            col1.len(),
            col1.as_ptr() as *const u8,
            col1.len() * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        buf.set_position(0);
        let bytes: Bytes = buf.into_inner().into();

        // Verify encoding is RLE_DICTIONARY
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let col_encoding = metadata.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_encoding.iter().any(|e| e.0 == 8), // RLE_DICTIONARY = 8
            "expected RLE_DICTIONARY encoding for IPv4, got: {:?}",
            col_encoding
        );

        // Verify data (IPv4 has UInt32 logical type, Arrow reads as UInt32Array)
        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");

        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .expect("downcast");
            let collected: Vec<_> = arr.iter().collect();
            assert_eq!(collected, expected);
        }
    }

    // =========================================================================
    // Bloom filter + RleDictionary encoding tests
    // =========================================================================

    #[test]
    fn test_bloom_filter_dict_int() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1i32, 2, 3, 1, 2, 3, i32::MIN, 1, 2, 3];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Int.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        // Verify encoding is RLE_DICTIONARY
        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let col_enc = meta.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_enc.iter().any(|e| e.0 == 8),
            "expected RLE_DICTIONARY encoding, got: {:?}",
            col_enc
        );
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let absent_vals: Vec<i64> = vec![0, 10, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (absent_vals.len() as u64) << 32,
            ptr: absent_vals.as_ptr() as u64,
            column_type: 0,
        }];
        assert!(
            decoder
                .can_skip_row_group(0, &data, &filters, u64::MAX)
                .expect("can_skip"),
            "should skip: none of the filter values are in the row group"
        );

        let present_vals: Vec<i64> = vec![0, 2, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (present_vals.len() as u64) << 32,
            ptr: present_vals.as_ptr() as u64,
            column_type: 0,
        }];
        assert!(
            !decoder
                .can_skip_row_group(0, &data, &filters, u64::MAX)
                .expect("can_skip"),
            "should not skip: 2 is in the row group"
        );
    }

    #[test]
    fn test_bloom_filter_dict_long() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [100i64, 200, 300, 100, 200, i64::MIN, 300];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let absent_vals: Vec<i64> = vec![0, 10, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (absent_vals.len() as u64) << 32,
            ptr: absent_vals.as_ptr() as u64,
            column_type: 0,
        }];
        assert!(
            decoder
                .can_skip_row_group(0, &data, &filters, u64::MAX)
                .expect("can_skip"),
            "should skip"
        );

        let present_vals: Vec<i64> = vec![0, 200, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (present_vals.len() as u64) << 32,
            ptr: present_vals.as_ptr() as u64,
            column_type: 0,
        }];
        assert!(
            !decoder
                .can_skip_row_group(0, &data, &filters, u64::MAX)
                .expect("can_skip"),
            "should not skip: 200 is in the row group"
        );
    }

    #[test]
    fn test_bloom_filter_dict_float() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1.0f32, 2.0, 3.0, 1.0, 2.0, f32::NAN, 3.0];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Float.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<f32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let col_enc = meta.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_enc.iter().any(|e| e.0 == 8),
            "expected RLE_DICTIONARY encoding"
        );
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );
    }

    #[test]
    fn test_bloom_filter_dict_double() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1.5f64, 2.5, 3.5, 1.5, 2.5, f64::NAN, 3.5];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Double.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<f64>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let absent_vals: Vec<i64> = vec![
            i64::from_le_bytes(10.0f64.to_le_bytes()),
            i64::from_le_bytes(20.0f64.to_le_bytes()),
        ];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (absent_vals.len() as u64) << 32,
            ptr: absent_vals.as_ptr() as u64,
            column_type: 0,
        }];
        assert!(
            decoder
                .can_skip_row_group(0, &data, &filters, u64::MAX)
                .expect("can_skip"),
            "should skip"
        );

        let present_vals: Vec<i64> = vec![i64::from_le_bytes(2.5f64.to_le_bytes())];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (present_vals.len() as u64) << 32,
            ptr: present_vals.as_ptr() as u64,
            column_type: 0,
        }];
        assert!(
            !decoder
                .can_skip_row_group(0, &data, &filters, u64::MAX)
                .expect("can_skip"),
            "should not skip: 2.5 is in the row group"
        );
    }

    #[test]
    fn test_bloom_filter_dict_byte_notnull() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [1i8, 2, 3, 1, 2, 3, 1, 2];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Byte.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i8>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let col_enc = meta.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_enc.iter().any(|e| e.0 == 8),
            "expected RLE_DICTIONARY encoding"
        );
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );
    }

    #[test]
    fn test_bloom_filter_dict_short_notnull() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let col1 = [10i16, 20, 30, 10, 20, 30];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Short.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i16>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );
    }

    #[test]
    fn test_bloom_filter_dict_ipv4() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::{ColumnFilterPacked, ParquetDecoder};
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // IPv4 null sentinel is i32::MIN
        let col1 = [100i32, 200, 300, 100, 200, i32::MIN, 300];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::IPv4.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i32>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(data.as_slice());
        let decoder =
            ParquetDecoder::read(allocator, &mut reader, data.len() as u64).expect("decoder");

        let absent_vals: Vec<i64> = vec![0, 10, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (absent_vals.len() as u64) << 32,
            ptr: absent_vals.as_ptr() as u64,
            column_type: 0,
        }];
        assert!(
            decoder
                .can_skip_row_group(0, &data, &filters, u64::MAX)
                .expect("can_skip"),
            "should skip"
        );

        let present_vals: Vec<i64> = vec![0, 200, 999];
        let filters = [ColumnFilterPacked {
            col_idx_and_count: (present_vals.len() as u64) << 32,
            ptr: present_vals.as_ptr() as u64,
            column_type: 0,
        }];
        assert!(
            !decoder
                .can_skip_row_group(0, &data, &filters, u64::MAX)
                .expect("can_skip"),
            "should not skip: 200 is in the row group"
        );
    }

    /// Helper: build QuestDB string column data (UTF-16 with i64 offset array).
    /// Returns (primary_data, aux_offsets_as_bytes).
    fn serialize_as_questdb_strings(strings: &[Option<&str>]) -> (Vec<u8>, Vec<u8>) {
        let mut primary = Vec::new();
        let mut offsets = Vec::new();

        for s in strings {
            let offset = primary.len() as i64;
            offsets.extend_from_slice(&offset.to_le_bytes());
            match s {
                Some(text) => {
                    let utf16: Vec<u16> = text.encode_utf16().collect();
                    let len = utf16.len() as i32;
                    primary.extend_from_slice(&len.to_le_bytes());
                    for ch in &utf16 {
                        primary.extend_from_slice(&ch.to_le_bytes());
                    }
                }
                None => {
                    let null_marker: i32 = -1;
                    primary.extend_from_slice(&null_marker.to_le_bytes());
                }
            }
        }

        (primary, offsets)
    }

    #[test]
    fn test_bloom_filter_dict_string() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let strings: Vec<Option<&str>> = vec![
            Some("hello"),
            Some("world"),
            None,
            Some("hello"),
            Some("world"),
            Some("hello"),
        ];
        let (primary, aux) = serialize_as_questdb_strings(&strings);
        let row_count = strings.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::String.into_type().code(),
            0,
            row_count,
            primary.as_ptr(),
            primary.len(),
            aux.as_ptr(),
            aux.len(),
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let col_enc = meta.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_enc.iter().any(|e| e.0 == 8),
            "expected RLE_DICTIONARY encoding"
        );
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );
    }

    /// Helper: build QuestDB binary column data (i64 length header + raw bytes).
    /// Returns (primary_data, aux_offsets_as_bytes).
    fn serialize_as_questdb_binaries(entries: &[Option<&[u8]>]) -> (Vec<u8>, Vec<u8>) {
        let mut primary = Vec::new();
        let mut offsets = Vec::new();

        for entry in entries {
            let offset = primary.len() as i64;
            offsets.extend_from_slice(&offset.to_le_bytes());
            match entry {
                Some(bytes) => {
                    let len = bytes.len() as i64;
                    primary.extend_from_slice(&len.to_le_bytes());
                    primary.extend_from_slice(bytes);
                }
                None => {
                    let null_marker: i64 = -1;
                    primary.extend_from_slice(&null_marker.to_le_bytes());
                }
            }
        }

        (primary, offsets)
    }

    #[test]
    fn test_bloom_filter_dict_binary() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let entries: Vec<Option<&[u8]>> = vec![
            Some(b"abc"),
            Some(b"def"),
            None,
            Some(b"abc"),
            Some(b"def"),
            Some(b"abc"),
        ];
        let (primary, aux) = serialize_as_questdb_binaries(&entries);
        let row_count = entries.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Binary.into_type().code(),
            0,
            row_count,
            primary.as_ptr(),
            primary.len(),
            aux.as_ptr(),
            aux.len(),
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );
    }

    #[test]
    fn test_bloom_filter_dict_uuid() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let null_val = {
            let mut v = [0u8; 16];
            let long_bytes = i64::MIN.to_le_bytes();
            for i in 0..16 {
                v[i] = long_bytes[i % 8];
            }
            v
        };
        let val1 = [1u8; 16];
        let val2 = [2u8; 16];
        let col1: Vec<[u8; 16]> = vec![val1, val2, null_val, val1, val2, val1];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Uuid.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * 16,
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let col_enc = meta.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_enc.iter().any(|e| e.0 == 8),
            "expected RLE_DICTIONARY encoding"
        );
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );
    }

    #[test]
    fn test_bloom_filter_dict_long256() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let null_val = {
            let mut v = [0u8; 32];
            let long_bytes = i64::MIN.to_le_bytes();
            for i in 0..32 {
                v[i] = long_bytes[i % 8];
            }
            v
        };
        let val1 = [1u8; 32];
        let val2 = [2u8; 32];
        let col1: Vec<[u8; 32]> = vec![val1, val2, null_val, val1, val2, val1];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long256.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * 32,
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );
    }

    #[test]
    fn test_bloom_filter_dict_decimal8() {
        use std::collections::HashSet;

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        // Decimal8 values with repeats (natural for dict encoding).
        // Decimal8 null sentinel is i8::MIN (-128).
        let col1 = [10i8, 20, 30, 10, 20, 30, 10];
        let row_count = col1.len();
        let decimal_type = ColumnType::new_decimal(2, 0).unwrap();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            decimal_type.code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * size_of::<i8>(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        let mut bloom_cols = HashSet::new();
        bloom_cols.insert(0);

        // Decimal dict encoding has a known issue with statistics serialization
        // (PrimitiveStatistics vs FixedLenStatistics mismatch), so disable statistics.
        ParquetWriter::new(&mut buf)
            .with_statistics(false)
            .with_bloom_filter_columns(bloom_cols)
            .with_bloom_filter_fpp(0.01)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();

        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let col_enc = meta.row_groups[0].columns()[0].column_encoding();
        assert!(
            col_enc.iter().any(|e| e.0 == 8),
            "expected RLE_DICTIONARY encoding"
        );
        assert!(
            meta.row_groups[0].columns()[0]
                .metadata()
                .bloom_filter_offset
                .is_some(),
            "bloom filter offset should be present"
        );
    }

    #[test]
    fn test_dict_stats_fixed_len_bytes_non_reversed() {
        // Long256 uses reverse=false: stats should match the raw byte values.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let null_val = {
            let mut v = [0u8; 32];
            let long_bytes = i64::MIN.to_le_bytes();
            for i in 0..32 {
                v[i] = long_bytes[i % 8];
            }
            v
        };
        // min = [0x01; 32], max = [0x03; 32]
        let val_min = [0x01u8; 32];
        let val_mid = [0x02u8; 32];
        let val_max = [0x03u8; 32];
        let col1: Vec<[u8; 32]> = vec![
            val_mid, val_max, null_val, val_min, val_mid, val_max, val_min,
        ];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Long256.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * 32,
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();
        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");

        let stats_arc = meta.row_groups[0].columns()[0]
            .statistics()
            .expect("statistics present")
            .expect("statistics ok");
        let stats = stats_arc
            .as_any()
            .downcast_ref::<parquet2::statistics::FixedLenStatistics>()
            .expect("FixedLenStatistics");

        assert_eq!(stats.min_value.as_deref(), Some(val_min.as_slice()));
        assert_eq!(stats.max_value.as_deref(), Some(val_max.as_slice()));
        assert_eq!(stats.null_count, Some(1));
    }

    #[test]
    fn test_float_chunk_statistics_write_zero_min_negative_and_zero_max_positive() {
        // The footer follows parquet.thrift: a zero min is written as -0.0 and a zero max as
        // +0.0, whatever the sign of the zeros in the column.
        let doubles = [0.0f64, 2.0, f64::NAN, 0.0];
        let floats = [-3.0f32, -0.0, f32::NAN, -0.0];
        let dict_doubles = [0.0f64, -0.0, 0.0, f64::NAN];
        let column = |id: i32,
                      name: &'static str,
                      tag: ColumnTypeTag,
                      data: *const u8,
                      size: usize,
                      config: i32| {
            Column::from_raw_data(
                id,
                name,
                tag.into_type().code(),
                0,
                4,
                data,
                size,
                null(),
                0,
                null(),
                0,
                false,
                false,
                config,
            )
            .unwrap()
        };
        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![
                column(
                    0,
                    "d",
                    ColumnTypeTag::Double,
                    doubles.as_ptr().cast(),
                    size_of_val(&doubles),
                    0,
                ),
                column(
                    1,
                    "f",
                    ColumnTypeTag::Float,
                    floats.as_ptr().cast(),
                    size_of_val(&floats),
                    0,
                ),
                column(
                    2,
                    "dict_d",
                    ColumnTypeTag::Double,
                    dict_doubles.as_ptr().cast(),
                    size_of_val(&dict_doubles),
                    rle_dict_config(),
                ),
            ],
        };

        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");
        let data = buf.into_inner();
        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");
        let bounds = |i: usize| {
            let stats = meta.row_groups[0].columns()[i]
                .metadata()
                .statistics
                .as_ref()
                .expect("statistics");
            (
                stats.min_value.clone().expect("min"),
                stats.max_value.clone().expect("max"),
            )
        };

        assert_eq!(
            bounds(0),
            (
                (-0.0f64).to_le_bytes().to_vec(),
                2.0f64.to_le_bytes().to_vec()
            ),
            "DOUBLE"
        );
        assert_eq!(
            bounds(1),
            (
                (-3.0f32).to_le_bytes().to_vec(),
                0.0f32.to_le_bytes().to_vec()
            ),
            "FLOAT"
        );
        assert_eq!(
            bounds(2),
            (
                (-0.0f64).to_le_bytes().to_vec(),
                0.0f64.to_le_bytes().to_vec()
            ),
            "DOUBLE dictionary"
        );
    }

    #[test]
    fn test_dict_stats_fixed_len_bytes_reversed() {
        // UUID uses reverse=true: stats should be computed on the reversed
        // (big-endian / Parquet) representation, not the original LE bytes.
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let null_val = {
            let mut v = [0u8; 16];
            let long_bytes = i64::MIN.to_le_bytes();
            for i in 0..16 {
                v[i] = long_bytes[i % 8];
            }
            v
        };

        // In-memory LE values.  After reversal the byte ordering flips.
        // val_a LE = [0x01, 0x00, ..., 0x00] → reversed = [0x00, ..., 0x00, 0x01]
        // val_b LE = [0x00, 0x00, ..., 0x02] → reversed = [0x02, 0x00, ..., 0x00]
        // Lexicographic comparison on the reversed form: val_a_rev < val_b_rev
        // because 0x00 < 0x02 at byte[0].
        let mut val_a = [0u8; 16];
        val_a[0] = 0x01; // LE low byte set
        let mut val_b = [0u8; 16];
        val_b[15] = 0x02; // LE high byte set

        let mut val_a_rev = val_a;
        val_a_rev.reverse();
        let mut val_b_rev = val_b;
        val_b_rev.reverse();
        // Sanity: val_a_rev < val_b_rev lexicographically
        assert!(val_a_rev < val_b_rev);

        let col1: Vec<[u8; 16]> = vec![val_b, null_val, val_a, val_b, val_a];
        let row_count = col1.len();

        let col1_w = Column::from_raw_data(
            0,
            "val",
            ColumnTypeTag::Uuid.into_type().code(),
            0,
            row_count,
            col1.as_ptr() as *const u8,
            row_count * 16,
            null(),
            0,
            null(),
            0,
            false,
            false,
            rle_dict_config(),
        )
        .unwrap();

        let partition = Partition {
            table: "test_table".to_string(),
            columns: vec![col1_w],
        };

        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(partition)
            .expect("parquet writer");

        let data = buf.into_inner();
        let meta =
            parquet2::read::read_metadata(&mut Cursor::new(data.as_slice())).expect("metadata");

        let stats_arc = meta.row_groups[0].columns()[0]
            .statistics()
            .expect("statistics present")
            .expect("statistics ok");
        let stats = stats_arc
            .as_any()
            .downcast_ref::<parquet2::statistics::FixedLenStatistics>()
            .expect("FixedLenStatistics");

        // Stats must be on the reversed (Parquet) representation.
        assert_eq!(
            stats.min_value.as_deref(),
            Some(val_a_rev.as_slice()),
            "min should be val_a reversed"
        );
        assert_eq!(
            stats.max_value.as_deref(),
            Some(val_b_rev.as_slice()),
            "max should be val_b reversed"
        );
        assert_eq!(stats.null_count, Some(1));
    }

    // =========================================================================
    // Multi-partition global-dict round-trip tests.
    //
    // These replace the legacy `test_multi_partition_dict_fallback_non_symbol`
    // test, which asserted the buggy fallback behaviour. They verify that
    // non-Symbol dict-capable types now produce exactly one DictPage per
    // column chunk and preserve the RLE_DICTIONARY encoding across multi-
    // partition writes.
    // =========================================================================

    pub(crate) fn assert_rle_dict_encoding(bytes: &Bytes) {
        let metadata = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.to_byte_slice()),
            bytes.len() as u64,
        )
        .expect("read metadata");
        let col_chunk = &metadata.row_groups[0].columns()[0];
        let col_encodings = col_chunk.column_encoding();
        assert!(
            col_encodings.iter().any(|e| e.0 == 8),
            "expected RLE_DICTIONARY (8) encoding, got: {:?}",
            col_encodings
        );
    }

    /// Build a `Column` with the given encoding config and `column_top`.
    /// The data slice must outlive the `Column`.
    pub(crate) fn make_column_with_top<T>(
        name: &'static str,
        tag: ColumnTypeTag,
        data: &[T],
        column_top: usize,
        encoding_config: i32,
    ) -> Column {
        Column::from_raw_data(
            0,
            name,
            tag.into_type().code(),
            column_top as i64,
            data.len(),
            data.as_ptr() as *const u8,
            std::mem::size_of_val(data),
            null(),
            0,
            null(),
            0,
            false,
            false,
            encoding_config,
        )
        .unwrap()
    }

    /// Build a `Column` with `RleDictionary` encoding config and zero column top.
    pub(crate) fn make_dict_column<T>(
        name: &'static str,
        tag: ColumnTypeTag,
        data: &[T],
    ) -> Column {
        make_column_with_top(name, tag, data, 0, rle_dict_config())
    }

    pub(crate) fn write_two_partition_row_group(
        p1: &Partition,
        p2: &Partition,
        end: usize,
    ) -> Bytes {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let (schema, additional_meta) =
            schema::to_parquet_schema(p1, false, -1, SeqTxn::UNSET).expect("schema");
        let encodings = schema::to_encodings(p1);
        assert_eq!(encodings[0], parquet2::encoding::Encoding::RleDictionary);
        let mut chunked = ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .chunked(schema, encodings)
            .expect("chunked");
        let parts: Vec<&Partition> = vec![p1, p2];
        chunked
            .write_row_group_from_partitions(&parts, 0, end)
            .expect("write row group");
        chunked.finish(additional_meta).expect("finish");
        buf.set_position(0);
        buf.into_inner().into()
    }

    #[test]
    fn test_multi_partition_dict_int() {
        let data1: Vec<i32> = vec![10, 20, 30, 10];
        let data2: Vec<i32> = vec![20, 40, 50, 30];
        let p1 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Int, &data1)],
        };
        let p2 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Int, &data2)],
        };
        let bytes = write_two_partition_row_group(&p1, &p2, data2.len());
        assert_rle_dict_encoding(&bytes);

        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");
        let mut collected: Vec<Option<i32>> = Vec::new();
        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .expect("downcast");
            collected.extend(arr.iter());
        }
        let expected: Vec<Option<i32>> =
            data1.iter().chain(data2.iter()).map(|&v| Some(v)).collect();
        assert_eq!(collected, expected);
    }

    #[test]
    fn test_multi_partition_dict_long() {
        let data1: Vec<i64> = vec![100, 200, 300, 100];
        let data2: Vec<i64> = vec![200, 400, 500, 300];
        let p1 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Long, &data1)],
        };
        let p2 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Long, &data2)],
        };
        let bytes = write_two_partition_row_group(&p1, &p2, data2.len());
        assert_rle_dict_encoding(&bytes);

        let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(8192)
            .build()
            .expect("builder");
        let mut collected: Vec<Option<i64>> = Vec::new();
        for batch in parquet_reader.flatten() {
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("downcast");
            collected.extend(arr.iter());
        }
        let expected: Vec<Option<i64>> =
            data1.iter().chain(data2.iter()).map(|&v| Some(v)).collect();
        assert_eq!(collected, expected);
    }

    #[test]
    fn test_multi_partition_dict_byte_notnull() {
        let data1: Vec<i8> = vec![1, 2, 3, 1];
        let data2: Vec<i8> = vec![2, 4, 5, 3];
        let p1 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Byte, &data1)],
        };
        let p2 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Byte, &data2)],
        };
        let bytes = write_two_partition_row_group(&p1, &p2, data2.len());
        assert_rle_dict_encoding(&bytes);
    }

    #[test]
    fn test_multi_partition_dict_short_notnull() {
        let data1: Vec<i16> = vec![100, 200, 300, 100];
        let data2: Vec<i16> = vec![200, 400, 500, 300];
        let p1 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Short, &data1)],
        };
        let p2 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Short, &data2)],
        };
        let bytes = write_two_partition_row_group(&p1, &p2, data2.len());
        assert_rle_dict_encoding(&bytes);
    }

    #[test]
    fn test_multi_partition_dict_double() {
        let data1: Vec<f64> = vec![1.5, 2.5, 3.5, 1.5];
        let data2: Vec<f64> = vec![2.5, 4.5, 5.5, 3.5];
        let p1 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Double, &data1)],
        };
        let p2 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Double, &data2)],
        };
        let bytes = write_two_partition_row_group(&p1, &p2, data2.len());
        assert_rle_dict_encoding(&bytes);
    }

    #[test]
    fn test_multi_partition_dict_long128() {
        // Long128 is two i64s laid out as [u8; 16].
        let data1: Vec<[u8; 16]> = (0u128..3u128).map(|v| v.to_le_bytes()).collect();
        let data2: Vec<[u8; 16]> = (1u128..4u128).map(|v| v.to_le_bytes()).collect();
        let p1 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Long128, &data1)],
        };
        let p2 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Long128, &data2)],
        };
        let bytes = write_two_partition_row_group(&p1, &p2, data2.len());
        assert_rle_dict_encoding(&bytes);
    }

    #[test]
    fn test_multi_partition_dict_uuid() {
        // Same physical layout as Long128 but with reverse=true endianness.
        let data1: Vec<[u8; 16]> = (0u128..3u128).map(|v| v.to_le_bytes()).collect();
        let data2: Vec<[u8; 16]> = (1u128..4u128).map(|v| v.to_le_bytes()).collect();
        let p1 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Uuid, &data1)],
        };
        let p2 = Partition {
            table: "t".to_string(),
            columns: vec![make_dict_column("val", ColumnTypeTag::Uuid, &data2)],
        };
        let bytes = write_two_partition_row_group(&p1, &p2, data2.len());
        assert_rle_dict_encoding(&bytes);
    }

    // =========================================================================
    // Cross-cutting integration tests: invariants that span multiple
    // encoder modules.
    // =========================================================================

    #[test]
    fn single_partition_vs_multi_partition_byte_equivalence_int() {
        // 100 i32 values written as a single partition vs 4 × 25-row partitions.
        // Decode both and assert the values are identical via Arrow.
        let full: Vec<i32> = (0..100i32).collect();

        // Single-partition write.
        let single_col = make_dict_column("val", ColumnTypeTag::Int, &full);
        let single_partition = Partition { table: "t".to_string(), columns: vec![single_col] };
        let mut single_buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let (single_schema, single_meta) =
            schema::to_parquet_schema(&single_partition, false, -1, SeqTxn::UNSET).expect("schema");
        let single_encodings = schema::to_encodings(&single_partition);
        let mut single_chunked = ParquetWriter::new(&mut single_buf)
            .with_statistics(true)
            .chunked(single_schema, single_encodings)
            .expect("chunked");
        single_chunked
            .write_row_group_from_partitions(&[&single_partition], 0, full.len())
            .expect("write");
        single_chunked.finish(single_meta).expect("finish");
        single_buf.set_position(0);
        let single_bytes: Bytes = single_buf.into_inner().into();

        // Multi-partition (4 × 25 rows) write.
        let parts: Vec<Vec<i32>> = (0..4)
            .map(|p| ((p * 25)..(p * 25 + 25)).collect())
            .collect();
        let part_objs: Vec<Partition> = parts
            .iter()
            .map(|d| Partition {
                table: "t".to_string(),
                columns: vec![make_dict_column("val", ColumnTypeTag::Int, d)],
            })
            .collect();
        let part_refs: Vec<&Partition> = part_objs.iter().collect();
        let mut multi_buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let (multi_schema, multi_meta) =
            schema::to_parquet_schema(&part_objs[0], false, -1, SeqTxn::UNSET).expect("schema");
        let multi_encodings = schema::to_encodings(&part_objs[0]);
        let mut multi_chunked = ParquetWriter::new(&mut multi_buf)
            .with_statistics(true)
            .chunked(multi_schema, multi_encodings)
            .expect("chunked");
        multi_chunked
            .write_row_group_from_partitions(&part_refs, 0, 25)
            .expect("write");
        multi_chunked.finish(multi_meta).expect("finish");
        multi_buf.set_position(0);
        let multi_bytes: Bytes = multi_buf.into_inner().into();

        // Both files must encode the same values.
        for bytes in [&single_bytes, &multi_bytes] {
            let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
                .expect("reader")
                .with_batch_size(8192)
                .build()
                .expect("builder");
            let mut collected: Vec<Option<i32>> = Vec::new();
            for batch in parquet_reader.flatten() {
                let arr = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .expect("downcast");
                collected.extend(arr.iter());
            }
            let expected: Vec<Option<i32>> = full.iter().map(|&v| Some(v)).collect();
            assert_eq!(collected, expected);
        }

        // Both files should have RLE_DICTIONARY encoding (no silent fallback).
        assert_rle_dict_encoding(&single_bytes);
        assert_rle_dict_encoding(&multi_bytes);
    }

    #[test]
    fn parquet_encoding_override_round_trip_representative_types() {
        // For each (column_tag, encoding) pair we know the encoder supports,
        // build a single-partition column with that encoding configured via
        // PARQUET_ENCODING(...), write it through ParquetWriter, read back
        // metadata, and assert the column chunk's encoding matches.
        use parquet2::encoding::Encoding as Enc;

        // Helper: build an explicit ParquetEncodingConfig for the given Parquet encoding id.
        // encoding ids: 1 = Plain, 2 = RleDictionary, 3 = DeltaLengthByteArray,
        // 4 = DeltaBinaryPacked.
        fn config(encoding_id: i32) -> i32 {
            encoding_id | (1 << 24)
        }

        // (column_tag, parquet_encoding_id, requested_encoding, expected_encoding_byte)
        let cases: &[(ColumnTypeTag, i32, Enc, u8)] = &[
            (ColumnTypeTag::Int, 2, Enc::RleDictionary, 8),
            (ColumnTypeTag::Long, 2, Enc::RleDictionary, 8),
            (ColumnTypeTag::Long, 4, Enc::DeltaBinaryPacked, 5),
            (ColumnTypeTag::Int, 4, Enc::DeltaBinaryPacked, 5),
        ];

        for &(tag, enc_id, _requested, expected_byte) in cases {
            // Keep the backing buffer alive for the full write. `Column`
            // stores raw pointers into this owned data.
            enum OwnedColumnData {
                Int(Vec<i32>),
                Long(Vec<i64>),
            }

            let (col, owned) = match tag {
                ColumnTypeTag::Int => {
                    let data: Vec<i32> = (0..100i32).collect();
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
                        config(enc_id),
                    )
                    .unwrap();
                    (col, OwnedColumnData::Int(data))
                }
                ColumnTypeTag::Long => {
                    let data: Vec<i64> = (0..100i64).collect();
                    let col = Column::from_raw_data(
                        0,
                        "val",
                        ColumnTypeTag::Long.into_type().code(),
                        0,
                        data.len(),
                        data.as_ptr() as *const u8,
                        data.len() * size_of::<i64>(),
                        null(),
                        0,
                        null(),
                        0,
                        false,
                        false,
                        config(enc_id),
                    )
                    .unwrap();
                    (col, OwnedColumnData::Long(data))
                }
                _ => unreachable!(),
            };

            let partition = Partition { table: "t".to_string(), columns: vec![col] };

            let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_statistics(true)
                .finish(partition)
                .expect("write");

            match &owned {
                OwnedColumnData::Int(data) => assert_eq!(data.len(), 100),
                OwnedColumnData::Long(data) => assert_eq!(data.len(), 100),
            }
            buf.set_position(0);
            let bytes: Bytes = buf.into_inner().into();

            let metadata = parquet2::read::read_metadata_with_size(
                &mut std::io::Cursor::new(bytes.to_byte_slice()),
                bytes.len() as u64,
            )
            .expect("metadata");
            let col_encodings = metadata.row_groups[0].columns()[0].column_encoding();
            assert!(
                col_encodings.iter().any(|e| e.0 == expected_byte as i32),
                "expected encoding byte {} for ({:?}, {:?}), got {:?}",
                expected_byte,
                tag,
                _requested,
                col_encodings
            );
        }
    }

    #[test]
    fn designated_timestamp_round_trip_all_encodings() {
        // Designated timestamp columns are NOT NULL (Required repetition).
        // The encoder must route them through the notnull path for every
        // supported encoding (Plain, DeltaBinaryPacked, RleDictionary).
        use parquet2::encoding::Encoding as Enc;

        fn config(encoding_id: i32) -> i32 {
            encoding_id | (1 << 24)
        }

        // (encoding_id, requested_encoding, expected_byte)
        let cases: &[(i32, Enc, u8)] = &[
            (1, Enc::Plain, 0),
            (4, Enc::DeltaBinaryPacked, 5),
            (2, Enc::RleDictionary, 8),
        ];

        for &(enc_id, _requested, expected_byte) in cases {
            let data: Vec<i64> = (0..1000i64).collect();
            let col = Column::from_raw_data(
                0,
                "ts",
                ColumnTypeTag::Timestamp.into_type().code(),
                0,
                data.len(),
                data.as_ptr() as *const u8,
                data.len() * size_of::<i64>(),
                null(),
                0,
                null(),
                0,
                true, // designated_timestamp
                true, // ascending
                config(enc_id),
            )
            .unwrap();
            let partition = Partition { table: "t".to_string(), columns: vec![col] };
            let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_statistics(true)
                .finish(partition)
                .expect("write");
            buf.set_position(0);
            let bytes: Bytes = buf.into_inner().into();

            // Verify metadata reports the requested encoding.
            let metadata = parquet2::read::read_metadata_with_size(
                &mut std::io::Cursor::new(bytes.to_byte_slice()),
                bytes.len() as u64,
            )
            .expect("metadata");
            let col_encodings = metadata.row_groups[0].columns()[0].column_encoding();
            assert!(
                col_encodings.iter().any(|e| e.0 == expected_byte as i32),
                "designated timestamp with {:?} should encode as {:?}, got {:?}",
                _requested,
                expected_byte,
                col_encodings
            );

            // Verify the data round-trips through Arrow.
            let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .expect("reader")
                .with_batch_size(8192)
                .build()
                .expect("builder");
            let mut collected: Vec<i64> = Vec::new();
            for batch in parquet_reader.flatten() {
                let arr = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
                    .expect("timestamp array");
                for i in 0..arr.len() {
                    collected.push(arr.value(i));
                }
            }
            assert_eq!(collected.len(), 1000);
            for (i, v) in collected.iter().enumerate() {
                assert_eq!(*v, i as i64);
            }
        }
    }

    /// Writes a Symbol column with dense chunk dictionaries the way the streaming export
    /// writer does: each frame of keys is pushed into a FrameAccumulator, which writes a row
    /// group whenever one is full, and the rest at the end.
    fn write_dense_symbol_frames(
        frames: &[Vec<i32>],
        chars: &[u8],
        offsets: &[u64],
        row_group_size: usize,
    ) -> Bytes {
        let symbol_type = ColumnTypeTag::Symbol.into_type().code();
        let mut template = Column::from_raw_data(
            0,
            "sym",
            symbol_type,
            0,
            0,
            null(),
            0,
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .expect("template column");
        template.dense_symbol_dictionary = true;
        let template = Partition { table: "t".to_string(), columns: vec![template] };
        let (parquet_schema, additional_data) =
            schema::to_parquet_schema(&template, false, -1, SeqTxn::UNSET).expect("schema");
        let encodings = schema::to_encodings(&template);
        let compressions = schema::to_compressions(&template);
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        {
            let mut chunked_writer = ParquetWriter::new(&mut buf)
                .with_row_group_size(Some(row_group_size))
                .chunked_with_compressions(parquet_schema, encodings, compressions)
                .expect("chunked writer");
            let mut frame_accumulator =
                crate::parquet_write::frames::FrameAccumulator::new(row_group_size);
            for keys in frames {
                let mut column = Column::from_raw_data(
                    0,
                    "sym",
                    symbol_type,
                    0,
                    keys.len(),
                    keys.as_ptr() as *const u8,
                    keys.len() * size_of::<i32>(),
                    chars.as_ptr(),
                    chars.len(),
                    offsets.as_ptr(),
                    offsets.len(),
                    false,
                    false,
                    0,
                )
                .expect("frame column");
                column.dense_symbol_dictionary = true;
                frame_accumulator.push(
                    Partition { table: String::new(), columns: vec![column] },
                    (),
                );
                while frame_accumulator.has_full_row_group() {
                    frame_accumulator
                        .write_row_group(&mut chunked_writer)
                        .expect("row group");
                }
            }
            frame_accumulator
                .write_remaining(&mut chunked_writer)
                .expect("remaining rows");
            chunked_writer.finish(additional_data).expect("finish");
        }
        buf.into_inner().into()
    }

    /// Random symbol maps, keys with ~10% NULL, frame splits and row group sizes, written
    /// with dense chunk dictionaries and read back with arrow-rs, an independent reader:
    /// every row reads back as the map's symbol for its key, and every row group's
    /// dictionary page holds exactly the distinct symbols of its rows. The seed is printed.
    #[test]
    fn symbol_dense_dictionary_random_round_trip() {
        use parquet::column::page::Page;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use rand::rngs::StdRng;
        use rand::{RngExt, SeedableRng};
        use std::collections::HashSet;

        // Raise both for a long local run, MAX_ROW_COUNT past 100_000, the default
        // cairo.parquet.export.row.group.size: row groups of that size fill the dense
        // dictionary's key map to export scale, and with up to 200_000 symbols keys repeat.
        const ITERATIONS: usize = 8;
        const MAX_ROW_COUNT: usize = 5_000;
        let seed: u64 = rand::rng().random();
        println!("symbol_dense_dictionary_random_round_trip seed: {seed}");
        let mut rng = StdRng::seed_from_u64(seed);
        for _ in 0..ITERATIONS {
            let symbol_count: usize = rng.random_range(1..=200_000);
            let names: Vec<String> = (0..symbol_count).map(|k| format!("sym{k}")).collect();
            let (chars, offsets) = serialize_as_symbols(names.iter().map(String::as_str).collect());
            let row_count: usize = rng.random_range(1..=MAX_ROW_COUNT);
            let keys: Vec<i32> = (0..row_count)
                .map(|_| {
                    if rng.random_range(0..10) == 0 {
                        i32::MIN
                    } else {
                        rng.random_range(0..symbol_count) as i32
                    }
                })
                .collect();
            let mut frames = Vec::new();
            let mut frame_start = 0;
            while frame_start < row_count {
                let frame_rows = rng.random_range(1..=row_count - frame_start);
                frames.push(keys[frame_start..frame_start + frame_rows].to_vec());
                frame_start += frame_rows;
            }
            let row_group_size: usize = rng.random_range(1..=row_count + 10);
            let bytes = write_dense_symbol_frames(&frames, &chars, &offsets, row_group_size);

            let expected: Vec<Option<&str>> = keys
                .iter()
                .map(|&key| {
                    if key < 0 {
                        None
                    } else {
                        Some(names[key as usize].as_str())
                    }
                })
                .collect();
            let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
                .expect("reader")
                .with_batch_size(8192)
                .build()
                .expect("builder");
            let mut actual: Vec<Option<String>> = Vec::with_capacity(row_count);
            for batch in parquet_reader {
                let batch = batch.expect("batch");
                let symbols = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .expect("string array");
                actual.extend(symbols.iter().map(|value| value.map(str::to_string)));
            }
            assert_eq!(
                actual.iter().map(Option::as_deref).collect::<Vec<_>>(),
                expected,
                "seed {seed}"
            );

            let file_reader = SerializedFileReader::new(bytes).expect("file reader");
            let row_group_count = file_reader.metadata().num_row_groups();
            assert_eq!(
                row_group_count,
                row_count.div_ceil(row_group_size),
                "seed {seed}"
            );
            for row_group_index in 0..row_group_count {
                let row_lo = row_group_index * row_group_size;
                let row_hi = (row_lo + row_group_size).min(row_count);
                let distinct_keys: HashSet<i32> = keys[row_lo..row_hi]
                    .iter()
                    .copied()
                    .filter(|&key| key >= 0)
                    .collect();
                let mut page_reader = file_reader
                    .get_row_group(row_group_index)
                    .expect("row group reader")
                    .get_column_page_reader(0)
                    .expect("page reader");
                match page_reader
                    .get_next_page()
                    .expect("page")
                    .expect("first page")
                {
                    Page::DictionaryPage { num_values, .. } => assert_eq!(
                        num_values as usize,
                        distinct_keys.len(),
                        "row group {row_group_index}, seed {seed}"
                    ),
                    _ => panic!("expected a dictionary page first, seed {seed}"),
                }
            }
        }
    }

    fn build_varchar_buffers(values: &[Option<&str>]) -> (Vec<u8>, Vec<[u8; 16]>) {
        let mut data = Vec::new();
        let mut aux = Vec::with_capacity(values.len());
        for val in values {
            match val {
                None => {
                    let mut entry = [0u8; 16];
                    entry[0] = 4; // NULL flag
                    aux.push(entry);
                }
                Some(s) => {
                    let b = s.as_bytes();
                    let ascii_flag = if b.is_ascii() { 2u32 } else { 0u32 };
                    let mut entry = [0u8; 16];
                    if b.len() <= 9 {
                        entry[0] = ((b.len() as u8) << 4) | 1 | (ascii_flag as u8);
                        entry[1..1 + b.len()].copy_from_slice(b);
                    } else {
                        let offset = data.len();
                        data.extend_from_slice(b);
                        let header = ((b.len() as u32) << 4) | ascii_flag;
                        entry[0..4].copy_from_slice(&header.to_le_bytes());
                        entry[4..10].copy_from_slice(&b[..6]);
                        entry[10..12].copy_from_slice(&(offset as u16).to_le_bytes());
                        entry[12..16].copy_from_slice(&((offset >> 16) as u32).to_le_bytes());
                    }
                    aux.push(entry);
                }
            }
        }
        (data, aux)
    }

    fn build_string_buffers(values: &[Option<&str>]) -> (Vec<u8>, Vec<i64>) {
        let mut data = Vec::new();
        let mut offsets = Vec::with_capacity(values.len());
        for val in values {
            offsets.push(data.len() as i64);
            match val {
                None => data.extend_from_slice(&(-1i32).to_le_bytes()),
                Some(s) => {
                    let utf16: Vec<u16> = s.encode_utf16().collect();
                    data.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
                    for unit in utf16 {
                        data.extend_from_slice(&unit.to_le_bytes());
                    }
                }
            }
        }
        (data, offsets)
    }

    fn build_binary_buffers(values: &[Option<&[u8]>]) -> (Vec<u8>, Vec<i64>) {
        let mut data = Vec::new();
        let mut offsets = Vec::with_capacity(values.len());
        for val in values {
            offsets.push(data.len() as i64);
            match val {
                None => data.extend_from_slice(&(-1i64).to_le_bytes()),
                Some(b) => {
                    data.extend_from_slice(&(b.len() as i64).to_le_bytes());
                    data.extend_from_slice(b);
                }
            }
        }
        (data, offsets)
    }

    fn inspect_column_pages(bytes: &Bytes, rg_idx: usize, col_idx: usize) -> (bool, usize, usize) {
        use parquet::column::page::Page;
        use parquet::file::reader::FileReader;
        use parquet::file::serialized_reader::SerializedFileReader;

        let reader = SerializedFileReader::new(bytes.clone()).expect("file reader");
        let mut page_reader = reader
            .get_row_group(rg_idx)
            .expect("rg")
            .get_column_page_reader(col_idx)
            .expect("page reader");
        let mut has_dict = false;
        let mut dict_entries = 0usize;
        let mut data_pages = 0usize;
        while let Some(page) = page_reader.get_next_page().expect("page") {
            match page {
                Page::DictionaryPage { num_values, .. } => {
                    has_dict = true;
                    dict_entries = num_values as usize;
                }
                Page::DataPage { .. } | Page::DataPageV2 { .. } => {
                    data_pages += 1;
                }
            }
        }
        (has_dict, dict_entries, data_pages)
    }

    fn slice_as_bytes<T>(s: &[T]) -> &[u8] {
        // SAFETY: `T` is a plain primitive integer/float test slice.
        unsafe { std::slice::from_raw_parts(s.as_ptr() as *const u8, std::mem::size_of_val(s)) }
    }

    #[test]
    fn test_byte_array_page_sizing_clickbench_url_and_oversized_values() {
        use crate::parquet_write::schema::ParquetEncodingConfig;

        // 1. 100K-row ~95B unique URL column under default (256 KiB varlen target) vs explicit 64 KiB
        //    for BOTH DELTA_LENGTH_BYTE_ARRAY and PLAIN.
        let n = 100_000usize;
        let urls: Vec<String> = (0..n)
            .map(|i| {
                format!(
                    "https://example.clickbench.org/category/{:03}/product/{:07}/detail?ref=search&session={:08x}",
                    i % 1_000,
                    i,
                    i.wrapping_mul(2_654_435_761)
                )
            })
            .collect();
        let url_refs: Vec<Option<&str>> = urls.iter().map(|s| Some(s.as_str())).collect();
        let (vc_data, vc_aux) = build_varchar_buffers(&url_refs);

        for (enc_id, enc_name) in [(3, "DELTA_LENGTH_BYTE_ARRAY"), (1, "PLAIN")] {
            // Default varlen target (None -> 256 KiB)
            let col_default = Column::from_raw_data(
                0,
                "url",
                ColumnTypeTag::Varchar.into_type().code(),
                0,
                n,
                vc_data.as_ptr(),
                vc_data.len(),
                vc_aux.as_ptr() as *const u8,
                vc_aux.len() * 16,
                null(),
                0,
                false,
                false,
                if enc_id == 3 {
                    0 // default adaptive -> bails out in Stage 1 to DELTA_LENGTH_BYTE_ARRAY
                } else {
                    ParquetEncodingConfig::new(enc_id, 0, -1).raw()
                },
            )
            .unwrap();
            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_compression(parquet2::compression::CompressionOptions::Lz4Raw)
                .with_statistics(true)
                .with_row_group_size(Some(n))
                .with_data_page_size(None)
                .finish(Partition {
                    table: "urls".to_string(),
                    columns: vec![col_default],
                })
                .expect("write default");
            let bytes_default: Bytes = buf.into_inner().into();
            let (has_dict, _, pages_default) = inspect_column_pages(&bytes_default, 0, 0);
            assert!(!has_dict, "{enc_name}: unique URLs must stay non-dict");
            assert!(
                (30..=55).contains(&pages_default),
                "{enc_name}: expected ~36 pages at 256 KiB target for 9.5 MiB URLs, got {pages_default}"
            );

            // Explicit data_page_size: Some(64 * 1024) must be strictly respected (~4x pages)
            let col_64k = Column::from_raw_data(
                0,
                "url",
                ColumnTypeTag::Varchar.into_type().code(),
                0,
                n,
                vc_data.as_ptr(),
                vc_data.len(),
                vc_aux.as_ptr() as *const u8,
                vc_aux.len() * 16,
                null(),
                0,
                false,
                false,
                ParquetEncodingConfig::new(enc_id, 0, -1).raw(),
            )
            .unwrap();
            let mut buf64 = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf64)
                .with_compression(parquet2::compression::CompressionOptions::Lz4Raw)
                .with_statistics(true)
                .with_row_group_size(Some(n))
                .with_data_page_size(Some(64 * 1024))
                .finish(Partition { table: "urls".to_string(), columns: vec![col_64k] })
                .expect("write 64k");
            let bytes_64k: Bytes = buf64.into_inner().into();
            let (_, _, pages_64k) = inspect_column_pages(&bytes_64k, 0, 0);
            assert!(
                pages_64k >= pages_default * 3,
                "{enc_name}: explicit 64 KiB page size must emit ~4x pages ({pages_64k} vs {pages_default})"
            );

            // Verify exact round-trip via Arrow reader
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes_default)
                .expect("reader")
                .with_batch_size(16_384)
                .build()
                .expect("build");
            let mut row_i = 0usize;
            for batch in reader {
                let batch = batch.expect("batch");
                let arr = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .expect("string");
                for j in 0..arr.len() {
                    assert_eq!(arr.value(j), urls[row_i]);
                    row_i += 1;
                }
            }
            assert_eq!(row_i, n);
        }

        // 2. Oversized value (> max_page_size) + empty + NULL + 4-byte UTF-8 across STRING/VARCHAR/BINARY
        let huge = "X".repeat(4_096);
        let values: Vec<Option<&str>> = vec![
            Some("aaa"),
            None,
            Some(""),
            Some(huge.as_str()),
            Some("🚀emoji🚀"),
            None,
            Some("zzz"),
        ];
        let (v_data, v_aux) = build_varchar_buffers(&values);
        let (s_data, s_off) = build_string_buffers(&values);
        let bin_refs: Vec<Option<&[u8]>> = values.iter().map(|v| v.map(str::as_bytes)).collect();
        let (b_data, b_off) = build_binary_buffers(&bin_refs);

        for enc_id in [1, 3] {
            let enc_cfg = ParquetEncodingConfig::new(enc_id, 0, -1).raw();
            let vc_col = Column::from_raw_data(
                0,
                "vc",
                ColumnTypeTag::Varchar.into_type().code(),
                0,
                values.len(),
                v_data.as_ptr(),
                v_data.len(),
                v_aux.as_ptr() as *const u8,
                v_aux.len() * 16,
                null(),
                0,
                false,
                false,
                enc_cfg,
            )
            .unwrap();
            let st_col = Column::from_raw_data(
                1,
                "st",
                ColumnTypeTag::String.into_type().code(),
                0,
                values.len(),
                s_data.as_ptr(),
                s_data.len(),
                s_off.as_ptr() as *const u8,
                s_off.len() * 8,
                null(),
                0,
                false,
                false,
                enc_cfg,
            )
            .unwrap();
            let bn_col = Column::from_raw_data(
                2,
                "bn",
                ColumnTypeTag::Binary.into_type().code(),
                0,
                values.len(),
                b_data.as_ptr(),
                b_data.len(),
                b_off.as_ptr() as *const u8,
                b_off.len() * 8,
                null(),
                0,
                false,
                false,
                enc_cfg,
            )
            .unwrap();

            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_statistics(true)
                .with_data_page_size(Some(16))
                .finish(Partition {
                    table: "oversized".to_string(),
                    columns: vec![vc_col, st_col, bn_col],
                })
                .expect("write oversized");
            let bytes: Bytes = buf.into_inner().into();
            for col_idx in 0..3 {
                let (_, _, data_pages) = inspect_column_pages(&bytes, 0, col_idx);
                assert!(
                    data_pages >= 2,
                    "enc_id={enc_id} col={col_idx}: expected multiple pages, got {data_pages}"
                );
            }
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .expect("reader")
                .build()
                .expect("build");
            let mut got_vc = Vec::new();
            let mut got_st = Vec::new();
            let mut got_bn = Vec::new();
            for batch in reader {
                let batch = batch.expect("batch");
                let vc = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .unwrap();
                let st = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .unwrap();
                let bn = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<arrow::array::BinaryArray>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    got_vc.push(if vc.is_null(i) {
                        None
                    } else {
                        Some(vc.value(i).to_string())
                    });
                    got_st.push(if st.is_null(i) {
                        None
                    } else {
                        Some(st.value(i).to_string())
                    });
                    got_bn.push(if bn.is_null(i) {
                        None
                    } else {
                        Some(bn.value(i).to_vec())
                    });
                }
            }
            let exp_s: Vec<Option<String>> = values.iter().map(|v| v.map(str::to_string)).collect();
            let exp_b: Vec<Option<Vec<u8>>> = values
                .iter()
                .map(|v| v.map(|s| s.as_bytes().to_vec()))
                .collect();
            assert_eq!(got_vc, exp_s);
            assert_eq!(got_st, exp_s);
            assert_eq!(got_bn, exp_b);
        }
    }

    #[test]
    fn test_multipage_rle_dictionary_column_index_and_round_trip() {
        use crate::parquet_write::schema::ParquetEncodingConfig;

        // 100K-row low-cardinality INT & VARCHAR with Java's default data_page_size = Some(1_048_576):
        // must emit 1 DictPage + 5 DataPages (20_000 rows each), with exact per-page ColumnIndex
        // min/max/null_count reflecting each page's distinct range (including an all-NULL page!).
        let n = 100_000usize;
        let mut ints = Vec::with_capacity(n);
        let mut strs = Vec::with_capacity(n);
        for i in 0..n {
            let page = i / 20_000;
            match page {
                0 => {
                    ints.push(if i % 10 == 0 {
                        i32::MIN
                    } else {
                        10 + (i % 10) as i32
                    });
                    strs.push(if i % 10 == 0 { None } else { Some("alpha") });
                }
                1 => {
                    ints.push(100 + (i % 50) as i32);
                    strs.push(Some("bravo"));
                }
                2 => {
                    ints.push(i32::MIN); // entire page 2 is NULL
                    strs.push(None);
                }
                3 => {
                    ints.push(-50 + (i % 40) as i32);
                    strs.push(Some("delta"));
                }
                _ => {
                    ints.push(1_000 + (i % 5) as i32);
                    strs.push(Some("zulu"));
                }
            }
        }
        let (vc_data, vc_aux) = build_varchar_buffers(&strs);
        let (st_data, st_off) = build_string_buffers(&strs);

        let col_i = Column::from_raw_data(
            0,
            "i",
            ColumnTypeTag::Int.into_type().code(),
            0,
            n,
            ints.as_ptr() as *const u8,
            ints.len() * 4,
            null(),
            0,
            null(),
            0,
            false,
            false,
            0, // default adaptive -> RleDictionary
        )
        .unwrap();
        let col_vc = Column::from_raw_data(
            1,
            "vc",
            ColumnTypeTag::Varchar.into_type().code(),
            0,
            n,
            vc_data.as_ptr(),
            vc_data.len(),
            vc_aux.as_ptr() as *const u8,
            vc_aux.len() * 16,
            null(),
            0,
            false,
            false,
            0, // default adaptive -> RleDictionary
        )
        .unwrap();
        let col_st = Column::from_raw_data(
            2,
            "st",
            ColumnTypeTag::String.into_type().code(),
            0,
            n,
            st_data.as_ptr(),
            st_data.len(),
            st_off.as_ptr() as *const u8,
            st_off.len() * 8,
            null(),
            0,
            false,
            false,
            ParquetEncodingConfig::new(2, 0, -1).raw(), // explicit RleDictionary
        )
        .unwrap();

        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Lz4Raw)
            .with_row_group_size(Some(n))
            .with_data_page_size(Some(1_048_576))
            .finish(Partition {
                table: "dict_mp".to_string(),
                columns: vec![col_i, col_vc, col_st],
            })
            .expect("write");
        let bytes: Bytes = buf.into_inner().into();

        for col_idx in 0..3 {
            let (has_dict, _, data_pages) = inspect_column_pages(&bytes, 0, col_idx);
            assert!(has_dict, "col {col_idx} should have dict page");
            assert_eq!(
                data_pages, 5,
                "col {col_idx} should have 5 20K-row data pages"
            );
        }

        // Verify per-page ColumnIndex min/max and null counts using parquet2 page index reader!
        let meta = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(bytes.as_ref()),
            bytes.len() as u64,
        )
        .expect("meta");
        let col_i_meta = &meta.row_groups[0].columns()[0];
        let mut cursor = std::io::Cursor::new(bytes.as_ref());
        let page_locs =
            parquet2::read::read_pages_locations(&mut cursor, std::slice::from_ref(col_i_meta))
                .expect("oi");
        assert_eq!(page_locs[0].len(), 5);
        let col_indexes =
            parquet2::read::read_columns_indexes(&mut cursor, std::slice::from_ref(col_i_meta))
                .expect("ci");
        let idx = col_indexes[0]
            .as_any()
            .downcast_ref::<parquet2::indexes::NativeIndex<i32>>()
            .expect("expected NativeIndex<i32>");
        assert_eq!(idx.indexes.len(), 5);
        assert_eq!(
            (
                idx.indexes[0].min,
                idx.indexes[0].max,
                idx.indexes[0].null_count
            ),
            (Some(11), Some(19), Some(2_000))
        );
        assert_eq!(
            (
                idx.indexes[1].min,
                idx.indexes[1].max,
                idx.indexes[1].null_count
            ),
            (Some(100), Some(149), Some(0))
        );
        assert_eq!(
            (
                idx.indexes[2].min,
                idx.indexes[2].max,
                idx.indexes[2].null_count
            ),
            (None, None, Some(20_000))
        );
        assert_eq!(
            (
                idx.indexes[3].min,
                idx.indexes[3].max,
                idx.indexes[3].null_count
            ),
            (Some(-50), Some(-11), Some(0))
        );
        assert_eq!(
            (
                idx.indexes[4].min,
                idx.indexes[4].max,
                idx.indexes[4].null_count
            ),
            (Some(1_000), Some(1_004), Some(0))
        );

        // Verify exact round-trip via Arrow reader!
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(16_384)
            .build()
            .expect("build");
        let mut row_i = 0usize;
        for batch in reader {
            let batch = batch.expect("batch");
            let ai = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            let avc = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            let ast = batch
                .column(2)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            for j in 0..batch.num_rows() {
                if ints[row_i] == i32::MIN {
                    assert!(ai.is_null(j));
                } else {
                    assert_eq!(ai.value(j), ints[row_i]);
                }
                assert_eq!(
                    if avc.is_null(j) {
                        None
                    } else {
                        Some(avc.value(j))
                    },
                    strs[row_i]
                );
                assert_eq!(
                    if ast.is_null(j) {
                        None
                    } else {
                        Some(ast.value(j))
                    },
                    strs[row_i]
                );
                row_i += 1;
            }
        }
        assert_eq!(row_i, n);
    }

    #[test]
    fn test_adaptive_rle_dictionary_decisions_circuit_breakers_and_overrides() {
        use crate::parquet_write::schema::ParquetEncodingConfig;

        let n = 10_000usize;
        // 0: low-card INT (20 distinct) -> RleDictionary
        let low_int: Vec<i32> = (0..n).map(|i| (i % 20) as i32).collect();
        // 1: high-card unique LONG (WatchID-like) -> Stage 1 bailout -> PLAIN
        let uniq_long: Vec<i64> = (0..n).map(|i| 1_000_000 + i as i64 * 17).collect();
        // 2: skewed prefix INT (first 2_000 constant, rest unique!) -> strided probe / Stage 2 CB -> PLAIN
        let skewed_int: Vec<i32> = (0..n)
            .map(|i| if i < 2_000 { 42 } else { i as i32 })
            .collect();
        // 3: BYTE with 12 distinct (<= 16) -> RleDictionary
        let byte_low: Vec<i8> = (0..n).map(|i| (i % 12) as i8).collect();
        // 4: BYTE with 20 distinct (<= 256 cap for 4-byte INT32 Parquet storage) -> RleDictionary
        let byte_high: Vec<i8> = (0..n).map(|i| (i % 20) as i8).collect();
        // 5: low-card VARCHAR (SearchPhrase-like: 87% "", 13% 500 phrases) -> RleDictionary
        let phrase_pool: Vec<String> = (0..500).map(|i| format!("search term #{i:04}")).collect();
        let search_phrases: Vec<Option<&str>> = (0..n)
            .map(|i| {
                if i % 100 < 87 {
                    Some("")
                } else {
                    Some(phrase_pool[i % phrase_pool.len()].as_str())
                }
            })
            .collect();
        let (sp_data, sp_aux) = build_varchar_buffers(&search_phrases);
        // 6: CB 2 dict_bytes > dynamic cap (~2.5 MiB = est_raw / 4 for 10K x 1 KiB rows):
        //    3_000 distinct 1_024B strings (< max_entries = 5_000) with a constant first window
        //    so Stage 1 passes and Stage 2 CB 2 fires cleanly -> DELTA_LENGTH_BYTE_ARRAY.
        let big_pool: Vec<String> = (0..3_000)
            .map(|i| format!("{i:08}-{}", "A".repeat(1_016)))
            .collect();
        let big_vals: Vec<Option<&str>> = (0..n)
            .map(|i| {
                if i < 200 {
                    Some(big_pool[0].as_str())
                } else {
                    Some(big_pool[i % big_pool.len()].as_str())
                }
            })
            .collect();
        let (big_data, big_aux) = build_varchar_buffers(&big_vals);
        // 7: explicit PARQUET(PLAIN) on low-card INT -> MUST stay PLAIN
        // 8: explicit PARQUET(DELTA_LENGTH_BYTE_ARRAY) on low-card VARCHAR -> MUST stay DELTA_LENGTH_BYTE_ARRAY
        // 9: explicit PARQUET(RLE_DICTIONARY) on unique LONG -> MUST stay RleDictionary
        // 10: designated timestamp (even repeated!) -> MUST stay non-dict
        let ts_rep: Vec<i64> = (0..n).map(|i| (i / 500) as i64 * 1_000).collect();
        // 11: BOOLEAN -> MUST stay PLAIN
        let bools: Vec<u8> = (0..n).map(|i| (i % 2) as u8).collect();
        // 12: all-NULL INT -> MUST stay PLAIN (no empty DictPage)
        let all_null_int: Vec<i32> = vec![i32::MIN; n];
        // 13: FLOAT with NaN, -0.0, +0.0, +/-Inf (low card) -> RleDictionary
        let floats: Vec<f32> = (0..n)
            .map(|i| match i % 6 {
                0 => f32::NAN,
                1 => -0.0f32,
                2 => 0.0f32,
                3 => f32::INFINITY,
                4 => f32::NEG_INFINITY,
                _ => 3.5f32,
            })
            .collect();

        let mk_fixed = |id: i32,
                        name: &'static str,
                        tag: ColumnTypeTag,
                        bytes: &[u8],
                        designated: bool,
                        cfg: i32| {
            Column::from_raw_data(
                id,
                name,
                tag.into_type().code(),
                0,
                n,
                bytes.as_ptr(),
                bytes.len(),
                null(),
                0,
                null(),
                0,
                designated,
                designated,
                cfg,
            )
            .unwrap()
        };
        let mk_vc = |id: i32, name: &'static str, data: &[u8], aux: &[[u8; 16]], cfg: i32| {
            Column::from_raw_data(
                id,
                name,
                ColumnTypeTag::Varchar.into_type().code(),
                0,
                n,
                data.as_ptr(),
                data.len(),
                aux.as_ptr() as *const u8,
                aux.len() * 16,
                null(),
                0,
                false,
                false,
                cfg,
            )
            .unwrap()
        };

        let plain_cfg = ParquetEncodingConfig::new(1, 0, -1).raw();
        let dict_cfg = ParquetEncodingConfig::new(2, 0, -1).raw();
        let dlba_cfg = ParquetEncodingConfig::new(3, 0, -1).raw();

        let columns = vec![
            mk_fixed(
                0,
                "low_int",
                ColumnTypeTag::Int,
                slice_as_bytes(&low_int),
                false,
                0,
            ),
            mk_fixed(
                1,
                "uniq_long",
                ColumnTypeTag::Long,
                slice_as_bytes(&uniq_long),
                false,
                0,
            ),
            mk_fixed(
                2,
                "skewed_int",
                ColumnTypeTag::Int,
                slice_as_bytes(&skewed_int),
                false,
                0,
            ),
            mk_fixed(
                3,
                "byte_low",
                ColumnTypeTag::Byte,
                slice_as_bytes(&byte_low),
                false,
                0,
            ),
            mk_fixed(
                4,
                "byte_high",
                ColumnTypeTag::Byte,
                slice_as_bytes(&byte_high),
                false,
                0,
            ),
            mk_vc(5, "search_phrase", &sp_data, &sp_aux, 0),
            mk_vc(6, "big_dict_vc", &big_data, &big_aux, 0),
            mk_fixed(
                7,
                "explicit_plain",
                ColumnTypeTag::Int,
                slice_as_bytes(&low_int),
                false,
                plain_cfg,
            ),
            mk_vc(8, "explicit_dlba", &sp_data, &sp_aux, dlba_cfg),
            mk_fixed(
                9,
                "explicit_dict",
                ColumnTypeTag::Long,
                slice_as_bytes(&uniq_long),
                false,
                dict_cfg,
            ),
            mk_fixed(
                10,
                "ts",
                ColumnTypeTag::Timestamp,
                slice_as_bytes(&ts_rep),
                true,
                0,
            ),
            mk_fixed(11, "flag", ColumnTypeTag::Boolean, &bools, false, 0),
            mk_fixed(
                12,
                "all_null",
                ColumnTypeTag::Int,
                slice_as_bytes(&all_null_int),
                false,
                0,
            ),
            mk_fixed(
                13,
                "floats",
                ColumnTypeTag::Float,
                slice_as_bytes(&floats),
                false,
                0,
            ),
        ];

        let mut bloom_cols = std::collections::HashSet::new();
        bloom_cols.insert(2); // skewed_int falls back in Stage 2 — verify bloom not polluted
        bloom_cols.insert(6); // big_dict_vc falls back via CB 2 — verify bloom still works

        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Lz4Raw)
            .with_row_group_size(Some(n))
            .with_bloom_filter_columns(bloom_cols)
            .finish(Partition { table: "adaptive_test".to_string(), columns })
            .expect("write adaptive");
        let bytes: Bytes = buf.into_inner().into();

        let expected_dict: [(usize, &str, bool); 14] = [
            (0, "low_int", true),
            (1, "uniq_long", false),
            (2, "skewed_int", false),
            (3, "byte_low", true),
            (4, "byte_high", true),
            (5, "search_phrase", true),
            (6, "big_dict_vc", false),
            (7, "explicit_plain", false),
            (8, "explicit_dlba", false),
            (9, "explicit_dict", true),
            (10, "ts", false),
            (11, "flag", false),
            (12, "all_null", false),
            (13, "floats", true),
        ];
        for (idx, name, want_dict) in expected_dict {
            let (has_dict, dict_entries, data_pages) = inspect_column_pages(&bytes, 0, idx);
            assert_eq!(
                has_dict, want_dict,
                "col {idx} ({name}): expected has_dict={want_dict}, got {has_dict} (dict_entries={dict_entries}, data_pages={data_pages})"
            );
            assert!(data_pages >= 1);
            if want_dict && idx != 9 {
                assert!(dict_entries <= 65_536);
            }
        }

        // Verify Stage 0 boundary: 63 identical INTs stay PLAIN, 64 identical INTs choose RleDictionary.
        for (rows, want_dict) in [(63usize, false), (64usize, true)] {
            let vals = vec![7i32; rows];
            let col = Column::from_raw_data(
                0,
                "x",
                ColumnTypeTag::Int.into_type().code(),
                0,
                rows,
                vals.as_ptr() as *const u8,
                vals.len() * 4,
                null(),
                0,
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap();
            let mut b = Cursor::new(Vec::new());
            ParquetWriter::new(&mut b)
                .finish(Partition { table: "stage0".to_string(), columns: vec![col] })
                .expect("write stage0");
            let b_bytes: Bytes = b.into_inner().into();
            let (has_dict, _, _) = inspect_column_pages(&b_bytes, 0, 0);
            assert_eq!(
                has_dict, want_dict,
                "Stage 0 boundary failed for rows={rows}"
            );
        }

        // Verify full round-trip of all 14 columns via Arrow reader (including NaN / -0.0 / +0.0 / +/-Inf).
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("reader")
            .with_batch_size(4096)
            .build()
            .expect("build");
        let mut row_i = 0usize;
        for batch in reader {
            let batch = batch.expect("batch");
            let c0 = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            let c2 = batch
                .column(2)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            let c3 = batch
                .column(3)
                .as_any()
                .downcast_ref::<arrow::array::Int8Array>()
                .unwrap();
            let c5 = batch
                .column(5)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            let c6 = batch
                .column(6)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            let c12 = batch
                .column(12)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            let c13 = batch
                .column(13)
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .unwrap();
            for j in 0..batch.num_rows() {
                assert_eq!(c0.value(j), low_int[row_i]);
                assert_eq!(c2.value(j), skewed_int[row_i]);
                assert_eq!(c3.value(j), byte_low[row_i]);
                assert_eq!(c5.value(j), search_phrases[row_i].unwrap());
                assert_eq!(c6.value(j), big_vals[row_i].unwrap());
                assert!(c12.is_null(j));
                if floats[row_i].is_nan() {
                    assert!(c13.is_null(j));
                } else {
                    assert_eq!(c13.value(j).to_bits(), floats[row_i].to_bits());
                }
                row_i += 1;
            }
        }
        assert_eq!(row_i, n);
    }

    #[test]
    fn test_clickbench_100k_ab_adaptive_and_page_sizing_report() {
        use crate::parquet_write::schema::ParquetEncodingConfig;
        use std::time::Instant;

        // Seeded xorshift64 so values have realistic non-periodic entropy (matching real ClickBench).
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        let mut next_u64 = || -> u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let n = 100_000usize;
        let watch_id: Vec<i64> = (0..n).map(|_| next_u64() as i64).collect();
        let adv_engine_id: Vec<i8> = (0..n)
            .map(|_| {
                let r = next_u64() % 100;
                if r < 86 {
                    0
                } else {
                    (1 + (r % 14)) as i8
                }
            })
            .collect();
        let is_refresh: Vec<i8> = (0..n)
            .map(|_| if next_u64() % 50 == 0 { 1 } else { 0 })
            .collect();
        let counter_id: Vec<i32> = (0..n).map(|_| 10_000 + (next_u64() % 500) as i32).collect();
        let region_id: Vec<i32> = (0..n).map(|_| 1 + (next_u64() % 250) as i32).collect();
        let sp_pool: Vec<String> = (0..4_000)
            .map(|i| format!("clickbench query {i:04}"))
            .collect();
        let sp_vals: Vec<Option<&str>> = (0..n)
            .map(|_| {
                let r = next_u64();
                if r % 100 < 87 {
                    Some("")
                } else {
                    Some(sp_pool[(r as usize) % sp_pool.len()].as_str())
                }
            })
            .collect();
        let url_strings: Vec<String> = (0..n)
            .map(|i| {
                let r = next_u64();
                format!(
                    "https://shop.example.com/region/{:03}/cat/{:04}/item/{:07}?utm_source=cb&sid={:08x}",
                    r % 250,
                    (r >> 8) % 2_000,
                    i,
                    r as u32
                )
            })
            .collect();
        let url_vals: Vec<Option<&str>> = url_strings.iter().map(|s| Some(s.as_str())).collect();

        let (sp_data, sp_aux) = build_varchar_buffers(&sp_vals);
        let (url_data, url_aux) = build_varchar_buffers(&url_vals);

        let build_partition = |explicit_baseline: bool| {
            let fixed_cfg = if explicit_baseline {
                ParquetEncodingConfig::new(1, 0, -1).raw() // PLAIN
            } else {
                0
            };
            let vc_cfg = if explicit_baseline {
                ParquetEncodingConfig::new(3, 0, -1).raw() // DELTA_LENGTH_BYTE_ARRAY
            } else {
                0
            };
            Partition {
                table: "hits_100k".to_string(),
                columns: vec![
                    Column::from_raw_data(
                        0,
                        "WatchID",
                        ColumnTypeTag::Long.into_type().code(),
                        0,
                        n,
                        watch_id.as_ptr() as *const u8,
                        n * 8,
                        null(),
                        0,
                        null(),
                        0,
                        false,
                        false,
                        fixed_cfg,
                    )
                    .unwrap(),
                    Column::from_raw_data(
                        1,
                        "AdvEngineID",
                        ColumnTypeTag::Byte.into_type().code(),
                        0,
                        n,
                        adv_engine_id.as_ptr() as *const u8,
                        n,
                        null(),
                        0,
                        null(),
                        0,
                        false,
                        false,
                        fixed_cfg,
                    )
                    .unwrap(),
                    Column::from_raw_data(
                        2,
                        "IsRefresh",
                        ColumnTypeTag::Byte.into_type().code(),
                        0,
                        n,
                        is_refresh.as_ptr() as *const u8,
                        n,
                        null(),
                        0,
                        null(),
                        0,
                        false,
                        false,
                        fixed_cfg,
                    )
                    .unwrap(),
                    Column::from_raw_data(
                        3,
                        "CounterID",
                        ColumnTypeTag::Int.into_type().code(),
                        0,
                        n,
                        counter_id.as_ptr() as *const u8,
                        n * 4,
                        null(),
                        0,
                        null(),
                        0,
                        false,
                        false,
                        fixed_cfg,
                    )
                    .unwrap(),
                    Column::from_raw_data(
                        4,
                        "RegionID",
                        ColumnTypeTag::Int.into_type().code(),
                        0,
                        n,
                        region_id.as_ptr() as *const u8,
                        n * 4,
                        null(),
                        0,
                        null(),
                        0,
                        false,
                        false,
                        fixed_cfg,
                    )
                    .unwrap(),
                    Column::from_raw_data(
                        5,
                        "SearchPhrase",
                        ColumnTypeTag::Varchar.into_type().code(),
                        0,
                        n,
                        sp_data.as_ptr(),
                        sp_data.len(),
                        sp_aux.as_ptr() as *const u8,
                        sp_aux.len() * 16,
                        null(),
                        0,
                        false,
                        false,
                        vc_cfg,
                    )
                    .unwrap(),
                    Column::from_raw_data(
                        6,
                        "URL",
                        ColumnTypeTag::Varchar.into_type().code(),
                        0,
                        n,
                        url_data.as_ptr(),
                        url_data.len(),
                        url_aux.as_ptr() as *const u8,
                        url_aux.len() * 16,
                        null(),
                        0,
                        false,
                        false,
                        vc_cfg,
                    )
                    .unwrap(),
                ],
            }
        };

        let t0 = Instant::now();
        let mut buf_base = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf_base)
            .with_compression(parquet2::compression::CompressionOptions::Lz4Raw)
            .with_statistics(true)
            .with_row_group_size(Some(n))
            .with_data_page_size(Some(1_048_576))
            .finish(build_partition(true))
            .expect("write baseline");
        let base_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        let base_bytes: Bytes = buf_base.into_inner().into();

        let t1 = Instant::now();
        let mut buf_adapt = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf_adapt)
            .with_compression(parquet2::compression::CompressionOptions::Lz4Raw)
            .with_statistics(true)
            .with_row_group_size(Some(n))
            .with_data_page_size(None)
            .finish(build_partition(false))
            .expect("write adaptive");
        let adapt_ms = t1.elapsed().as_secs_f64() * 1_000.0;
        let adapt_bytes: Bytes = buf_adapt.into_inner().into();

        let base_meta = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(base_bytes.as_ref()),
            base_bytes.len() as u64,
        )
        .unwrap();
        let adapt_meta = parquet2::read::read_metadata_with_size(
            &mut std::io::Cursor::new(adapt_bytes.as_ref()),
            adapt_bytes.len() as u64,
        )
        .unwrap();

        let names = [
            "WatchID",
            "AdvEngineID",
            "IsRefresh",
            "CounterID",
            "RegionID",
            "SearchPhrase",
            "URL",
        ];
        eprintln!(
            "CLICKBENCH_100K_AB: baseline={}B ({:.2}ms) vs adaptive={}B ({:.2}ms) ratio={:.3}x",
            base_bytes.len(),
            base_ms,
            adapt_bytes.len(),
            adapt_ms,
            adapt_bytes.len() as f64 / base_bytes.len() as f64
        );
        for (i, name) in names.iter().enumerate() {
            let (b_dict, _, b_pages) = inspect_column_pages(&base_bytes, 0, i);
            let (a_dict, a_entries, a_pages) = inspect_column_pages(&adapt_bytes, 0, i);
            let b_sz = base_meta.row_groups[0].columns()[i].compressed_size();
            let a_sz = adapt_meta.row_groups[0].columns()[i].compressed_size();
            eprintln!(
                "  col={name:12} base(dict={b_dict},pages={b_pages:2},sz={b_sz:7}) -> adapt(dict={a_dict},entries={a_entries:4},pages={a_pages:2},sz={a_sz:7})"
            );
        }

        // Functional invariants for ClickBench 100K synthetic schema:
        assert!(
            !inspect_column_pages(&adapt_bytes, 0, 0).0,
            "WatchID must stay PLAIN"
        );
        assert!(
            inspect_column_pages(&adapt_bytes, 0, 1).0,
            "AdvEngineID must choose RleDictionary"
        );
        assert!(
            inspect_column_pages(&adapt_bytes, 0, 2).0,
            "IsRefresh must choose RleDictionary"
        );
        assert!(
            inspect_column_pages(&adapt_bytes, 0, 3).0,
            "CounterID must choose RleDictionary"
        );
        assert!(
            inspect_column_pages(&adapt_bytes, 0, 4).0,
            "RegionID must choose RleDictionary"
        );
        assert!(
            inspect_column_pages(&adapt_bytes, 0, 5).0,
            "SearchPhrase must choose RleDictionary"
        );
        let (url_dict, _, url_pages) = inspect_column_pages(&adapt_bytes, 0, 6);
        assert!(!url_dict, "URL must stay DELTA_LENGTH_BYTE_ARRAY");
        assert!(
            url_pages >= 30,
            "URL must split into ~36 pages for PageIndex, got {url_pages}"
        );
        assert!(
            adapt_bytes.len() < base_bytes.len(),
            "adaptive total size ({}) must beat baseline ({})",
            adapt_bytes.len(),
            base_bytes.len()
        );
    }

    #[test]
    fn test_fixed_width_32k_page_sizing_flba_and_small_rg() {
        use crate::parquet_write::encoders::helpers::DEFAULT_PRIMITIVE_PAGE_ROWS;
        use crate::parquet_write::schema::ParquetEncodingConfig;
        use parquet2::compression::Compression;

        const N: usize = 262_144;
        let expected_pages = N / DEFAULT_PRIMITIVE_PAGE_ROWS;
        assert_eq!(expected_pages, 8);

        // Seeded xorshift64 for incompressible high-entropy values (forces non-dict PLAIN/BSS
        // and exercises the >= 32 KiB Page-0 high-entropy short-circuit).
        let mut rng = 0xD1B5_4A32_D192_ED03u64;
        let mut next_u64 = || -> u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let ints: Vec<i32> = (0..N)
            .map(|_| {
                let v = next_u64() as i32;
                if v == i32::MIN {
                    1
                } else {
                    v
                }
            })
            .collect();
        let longs: Vec<i64> = (0..N)
            .map(|_| {
                let v = next_u64() as i64;
                if v == i64::MIN {
                    1
                } else {
                    v
                }
            })
            .collect();
        let timestamps: Vec<i64> = (0..N)
            .map(|i| 1_700_000_000_000_000 + (i as i64) * 10)
            .collect();
        let doubles: Vec<f64> = (0..N)
            .map(|i| (next_u64() as f64) * 1e-12 + (i as f64) * 0.125)
            .collect();
        let uuids: Vec<[u8; 16]> = (0..N)
            .map(|i| {
                let mut b = [0u8; 16];
                b[..8].copy_from_slice(&(i as u64 + 1).to_le_bytes());
                b[8..].copy_from_slice(&next_u64().to_le_bytes());
                b
            })
            .collect();
        let long256s: Vec<[u8; 32]> = (0..N)
            .map(|i| {
                let mut b = [0u8; 32];
                b[..8].copy_from_slice(&(i as u64 + 1).to_le_bytes());
                b[8..16].copy_from_slice(&next_u64().to_le_bytes());
                b[16..24].copy_from_slice(&next_u64().to_le_bytes());
                b[24..32].copy_from_slice(&next_u64().to_le_bytes());
                b
            })
            .collect();

        let make_cols = |rows: usize| -> Vec<Column> {
            vec![
                Column::from_raw_data(
                    0,
                    "i32_plain",
                    ColumnTypeTag::Int.into_type().code(),
                    0,
                    rows,
                    ints.as_ptr() as *const u8,
                    rows * 4,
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
                    "i64_plain",
                    ColumnTypeTag::Long.into_type().code(),
                    0,
                    rows,
                    longs.as_ptr() as *const u8,
                    rows * 8,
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
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    rows,
                    timestamps.as_ptr() as *const u8,
                    rows * 8,
                    null(),
                    0,
                    null(),
                    0,
                    true,
                    false,
                    0,
                )
                .unwrap(),
                Column::from_raw_data(
                    3,
                    "f64_bss",
                    ColumnTypeTag::Double.into_type().code(),
                    0,
                    rows,
                    doubles.as_ptr() as *const u8,
                    rows * 8,
                    null(),
                    0,
                    null(),
                    0,
                    false,
                    false,
                    ParquetEncodingConfig::new(5, 0, -1).raw(),
                )
                .unwrap(),
                Column::from_raw_data(
                    4,
                    "uuid_16",
                    ColumnTypeTag::Uuid.into_type().code(),
                    0,
                    rows,
                    uuids.as_ptr() as *const u8,
                    rows * 16,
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
                    5,
                    "l256_32",
                    ColumnTypeTag::Long256.into_type().code(),
                    0,
                    rows,
                    long256s.as_ptr() as *const u8,
                    rows * 32,
                    null(),
                    0,
                    null(),
                    0,
                    false,
                    false,
                    0,
                )
                .unwrap(),
            ]
        };

        // 1. 262,144-row RG with default data_page_size (None): every fixed-width column splits
        //    into 8 uniform 32,768-row pages, UUID/LONG256 stay <= 512 KiB / 1 MiB per page,
        //    and high-entropy INT32/INT64 still trigger the >= 32 KiB Page-0 short-circuit.
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Lz4Raw)
            .with_min_compression_ratio(1.2)
            .with_row_group_size(Some(N))
            .finish(Partition {
                table: "page_32k_test".to_string(),
                columns: make_cols(N),
            })
            .expect("write 262k");
        let bytes: Bytes = buf.into_inner().into();
        let meta = parquet2::read::read_metadata_with_size(
            &mut Cursor::new(bytes.as_ref()),
            bytes.len() as u64,
        )
        .unwrap();
        assert_eq!(meta.row_groups.len(), 1);

        for (col_idx, name) in [
            (0, "i32_plain"),
            (1, "i64_plain"),
            (2, "ts"),
            (3, "f64_bss"),
            (4, "uuid_16"),
            (5, "l256_32"),
        ] {
            let (has_dict, _, data_pages) = inspect_column_pages(&bytes, 0, col_idx);
            assert!(!has_dict, "{name} expected non-dict");
            assert_eq!(
                data_pages, expected_pages,
                "{name} expected {expected_pages} pages of 32_768 rows, got {data_pages}"
            );
            // Verify OffsetIndex & ColumnIndex exist for every column chunk.
            let cc = meta.row_groups[0].columns()[col_idx].column_chunk();
            assert!(
                cc.offset_index_offset.unwrap_or(0) > 0,
                "{name} missing OffsetIndex"
            );
            assert!(
                cc.column_index_offset.unwrap_or(0) > 0,
                "{name} missing ColumnIndex"
            );
        }
        // High-entropy random INT32 & INT64 (128 KiB & 256 KiB per page >= 32 KiB threshold)
        // must still trigger Page-0 short-circuit to Uncompressed under min_compression_ratio = 1.2.
        assert_eq!(
            meta.row_groups[0].columns()[0].compression(),
            Compression::Uncompressed,
            "high-entropy 32K INT32 page (128 KiB) must preserve 32 KiB compression short-circuit"
        );
        assert_eq!(
            meta.row_groups[0].columns()[1].compression(),
            Compression::Uncompressed,
            "high-entropy 32K INT64 page (256 KiB) must preserve 32 KiB compression short-circuit"
        );

        // Verify exact Arrow round-trip across all 8 pages.
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .with_batch_size(32_768)
            .build()
            .unwrap();
        let mut seen = 0usize;
        for batch in reader {
            let batch = batch.unwrap();
            let c0 = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap();
            let c1 = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap();
            let c2 = batch
                .column(2)
                .as_any()
                .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
                .unwrap();
            let c3 = batch
                .column(3)
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .unwrap();
            let c4 = batch
                .column(4)
                .as_any()
                .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
                .unwrap();
            let c5 = batch
                .column(5)
                .as_any()
                .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
                .unwrap();
            for j in 0..batch.num_rows() {
                assert_eq!(c0.value(j), ints[seen]);
                assert_eq!(c1.value(j), longs[seen]);
                assert_eq!(c2.value(j), timestamps[seen]);
                assert_eq!(c3.value(j).to_bits(), doubles[seen].to_bits());
                // UUID is stored big-endian (byte-reversed) in Parquet.
                let mut rev_uuid = uuids[seen];
                rev_uuid.reverse();
                assert_eq!(c4.value(j), rev_uuid.as_slice());
                assert_eq!(c5.value(j), long256s[seen].as_slice());
                seen += 1;
            }
        }
        assert_eq!(seen, N);

        // 2. Small partition (1,000 rows, < 32 KiB for INT32/INT64/UUID/LONG256) must stay 1 page.
        let mut small_buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut small_buf)
            .with_statistics(true)
            .with_compression(parquet2::compression::CompressionOptions::Lz4Raw)
            .finish(Partition {
                table: "small_rg_test".to_string(),
                columns: make_cols(1_000),
            })
            .expect("write small");
        let small_bytes: Bytes = small_buf.into_inner().into();
        for col_idx in 0..6 {
            let (_, _, data_pages) = inspect_column_pages(&small_bytes, 0, col_idx);
            assert_eq!(
                data_pages, 1,
                "small 1,000-row partition col {col_idx} must stay 1 page"
            );
        }
    }
}
