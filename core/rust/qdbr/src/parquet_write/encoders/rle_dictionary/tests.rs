use super::*;
use crate::parquet::error::{ParquetErrorReason, ParquetResult};
use crate::parquet::tests::ColumnTypeTagExt;
use crate::parquet_write::decimal::{
    Decimal128, Decimal16, Decimal256, Decimal32, Decimal64, Decimal8,
};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::{column_type_to_parquet_type, Column};
use crate::parquet_write::tests::make_column_with_top;
use crate::parquet_write::util::transmute_slice;
use parquet2::bloom_filter::BloomFilterBuilder;
use parquet2::compression::CompressionOptions;
use parquet2::page::{DataPageHeader, Page};
use parquet2::schema::types::{ParquetType, PrimitiveType};
use parquet2::statistics::{BinaryStatistics, FixedLenStatistics, PrimitiveStatistics};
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

fn decimal_primitive_type(precision: u8, scale: u8) -> (PrimitiveType, ColumnType) {
    let column_type = ColumnType::new_decimal(precision, scale).expect("decimal type");
    let pt = match column_type_to_parquet_type(0, "col", column_type, false, false).expect("type") {
        ParquetType::PrimitiveType(p) => p,
        _ => panic!("expected primitive"),
    };
    (pt, column_type)
}

fn data_pages(pages: &[Page]) -> Vec<&parquet2::page::DataPage> {
    pages
        .iter()
        .filter_map(|p| match p {
            Page::Data(d) => Some(d),
            _ => None,
        })
        .collect()
}

fn dict_pages(pages: &[Page]) -> Vec<&parquet2::page::DictPage> {
    pages
        .iter()
        .filter_map(|p| match p {
            Page::Dict(d) => Some(d),
            _ => None,
        })
        .collect()
}

fn page_i32_min_max(page: &parquet2::page::DataPage) -> (i32, i32) {
    let arc = page
        .statistics()
        .expect("statistics present")
        .expect("deserialized");
    let stats = arc
        .as_any()
        .downcast_ref::<PrimitiveStatistics<i32>>()
        .expect("PrimitiveStatistics<i32>");
    (stats.min_value.unwrap(), stats.max_value.unwrap())
}

fn page_min_max<T: parquet2::types::NativeType>(page: &parquet2::page::DataPage) -> (T, T) {
    let arc = page
        .statistics()
        .expect("statistics present")
        .expect("deserialized");
    let stats = arc
        .as_any()
        .downcast_ref::<PrimitiveStatistics<T>>()
        .expect("PrimitiveStatistics");
    (stats.min_value.unwrap(), stats.max_value.unwrap())
}

fn page_v2_header(page: &parquet2::page::DataPage) -> &parquet_format_safe::DataPageHeaderV2 {
    match &page.header {
        DataPageHeader::V2(h) => h,
        DataPageHeader::V1(_) => panic!("expected V2 header"),
    }
}

#[test]
fn dict_global_uniqueness_int() {
    let parts: Vec<Vec<i32>> = vec![vec![1, 2], vec![2, 3], vec![3, 4], vec![4, 5]];
    let columns: Vec<Column> = parts
        .iter()
        .map(|d| make_column_with_top("col", ColumnTypeTag::Int, d, 0, 0))
        .collect();
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let pages =
        encode_simd::<i32, false>(&columns, 0, 2, &pt, write_options(), None).expect("encode");

    let dicts = dict_pages(&pages);
    assert_eq!(dicts.len(), 1);
    assert_eq!(dicts[0].num_values, 5);
    assert_eq!(dicts[0].buffer.len(), 5 * 4);

    let bytes = &dicts[0].buffer;
    let read_i32 = |off: usize| -> i32 {
        i32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
    };
    assert_eq!(read_i32(0), 1);
    assert_eq!(read_i32(4), 2);
    assert_eq!(read_i32(8), 3);
    assert_eq!(read_i32(12), 4);
    assert_eq!(read_i32(16), 5);
}

#[test]
fn dict_chunk_stats_int() {
    let parts: Vec<Vec<i32>> = vec![
        (1..=10).collect(),
        (100..=110).collect(),
        (1000..=1010).collect(),
        (10_000..=10_010).collect(),
    ];
    let columns: Vec<Column> = parts
        .iter()
        .map(|d| make_column_with_top("col", ColumnTypeTag::Int, d, 0, 0))
        .collect();
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let pages =
        encode_simd::<i32, false>(&columns, 0, 11, &pt, write_options(), None).expect("encode");

    let datas = data_pages(&pages);
    assert_eq!(datas.len(), 1);
    let (min, max) = page_i32_min_max(datas[0]);
    assert_eq!((min, max), (1, 10_010));
}

#[test]
fn dict_float_stats_write_zero_min_negative_and_zero_max_positive() {
    // Values, then the (min, max) parquet.thrift asks for: a zero min as -0.0 and a zero max
    // as +0.0. Both zeros are separate dictionary entries.
    let cases: [(&[f64], (f64, f64)); 3] = [
        (&[0.0, 1.0, 0.0], (-0.0, 1.0)),
        (&[-1.0, -0.0], (-1.0, 0.0)),
        (&[0.0, -0.0], (-0.0, 0.0)),
    ];
    for (values, (min, max)) in cases {
        let col = make_column_with_top("col", ColumnTypeTag::Double, values, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Double);
        let pages = encode_simd::<f64, false>(&[col], 0, values.len(), &pt, write_options(), None)
            .expect("encode DOUBLE");
        let (got_min, got_max) = page_min_max::<f64>(data_pages(&pages)[0]);
        assert_eq!(
            (got_min.to_bits(), got_max.to_bits()),
            (min.to_bits(), max.to_bits()),
            "DOUBLE {values:?}: got ({got_min:?}, {got_max:?})"
        );

        let floats: Vec<f32> = values.iter().map(|&v| v as f32).collect();
        let col = make_column_with_top("col", ColumnTypeTag::Float, &floats, 0, 0);
        let pt = primitive_type_for(ColumnTypeTag::Float);
        let pages = encode_simd::<f32, false>(&[col], 0, floats.len(), &pt, write_options(), None)
            .expect("encode FLOAT");
        let (got_min, got_max) = page_min_max::<f32>(data_pages(&pages)[0]);
        assert_eq!(
            (got_min.to_bits(), got_max.to_bits()),
            ((min as f32).to_bits(), (max as f32).to_bits()),
            "FLOAT {floats:?}: got ({got_min:?}, {got_max:?})"
        );
    }
}

#[test]
fn dict_chunk_stats_ipv4_unsigned() {
    use crate::parquet_write::IPv4;
    // IPs straddling the i32 sign bit. Signed ordering would sort the high IP
    // (stored as a negative i32) below the low one and emit bounds that
    // unsigned-comparing readers prune against. The IPv4 dict path must use
    // unsigned ordering, so high becomes max, low becomes min.
    let low = 0x0100_0000_i32; // 1.0.0.0
    let mid = 0x4000_0000_i32; // 64.0.0.0
    let high = 0xC800_0000_u32 as i32; // 200.0.0.0 (negative i32)
    let data: Vec<i32> = vec![low, 0 /* IPv4 null sentinel */, high, mid];
    let col = make_column_with_top("col", ColumnTypeTag::IPv4, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::IPv4);
    let pages =
        encode_int_nullable::<IPv4, i32, true>(&[col], 0, data.len(), &pt, write_options(), None)
            .expect("encode");

    let (min, max) = page_i32_min_max(data_pages(&pages)[0]);
    assert_eq!(min, low, "unsigned min must be the smallest IP");
    assert_eq!(
        max, high,
        "unsigned max must be the sign-straddling high IP"
    );
    assert!(
        min > 0 && max < 0,
        "low IP is positive i32, high IP negative"
    );
}

#[test]
fn dict_chunk_stats_decimal64() {
    let parts: Vec<Vec<Decimal64>> = vec![
        (1..=10).map(|i| Decimal64(i * 100)).collect(),
        (100..=110).map(|i| Decimal64(i * 100)).collect(),
    ];
    let (pt, ct) = decimal_primitive_type(18, 3);
    let columns: Vec<Column> = parts
        .iter()
        .map(|d| {
            Column::from_raw_data(
                0,
                "col",
                ct.code(),
                0,
                d.len(),
                d.as_ptr() as *const u8,
                d.len() * std::mem::size_of::<Decimal64>(),
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
                false,
                false,
                0,
            )
            .unwrap()
        })
        .collect();
    let pages =
        encode_decimal::<Decimal64>(&columns, 0, 11, &pt, write_options(), None).expect("encode");

    let datas = data_pages(&pages);
    assert_eq!(datas.len(), 1);
    let read_stats = |page: &parquet2::page::DataPage| -> (Vec<u8>, Vec<u8>) {
        let arc = page.statistics().expect("present").expect("ok");
        let stats = arc
            .as_any()
            .downcast_ref::<FixedLenStatistics>()
            .expect("FixedLenStatistics");
        (
            stats.min_value.clone().expect("min"),
            stats.max_value.clone().expect("max"),
        )
    };
    let (min, max) = read_stats(datas[0]);
    assert_eq!(min, 100i64.to_be_bytes());
    assert_eq!(max, 11_000i64.to_be_bytes());
}

#[test]
fn dict_chunk_stats_varchar() {
    let strings1: Vec<&[u8]> = vec![b"alpha", b"beta", b"gamma"];
    let strings2: Vec<&[u8]> = vec![b"xenon", b"yankee", b"zulu"];

    let aux1: Vec<[u8; 16]> = strings1
        .iter()
        .map(|s| make_varchar_aux_inlined_test(s))
        .collect();
    let aux2: Vec<[u8; 16]> = strings2
        .iter()
        .map(|s| make_varchar_aux_inlined_test(s))
        .collect();
    let data: Vec<u8> = vec![];
    let col1 = build_varchar_column(&aux1, &data);
    let col2 = build_varchar_column(&aux2, &data);

    let pt = primitive_type_for(ColumnTypeTag::Varchar);
    let (pages, _) =
        encode_varchar(&[col1, col2], 0, 3, &pt, write_options(), None, true).expect("encode");
    let datas = data_pages(&pages);
    assert_eq!(datas.len(), 1);

    let read_stats = |page: &parquet2::page::DataPage| -> (Vec<u8>, Vec<u8>) {
        let arc = page.statistics().expect("present").expect("ok");
        let stats = arc
            .as_any()
            .downcast_ref::<BinaryStatistics>()
            .expect("BinaryStatistics");
        (
            stats.min_value.clone().expect("min"),
            stats.max_value.clone().expect("max"),
        )
    };
    let (min, max) = read_stats(datas[0]);
    assert_eq!(&min, b"alpha");
    assert_eq!(&max, b"zulu");
}

#[test]
fn dict_chunk_null_counts() {
    let parts: Vec<Vec<i32>> = vec![
        vec![1, 2, 3, 4, 5],
        vec![1, i32::MIN, 2, i32::MIN, 3],
        vec![i32::MIN, i32::MIN, i32::MIN, 1, 2],
        vec![1, 2, 3, 4, i32::MIN],
    ];
    let columns: Vec<Column> = parts
        .iter()
        .map(|d| make_column_with_top("col", ColumnTypeTag::Int, d, 0, 0))
        .collect();
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let pages =
        encode_simd::<i32, false>(&columns, 0, 5, &pt, write_options(), None).expect("encode");

    let datas = data_pages(&pages);
    assert_eq!(datas.len(), 1);
    let h = page_v2_header(datas[0]);
    assert_eq!(h.num_nulls, 6);
}

#[test]
fn dict_exactly_one_dict_page() {
    let parts: Vec<Vec<i32>> = vec![vec![1, 2], vec![3, 4], vec![5, 6]];
    let columns: Vec<Column> = parts
        .iter()
        .map(|d| make_column_with_top("col", ColumnTypeTag::Int, d, 0, 0))
        .collect();
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let pages =
        encode_simd::<i32, false>(&columns, 0, 2, &pt, write_options(), None).expect("encode");
    assert_eq!(pages.len(), 2);
    assert!(matches!(pages[0], Page::Dict(_)));
    assert!(matches!(pages[1], Page::Data(_)));
}

#[test]
fn dict_bloom_hashes_from_all_partitions() {
    let parts: Vec<Vec<i32>> = vec![vec![10, 20], vec![30, 40], vec![50, 60]];
    let columns: Vec<Column> = parts
        .iter()
        .map(|d| make_column_with_top("col", ColumnTypeTag::Int, d, 0, 0))
        .collect();
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let bloom = Arc::new(Mutex::new(BloomFilterBuilder::new()));
    let _ = encode_simd::<i32, false>(&columns, 0, 2, &pt, write_options(), Some(bloom.clone()))
        .expect("encode");

    let set = bloom.lock().expect("lock");
    assert_eq!(set.len(), 6);
}

#[test]
fn dict_int_round_trip() {
    let data: Vec<i32> = vec![1, 2, 3, 1, 2, 3, i32::MIN, 1];
    let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let pages = encode_simd::<i32, false>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    assert!(matches!(pages[0], Page::Dict(_)));
    let datas = data_pages(&pages);
    assert_eq!(datas.len(), 1);
    let h = page_v2_header(datas[0]);
    assert_eq!(h.num_values, 8);
    assert_eq!(h.num_nulls, 1);
}

#[test]
fn dict_long_round_trip() {
    let data: Vec<i64> = vec![100, 200, 100, 300, 200];
    let col = make_column_with_top("col", ColumnTypeTag::Long, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Long);
    let pages = encode_simd::<i64, false>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts.len(), 1);
    assert_eq!(dicts[0].num_values, 3);
    assert_eq!(dicts[0].buffer.len(), 24);
}

#[test]
fn dict_double_round_trip() {
    let data: Vec<f64> = vec![1.5, 2.5, 1.5, 3.5, 2.5];
    let col = make_column_with_top("col", ColumnTypeTag::Double, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Double);
    let pages = encode_simd::<f64, false>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts.len(), 1);
    assert_eq!(dicts[0].num_values, 3);
}

#[test]
fn dict_byte_notnull_round_trip() {
    let data: Vec<i8> = vec![1, 2, 3, 1, 2, 3];
    let col = make_column_with_top("col", ColumnTypeTag::Byte, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Byte);
    let pages =
        encode_int_notnull::<i8, i32, false>(&[col], 0, data.len(), &pt, write_options(), None)
            .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts.len(), 1);
    assert_eq!(dicts[0].num_values, 3);
    let datas = data_pages(&pages);
    let h = page_v2_header(datas[0]);
    assert_eq!(h.num_values, 6);
    assert_eq!(h.num_nulls, 0);
}

#[test]
fn dict_byte_notnull_with_column_top() {
    let data: Vec<i8> = vec![5, 6, 7];
    let col = make_column_with_top("col", ColumnTypeTag::Byte, &data, 4, 0);
    let pt = primitive_type_for(ColumnTypeTag::Byte);
    let pages = encode_int_notnull::<i8, i32, false>(&[col], 0, 7, &pt, write_options(), None)
        .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts.len(), 1);
    assert_eq!(dicts[0].num_values, 4);
    let datas = data_pages(&pages);
    let h = page_v2_header(datas[0]);
    assert_eq!(h.num_values, 7);
    assert_eq!(h.num_nulls, 0);
}

#[test]
fn dict_byte_notnull_null_in_slice_errors() {
    let data: Vec<i8> = vec![i8::MIN, i8::MAX, 0];
    let col = make_column_with_top("col", ColumnTypeTag::Byte, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Byte);
    let pages =
        encode_int_notnull::<i8, i32, false>(&[col], 0, data.len(), &pt, write_options(), None)
            .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts[0].num_values, 3);
}

#[test]
fn dict_decimal8_round_trip() {
    let data: Vec<Decimal8> = vec![Decimal8(1), Decimal8(2), Decimal8(1), Decimal8(3)];
    let (pt, ct) = decimal_primitive_type(2, 0);
    let col = build_decimal_column::<Decimal8>(&data, ct);
    let pages = encode_decimal::<Decimal8>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts[0].num_values, 3);
}

#[test]
fn dict_decimal16_round_trip() {
    let data: Vec<Decimal16> = vec![Decimal16(10), Decimal16(20), Decimal16(10)];
    let (pt, ct) = decimal_primitive_type(4, 1);
    let col = build_decimal_column::<Decimal16>(&data, ct);
    let pages = encode_decimal::<Decimal16>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    assert_eq!(dict_pages(&pages)[0].num_values, 2);
}

#[test]
fn dict_decimal32_round_trip() {
    let data: Vec<Decimal32> = vec![Decimal32(100), Decimal32(200), Decimal32(100)];
    let (pt, ct) = decimal_primitive_type(9, 2);
    let col = build_decimal_column::<Decimal32>(&data, ct);
    let pages = encode_decimal::<Decimal32>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    assert_eq!(dict_pages(&pages)[0].num_values, 2);
}

#[test]
fn dict_decimal128_round_trip() {
    let data: Vec<Decimal128> = vec![Decimal128(1, 0), Decimal128(2, 0), Decimal128(1, 0)];
    let (pt, ct) = decimal_primitive_type(30, 4);
    let col = build_decimal_column::<Decimal128>(&data, ct);
    let pages = encode_decimal::<Decimal128>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    assert_eq!(dict_pages(&pages)[0].num_values, 2);
}

#[test]
fn dict_decimal256_round_trip() {
    let data: Vec<Decimal256> = vec![
        Decimal256(1, 0, 0, 0),
        Decimal256(2, 0, 0, 0),
        Decimal256(1, 0, 0, 0),
    ];
    let (pt, ct) = decimal_primitive_type(60, 6);
    let col = build_decimal_column::<Decimal256>(&data, ct);
    let pages = encode_decimal::<Decimal256>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    assert_eq!(dict_pages(&pages)[0].num_values, 2);
}

#[test]
fn dict_long128_round_trip() {
    let data: Vec<[u8; 16]> = (1u128..=4u128).map(|v| v.to_le_bytes()).collect();
    let col = make_column_with_top("col", ColumnTypeTag::Long128, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Long128);
    let pages =
        encode_fixed_len_bytes::<16>(&[col], 0, data.len(), &pt, write_options(), false, None)
            .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts[0].num_values, 4);
    assert_eq!(dicts[0].buffer.len(), 4 * 16);
}

#[test]
fn dict_uuid_reverse_byte_order() {
    let data: Vec<[u8; 16]> = vec![1u128.to_le_bytes(), 2u128.to_le_bytes()];
    let col = make_column_with_top("col", ColumnTypeTag::Uuid, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Uuid);
    let pages =
        encode_fixed_len_bytes::<16>(&[col], 0, data.len(), &pt, write_options(), true, None)
            .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts[0].num_values, 2);
    let mut expected_first = 1u128.to_le_bytes();
    expected_first.reverse();
    assert_eq!(&dicts[0].buffer[..16], &expected_first[..]);
}

#[test]
fn dict_empty_input_yields_empty_dict() {
    let data: Vec<i32> = vec![];
    let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let pages =
        encode_simd::<i32, false>(&[col], 0, 0, &pt, write_options(), None).expect("encode");
    assert!(pages.is_empty());
}

#[test]
fn dict_single_value_partition() {
    let data: Vec<i32> = vec![42, 42, 42, 42];
    let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let pages = encode_simd::<i32, false>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts[0].num_values, 1);
    let (min, max) = page_i32_min_max(data_pages(&pages)[0]);
    assert_eq!((min, max), (42, 42));
}

#[test]
fn dict_splits_data_pages_by_data_page_size_with_exact_per_page_stats() {
    let data: Vec<i32> = (0..200).collect();
    let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Int);
    // 200 distinct keys => 8 bits/key + 1 def bit => 200 rows ~ 225 B encoded.
    // With data_page_size = Some(64), splits into multiple pages with exact per-page min/max!
    let opts = WriteOptions { data_page_size: Some(64), ..write_options() };
    let pages = encode_simd::<i32, false>(&[col], 0, data.len(), &pt, opts, None).expect("encode");

    assert_eq!(dict_pages(&pages).len(), 1);
    assert_eq!(dict_pages(&pages)[0].num_values, 200);
    let datas = data_pages(&pages);
    assert!(datas.len() >= 3, "expected >= 3 pages, got {}", datas.len());
    let mut offset = 0i32;
    for page in datas {
        let n = page_v2_header(page).num_values;
        assert!(n > 0);
        assert_eq!(page_i32_min_max(page), (offset, offset + n - 1));
        offset += n;
    }
    assert_eq!(offset, 200);
}

#[test]
fn dict_all_nulls_partition() {
    let data: Vec<i32> = vec![i32::MIN; 10];
    let col = make_column_with_top("col", ColumnTypeTag::Int, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Int);
    let pages = encode_simd::<i32, false>(&[col], 0, data.len(), &pt, write_options(), None)
        .expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts[0].num_values, 0);
    let datas = data_pages(&pages);
    let h = page_v2_header(datas[0]);
    assert_eq!(h.num_nulls, 10);
}

#[test]
fn string_and_symbol_lone_utf16_surrogates_replaced_with_fffd() {
    use crate::parquet_write::encoders::{delta_length_array, plain, symbol};

    let samples: [&[u16]; 4] = [
        &[0xD800],                           // lone high surrogate
        &[0xDC00],                           // lone low surrogate
        &[0xDC00, 0xD800],                   // reversed surrogate pair
        &[b'a' as u16, 0xD800, b'b' as u16], // surrogate embedded in ASCII
    ];
    let expected: [&str; 4] = ["\u{FFFD}", "\u{FFFD}", "\u{FFFD}\u{FFFD}", "a\u{FFFD}b"];

    let mut data = Vec::new();
    let mut offsets: Vec<i64> = Vec::new();
    for s in samples {
        offsets.push(data.len() as i64);
        data.extend_from_slice(&(s.len() as i32).to_le_bytes());
        for &u in s {
            data.extend_from_slice(&u.to_le_bytes());
        }
    }
    let str_col = Column::from_raw_data(
        0,
        "col",
        ColumnTypeTag::String.into_type().code(),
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
    let pt = primitive_type_for(ColumnTypeTag::String);

    // 1. STRING with RLE_DICTIONARY
    let dict_pages_out = encode_string(&[str_col], 0, offsets.len(), &pt, write_options(), None)
        .expect("RLE_DICTIONARY must replace lone UTF-16 surrogates with U+FFFD");
    let dicts = dict_pages(&dict_pages_out);
    assert_eq!(dicts.len(), 1);
    // Note: samples[0] (0xD800) and samples[1] (0xDC00) have distinct raw UTF-16 slices so
    // each gets its own dictionary entry containing U+FFFD.
    let mut pos = 0usize;
    let mut dict_entries = Vec::new();
    while pos < dicts[0].buffer.len() {
        let len = u32::from_le_bytes(dicts[0].buffer[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        dict_entries.push(std::str::from_utf8(&dicts[0].buffer[pos..pos + len]).unwrap());
        pos += len;
    }
    assert_eq!(dict_entries, expected);

    // 2. STRING with PLAIN
    let plain_pages =
        plain::encode_string(&[str_col], 0, offsets.len(), &pt, write_options(), None)
            .expect("PLAIN must replace lone UTF-16 surrogates with U+FFFD");
    assert_eq!(plain_pages.len(), 1);
    let plain_dp = data_pages(&plain_pages)[0];
    let plain_hdr = page_v2_header(plain_dp);
    let vals_buf = &plain_dp.buffer[plain_hdr.definition_levels_byte_length as usize..];
    let mut p = 0usize;
    let mut plain_entries = Vec::new();
    while p < vals_buf.len() {
        let len = u32::from_le_bytes(vals_buf[p..p + 4].try_into().unwrap()) as usize;
        p += 4;
        plain_entries.push(std::str::from_utf8(&vals_buf[p..p + len]).unwrap());
        p += len;
    }
    assert_eq!(plain_entries, expected);

    // 3. STRING with DELTA_LENGTH_BYTE_ARRAY
    let dlba_pages =
        delta_length_array::encode_string(&[str_col], 0, offsets.len(), &pt, write_options(), None)
            .expect("DELTA_LENGTH_BYTE_ARRAY must replace lone UTF-16 surrogates with U+FFFD");
    assert_eq!(dlba_pages.len(), 1);
    let dlba_dp = data_pages(&dlba_pages)[0];
    let expected_concat: String = expected.concat();
    assert!(dlba_dp
        .buffer
        .windows(expected_concat.len())
        .any(|w| w == expected_concat.as_bytes()));

    // 4. SYMBOL with RLE_DICTIONARY
    let mut sym_chars = Vec::new();
    let mut sym_offsets: Vec<u64> = Vec::new();
    for s in samples {
        sym_offsets.push(sym_chars.len() as u64);
        sym_chars.extend_from_slice(&(s.len() as i32).to_le_bytes());
        for &u in s {
            sym_chars.extend_from_slice(&u.to_le_bytes());
        }
    }
    let sym_keys: Vec<i32> = (0..samples.len() as i32).collect();
    let sym_col = Column::from_raw_data(
        1,
        "sym",
        ColumnTypeTag::Symbol.into_type().code(),
        0,
        sym_keys.len(),
        sym_keys.as_ptr() as *const u8,
        sym_keys.len() * std::mem::size_of::<i32>(),
        sym_chars.as_ptr(),
        sym_chars.len(),
        sym_offsets.as_ptr(),
        sym_offsets.len(),
        false,
        false,
        0,
    )
    .unwrap();
    let sym_pt = primitive_type_for(ColumnTypeTag::Symbol);
    let sym_pages = symbol::encode(
        &[sym_col],
        0,
        sym_keys.len(),
        &sym_pt,
        write_options(),
        None,
    )
    .expect("SYMBOL must replace lone UTF-16 surrogates with U+FFFD");
    let sym_dicts = dict_pages(&sym_pages);
    assert_eq!(sym_dicts.len(), 1);
    let mut sp = 0usize;
    let mut sym_entries = Vec::new();
    while sp < sym_dicts[0].buffer.len() {
        let len = u32::from_le_bytes(sym_dicts[0].buffer[sp..sp + 4].try_into().unwrap()) as usize;
        sp += 4;
        sym_entries.push(std::str::from_utf8(&sym_dicts[0].buffer[sp..sp + len]).unwrap());
        sp += len;
    }
    assert_eq!(sym_entries, expected);
}

#[test]
fn dict_varchar_corrupt_offset_errors() {
    let aux = vec![make_varchar_aux_split_test(b"hello world!!", 1_000_000)];
    let data: Vec<u8> = vec![];
    let col = build_varchar_column(&aux, &data);
    let pt = primitive_type_for(ColumnTypeTag::Varchar);
    let result = encode_varchar(&[col], 0, aux.len(), &pt, write_options(), None, true);
    assert!(result.is_err());
}

#[test]
fn dict_byte_slice_dict_buffer_layout() {
    let mut data = Vec::new();
    let mut offsets = Vec::new();
    for s in [b"abc".as_ref(), b"defgh".as_ref(), b"ij".as_ref()] {
        offsets.push(data.len() as i64);
        data.extend_from_slice(&(s.len() as i64).to_le_bytes());
        data.extend_from_slice(s);
    }
    let col = Column::from_raw_data(
        0,
        "col",
        ColumnTypeTag::Binary.into_type().code(),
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
    let pt = primitive_type_for(ColumnTypeTag::Binary);
    let pages =
        encode_binary(&[col], 0, offsets.len(), &pt, write_options(), None).expect("encode");
    let dicts = dict_pages(&pages);
    assert_eq!(dicts[0].num_values, 3);
    let buf = &dicts[0].buffer;
    assert_eq!(&buf[0..4], &3u32.to_le_bytes());
    assert_eq!(&buf[4..7], b"abc");
    assert_eq!(&buf[7..11], &5u32.to_le_bytes());
    assert_eq!(&buf[11..16], b"defgh");
    assert_eq!(&buf[16..20], &2u32.to_le_bytes());
    assert_eq!(&buf[20..22], b"ij");
}

fn make_varchar_aux_inlined_test(value: &[u8]) -> [u8; 16] {
    assert!(value.len() <= 9);
    let mut entry = [0u8; 16];
    entry[0] = ((value.len() as u8) << 4) | 0b11;
    entry[1..1 + value.len()].copy_from_slice(value);
    entry
}

fn make_varchar_aux_split_test(value: &[u8], offset: usize) -> [u8; 16] {
    assert!(value.len() > 9);
    let mut entry = [0u8; 16];
    let header: u32 = ((value.len() as u32) << 4) | 0b10;
    entry[0..4].copy_from_slice(&header.to_le_bytes());
    entry[4..10].copy_from_slice(&value[..6]);
    entry[10..12].copy_from_slice(&(offset as u16).to_le_bytes());
    entry[12..16].copy_from_slice(&((offset >> 16) as u32).to_le_bytes());
    entry
}

fn build_varchar_column(aux: &[[u8; 16]], data: &[u8]) -> Column {
    Column::from_raw_data(
        0,
        "col",
        ColumnTypeTag::Varchar.into_type().code(),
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
    .unwrap()
}

fn build_decimal_column<T>(data: &[T], ct: ColumnType) -> Column {
    Column::from_raw_data(
        0,
        "col",
        ct.code(),
        0,
        data.len(),
        data.as_ptr() as *const u8,
        std::mem::size_of_val(data),
        std::ptr::null(),
        0,
        std::ptr::null(),
        0,
        false,
        false,
        0,
    )
    .unwrap()
}

fn build_string_column_raw(data: &[u8], offsets: &[i64]) -> Column {
    Column::from_raw_data(
        0,
        "col",
        ColumnTypeTag::String.into_type().code(),
        0,
        offsets.len(),
        data.as_ptr(),
        data.len(),
        offsets.as_ptr() as *const u8,
        std::mem::size_of_val(offsets),
        std::ptr::null(),
        0,
        false,
        false,
        0,
    )
    .unwrap()
}

fn build_binary_column_raw(data: &[u8], offsets: &[i64]) -> Column {
    Column::from_raw_data(
        0,
        "col",
        ColumnTypeTag::Binary.into_type().code(),
        0,
        offsets.len(),
        data.as_ptr(),
        data.len(),
        offsets.as_ptr() as *const u8,
        std::mem::size_of_val(offsets),
        std::ptr::null(),
        0,
        false,
        false,
        0,
    )
    .unwrap()
}

#[test]
fn dict_string_with_null_value() {
    // Layout: one valid UTF-16 string ("hi") followed by an entry whose
    // i32 length header is -1 (the QuestDB null sentinel).
    let mut data: Vec<u8> = Vec::new();
    let mut offsets: Vec<i64> = Vec::new();

    // Row 0: real string "hi"
    offsets.push(data.len() as i64);
    let hi_utf16: Vec<u16> = "hi".encode_utf16().collect();
    data.extend_from_slice(&(hi_utf16.len() as i32).to_le_bytes());
    let bytes: &[u8] = unsafe {
        std::slice::from_raw_parts(
            hi_utf16.as_ptr() as *const u8,
            hi_utf16.len() * std::mem::size_of::<u16>(),
        )
    };
    data.extend_from_slice(bytes);

    // Row 1: null
    offsets.push(data.len() as i64);
    data.extend_from_slice(&(-1i32).to_le_bytes());

    // Row 2: real string "yo"
    offsets.push(data.len() as i64);
    let yo_utf16: Vec<u16> = "yo".encode_utf16().collect();
    data.extend_from_slice(&(yo_utf16.len() as i32).to_le_bytes());
    let bytes: &[u8] = unsafe {
        std::slice::from_raw_parts(
            yo_utf16.as_ptr() as *const u8,
            yo_utf16.len() * std::mem::size_of::<u16>(),
        )
    };
    data.extend_from_slice(bytes);

    let col = build_string_column_raw(&data, &offsets);
    let pt = primitive_type_for(ColumnTypeTag::String);
    let pages =
        encode_string(&[col], 0, offsets.len(), &pt, write_options(), None).expect("encode");

    // 1 dict page (with 2 unique non-null entries) + 1 data page (with 1 null).
    let dicts = dict_pages(&pages);
    assert_eq!(dicts.len(), 1);
    assert_eq!(dicts[0].num_values, 2);
    let datas = data_pages(&pages);
    assert_eq!(datas.len(), 1);
    let h = page_v2_header(datas[0]);
    assert_eq!(h.num_values, 3);
    assert_eq!(h.num_nulls, 1);
}

#[test]
fn dict_binary_corrupt_offset_errors() {
    // Build a Binary entry whose i64 length header decodes to a value
    // larger than the remaining data, exercising the value bounds check.
    let mut data: Vec<u8> = Vec::new();
    data.extend_from_slice(&100i64.to_le_bytes());
    data.extend_from_slice(b"abc"); // only 3 bytes after the header
    let offsets: Vec<i64> = vec![0];

    let col = build_binary_column_raw(&data, &offsets);
    let pt = primitive_type_for(ColumnTypeTag::Binary);
    let err = encode_binary(&[col], 0, offsets.len(), &pt, write_options(), None)
        .expect_err("expected error");
    assert!(
        matches!(
            err.reason(),
            crate::parquet::error::ParquetErrorReason::Layout
        ),
        "expected Layout, got {:?}",
        err.reason()
    );
    assert!(
        err.to_string().contains("invalid offset and length"),
        "got: {err}"
    );
}

#[test]
fn dict_binary_offset_header_out_of_bounds_errors() {
    // The offset points past the buffer; the header read must fail.
    let data: Vec<u8> = vec![0u8; 4];
    let offsets: Vec<i64> = vec![100]; // way out of range

    let col = build_binary_column_raw(&data, &offsets);
    let pt = primitive_type_for(ColumnTypeTag::Binary);
    let err = encode_binary(&[col], 0, offsets.len(), &pt, write_options(), None)
        .expect_err("expected error");
    assert!(
        matches!(
            err.reason(),
            crate::parquet::error::ParquetErrorReason::Layout
        ),
        "expected Layout, got {:?}",
        err.reason()
    );
    assert!(err.to_string().contains("invalid offset"), "got: {err}");
}

#[test]
fn dict_string_offset_out_of_bounds_errors() {
    // Offset past the buffer; the data slice lookup must fail.
    let data: Vec<u8> = vec![0u8; 4];
    let offsets: Vec<i64> = vec![100];

    let col = build_string_column_raw(&data, &offsets);
    let pt = primitive_type_for(ColumnTypeTag::String);
    let err = encode_string(&[col], 0, offsets.len(), &pt, write_options(), None)
        .expect_err("expected error");
    assert!(
        matches!(
            err.reason(),
            crate::parquet::error::ParquetErrorReason::Layout
        ),
        "expected Layout, got {:?}",
        err.reason()
    );
    assert!(err.to_string().contains("out of bounds"), "got: {err}");
}

#[test]
fn dict_string_negative_offset_errors() {
    // A negative i64 offset cannot be a valid index.
    let data: Vec<u8> = vec![0u8; 16];
    let offsets: Vec<i64> = vec![-1];
    let col = build_string_column_raw(&data, &offsets);
    let pt = primitive_type_for(ColumnTypeTag::String);
    let err = encode_string(&[col], 0, offsets.len(), &pt, write_options(), None)
        .expect_err("expected error");
    assert!(
        matches!(
            err.reason(),
            crate::parquet::error::ParquetErrorReason::Layout
        ),
        "expected Layout, got {:?}",
        err.reason()
    );
    assert!(err.to_string().contains("invalid offset"), "got: {err}");
}

// The two tests below call the private `encode_primitive` helper directly so
// the defensive Required+null and Required+missing-default arms can be
// exercised — the public callers (encode_int_notnull) hardcode is_null=false
// and column_top_default=Some(...), so neither arm can be reached from them.

#[test]
fn encode_primitive_required_with_null_in_slice_errors() {
    let data: Vec<i8> = vec![1, 2, i8::MIN, 3];
    let col = make_column_with_top("col", ColumnTypeTag::Byte, &data, 0, 0);
    let pt = primitive_type_for(ColumnTypeTag::Byte);

    let result = encode_primitive::<i8, i32, _, _, false>(
        &[col],
        0,
        data.len(),
        &pt,
        write_options(),
        None,
        Repetition::Required,
        Some(0i32),
        |column| -> ParquetResult<&[i8]> { Ok(unsafe { transmute_slice(column.primary_data) }) },
        |v: i8| v == i8::MIN,
        |v: i8| v as i32,
        None,
    );

    let err = result.expect_err("expected error");
    assert!(
        matches!(err.reason(), ParquetErrorReason::Layout),
        "expected Layout, got {:?}",
        err.reason()
    );
    assert!(
        err.to_string().contains("null value in Required column"),
        "got: {err}"
    );
}

#[test]
fn encode_primitive_required_with_column_top_no_default_errors() {
    // Required + non-zero column_top + None default must error rather than
    // silently emit unknown bytes for the column-top rows.
    let data: Vec<i8> = vec![1, 2, 3];
    let col = make_column_with_top("col", ColumnTypeTag::Byte, &data, 4, 0);
    let pt = primitive_type_for(ColumnTypeTag::Byte);

    let result = encode_primitive::<i8, i32, _, _, false>(
        &[col],
        0,
        7, // 4 column-top rows + 3 data rows
        &pt,
        write_options(),
        None,
        Repetition::Required,
        None, // intentionally missing default
        |column| -> ParquetResult<&[i8]> { Ok(unsafe { transmute_slice(column.primary_data) }) },
        |_v: i8| false,
        |v: i8| v as i32,
        None,
    );

    let err = result.expect_err("expected error");
    assert!(
        matches!(err.reason(), ParquetErrorReason::Layout),
        "expected Layout, got {:?}",
        err.reason()
    );
    assert!(
        err.to_string()
            .contains("Required column has column top but no default"),
        "got: {err}"
    );
}

#[test]
fn dict_global_uniqueness_string() {
    // Two partitions with overlapping UTF-16 string values.
    // Partition 0: ["aa", "bb", "cc"]
    // Partition 1: ["bb", "cc", "dd"]
    // Global dictionary should contain 4 unique entries: aa, bb, cc, dd.
    fn build_string_data(values: &[&str]) -> (Vec<u8>, Vec<i64>) {
        let mut data = Vec::new();
        let mut offsets = Vec::new();
        for s in values {
            offsets.push(data.len() as i64);
            let utf16: Vec<u16> = s.encode_utf16().collect();
            data.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
            let bytes: &[u8] = unsafe {
                std::slice::from_raw_parts(
                    utf16.as_ptr() as *const u8,
                    utf16.len() * std::mem::size_of::<u16>(),
                )
            };
            data.extend_from_slice(bytes);
        }
        (data, offsets)
    }

    let (data0, offsets0) = build_string_data(&["aa", "bb", "cc"]);
    let (data1, offsets1) = build_string_data(&["bb", "cc", "dd"]);

    let col0 = build_string_column_raw(&data0, &offsets0);
    let col1 = build_string_column_raw(&data1, &offsets1);

    let pt = primitive_type_for(ColumnTypeTag::String);
    let pages = encode_string(&[col0, col1], 0, 3, &pt, write_options(), None).expect("encode");

    let dicts = dict_pages(&pages);
    assert_eq!(dicts.len(), 1);
    assert_eq!(dicts[0].num_values, 4);
}

#[test]
fn dict_global_uniqueness_binary() {
    // Two partitions with overlapping binary values.
    // Partition 0: [b"abc", b"def"]
    // Partition 1: [b"def", b"ghi"]
    // Global dictionary should contain 3 unique entries.
    fn build_binary_data(values: &[&[u8]]) -> (Vec<u8>, Vec<i64>) {
        let mut data = Vec::new();
        let mut offsets = Vec::new();
        for s in values {
            offsets.push(data.len() as i64);
            data.extend_from_slice(&(s.len() as i64).to_le_bytes());
            data.extend_from_slice(s);
        }
        (data, offsets)
    }

    let (data0, offsets0) = build_binary_data(&[b"abc", b"def"]);
    let (data1, offsets1) = build_binary_data(&[b"def", b"ghi"]);

    let col0 = build_binary_column_raw(&data0, &offsets0);
    let col1 = build_binary_column_raw(&data1, &offsets1);

    let pt = primitive_type_for(ColumnTypeTag::Binary);
    let pages = encode_binary(&[col0, col1], 0, 2, &pt, write_options(), None).expect("encode");

    let dicts = dict_pages(&pages);
    assert_eq!(dicts.len(), 1);
    assert_eq!(dicts[0].num_values, 3);
}

#[test]
fn dict_simd_kernels_handle_all_lengths_and_boundaries() {
    // Verify ExtractValidityFromKeys and CompactNonNullKeys at every SIMD boundary
    for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 130] {
        let row_keys: Vec<u32> = (0..len)
            .map(|i| {
                if i % 3 == 0 {
                    NULL_KEY
                } else {
                    (i % 19) as u32
                }
            })
            .collect();
        let expected_nulls = row_keys.iter().filter(|&&k| k == NULL_KEY).count();
        let expected_non_null: Vec<u32> = row_keys
            .iter()
            .copied()
            .filter(|&k| k != NULL_KEY)
            .collect();

        let mut bits = vec![0u8; len.div_ceil(8)];
        let nulls = simd_extract_validity(&row_keys, &mut bits);
        assert_eq!(nulls, expected_nulls, "len={len}");
        for (i, &k) in row_keys.iter().enumerate() {
            let bit = (bits[i / 8] >> (i % 8)) & 1 != 0;
            assert_eq!(bit, k != NULL_KEY, "bit mismatch at i={i} len={len}");
        }

        let mut compacted = vec![0u32; expected_non_null.len()];
        simd_compact_non_null_keys(&row_keys, &mut compacted);
        assert_eq!(compacted, expected_non_null, "compacted mismatch len={len}");

        // Verify CompactNonNullKeys (compress_u32_64) matches across every supported SIMD tier.
        for &isa in crate::kernel::simd::Isa::ALL {
            if let Ok(tier) = crate::kernel::simd::Tier::new(isa) {
                let mut tier_out = vec![0u32; expected_non_null.len()];
                let written = crate::kernel::simd::dispatch(
                    tier,
                    CompactNonNullKeys { row_keys: &row_keys, out_keys: &mut tier_out },
                );
                assert_eq!(written, expected_non_null.len(), "len={len} tier={tier:?}");
                assert_eq!(tier_out, expected_non_null, "len={len} tier={tier:?}");
            }
        }
    }

    // Verify uniform_bit_run_len across 1-, 2-, 4-, 8-byte widths and SIMD boundaries
    // (runs < MIN_SIMD_RUN_TRIGGER intentionally return 1; runs >= 4 return exact length).
    for run in [1usize, 3, 4, 7, 8, 15, 16, 31, 32, 63, 64, 65, 130] {
        let expected = if run >= MIN_SIMD_RUN_TRIGGER { run } else { 1 };

        let mut v8 = vec![42u8; run + 5];
        v8[run] = 99;
        assert_eq!(uniform_bit_run_len(&v8), expected, "u8 run={run}");

        let mut v16 = vec![1234u16; run + 5];
        v16[run] = 5678;
        assert_eq!(uniform_bit_run_len(&v16), expected, "u16 run={run}");

        let mut v32 = vec![0xDEAD_BEEFu32; run + 5];
        v32[run] = 0xCAFE_BABE;
        assert_eq!(uniform_bit_run_len(&v32), expected, "u32 run={run}");

        let mut v64 = vec![0x0123_4567_89AB_CDEFu64; run + 5];
        v64[run] = 0xFEDC_BA98_7654_3210;
        assert_eq!(uniform_bit_run_len(&v64), expected, "u64 run={run}");
    }

    // Float bit equality: -0.0 and +0.0 must break a run so sign bits are preserved!
    let zeros = [-0.0f64, -0.0f64, -0.0f64, -0.0f64, 0.0f64, 0.0f64];
    assert_eq!(uniform_bit_run_len(&zeros), 4);
}

#[test]
fn dict_multipage_all_fixed_and_varlen_types_exact_per_page_stats() {
    use crate::parquet_write::decimal::{Decimal128, Decimal32, Decimal8};

    // 1. IPv4 unsigned min/max across multiple pages (u32::MAX > 100 in unsigned order, despite i32::from(-1) < 100!)
    let ips: Vec<u32> = (0..256)
        .map(|i| {
            if i < 128 {
                10 + i
            } else {
                u32::MAX - (i - 128)
            }
        })
        .collect();
    let col_ip = Column::from_raw_data(
        0,
        "ip",
        ColumnTypeTag::IPv4.into_type().code(),
        0,
        ips.len(),
        ips.as_ptr() as *const u8,
        ips.len() * 4,
        std::ptr::null(),
        0,
        std::ptr::null(),
        0,
        false,
        false,
        0,
    )
    .unwrap();
    let pt_ip = primitive_type_for(ColumnTypeTag::IPv4);
    let opts64 = WriteOptions { data_page_size: Some(64), ..write_options() };
    let pages_ip = encode_int_nullable::<crate::parquet_write::IPv4, i32, true>(
        &[col_ip],
        0,
        ips.len(),
        &pt_ip,
        opts64,
        None,
    )
    .expect("ipv4");
    assert_eq!(dict_pages(&pages_ip).len(), 1);
    let ip_datas = data_pages(&pages_ip);
    assert!(
        ip_datas.len() >= 4,
        "expected >= 4 IPv4 pages, got {}",
        ip_datas.len()
    );
    let first_n = page_v2_header(ip_datas[0]).num_values as u32;
    assert!(first_n < 128);
    assert_eq!(
        page_i32_min_max(ip_datas[0]),
        (10, (10 + first_n - 1) as i32)
    );
    let last_page = ip_datas.last().unwrap();
    let last_n = page_v2_header(last_page).num_values as u32;
    assert!(last_n < 128);
    let last_min = (u32::MAX - 127) as i32;
    let last_max = (u32::MAX - (128 - last_n)) as i32;
    assert_eq!(page_i32_min_max(last_page), (last_min, last_max));

    // 2. Decimal8, Decimal32, Decimal128 multi-page dictionary encoding (data_page_size = 12 bytes)
    let d8: Vec<Decimal8> = (0..120).map(|i| Decimal8((i % 5) as i8)).collect();
    let ct8 = ColumnType::new_decimal(2, 0).expect("d8");
    let col_d8 = build_decimal_column(&d8, ct8);
    let pt_d8 = match column_type_to_parquet_type(0, "d8", ct8, false, false).unwrap() {
        ParquetType::PrimitiveType(pt) => pt,
        _ => panic!("expected primitive"),
    };
    let pages_d8 = encode_decimal::<Decimal8>(
        &[col_d8],
        0,
        d8.len(),
        &pt_d8,
        WriteOptions { data_page_size: Some(12), ..write_options() },
        None,
    )
    .expect("d8");
    assert_eq!(dict_pages(&pages_d8).len(), 1);
    assert_eq!(dict_pages(&pages_d8)[0].num_values, 5);
    assert!(data_pages(&pages_d8).len() >= 2);

    let d32: Vec<Decimal32> = (0..120).map(|i| Decimal32(i % 7)).collect();
    let ct32 = ColumnType::new_decimal(9, 2).expect("d32");
    let col_d32 = build_decimal_column(&d32, ct32);
    let pt_d32 = match column_type_to_parquet_type(0, "d32", ct32, false, false).unwrap() {
        ParquetType::PrimitiveType(pt) => pt,
        _ => panic!("expected primitive"),
    };
    let pages_d32 = encode_decimal::<Decimal32>(
        &[col_d32],
        0,
        d32.len(),
        &pt_d32,
        WriteOptions { data_page_size: Some(12), ..write_options() },
        None,
    )
    .expect("d32");
    assert_eq!(dict_pages(&pages_d32).len(), 1);
    assert!(data_pages(&pages_d32).len() >= 2);

    let d128: Vec<Decimal128> = (0..120).map(|i| Decimal128(0, (i % 4) as u64)).collect();
    let ct128 = ColumnType::new_decimal(30, 4).expect("d128");
    let col_d128 = build_decimal_column(&d128, ct128);
    let pt_d128 = match column_type_to_parquet_type(0, "d128", ct128, false, false).unwrap() {
        ParquetType::PrimitiveType(pt) => pt,
        _ => panic!("expected primitive"),
    };
    let pages_d128 = encode_decimal::<Decimal128>(
        &[col_d128],
        0,
        d128.len(),
        &pt_d128,
        WriteOptions { data_page_size: Some(12), ..write_options() },
        None,
    )
    .expect("d128");
    assert_eq!(dict_pages(&pages_d128).len(), 1);
    assert!(data_pages(&pages_d128).len() >= 2);

    // 3. UUID multi-page dictionary encoding with column_top = 4
    let uuids: Vec<[u8; 16]> = (0..120)
        .map(|i| ((i % 6) as u128 + 1).to_le_bytes())
        .collect();
    let col_uuid = make_column_with_top("u", ColumnTypeTag::Uuid, &uuids, 4, 0);
    let pt_uuid = primitive_type_for(ColumnTypeTag::Uuid);
    let pages_uuid = encode_fixed_len_bytes::<16>(
        &[col_uuid],
        0,
        124,
        &pt_uuid,
        WriteOptions { data_page_size: Some(12), ..write_options() },
        true,
        None,
    )
    .expect("uuid");
    assert_eq!(dict_pages(&pages_uuid).len(), 1);
    assert_eq!(dict_pages(&pages_uuid)[0].num_values, 6);
    let uuid_datas = data_pages(&pages_uuid);
    assert!(uuid_datas.len() >= 2);
    assert_eq!(page_v2_header(uuid_datas[0]).num_nulls, 4);
    assert_eq!(page_v2_header(uuid_datas[1]).num_nulls, 0);
}

#[test]
fn dict_large_dictionary_above_65k_seen_bitmap_fallback_exact_per_page_stats() {
    // 70_000 distinct entries (> MAX_DICT_STATS_BITMAP_KEYS = 65_536) forces the `seen == None`
    // fallback in per-page stats across primitive, decimal, and varlen multi-page RleDictionary.
    const N: usize = 70_000;
    const NULL_STRIDE: usize = 10_000;

    // 1. Primitive i32: 70_000 rows across 4 default dict pages (20k, 20k, 20k, 10k) with periodic NULLs.
    let ints: Vec<i32> = (0..N)
        .map(|i| {
            if i % NULL_STRIDE == 0 {
                i32::MIN
            } else {
                i as i32
            }
        })
        .collect();
    let col_int = make_column_with_top("i", ColumnTypeTag::Int, &ints, 0, 0);
    let pt_int = primitive_type_for(ColumnTypeTag::Int);
    let pages_int =
        encode_simd::<i32, true>(&[col_int], 0, N, &pt_int, write_options(), None).expect("int");
    assert_eq!(dict_pages(&pages_int).len(), 1);
    assert_eq!(
        dict_pages(&pages_int)[0].num_values as usize,
        N - N.div_ceil(NULL_STRIDE)
    );
    let int_datas = data_pages(&pages_int);
    assert_eq!(int_datas.len(), 4);
    let mut row_off = 0usize;
    for page in &int_datas {
        let hdr = page_v2_header(page);
        let n = hdr.num_values as usize;
        let expected_slice = &ints[row_off..row_off + n];
        let expected_nulls = expected_slice.iter().filter(|&&v| v == i32::MIN).count();
        let expected_min = expected_slice
            .iter()
            .copied()
            .filter(|&v| v != i32::MIN)
            .min()
            .unwrap();
        let expected_max = expected_slice
            .iter()
            .copied()
            .filter(|&v| v != i32::MIN)
            .max()
            .unwrap();
        assert_eq!(hdr.num_nulls as usize, expected_nulls);
        assert_eq!(page_i32_min_max(page), (expected_min, expected_max));
        row_off += n;
    }
    assert_eq!(row_off, N);

    // 2. Decimal128 (fixed-len 16B): 70_000 distinct values + NULLs across 4 data pages.
    let decs: Vec<Decimal128> = (0..N)
        .map(|i| {
            if i % NULL_STRIDE == 0 {
                Decimal128(i64::MIN, 0)
            } else {
                Decimal128(0, i as u64)
            }
        })
        .collect();
    let (pt_dec, ct_dec) = decimal_primitive_type(30, 2);
    let col_dec = build_decimal_column(&decs, ct_dec);
    let pages_dec = encode_decimal::<Decimal128>(&[col_dec], 0, N, &pt_dec, write_options(), None)
        .expect("dec128");
    assert_eq!(dict_pages(&pages_dec).len(), 1);
    assert_eq!(
        dict_pages(&pages_dec)[0].num_values as usize,
        N - N.div_ceil(NULL_STRIDE)
    );
    let dec_datas = data_pages(&pages_dec);
    assert_eq!(dec_datas.len(), 4);
    row_off = 0;
    for page in &dec_datas {
        let hdr = page_v2_header(page);
        let n = hdr.num_values as usize;
        let expected_nulls = decs[row_off..row_off + n]
            .iter()
            .filter(|v| **v == Decimal128(i64::MIN, 0))
            .count();
        let expected_min = (row_off..row_off + n)
            .find(|&i| i % NULL_STRIDE != 0)
            .unwrap() as u128;
        let expected_max = (row_off..row_off + n)
            .rev()
            .find(|&i| i % NULL_STRIDE != 0)
            .unwrap() as u128;
        assert_eq!(hdr.num_nulls as usize, expected_nulls);
        let stats_arc = page.statistics().expect("stats").expect("deser");
        let stats = stats_arc
            .as_any()
            .downcast_ref::<FixedLenStatistics>()
            .expect("FixedLenStatistics");
        assert_eq!(
            stats.min_value.as_deref(),
            Some(expected_min.to_be_bytes().as_slice())
        );
        assert_eq!(
            stats.max_value.as_deref(),
            Some(expected_max.to_be_bytes().as_slice())
        );
        row_off += n;
    }
    assert_eq!(row_off, N);

    // 3. Binary (varlen): 70_000 distinct 8-byte big-endian entries + NULLs across 4 data pages.
    let mut bin_data = Vec::with_capacity(N * 16);
    let mut bin_offsets = Vec::with_capacity(N + 1);
    for i in 0..N {
        bin_offsets.push(bin_data.len() as i64);
        if i % NULL_STRIDE == 0 {
            bin_data.extend_from_slice(&(-1i64).to_le_bytes());
        } else {
            bin_data.extend_from_slice(&8i64.to_le_bytes());
            bin_data.extend_from_slice(&(i as u64).to_be_bytes());
        }
    }
    bin_offsets.push(bin_data.len() as i64);
    let col_bin = build_binary_column_raw(&bin_data, &bin_offsets);
    let pt_bin = primitive_type_for(ColumnTypeTag::Binary);
    let pages_bin = encode_binary(&[col_bin], 0, N, &pt_bin, write_options(), None).expect("bin");
    assert_eq!(dict_pages(&pages_bin).len(), 1);
    assert_eq!(
        dict_pages(&pages_bin)[0].num_values as usize,
        N - N.div_ceil(NULL_STRIDE)
    );
    let bin_datas = data_pages(&pages_bin);
    assert_eq!(bin_datas.len(), 4);
    row_off = 0;
    for page in &bin_datas {
        let hdr = page_v2_header(page);
        let n = hdr.num_values as usize;
        let expected_nulls = (row_off..row_off + n)
            .filter(|&i| i % NULL_STRIDE == 0)
            .count();
        let expected_min = (row_off..row_off + n)
            .find(|&i| i % NULL_STRIDE != 0)
            .unwrap() as u64;
        let expected_max = (row_off..row_off + n)
            .rev()
            .find(|&i| i % NULL_STRIDE != 0)
            .unwrap() as u64;
        assert_eq!(hdr.num_nulls as usize, expected_nulls);
        let stats_arc = page.statistics().expect("stats").expect("deser");
        let stats = stats_arc
            .as_any()
            .downcast_ref::<BinaryStatistics>()
            .expect("BinaryStatistics");
        assert_eq!(
            stats.min_value.as_deref(),
            Some(expected_min.to_be_bytes().as_slice())
        );
        assert_eq!(
            stats.max_value.as_deref(),
            Some(expected_max.to_be_bytes().as_slice())
        );
        row_off += n;
    }
    assert_eq!(row_off, N);
}

#[test]
fn bloom_normalizes_negative_zero_for_f32_and_f64_in_dict_and_multi_view_plain() {
    use crate::parquet_write::encoders::plain;

    // 1. RleDictionary f32: -0.0 must insert the exact +0.0 Bloom hash, not the -0.0 hash.
    let f32_neg_zero = vec![-0.0f32, -0.0f32, 1.5f32];
    let col_f32 = make_column_with_top("f32_col", ColumnTypeTag::Float, &f32_neg_zero, 0, 0);
    let pt_f32 = primitive_type_for(ColumnTypeTag::Float);
    let bloom_f32 = Arc::new(Mutex::new(BloomFilterBuilder::new()));
    encode_simd::<f32, false>(
        &[col_f32],
        0,
        f32_neg_zero.len(),
        &pt_f32,
        write_options(),
        Some(bloom_f32.clone()),
    )
    .expect("dict f32");
    {
        let hashes = bloom_f32.lock().unwrap();
        assert!(hashes.contains(&hash_native(0.0f32)));
        assert!(!hashes.contains(&hash_native(-0.0f32)));
        assert!(hashes.contains(&hash_native(1.5f32)));
    }

    // 2. RleDictionary f64: -0.0 must insert the exact +0.0 Bloom hash.
    let f64_neg_zero = vec![-0.0f64, 2.25f64, -0.0f64];
    let col_f64 = make_column_with_top("f64_col", ColumnTypeTag::Double, &f64_neg_zero, 0, 0);
    let pt_f64 = primitive_type_for(ColumnTypeTag::Double);
    let bloom_f64 = Arc::new(Mutex::new(BloomFilterBuilder::new()));
    encode_simd::<f64, false>(
        &[col_f64],
        0,
        f64_neg_zero.len(),
        &pt_f64,
        write_options(),
        Some(bloom_f64.clone()),
    )
    .expect("dict f64");
    {
        let hashes = bloom_f64.lock().unwrap();
        assert!(hashes.contains(&hash_native(0.0f64)));
        assert!(!hashes.contains(&hash_native(-0.0f64)));
        assert!(hashes.contains(&hash_native(2.25f64)));
    }

    // 3. Multi-partition Plain (exercises `simd_segments_to_page` multi-view path).
    let p1 = vec![-0.0f64];
    let p2 = vec![3.5f64];
    let c1 = make_column_with_top("f64_col", ColumnTypeTag::Double, &p1, 0, 0);
    let c2 = make_column_with_top("f64_col", ColumnTypeTag::Double, &p2, 0, 0);
    let bloom_plain = Arc::new(Mutex::new(BloomFilterBuilder::new()));
    plain::encode_simd::<f64>(
        &[c1, c2],
        0,
        p2.len(),
        &pt_f64,
        write_options(),
        Some(bloom_plain.clone()),
    )
    .expect("plain multi-view f64");
    {
        let hashes = bloom_plain.lock().unwrap();
        assert!(hashes.contains(&hash_native(0.0f64)));
        assert!(!hashes.contains(&hash_native(-0.0f64)));
        assert!(hashes.contains(&hash_native(3.5f64)));
    }
}
