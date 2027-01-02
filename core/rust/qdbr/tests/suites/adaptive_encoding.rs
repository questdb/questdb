use crate::common;

use std::io::Cursor;
use std::ptr::null;
use std::sync::atomic::AtomicUsize;

use arrow::array::{
    Array, Float32Array, Float64Array, Int32Array, Int64Array, TimestampMicrosecondArray,
};
use parquet2::compression::{CompressionOptions, GzipLevel, ZstdLevel};
use parquet2::encoding::Encoding as Pq2Encoding;
use parquet2::read::read_metadata;
use parquet2::write::Version;
use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG};
use questdbr::allocator::{Accounts, MemTracking, QdbAllocator};
use questdbr::parquet_read::{DecodeContext, ParquetDecoder, RowGroupBuffers};
use questdbr::parquet_write::schema::{Column, Partition};
use questdbr::parquet_write::ParquetWriter;

use common::encode::read_parquet_batches;

fn pack_config(encoding: i32, compression: i32, level: i32) -> i32 {
    let packed_level = if level >= 0 { (level + 1) as u32 } else { 0u32 };
    ((encoding as u32 & 0xFF)
        | ((compression as u32 & 0xFF) << 8)
        | ((packed_level & 0xFF) << 16)
        | (1u32 << 24)) as i32
}

fn as_bytes<T>(data: &[T]) -> &[u8] {
    unsafe { std::slice::from_raw_parts(data.as_ptr().cast::<u8>(), std::mem::size_of_val(data)) }
}

fn next_u64(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn make_col_raw<T>(
    id: i32,
    name: &'static str,
    col_type: i32,
    column_top: usize,
    data: &[T],
    encoding_config: i32,
) -> Column {
    let bytes = as_bytes(data);
    Column::from_raw_data(
        id,
        name,
        col_type,
        column_top as i64,
        data.len() + column_top,
        bytes.as_ptr(),
        bytes.len(),
        null(),
        0,
        null(),
        0,
        false,
        false,
        encoding_config,
    )
    .expect("Column::from_raw_data")
}

fn make_col<T>(
    id: i32,
    name: &'static str,
    tag: ColumnTypeTag,
    data: &[T],
    encoding_config: i32,
) -> Column {
    make_col_raw(
        id,
        name,
        ColumnType::new(tag, 0).code(),
        0,
        data,
        encoding_config,
    )
}

fn column_encodings(parquet_bytes: &[u8], rg_idx: usize, col_idx: usize) -> Vec<Pq2Encoding> {
    let meta = read_metadata(&mut Cursor::new(parquet_bytes)).expect("read_metadata");
    meta.row_groups[rg_idx].columns()[col_idx]
        .column_chunk()
        .meta_data
        .as_ref()
        .expect("col meta_data")
        .encodings
        .iter()
        .copied()
        .map(|e| Pq2Encoding::try_from(e).expect("valid encoding"))
        .collect()
}

fn has_encoding(parquet_bytes: &[u8], rg_idx: usize, col_idx: usize, target: Pq2Encoding) -> bool {
    column_encodings(parquet_bytes, rg_idx, col_idx).contains(&target)
}

struct TestAlloc {
    _mem_tracking: Box<MemTracking>,
    _tagged_used: Box<AtomicUsize>,
    _accounts: Box<Accounts>,
    allocator: QdbAllocator,
}

impl TestAlloc {
    fn new() -> Self {
        let mem_tracking = Box::new(MemTracking::new());
        let tagged_used = Box::new(AtomicUsize::new(0));
        let accounts = Box::new(Accounts::new(
            &*mem_tracking,
            std::ptr::null(),
            &*tagged_used,
            65,
        ));
        let allocator = accounts.allocator();
        Self {
            _mem_tracking: mem_tracking,
            _tagged_used: tagged_used,
            _accounts: accounts,
            allocator,
        }
    }

    fn allocator(&self) -> QdbAllocator {
        self.allocator.clone()
    }
}

/// Decode a single column from `buf` into target `ColumnType` over row range `[lo, hi)`.
fn decode_col_range(buf: &[u8], target_type: ColumnType, lo: u32, hi: u32) -> Vec<u8> {
    let ta = TestAlloc::new();
    let allocator = ta.allocator();
    let buf_len = buf.len() as u64;
    let mut reader = Cursor::new(buf);
    let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len).expect("read");
    let mut rgb = RowGroupBuffers::new(allocator);
    let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
    decoder
        .decode_row_group(&mut ctx, &mut rgb, &[(0, target_type)], 0, lo, hi)
        .expect("decode_row_group");
    rgb.column_buffers()[0].data_vec.to_vec()
}

fn decode_col_filtered<const FILL_NULLS: bool>(
    buf: &[u8],
    target_type: ColumnType,
    rows_filter: &[i64],
) -> Vec<u8> {
    let ta = TestAlloc::new();
    let allocator = ta.allocator();
    let buf_len = buf.len() as u64;
    let mut reader = Cursor::new(buf);
    let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len).expect("read");
    let mut rgb = RowGroupBuffers::new(allocator);
    let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
    let rg_size = decoder.row_group_sizes[0];
    decoder
        .decode_row_group_filtered::<FILL_NULLS>(
            &mut ctx,
            &mut rgb,
            0,
            &[(0, target_type)],
            0,
            0,
            rg_size,
            rows_filter,
        )
        .expect("decode_row_group_filtered");
    rgb.column_buffers()[0].data_vec.to_vec()
}

#[test]
fn adaptive_selection_matrix_all_types_v1_and_v2() {
    let n = 4_096usize;
    let mut rng = 0x517C_C1B7_2722_0A95u64;

    // Monotonic / smoothly varying integer-family columns -> adaptive DELTA_BINARY_PACKED
    let mono_long: Vec<i64> = (0..n).map(|i| 1_000_000 + i as i64 * 13).collect();
    let mono_ts_us: Vec<i64> = (0..n)
        .map(|i| -500_000_000_000 + i as i64 * 1_000_000) // pre-1970 crossing epoch
        .collect();
    let mono_ts_ns: Vec<i64> = (0..n)
        .map(|i| -1_000_000_000 + i as i64 * 1_000_000)
        .collect();
    let mono_date: Vec<i64> = (0..n).map(|i| i as i64 * 86_400_000).collect();
    let mono_geolong: Vec<i64> = (0..n).map(|i| (1i64 << 40) + i as i64 * 7).collect();
    let mono_int: Vec<i32> = (0..n).map(|i| -10_000 + i as i32 * 3).collect();
    // IPv4 crossing signed i32::MAX -> i32::MIN (0x7FFF_FFFF -> 0x8000_0000)
    let mono_ipv4: Vec<i32> = (0..n)
        .map(|i| (0x7FFF_F800u32.wrapping_add(i as u32)) as i32)
        .collect();
    let mono_geoint: Vec<i32> = (0..n).map(|i| 100_000 + i as i32 * 5).collect();
    let mono_short: Vec<i16> = (0..n).map(|i| (i as i16).wrapping_mul(3)).collect();
    let mono_char: Vec<u16> = (0..n).map(|i| 32 + (i as u16 % 10_000)).collect();
    let mono_geoshort: Vec<i16> = (0..n).map(|i| (i % 30_000) as i16).collect();
    // Smooth walk for Byte / GeoByte: 1-byte native types are stored as 4-byte INT32 in Parquet
    // and have at most 256 distinct values, so M2 raises their adaptive dictionary cap to 256
    // (<= 8-bit keys = 1/4 of raw INT32 storage, unlocking LAYOUT_DICT + DictionaryFilter) on
    // normal row groups (`n = 4_096`). Smaller row groups where distinctness exceeds `total_rows / 4`
    // fall through to `DELTA_BINARY_PACKED` (verified separately below).
    let mut b_acc = 0i8;
    let mono_byte: Vec<i8> = (0..n)
        .map(|i| {
            b_acc = b_acc.wrapping_add(if i % 3 == 0 { 1 } else { 0 });
            b_acc
        })
        .collect();
    let mut gb_acc = 0i8;
    let mono_geobyte: Vec<i8> = (0..n)
        .map(|i| {
            gb_acc = (gb_acc.wrapping_add(if i % 4 == 0 { 1 } else { 0 })) & 0x7F;
            gb_acc
        })
        .collect();

    // High-entropy uniform random integers -> MUST stay PLAIN (not dict, not delta)
    let rand_long: Vec<i64> = (0..n)
        .map(|_| {
            let v = next_u64(&mut rng) as i64;
            if v == i64::MIN {
                1
            } else {
                v
            }
        })
        .collect();
    let rand_int: Vec<i32> = (0..n)
        .map(|_| {
            let v = next_u64(&mut rng) as i32;
            if v == i32::MIN {
                1
            } else {
                v
            }
        })
        .collect();

    // Smooth telemetry floats/doubles -> adaptive BYTE_STREAM_SPLIT when compressed
    let smooth_f32: Vec<f32> = (0..n)
        .map(|i| {
            if i % 17 == 0 {
                f32::NAN
            } else {
                100.0 + (i as f32) * 0.001 + ((i % 7) as f32) * 1e-4
            }
        })
        .collect();
    let smooth_f64: Vec<f64> = (0..n)
        .map(|i| {
            if i % 19 == 0 {
                f64::NAN
            } else {
                10_000.0 + (i as f64) * 0.000_125
            }
        })
        .collect();

    // Uniform random IEEE-754 bit patterns -> MUST stay PLAIN even when compressed
    let rand_f32: Vec<f32> = (0..n)
        .map(|_| {
            let mut bits = next_u64(&mut rng) as u32;
            if (bits & 0x7F80_0000) == 0x7F80_0000 {
                bits &= !0x4000_0000;
            }
            f32::from_bits(bits)
        })
        .collect();
    let rand_f64: Vec<f64> = (0..n)
        .map(|_| {
            let mut bits = next_u64(&mut rng);
            if (bits & 0x7FF0_0000_0000_0000) == 0x7FF0_0000_0000_0000 {
                bits &= !0x4000_0000_0000_0000;
            }
            f64::from_bits(bits)
        })
        .collect();

    // Low-cardinality float/int -> RLE_DICTIONARY wins before delta/BSS
    let low_f64: Vec<f64> = (0..n).map(|i| (i % 8) as f64 * 1.25).collect();
    let low_int: Vec<i32> = (0..n).map(|i| (i % 16) as i32).collect();

    // Explicit overrides
    let explicit_plain = pack_config(1, 0, -1);
    let explicit_dict = pack_config(2, 0, -1);
    let explicit_delta = pack_config(4, 0, -1);
    let explicit_bss = pack_config(5, 0, -1);
    // Per-column compression overrides with DEFAULT encoding (encoding=0, compression=codec+1):
    // UNCOMPRESSED = 0 -> packed 1; ZSTD = 4 -> packed 5, semantic level 1
    let default_uncompressed = pack_config(0, 1, -1);
    let default_zstd1 = pack_config(0, 5, 1);

    let ts_ns_code =
        ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG).code();

    for version in [Version::V1, Version::V2] {
        for (codec_name, codec) in [
            ("lz4_raw", CompressionOptions::Lz4Raw),
            ("zstd", CompressionOptions::Zstd(ZstdLevel::try_new(1).ok())),
            ("snappy", CompressionOptions::Snappy),
            ("gzip", CompressionOptions::Gzip(GzipLevel::try_new(1).ok())),
        ] {
            let columns = vec![
                make_col(0, "mono_long", ColumnTypeTag::Long, &mono_long, 0),
                make_col(1, "mono_ts_us", ColumnTypeTag::Timestamp, &mono_ts_us, 0),
                make_col_raw(2, "mono_ts_ns", ts_ns_code, 0, &mono_ts_ns, 0),
                make_col(3, "mono_date", ColumnTypeTag::Date, &mono_date, 0),
                make_col(4, "mono_geolong", ColumnTypeTag::GeoLong, &mono_geolong, 0),
                make_col(5, "mono_int", ColumnTypeTag::Int, &mono_int, 0),
                make_col(6, "mono_ipv4", ColumnTypeTag::IPv4, &mono_ipv4, 0),
                make_col(7, "mono_geoint", ColumnTypeTag::GeoInt, &mono_geoint, 0),
                make_col(8, "mono_short", ColumnTypeTag::Short, &mono_short, 0),
                make_col(9, "mono_char", ColumnTypeTag::Char, &mono_char, 0),
                make_col(
                    10,
                    "mono_geoshort",
                    ColumnTypeTag::GeoShort,
                    &mono_geoshort,
                    0,
                ),
                make_col(11, "mono_byte", ColumnTypeTag::Byte, &mono_byte, 0),
                make_col(12, "mono_geobyte", ColumnTypeTag::GeoByte, &mono_geobyte, 0),
                make_col(13, "rand_long", ColumnTypeTag::Long, &rand_long, 0),
                make_col(14, "rand_int", ColumnTypeTag::Int, &rand_int, 0),
                make_col(15, "smooth_f32", ColumnTypeTag::Float, &smooth_f32, 0),
                make_col(16, "smooth_f64", ColumnTypeTag::Double, &smooth_f64, 0),
                make_col(17, "rand_f32", ColumnTypeTag::Float, &rand_f32, 0),
                make_col(18, "rand_f64", ColumnTypeTag::Double, &rand_f64, 0),
                make_col(19, "low_f64", ColumnTypeTag::Double, &low_f64, 0),
                make_col(20, "low_int", ColumnTypeTag::Int, &low_int, 0),
                // Explicit overrides
                make_col(
                    21,
                    "ovr_plain_long",
                    ColumnTypeTag::Long,
                    &mono_long,
                    explicit_plain,
                ),
                make_col(
                    22,
                    "ovr_plain_f64",
                    ColumnTypeTag::Double,
                    &smooth_f64,
                    explicit_plain,
                ),
                make_col(
                    23,
                    "ovr_delta_rand",
                    ColumnTypeTag::Long,
                    &rand_long,
                    explicit_delta,
                ),
                make_col(
                    24,
                    "ovr_bss_rand",
                    ColumnTypeTag::Double,
                    &rand_f64,
                    explicit_bss,
                ),
                make_col(
                    25,
                    "ovr_dict_mono",
                    ColumnTypeTag::Int,
                    &mono_int,
                    explicit_dict,
                ),
                make_col(
                    26,
                    "ovr_uncomp_f64",
                    ColumnTypeTag::Double,
                    &smooth_f64,
                    default_uncompressed,
                ),
            ];

            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_version(version)
                .with_compression(codec)
                .with_row_group_size(Some(n))
                .finish(Partition {
                    table: "adaptive_matrix".to_string(),
                    columns,
                })
                .expect("write adaptive matrix");
            let pq = buf.into_inner();

            let ctx = format!("v={version:?} codec={codec_name}");

            // 0..=10: monotonic integer/timestamp/date/ipv4/short/char/geo -> DELTA_BINARY_PACKED
            for col_idx in 0..=10 {
                assert!(
                    has_encoding(&pq, 0, col_idx, Pq2Encoding::DeltaBinaryPacked),
                    "{ctx} col {col_idx} expected DELTA_BINARY_PACKED, got {:?}",
                    column_encodings(&pq, 0, col_idx)
                );
            }
            // 11..=12: 1-byte Byte / GeoByte at n=4_096 (<= 256 distinct values vs 4-byte INT32
            // storage) -> RLE_DICTIONARY / PLAIN_DICTIONARY
            for col_idx in 11..=12 {
                let encs = column_encodings(&pq, 0, col_idx);
                assert!(
                    encs.contains(&Pq2Encoding::RleDictionary)
                        || encs.contains(&Pq2Encoding::PlainDictionary),
                    "{ctx} col {col_idx} expected dictionary encoding, got {encs:?}"
                );
            }
            // 13..=14: random long/int -> PLAIN (not dict, not delta)
            for col_idx in [13, 14] {
                assert!(
                    !has_encoding(&pq, 0, col_idx, Pq2Encoding::DeltaBinaryPacked)
                        && !has_encoding(&pq, 0, col_idx, Pq2Encoding::RleDictionary)
                        && !has_encoding(&pq, 0, col_idx, Pq2Encoding::PlainDictionary),
                    "{ctx} col {col_idx} expected PLAIN, got {:?}",
                    column_encodings(&pq, 0, col_idx)
                );
            }
            // 15..=16: smooth f32/f64 with compression -> BYTE_STREAM_SPLIT
            for col_idx in [15, 16] {
                assert!(
                    has_encoding(&pq, 0, col_idx, Pq2Encoding::ByteStreamSplit),
                    "{ctx} col {col_idx} expected BYTE_STREAM_SPLIT, got {:?}",
                    column_encodings(&pq, 0, col_idx)
                );
            }
            // 17..=18: random f32/f64 -> PLAIN
            for col_idx in [17, 18] {
                assert!(
                    !has_encoding(&pq, 0, col_idx, Pq2Encoding::ByteStreamSplit)
                        && !has_encoding(&pq, 0, col_idx, Pq2Encoding::RleDictionary)
                        && !has_encoding(&pq, 0, col_idx, Pq2Encoding::PlainDictionary),
                    "{ctx} col {col_idx} expected PLAIN, got {:?}",
                    column_encodings(&pq, 0, col_idx)
                );
            }
            // 19..=20: low-card -> RLE_DICTIONARY / PLAIN_DICTIONARY
            for col_idx in [19, 20] {
                let encs = column_encodings(&pq, 0, col_idx);
                assert!(
                    encs.contains(&Pq2Encoding::RleDictionary)
                        || encs.contains(&Pq2Encoding::PlainDictionary),
                    "{ctx} col {col_idx} expected dictionary encoding, got {encs:?}"
                );
            }
            // 21..=22: explicit PLAIN overrides
            for col_idx in [21, 22] {
                let encs = column_encodings(&pq, 0, col_idx);
                assert!(
                    !encs.contains(&Pq2Encoding::DeltaBinaryPacked)
                        && !encs.contains(&Pq2Encoding::ByteStreamSplit)
                        && !encs.contains(&Pq2Encoding::RleDictionary)
                        && !encs.contains(&Pq2Encoding::PlainDictionary),
                    "{ctx} col {col_idx} explicit PLAIN overridden: {encs:?}"
                );
            }
            // 23: explicit DELTA_BINARY_PACKED on random long
            assert!(
                has_encoding(&pq, 0, 23, Pq2Encoding::DeltaBinaryPacked),
                "{ctx} col 23 expected explicit DELTA_BINARY_PACKED"
            );
            // 24: explicit BYTE_STREAM_SPLIT on random f64
            assert!(
                has_encoding(&pq, 0, 24, Pq2Encoding::ByteStreamSplit),
                "{ctx} col 24 expected explicit BYTE_STREAM_SPLIT"
            );
            // 25: explicit RLE_DICTIONARY on monotonic int
            {
                let encs = column_encodings(&pq, 0, 25);
                assert!(
                    encs.contains(&Pq2Encoding::RleDictionary)
                        || encs.contains(&Pq2Encoding::PlainDictionary),
                    "{ctx} col 25 expected explicit dict, got {encs:?}"
                );
            }
            // 26: per-column UNCOMPRESSED override on smooth f64 -> MUST stay PLAIN
            assert!(
                !has_encoding(&pq, 0, 26, Pq2Encoding::ByteStreamSplit),
                "{ctx} col 26 per-column UNCOMPRESSED must not select BYTE_STREAM_SPLIT, got {:?}",
                column_encodings(&pq, 0, 26)
            );

            // Round-trip verify via Arrow (note: col 9 is Char, skip Arrow check for schema-incompatible Char,
            // verify Arrow on key columns + full QuestDB decoder verification on all 27 columns).
            let ta = TestAlloc::new();
            let allocator = ta.allocator();
            let mut cursor = Cursor::new(pq.as_slice());
            let decoder = ParquetDecoder::read(allocator.clone(), &mut cursor, pq.len() as u64)
                .expect("QDB ParquetDecoder::read");
            let mut rgb = RowGroupBuffers::new(allocator);
            let mut dctx = DecodeContext::new(pq.as_ptr(), pq.len() as u64);
            let col_specs: Vec<(i32, ColumnType)> = (0..27)
                .map(|i| {
                    (
                        i as i32,
                        decoder.columns[i]
                            .column_type
                            .expect("recognized column type"),
                    )
                })
                .collect();
            decoder
                .decode_row_group(&mut dctx, &mut rgb, &col_specs, 0, 0, n as u32)
                .expect("QDB decode all 27 columns");

            let check_i64 = |idx: usize, expected: &[i64]| {
                let raw = &rgb.column_buffers()[idx].data_vec;
                let got: &[i64] =
                    unsafe { std::slice::from_raw_parts(raw.as_ptr().cast(), expected.len()) };
                assert_eq!(got, expected, "{ctx} col {idx} i64 mismatch");
            };
            let check_i32 = |idx: usize, expected: &[i32]| {
                let raw = &rgb.column_buffers()[idx].data_vec;
                let got: &[i32] =
                    unsafe { std::slice::from_raw_parts(raw.as_ptr().cast(), expected.len()) };
                assert_eq!(got, expected, "{ctx} col {idx} i32 mismatch");
            };
            let check_i8 = |idx: usize, expected: &[i8]| {
                let raw = &rgb.column_buffers()[idx].data_vec;
                let got: &[i8] =
                    unsafe { std::slice::from_raw_parts(raw.as_ptr().cast(), expected.len()) };
                assert_eq!(got, expected, "{ctx} col {idx} i8 mismatch");
            };
            check_i64(0, &mono_long);
            check_i64(1, &mono_ts_us);
            check_i64(2, &mono_ts_ns);
            check_i64(3, &mono_date);
            check_i64(4, &mono_geolong);
            check_i32(5, &mono_int);
            check_i32(6, &mono_ipv4);
            check_i32(7, &mono_geoint);
            check_i8(11, &mono_byte);
            check_i8(12, &mono_geobyte);
            check_i64(13, &rand_long);
            check_i32(14, &rand_int);
            check_i64(23, &rand_long);

            let got_f32: &[f32] = unsafe {
                std::slice::from_raw_parts(rgb.column_buffers()[15].data_vec.as_ptr().cast(), n)
            };
            for i in 0..n {
                if smooth_f32[i].is_nan() {
                    assert!(got_f32[i].is_nan(), "{ctx} smooth_f32 NaN mismatch at {i}");
                } else {
                    assert_eq!(got_f32[i].to_bits(), smooth_f32[i].to_bits());
                }
            }
            let got_f64: &[f64] = unsafe {
                std::slice::from_raw_parts(rgb.column_buffers()[16].data_vec.as_ptr().cast(), n)
            };
            for i in 0..n {
                if smooth_f64[i].is_nan() {
                    assert!(got_f64[i].is_nan(), "{ctx} smooth_f64 NaN mismatch at {i}");
                } else {
                    assert_eq!(got_f64[i].to_bits(), smooth_f64[i].to_bits());
                }
            }
        }

        // Uncompressed global codec: smooth f64 stays PLAIN, unless column overrides with ZSTD(1)!
        let cols_uncomp = vec![
            make_col(0, "smooth_f64", ColumnTypeTag::Double, &smooth_f64, 0),
            make_col(
                1,
                "smooth_f64_zstd",
                ColumnTypeTag::Double,
                &smooth_f64,
                default_zstd1,
            ),
            make_col(
                2,
                "explicit_bss_uncomp",
                ColumnTypeTag::Double,
                &smooth_f64,
                explicit_bss,
            ),
        ];
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_version(version)
            .with_compression(CompressionOptions::Uncompressed)
            .with_row_group_size(Some(n))
            .finish(Partition {
                table: "uncomp_test".to_string(),
                columns: cols_uncomp,
            })
            .expect("write uncompressed");
        let pq = buf.into_inner();
        assert!(
            !has_encoding(&pq, 0, 0, Pq2Encoding::ByteStreamSplit),
            "v={version:?}: uncompressed default float must stay PLAIN"
        );
        assert!(
            has_encoding(&pq, 0, 1, Pq2Encoding::ByteStreamSplit),
            "v={version:?}: per-column ZSTD(1) override on uncompressed file must pick BYTE_STREAM_SPLIT"
        );
        assert!(
            has_encoding(&pq, 0, 2, Pq2Encoding::ByteStreamSplit),
            "v={version:?}: explicit BYTE_STREAM_SPLIT on uncompressed file must be honored"
        );

        // Smaller row group (256 rows): Byte/GeoByte dict cap is `total_rows / 4 = 64`, so
        // 256/128 distinct monotonic values reject dictionary and select DELTA_BINARY_PACKED.
        let n_small = 256usize;
        let small_mono_byte: Vec<i8> = (0..n_small).map(|i| i as i8).collect();
        let small_mono_geobyte: Vec<i8> = (0..n_small).map(|i| ((i / 2) as i8) & 0x7F).collect();
        let cols_small_byte = vec![
            make_col(
                0,
                "small_mono_byte",
                ColumnTypeTag::Byte,
                &small_mono_byte,
                0,
            ),
            make_col(
                1,
                "small_mono_geobyte",
                ColumnTypeTag::GeoByte,
                &small_mono_geobyte,
                0,
            ),
        ];
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_version(version)
            .with_compression(CompressionOptions::Lz4Raw)
            .with_row_group_size(Some(n_small))
            .finish(Partition {
                table: "small_byte_delta".to_string(),
                columns: cols_small_byte,
            })
            .expect("write small byte delta");
        let pq_small = buf.into_inner();
        for (col_idx, expected) in [(0usize, &small_mono_byte), (1, &small_mono_geobyte)] {
            assert!(
                has_encoding(&pq_small, 0, col_idx, Pq2Encoding::DeltaBinaryPacked),
                "v={version:?} small byte col {col_idx} expected DELTA_BINARY_PACKED, got {:?}",
                column_encodings(&pq_small, 0, col_idx)
            );
            let ta = TestAlloc::new();
            let allocator = ta.allocator();
            let mut cursor = Cursor::new(pq_small.as_slice());
            let decoder =
                ParquetDecoder::read(allocator.clone(), &mut cursor, pq_small.len() as u64)
                    .expect("QDB ParquetDecoder::read");
            let mut rgb = RowGroupBuffers::new(allocator);
            let mut dctx = DecodeContext::new(pq_small.as_ptr(), pq_small.len() as u64);
            let col_type = decoder.columns[col_idx].column_type.expect("col_type");
            decoder
                .decode_row_group(
                    &mut dctx,
                    &mut rgb,
                    &[(col_idx as i32, col_type)],
                    0,
                    0,
                    n_small as u32,
                )
                .expect("decode small byte delta");
            let raw = &rgb.column_buffers()[0].data_vec;
            let got: &[i8] =
                unsafe { std::slice::from_raw_parts(raw.as_ptr().cast(), expected.len()) };
            assert_eq!(got, expected.as_slice());
        }
    }
}

#[test]
fn edge_cases_delta_wrapping_special_floats_lengths_nulls_and_multipages() {
    let explicit_delta = pack_config(4, 0, -1);
    let explicit_bss = pack_config(5, 0, -1);

    for version in [Version::V1, Version::V2] {
        // 1. Extreme wrapping delta overflow for i64 and i32 (including QuestDB MIN+1 / MAX / -1 / NULL)
        let extreme_i64 = vec![
            i64::MIN + 1,
            i64::MAX,
            i64::MIN + 1,
            i64::MIN, // NULL
            0,
            i64::MAX,
            -1,
            i64::MIN + 2,
            i64::MAX - 1,
            i64::MIN, // NULL
            i64::MIN + 1,
        ];
        let extreme_i32 = vec![
            i32::MIN + 1,
            i32::MAX,
            i32::MIN + 1,
            i32::MIN, // NULL
            0,
            i32::MAX,
            -1,
            i32::MIN + 2,
            i32::MAX - 1,
            i32::MIN, // NULL
            i32::MIN + 1,
        ];
        let special_f32 = vec![
            0.0f32,
            -0.0,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::MIN_POSITIVE,
            f32::from_bits(1),
            -f32::from_bits(1),
            f32::MIN,
            f32::MAX,
            f32::NAN,
        ];
        let special_f64 = vec![
            0.0f64,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            -f64::from_bits(1),
            f64::MIN,
            f64::MAX,
            f64::NAN,
        ];

        let cols = vec![
            make_col(
                0,
                "ext64",
                ColumnTypeTag::Long,
                &extreme_i64,
                explicit_delta,
            ),
            make_col(1, "ext32", ColumnTypeTag::Int, &extreme_i32, explicit_delta),
            make_col(2, "sp32", ColumnTypeTag::Float, &special_f32, explicit_bss),
            make_col(3, "sp64", ColumnTypeTag::Double, &special_f64, explicit_bss),
        ];
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_version(version)
            .with_compression(CompressionOptions::Lz4Raw)
            .finish(Partition {
                table: "extremes".to_string(),
                columns: cols,
            })
            .expect("write extremes");
        let pq = buf.into_inner();

        // Verify via Arrow
        let batches = read_parquet_batches(&pq);
        let a0 = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let a1 = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let a2 = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        let a3 = batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for i in 0..extreme_i64.len() {
            if extreme_i64[i] == nulls::LONG {
                assert!(a0.is_null(i));
            } else {
                assert_eq!(a0.value(i), extreme_i64[i], "v={version:?} ext64[{i}]");
            }
            if extreme_i32[i] == nulls::INT {
                assert!(a1.is_null(i));
            } else {
                assert_eq!(a1.value(i), extreme_i32[i], "v={version:?} ext32[{i}]");
            }
            if special_f32[i].is_nan() {
                assert!(a2.is_null(i));
            } else {
                assert_eq!(
                    a2.value(i).to_bits(),
                    special_f32[i].to_bits(),
                    "v={version:?} sp32[{i}]"
                );
            }
            if special_f64[i].is_nan() {
                assert!(a3.is_null(i));
            } else {
                assert_eq!(
                    a3.value(i).to_bits(),
                    special_f64[i].to_bits(),
                    "v={version:?} sp64[{i}]"
                );
            }
        }

        // Verify via QuestDB decoder (unfiltered + filtered)
        let ta = TestAlloc::new();
        let alloc = ta.allocator();
        let mut cursor = Cursor::new(pq.as_slice());
        let decoder = ParquetDecoder::read(alloc.clone(), &mut cursor, pq.len() as u64).unwrap();
        let mut rgb = RowGroupBuffers::new(alloc);
        let mut dctx = DecodeContext::new(pq.as_ptr(), pq.len() as u64);
        let specs = [
            (0, ColumnType::new(ColumnTypeTag::Long, 0)),
            (1, ColumnType::new(ColumnTypeTag::Int, 0)),
            (2, ColumnType::new(ColumnTypeTag::Float, 0)),
            (3, ColumnType::new(ColumnTypeTag::Double, 0)),
        ];
        decoder
            .decode_row_group(&mut dctx, &mut rgb, &specs, 0, 0, extreme_i64.len() as u32)
            .unwrap();
        let g0: &[i64] = unsafe {
            std::slice::from_raw_parts(
                rgb.column_buffers()[0].data_vec.as_ptr().cast(),
                extreme_i64.len(),
            )
        };
        let g1: &[i32] = unsafe {
            std::slice::from_raw_parts(
                rgb.column_buffers()[1].data_vec.as_ptr().cast(),
                extreme_i32.len(),
            )
        };
        let g2: &[f32] = unsafe {
            std::slice::from_raw_parts(
                rgb.column_buffers()[2].data_vec.as_ptr().cast(),
                special_f32.len(),
            )
        };
        let g3: &[f64] = unsafe {
            std::slice::from_raw_parts(
                rgb.column_buffers()[3].data_vec.as_ptr().cast(),
                special_f64.len(),
            )
        };
        assert_eq!(g0, extreme_i64.as_slice());
        assert_eq!(g1, extreme_i32.as_slice());
        for i in 0..special_f32.len() {
            if special_f32[i].is_nan() {
                assert!(g2[i].is_nan());
            } else {
                assert_eq!(g2[i].to_bits(), special_f32[i].to_bits());
            }
            if special_f64[i].is_nan() {
                assert!(g3[i].is_nan());
            } else {
                assert_eq!(g3[i].to_bits(), special_f64[i].to_bits());
            }
        }

        // 2. Odd & boundary row counts (0, 1, 2, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 257)
        for &count in &[
            0usize, 1, 2, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 257,
        ] {
            let f64_data: Vec<f64> = (0..count)
                .map(|i| {
                    if i % 3 == 1 {
                        f64::NAN
                    } else {
                        10.0 + i as f64 * 0.25
                    }
                })
                .collect();
            let i64_data: Vec<i64> = (0..count)
                .map(|i| {
                    if i % 2 == 1 {
                        nulls::LONG
                    } else {
                        500 + i as i64 * 11
                    }
                })
                .collect();
            let cols = vec![
                make_col(0, "d", ColumnTypeTag::Double, &f64_data, explicit_bss),
                make_col(1, "l", ColumnTypeTag::Long, &i64_data, explicit_delta),
            ];
            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_version(version)
                .with_data_page_size(Some(256)) // force multi-page on larger counts
                .with_compression(CompressionOptions::Lz4Raw)
                .finish(Partition {
                    table: "sizes".to_string(),
                    columns: cols,
                })
                .expect("write sizes");
            let pq = buf.into_inner();
            if count == 0 {
                let meta = read_metadata(&mut Cursor::new(&pq)).unwrap();
                assert_eq!(meta.num_rows, 0);
                continue;
            }
            let batches = read_parquet_batches(&pq);
            let mut seen = 0usize;
            for b in &batches {
                let ad = b.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
                let al = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for j in 0..b.num_rows() {
                    if f64_data[seen].is_nan() {
                        assert!(ad.is_null(j));
                    } else {
                        assert_eq!(ad.value(j).to_bits(), f64_data[seen].to_bits());
                    }
                    if i64_data[seen] == nulls::LONG {
                        assert!(al.is_null(j));
                    } else {
                        assert_eq!(al.value(j), i64_data[seen]);
                    }
                    seen += 1;
                }
            }
            assert_eq!(seen, count);

            // QuestDB decoder including sliced sub-ranges & alternating-NULL SPREADS
            let d_out = decode_col_range(
                &pq,
                ColumnType::new(ColumnTypeTag::Double, 0),
                0,
                count as u32,
            );
            let d_got: &[f64] = unsafe { std::slice::from_raw_parts(d_out.as_ptr().cast(), count) };
            for i in 0..count {
                if f64_data[i].is_nan() {
                    assert!(d_got[i].is_nan());
                } else {
                    assert_eq!(d_got[i].to_bits(), f64_data[i].to_bits());
                }
            }
            if count >= 20 {
                let lo = 7u32;
                let hi = (count - 5) as u32;
                let ta = TestAlloc::new();
                let alloc = ta.allocator();
                let mut cursor = Cursor::new(pq.as_slice());
                let dec =
                    ParquetDecoder::read(alloc.clone(), &mut cursor, pq.len() as u64).unwrap();
                let mut rgb = RowGroupBuffers::new(alloc);
                let mut dctx = DecodeContext::new(pq.as_ptr(), pq.len() as u64);
                dec.decode_row_group(
                    &mut dctx,
                    &mut rgb,
                    &[
                        (0, ColumnType::new(ColumnTypeTag::Double, 0)),
                        (1, ColumnType::new(ColumnTypeTag::Long, 0)),
                    ],
                    0,
                    lo,
                    hi,
                )
                .unwrap();
                let slice_len = (hi - lo) as usize;
                let sd: &[f64] = unsafe {
                    std::slice::from_raw_parts(
                        rgb.column_buffers()[0].data_vec.as_ptr().cast(),
                        slice_len,
                    )
                };
                let sl: &[i64] = unsafe {
                    std::slice::from_raw_parts(
                        rgb.column_buffers()[1].data_vec.as_ptr().cast(),
                        slice_len,
                    )
                };
                for k in 0..slice_len {
                    let i = lo as usize + k;
                    if f64_data[i].is_nan() {
                        assert!(sd[k].is_nan());
                    } else {
                        assert_eq!(sd[k].to_bits(), f64_data[i].to_bits());
                    }
                    assert_eq!(sl[k], i64_data[i]);
                }
            }
        }
    }
}

#[test]
fn delta_binary_packed_spreads_sparse_nulls_and_conversions() {
    let explicit_delta = pack_config(4, 0, -1);
    let explicit_bss = pack_config(5, 0, -1);
    let n = 1_500usize;

    // Alternating / dense NULL pattern to trigger SPREADS (`has_many_runs`) across multi-page delta & BSS.
    let i32_vals: Vec<i32> = (0..n)
        .map(|i| {
            if i % 3 == 0 || i % 5 == 0 {
                nulls::INT
            } else {
                -500 + i as i32 * 7
            }
        })
        .collect();
    let i64_vals: Vec<i64> = (0..n)
        .map(|i| {
            if i % 2 == 0 || i % 7 == 0 {
                nulls::LONG
            } else {
                -10_000 + i as i64 * 13
            }
        })
        .collect();
    let f32_vals: Vec<f32> = (0..n)
        .map(|i| {
            if i % 2 == 1 {
                f32::NAN
            } else {
                1.5 + i as f32 * 0.25
            }
        })
        .collect();
    let f64_vals: Vec<f64> = (0..n)
        .map(|i| {
            if i % 3 == 1 {
                f64::NAN
            } else {
                -2.5 + i as f64 * 0.5
            }
        })
        .collect();

    let rows_filter: Vec<i64> = (0..n as i64).filter(|&r| r % 3 != 2).collect();

    for version in [Version::V1, Version::V2] {
        // 1. Delta INT32 -> Float conversion (full + filtered skip + filtered fill_nulls)
        {
            let col = make_col(0, "i", ColumnTypeTag::Int, &i32_vals, explicit_delta);
            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_version(version)
                .with_data_page_size(Some(512))
                .finish(Partition {
                    table: "t".to_string(),
                    columns: vec![col],
                })
                .unwrap();
            let pq = buf.into_inner();
            let float_ty = ColumnType::new(ColumnTypeTag::Float, 0);

            let full = decode_col_range(&pq, float_ty, 0, n as u32);
            let got: &[f32] = unsafe { std::slice::from_raw_parts(full.as_ptr().cast(), n) };
            for i in 0..n {
                if i32_vals[i] == nulls::INT {
                    assert!(got[i].is_nan(), "v={version:?} i32->f32 full null at {i}");
                } else {
                    assert_eq!(got[i], i32_vals[i] as f32);
                }
            }

            let skip = decode_col_filtered::<false>(&pq, float_ty, &rows_filter);
            let got_skip: &[f32] =
                unsafe { std::slice::from_raw_parts(skip.as_ptr().cast(), rows_filter.len()) };
            for (k, &r) in rows_filter.iter().enumerate() {
                let v = i32_vals[r as usize];
                if v == nulls::INT {
                    assert!(got_skip[k].is_nan());
                } else {
                    assert_eq!(got_skip[k], v as f32);
                }
            }

            let fill = decode_col_filtered::<true>(&pq, float_ty, &rows_filter);
            let got_fill: &[f32] = unsafe { std::slice::from_raw_parts(fill.as_ptr().cast(), n) };
            let mut fpos = 0usize;
            for i in 0..n {
                let selected = fpos < rows_filter.len() && rows_filter[fpos] == i as i64;
                if selected {
                    fpos += 1;
                }
                if !selected || i32_vals[i] == nulls::INT {
                    assert!(
                        got_fill[i].is_nan(),
                        "v={version:?} i32->f32 fill null at {i}"
                    );
                } else {
                    assert_eq!(got_fill[i], i32_vals[i] as f32);
                }
            }
        }

        // 2. Delta INT64 -> Long (SPREADS), Double, and Float conversions
        {
            let col = make_col(0, "l", ColumnTypeTag::Long, &i64_vals, explicit_delta);
            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_version(version)
                .with_data_page_size(Some(512))
                .finish(Partition {
                    table: "t".to_string(),
                    columns: vec![col],
                })
                .unwrap();
            let pq = buf.into_inner();

            // Identity Long (exercises SPREADS + push_sparse on dense alternating NULLs)
            let long_ty = ColumnType::new(ColumnTypeTag::Long, 0);
            let full_l = decode_col_range(&pq, long_ty, 0, n as u32);
            let got_l: &[i64] = unsafe { std::slice::from_raw_parts(full_l.as_ptr().cast(), n) };
            assert_eq!(got_l, i64_vals.as_slice());

            let fill_l = decode_col_filtered::<true>(&pq, long_ty, &rows_filter);
            let got_fill_l: &[i64] =
                unsafe { std::slice::from_raw_parts(fill_l.as_ptr().cast(), n) };
            let mut fpos = 0usize;
            for i in 0..n {
                let selected = fpos < rows_filter.len() && rows_filter[fpos] == i as i64;
                if selected {
                    fpos += 1;
                }
                let exp = if selected { i64_vals[i] } else { nulls::LONG };
                assert_eq!(got_fill_l[i], exp, "v={version:?} i64 fill_nulls at {i}");
            }

            // INT64 -> Double (full + filtered skip + filtered fill_nulls)
            let dbl_ty = ColumnType::new(ColumnTypeTag::Double, 0);
            let full_d = decode_col_range(&pq, dbl_ty, 0, n as u32);
            let got_d: &[f64] = unsafe { std::slice::from_raw_parts(full_d.as_ptr().cast(), n) };
            for i in 0..n {
                if i64_vals[i] == nulls::LONG {
                    assert!(got_d[i].is_nan());
                } else {
                    assert_eq!(got_d[i], i64_vals[i] as f64);
                }
            }

            let skip_d = decode_col_filtered::<false>(&pq, dbl_ty, &rows_filter);
            let got_skip_d: &[f64] =
                unsafe { std::slice::from_raw_parts(skip_d.as_ptr().cast(), rows_filter.len()) };
            for (k, &r) in rows_filter.iter().enumerate() {
                let v = i64_vals[r as usize];
                if v == nulls::LONG {
                    assert!(got_skip_d[k].is_nan());
                } else {
                    assert_eq!(got_skip_d[k], v as f64);
                }
            }

            let fill_d = decode_col_filtered::<true>(&pq, dbl_ty, &rows_filter);
            let got_fill_d: &[f64] =
                unsafe { std::slice::from_raw_parts(fill_d.as_ptr().cast(), n) };
            let mut fpos = 0usize;
            for i in 0..n {
                let selected = fpos < rows_filter.len() && rows_filter[fpos] == i as i64;
                if selected {
                    fpos += 1;
                }
                if !selected || i64_vals[i] == nulls::LONG {
                    assert!(
                        got_fill_d[i].is_nan(),
                        "v={version:?} i64->f64 fill null at {i}"
                    );
                } else {
                    assert_eq!(got_fill_d[i], i64_vals[i] as f64);
                }
            }

            // INT64 -> Float (full + filtered skip + filtered fill_nulls)
            let flt_ty = ColumnType::new(ColumnTypeTag::Float, 0);
            let full_f = decode_col_range(&pq, flt_ty, 0, n as u32);
            let got_f: &[f32] = unsafe { std::slice::from_raw_parts(full_f.as_ptr().cast(), n) };
            for i in 0..n {
                if i64_vals[i] == nulls::LONG {
                    assert!(got_f[i].is_nan());
                } else {
                    assert_eq!(got_f[i], i64_vals[i] as f32);
                }
            }

            let skip_f = decode_col_filtered::<false>(&pq, flt_ty, &rows_filter);
            let got_skip_f: &[f32] =
                unsafe { std::slice::from_raw_parts(skip_f.as_ptr().cast(), rows_filter.len()) };
            for (k, &r) in rows_filter.iter().enumerate() {
                let v = i64_vals[r as usize];
                if v == nulls::LONG {
                    assert!(got_skip_f[k].is_nan());
                } else {
                    assert_eq!(got_skip_f[k], v as f32);
                }
            }

            let fill_f = decode_col_filtered::<true>(&pq, flt_ty, &rows_filter);
            let got_fill_f: &[f32] =
                unsafe { std::slice::from_raw_parts(fill_f.as_ptr().cast(), n) };
            let mut fpos = 0usize;
            for i in 0..n {
                let selected = fpos < rows_filter.len() && rows_filter[fpos] == i as i64;
                if selected {
                    fpos += 1;
                }
                if !selected || i64_vals[i] == nulls::LONG {
                    assert!(
                        got_fill_f[i].is_nan(),
                        "v={version:?} i64->f32 fill null at {i}"
                    );
                } else {
                    assert_eq!(got_fill_f[i], i64_vals[i] as f32);
                }
            }
        }

        // 2b. Extreme boundary casts (MIN+1, MAX) and Repetition::REQUIRED with literal i32::MIN / i64::MIN
        {
            use parquet::basic::{Encoding as ArrowEncoding, Repetition, Type as PhysicalType};
            use parquet::data_type::{Int32Type, Int64Type};
            use parquet::file::properties::{WriterProperties, WriterVersion};
            use parquet::schema::types::Type;
            use std::sync::Arc;

            let arrow_ver = match version {
                Version::V1 => WriterVersion::PARQUET_1_0,
                Version::V2 => WriterVersion::PARQUET_2_0,
            };

            let ext_i32 = [i32::MIN + 1, i32::MAX, 0, -1, nulls::INT, i32::MIN + 1];
            let col32 = make_col(0, "i", ColumnTypeTag::Int, &ext_i32, explicit_delta);
            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_version(version)
                .finish(Partition {
                    table: "ext_cast".to_string(),
                    columns: vec![col32],
                })
                .unwrap();
            let pq = buf.into_inner();
            let out32 = decode_col_range(
                &pq,
                ColumnType::new(ColumnTypeTag::Float, 0),
                0,
                ext_i32.len() as u32,
            );
            let got32: &[f32] =
                unsafe { std::slice::from_raw_parts(out32.as_ptr().cast(), ext_i32.len()) };
            for (i, &v) in ext_i32.iter().enumerate() {
                if v == nulls::INT {
                    assert!(got32[i].is_nan());
                } else {
                    assert_eq!(got32[i].to_bits(), (v as f32).to_bits());
                }
            }

            let ext_i64 = [i64::MIN + 1, i64::MAX, 0, -1, nulls::LONG, i64::MIN + 1];
            let col64 = make_col(0, "l", ColumnTypeTag::Long, &ext_i64, explicit_delta);
            let mut buf64 = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf64)
                .with_version(version)
                .finish(Partition {
                    table: "ext_cast".to_string(),
                    columns: vec![col64],
                })
                .unwrap();
            let pq64 = buf64.into_inner();
            let out64_d = decode_col_range(
                &pq64,
                ColumnType::new(ColumnTypeTag::Double, 0),
                0,
                ext_i64.len() as u32,
            );
            let got64_d: &[f64] =
                unsafe { std::slice::from_raw_parts(out64_d.as_ptr().cast(), ext_i64.len()) };
            let out64_f = decode_col_range(
                &pq64,
                ColumnType::new(ColumnTypeTag::Float, 0),
                0,
                ext_i64.len() as u32,
            );
            let got64_f: &[f32] =
                unsafe { std::slice::from_raw_parts(out64_f.as_ptr().cast(), ext_i64.len()) };
            for (i, &v) in ext_i64.iter().enumerate() {
                if v == nulls::LONG {
                    assert!(got64_d[i].is_nan());
                    assert!(got64_f[i].is_nan());
                } else {
                    assert_eq!(got64_d[i].to_bits(), (v as f64).to_bits());
                    assert_eq!(got64_f[i].to_bits(), (v as f32).to_bits());
                }
            }

            // Foreign Repetition::REQUIRED INT32/INT64 DELTA_BINARY_PACKED containing literal i32::MIN / i64::MIN.
            // Through ParquetDecoder, plan_decode_conversion routes INT/LONG -> FLOAT/DOUBLE via DecodeAs::Source
            // + post_convert, which treats QuestDB's in-band i32::MIN / i64::MIN sentinel as NULL (NaN),
            // matching PLAIN encoding bit-for-bit.
            let req_i32_vals = vec![i32::MIN, i32::MIN + 1, 0, i32::MAX, i32::MIN];
            let schema32 = Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(
                    Type::primitive_type_builder("c", PhysicalType::INT32)
                        .with_repetition(Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap();
            let props = Arc::new(
                WriterProperties::builder()
                    .set_writer_version(arrow_ver)
                    .set_dictionary_enabled(false)
                    .set_encoding(ArrowEncoding::DELTA_BINARY_PACKED)
                    .build(),
            );
            let props_plain = Arc::new(
                WriterProperties::builder()
                    .set_writer_version(arrow_ver)
                    .set_dictionary_enabled(false)
                    .set_encoding(ArrowEncoding::PLAIN)
                    .build(),
            );
            let pq_req32 = common::write_parquet_column::<Int32Type>(
                "c",
                schema32.clone(),
                &req_i32_vals,
                None,
                props.clone(),
            );
            let pq_req32_plain = common::write_parquet_column::<Int32Type>(
                "c",
                schema32,
                &req_i32_vals,
                None,
                props_plain.clone(),
            );
            let dec_req32_f = decode_col_range(
                &pq_req32,
                ColumnType::new(ColumnTypeTag::Float, 0),
                0,
                req_i32_vals.len() as u32,
            );
            let dec_req32_f_plain = decode_col_range(
                &pq_req32_plain,
                ColumnType::new(ColumnTypeTag::Float, 0),
                0,
                req_i32_vals.len() as u32,
            );
            assert_eq!(dec_req32_f, dec_req32_f_plain);
            let got_req32_f: &[f32] = unsafe {
                std::slice::from_raw_parts(dec_req32_f.as_ptr().cast(), req_i32_vals.len())
            };
            for (i, &v) in req_i32_vals.iter().enumerate() {
                if v == nulls::INT {
                    assert!(
                        got_req32_f[i].is_nan(),
                        "v={version:?} REQUIRED i32->f32 sentinel MIN at {i}"
                    );
                } else {
                    assert_eq!(
                        got_req32_f[i].to_bits(),
                        (v as f32).to_bits(),
                        "v={version:?} REQUIRED i32->f32 at {i}"
                    );
                }
            }

            let req_i64_vals = vec![i64::MIN, i64::MIN + 1, 0, i64::MAX, i64::MIN];
            let schema64 = Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(
                    Type::primitive_type_builder("c", PhysicalType::INT64)
                        .with_repetition(Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap();
            let pq_req64 = common::write_parquet_column::<Int64Type>(
                "c",
                schema64.clone(),
                &req_i64_vals,
                None,
                props,
            );
            let pq_req64_plain = common::write_parquet_column::<Int64Type>(
                "c",
                schema64,
                &req_i64_vals,
                None,
                props_plain,
            );
            let dec_req64_d = decode_col_range(
                &pq_req64,
                ColumnType::new(ColumnTypeTag::Double, 0),
                0,
                req_i64_vals.len() as u32,
            );
            let dec_req64_d_plain = decode_col_range(
                &pq_req64_plain,
                ColumnType::new(ColumnTypeTag::Double, 0),
                0,
                req_i64_vals.len() as u32,
            );
            assert_eq!(dec_req64_d, dec_req64_d_plain);
            let got_req64_d: &[f64] = unsafe {
                std::slice::from_raw_parts(dec_req64_d.as_ptr().cast(), req_i64_vals.len())
            };
            let dec_req64_f = decode_col_range(
                &pq_req64,
                ColumnType::new(ColumnTypeTag::Float, 0),
                0,
                req_i64_vals.len() as u32,
            );
            let dec_req64_f_plain = decode_col_range(
                &pq_req64_plain,
                ColumnType::new(ColumnTypeTag::Float, 0),
                0,
                req_i64_vals.len() as u32,
            );
            assert_eq!(dec_req64_f, dec_req64_f_plain);
            let got_req64_f: &[f32] = unsafe {
                std::slice::from_raw_parts(dec_req64_f.as_ptr().cast(), req_i64_vals.len())
            };
            for (i, &v) in req_i64_vals.iter().enumerate() {
                if v == nulls::LONG {
                    assert!(
                        got_req64_d[i].is_nan(),
                        "v={version:?} REQUIRED i64->f64 sentinel MIN at {i}"
                    );
                    assert!(
                        got_req64_f[i].is_nan(),
                        "v={version:?} REQUIRED i64->f32 sentinel MIN at {i}"
                    );
                } else {
                    assert_eq!(
                        got_req64_d[i].to_bits(),
                        (v as f64).to_bits(),
                        "v={version:?} REQUIRED i64->f64 at {i}"
                    );
                    assert_eq!(
                        got_req64_f[i].to_bits(),
                        (v as f32).to_bits(),
                        "v={version:?} REQUIRED i64->f32 at {i}"
                    );
                }
            }
        }

        // 3. BYTE_STREAM_SPLIT Float -> Double and Double -> Float conversions
        {
            let col_f = make_col(0, "f", ColumnTypeTag::Float, &f32_vals, explicit_bss);
            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_version(version)
                .with_data_page_size(Some(512))
                .finish(Partition {
                    table: "t".to_string(),
                    columns: vec![col_f],
                })
                .unwrap();
            let pq = buf.into_inner();
            let full_d =
                decode_col_range(&pq, ColumnType::new(ColumnTypeTag::Double, 0), 0, n as u32);
            let got_d: &[f64] = unsafe { std::slice::from_raw_parts(full_d.as_ptr().cast(), n) };
            for i in 0..n {
                if f32_vals[i].is_nan() {
                    assert!(got_d[i].is_nan());
                } else {
                    assert_eq!(got_d[i], f32_vals[i] as f64);
                }
            }

            let col_d = make_col(0, "d", ColumnTypeTag::Double, &f64_vals, explicit_bss);
            let mut buf2 = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf2)
                .with_version(version)
                .with_data_page_size(Some(512))
                .finish(Partition {
                    table: "t".to_string(),
                    columns: vec![col_d],
                })
                .unwrap();
            let pq2 = buf2.into_inner();
            let full_f =
                decode_col_range(&pq2, ColumnType::new(ColumnTypeTag::Float, 0), 0, n as u32);
            let got_f: &[f32] = unsafe { std::slice::from_raw_parts(full_f.as_ptr().cast(), n) };
            for i in 0..n {
                if f64_vals[i].is_nan() {
                    assert!(got_f[i].is_nan());
                } else {
                    assert_eq!(got_f[i], f64_vals[i] as f32);
                }
            }
        }
    }
}

#[test]
fn column_top_adaptive_delta_and_bss_round_trip() {
    let n = 1_000usize;
    let top = 250usize;
    let ts_data: Vec<i64> = (0..n)
        .map(|i| 1_700_000_000_000_000 + i as i64 * 1_000)
        .collect();
    let f64_data: Vec<f64> = (0..n).map(|i| 42.0 + i as f64 * 0.01).collect();

    for version in [Version::V1, Version::V2] {
        let cols = vec![
            make_col_raw(
                0,
                "ts",
                ColumnType::new(ColumnTypeTag::Timestamp, 0).code(),
                top,
                &ts_data,
                0,
            ),
            make_col_raw(
                1,
                "d",
                ColumnType::new(ColumnTypeTag::Double, 0).code(),
                top,
                &f64_data,
                0,
            ),
        ];
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_version(version)
            .with_compression(CompressionOptions::Lz4Raw)
            .finish(Partition {
                table: "tops".to_string(),
                columns: cols,
            })
            .unwrap();
        let pq = buf.into_inner();

        assert!(has_encoding(&pq, 0, 0, Pq2Encoding::DeltaBinaryPacked));
        assert!(has_encoding(&pq, 0, 1, Pq2Encoding::ByteStreamSplit));

        let batches = read_parquet_batches(&pq);
        let at = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let ad = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(at.len(), top + n);
        for i in 0..top {
            assert!(at.is_null(i));
            assert!(ad.is_null(i));
        }
        for i in 0..n {
            assert_eq!(at.value(top + i), ts_data[i]);
            assert_eq!(ad.value(top + i).to_bits(), f64_data[i].to_bits());
        }
    }
}

/// Optional DuckDB interoperability check: set `DUCKDB_BIN=/path/to/duckdb` to verify
/// DuckDB reads QuestDB-written V1 and V2 DELTA_BINARY_PACKED and BYTE_STREAM_SPLIT
/// Parquet files with 100% exact parity.
#[test]
fn duckdb_interop_delta_and_byte_stream_split() {
    let Some(duckdb_bin) = std::env::var_os("DUCKDB_BIN") else {
        return;
    };
    let duckdb_bin = std::path::PathBuf::from(duckdb_bin);
    assert!(
        duckdb_bin.exists(),
        "DUCKDB_BIN does not exist: {}",
        duckdb_bin.display()
    );

    let n = 4_096usize;
    let explicit_delta = pack_config(4, 0, -1);
    let explicit_bss = pack_config(5, 0, -1);
    let ts_ns_code =
        ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG).code();

    // Pre-1970 negative timestamps crossing epoch, negative & positive ints, smooth floats with NULLs/-0.0/subnormals,
    // plus wrapping extreme i32/i64 deltas (tested separately too so we catch any DuckDB quirk!).
    let mono_ts_us: Vec<i64> = (0..n)
        .map(|i| -500_000_000_000 + i as i64 * 1_000_000)
        .collect();
    let mono_ts_ns: Vec<i64> = (0..n)
        .map(|i| -1_000_000_000 + i as i64 * 500_000)
        .collect();
    let mono_int: Vec<i32> = (0..n)
        .map(|i| {
            if i % 11 == 0 {
                nulls::INT
            } else {
                -2_000 + i as i32 * 5
            }
        })
        .collect();
    let mono_long: Vec<i64> = (0..n)
        .map(|i| {
            if i % 13 == 0 {
                nulls::LONG
            } else {
                -100_000 + i as i64 * 17
            }
        })
        .collect();
    let mono_ipv4: Vec<i32> = (0..n)
        .map(|i| {
            if i % 17 == 0 {
                nulls::IPV4
            } else {
                (0x7FFF_F800u32.wrapping_add(i as u32)) as i32
            }
        })
        .collect();
    let smooth_f32: Vec<f32> = (0..n)
        .map(|i| match i {
            0 => -0.0,
            1 => 0.0,
            2 => f32::MIN_POSITIVE,
            3 => f32::from_bits(1),
            _ if i % 19 == 0 => f32::NAN,
            _ => 100.0 + i as f32 * 0.25,
        })
        .collect();
    let smooth_f64: Vec<f64> = (0..n)
        .map(|i| match i {
            0 => -0.0,
            1 => 0.0,
            2 => f64::MIN_POSITIVE,
            3 => f64::from_bits(1),
            _ if i % 23 == 0 => f64::NAN,
            _ => 10_000.0 + i as f64 * 0.125,
        })
        .collect();
    let all_null_i64: Vec<i64> = vec![nulls::LONG; n];
    let all_null_f64: Vec<f64> = vec![f64::NAN; n];

    let expected_int_cnt = mono_int.iter().filter(|&&v| v != nulls::INT).count();
    let expected_int_sum: i64 = mono_int
        .iter()
        .filter(|&&v| v != nulls::INT)
        .map(|&v| v as i64)
        .sum();
    let expected_long_cnt = mono_long.iter().filter(|&&v| v != nulls::LONG).count();
    let expected_long_sum: i128 = mono_long
        .iter()
        .filter(|&&v| v != nulls::LONG)
        .map(|&v| v as i128)
        .sum();
    let expected_ipv4_cnt = mono_ipv4.iter().filter(|&&v| v != nulls::IPV4).count();
    let expected_ipv4_sum: u64 = mono_ipv4
        .iter()
        .filter(|&&v| v != nulls::IPV4)
        .map(|&v| (v as u32) as u64)
        .sum();
    let expected_f32_cnt = smooth_f32.iter().filter(|v| !v.is_nan()).count();
    let expected_f64_cnt = smooth_f64.iter().filter(|v| !v.is_nan()).count();
    let expected_f64_sum: f64 = smooth_f64.iter().filter(|v| !v.is_nan()).copied().sum();

    let dir = tempfile::tempdir().expect("tempdir");

    for (ver_name, version) in [("v1", Version::V1), ("v2", Version::V2)] {
        for (codec_name, codec) in [
            ("lz4", CompressionOptions::Lz4Raw),
            ("zstd", CompressionOptions::Zstd(ZstdLevel::try_new(1).ok())),
            ("uncomp", CompressionOptions::Uncompressed),
        ] {
            let f32_cfg = if matches!(codec, CompressionOptions::Uncompressed) {
                explicit_bss
            } else {
                0
            };
            let f64_cfg = f32_cfg;
            let cols = vec![
                make_col(0, "ts_us", ColumnTypeTag::Timestamp, &mono_ts_us, 0),
                make_col_raw(1, "ts_ns", ts_ns_code, 0, &mono_ts_ns, 0),
                make_col(2, "i", ColumnTypeTag::Int, &mono_int, 0),
                make_col(3, "l", ColumnTypeTag::Long, &mono_long, 0),
                make_col(4, "ip", ColumnTypeTag::IPv4, &mono_ipv4, 0),
                make_col(5, "f32", ColumnTypeTag::Float, &smooth_f32, f32_cfg),
                make_col(6, "f64", ColumnTypeTag::Double, &smooth_f64, f64_cfg),
                make_col(
                    7,
                    "null_l",
                    ColumnTypeTag::Long,
                    &all_null_i64,
                    explicit_delta,
                ),
                make_col(
                    8,
                    "null_d",
                    ColumnTypeTag::Double,
                    &all_null_f64,
                    explicit_bss,
                ),
            ];
            let file_path = dir
                .path()
                .join(format!("duck_{ver_name}_{codec_name}.parquet"));
            {
                let mut file = std::fs::File::create(&file_path).unwrap();
                ParquetWriter::new(&mut file)
                    .with_version(version)
                    .with_compression(codec)
                    .with_data_page_size(Some(4_096)) // multi-page!
                    .finish(Partition {
                        table: "duck".to_string(),
                        columns: cols,
                    })
                    .unwrap();
            }
            let pq_bytes = std::fs::read(&file_path).unwrap();
            assert!(has_encoding(
                &pq_bytes,
                0,
                0,
                Pq2Encoding::DeltaBinaryPacked
            ));
            assert!(has_encoding(
                &pq_bytes,
                0,
                2,
                Pq2Encoding::DeltaBinaryPacked
            ));
            assert!(has_encoding(
                &pq_bytes,
                0,
                3,
                Pq2Encoding::DeltaBinaryPacked
            ));
            assert!(has_encoding(&pq_bytes, 0, 5, Pq2Encoding::ByteStreamSplit));
            assert!(has_encoding(&pq_bytes, 0, 6, Pq2Encoding::ByteStreamSplit));

            let sql = format!(
                "SELECT count(*), count(i), sum(i), count(l), sum(l), count(ip), sum(ip::UBIGINT), \
                 count(f32), count(f64), round(sum(f64), 2), count(null_l), count(null_d), \
                 min(epoch_us(ts_us)), max(epoch_us(ts_us)), min(epoch_ns(ts_ns)), max(epoch_ns(ts_ns)) \
                 FROM read_parquet('{}')",
                file_path.display()
            );
            let output = std::process::Command::new(&duckdb_bin)
                .args(["-csv", "-noheader", "-c", &sql])
                .output()
                .expect("run duckdb");
            assert!(
                output.status.success(),
                "DuckDB failed on {ver_name}/{codec_name}: stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );
            let line = String::from_utf8(output.stdout).unwrap();
            let fields: Vec<&str> = line.trim().split(',').collect();
            assert_eq!(fields.len(), 16, "unexpected DuckDB output: {line:?}");
            assert_eq!(fields[0].parse::<usize>().unwrap(), n);
            assert_eq!(fields[1].parse::<usize>().unwrap(), expected_int_cnt);
            assert_eq!(fields[2].parse::<i64>().unwrap(), expected_int_sum);
            assert_eq!(fields[3].parse::<usize>().unwrap(), expected_long_cnt);
            assert_eq!(fields[4].parse::<i128>().unwrap(), expected_long_sum);
            assert_eq!(fields[5].parse::<usize>().unwrap(), expected_ipv4_cnt);
            assert_eq!(fields[6].parse::<u64>().unwrap(), expected_ipv4_sum);
            assert_eq!(fields[7].parse::<usize>().unwrap(), expected_f32_cnt);
            assert_eq!(fields[8].parse::<usize>().unwrap(), expected_f64_cnt);
            let got_f64_sum = fields[9].parse::<f64>().unwrap();
            assert!(
                (got_f64_sum - (expected_f64_sum * 100.0).round() / 100.0).abs() < 1e-6,
                "{ver_name}/{codec_name}: f64 sum mismatch got {got_f64_sum} vs {expected_f64_sum}"
            );
            assert_eq!(fields[10].parse::<usize>().unwrap(), 0);
            assert_eq!(fields[11].parse::<usize>().unwrap(), 0);
            assert_eq!(fields[12].parse::<i64>().unwrap(), mono_ts_us[0]);
            assert_eq!(fields[13].parse::<i64>().unwrap(), mono_ts_us[n - 1]);
            assert_eq!(fields[14].parse::<i64>().unwrap(), mono_ts_ns[0]);
            assert_eq!(fields[15].parse::<i64>().unwrap(), mono_ts_ns[n - 1]);
        }

        // Also test DuckDB on extreme wrapping deltas (i64::MIN+1 / i64::MAX and i32::MIN+1 / i32::MAX)
        // and special floats (-0.0, +/-Inf, subnormals, MIN, MAX)
        let ext64 = vec![i64::MIN + 1, i64::MAX, i64::MIN + 1, 0, i64::MAX, -1];
        let ext32 = vec![i32::MIN + 1, i32::MAX, i32::MIN + 1, 0, i32::MAX, -1];
        let sp64 = vec![
            -0.0f64,
            0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN,
            f64::MAX,
        ];
        let cols = vec![
            make_col(0, "e64", ColumnTypeTag::Long, &ext64, explicit_delta),
            make_col(1, "e32", ColumnTypeTag::Int, &ext32, explicit_delta),
            make_col(2, "sp64", ColumnTypeTag::Double, &sp64, explicit_bss),
        ];
        let ext_path = dir.path().join(format!("duck_ext_{ver_name}.parquet"));
        {
            let mut file = std::fs::File::create(&ext_path).unwrap();
            ParquetWriter::new(&mut file)
                .with_version(version)
                .with_compression(CompressionOptions::Lz4Raw)
                .finish(Partition {
                    table: "ext".to_string(),
                    columns: cols,
                })
                .unwrap();
        }
        let sql = format!(
            "SELECT e64, e32, sp64, signbit(sp64) FROM read_parquet('{}')",
            ext_path.display()
        );
        let output = std::process::Command::new(&duckdb_bin)
            .args(["-csv", "-noheader", "-c", &sql])
            .output()
            .expect("run duckdb on extremes");
        assert!(
            output.status.success(),
            "DuckDB failed on extremes {ver_name}: stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        let lines: Vec<String> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(lines.len(), ext64.len());
        for i in 0..ext64.len() {
            let parts: Vec<&str> = lines[i].split(',').collect();
            assert_eq!(parts.len(), 4, "{ver_name} row {i}: {lines:?}");
            assert_eq!(
                parts[0].parse::<i64>().unwrap(),
                ext64[i],
                "{ver_name} e64[{i}]"
            );
            assert_eq!(
                parts[1].parse::<i32>().unwrap(),
                ext32[i],
                "{ver_name} e32[{i}]"
            );
            let got_f64: f64 = parts[2]
                .parse()
                .unwrap_or_else(|e| panic!("{ver_name} sp64[{i}] parse {:?}: {e}", parts[2]));
            let got_signbit: bool = parts[3]
                .parse()
                .unwrap_or_else(|e| panic!("{ver_name} signbit[{i}] parse {:?}: {e}", parts[3]));
            assert_eq!(
                got_signbit,
                sp64[i].is_sign_negative(),
                "{ver_name} sp64[{i}] signbit mismatch (raw={:?})",
                parts[2]
            );
            assert_eq!(
                got_f64.to_bits(),
                sp64[i].to_bits(),
                "{ver_name} sp64[{i}] bit mismatch (got={got_f64:?}, exp={:?})",
                sp64[i]
            );
        }
    }
}

fn build_varchar_bufs(values: &[Option<&str>]) -> (Vec<u8>, Vec<[u8; 16]>) {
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

fn build_string_bufs(values: &[Option<&str>]) -> (Vec<u8>, Vec<i64>) {
    let mut data = Vec::new();
    let mut offsets = Vec::with_capacity(values.len());
    for val in values {
        offsets.push(data.len() as i64);
        match val {
            None => data.extend_from_slice(&(-1i32).to_le_bytes()),
            Some(s) => {
                let utf16: Vec<u16> = s.encode_utf16().collect();
                data.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
                for u in utf16 {
                    data.extend_from_slice(&u.to_le_bytes());
                }
            }
        }
    }
    (data, offsets)
}

fn build_binary_bufs(values: &[Option<&[u8]>]) -> (Vec<u8>, Vec<i64>) {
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

fn column_compression(
    parquet_bytes: &[u8],
    rg_idx: usize,
    col_idx: usize,
) -> parquet2::compression::Compression {
    let meta = read_metadata(&mut Cursor::new(parquet_bytes)).expect("read_metadata");
    meta.row_groups[rg_idx].columns()[col_idx].compression()
}

#[test]
fn writer_compression_from_i64_decodes_auto_and_rejects_invalid() {
    use questdbr::parquet_write::{writer_compression_from_i64, WriterCompression};

    assert_eq!(
        writer_compression_from_i64(0).unwrap(),
        WriterCompression::Explicit(CompressionOptions::Uncompressed)
    );
    assert_eq!(
        writer_compression_from_i64(7).unwrap(),
        WriterCompression::Explicit(CompressionOptions::Lz4Raw)
    );
    // Wire id 8 = AUTO; level 0 defaults ZSTD part to level 1.
    assert_eq!(
        writer_compression_from_i64(8).unwrap(),
        WriterCompression::Auto(ZstdLevel::try_new(1).unwrap())
    );
    // Explicit ZSTD levels 1..=22 preserved under AUTO.
    for level in [1i64, 3, 22] {
        assert_eq!(
            writer_compression_from_i64((level << 32) | 8).unwrap(),
            WriterCompression::Auto(ZstdLevel::try_new(level as i32).unwrap())
        );
    }
    // Invalid codec ids and out-of-range AUTO levels fail cleanly.
    assert!(writer_compression_from_i64(-1).is_err());
    assert!(writer_compression_from_i64(9).is_err());
    assert!(writer_compression_from_i64((-1i64 << 32) | 8).is_err());
    assert!(writer_compression_from_i64((23i64 << 32) | 8).is_err());
}

#[test]
fn auto_compression_per_column_chunk_selection_and_bss_interaction() {
    use parquet2::compression::Compression as Pq2Compression;
    use questdbr::parquet_write::{writer_compression_from_i64, WriterCompression};

    // RG0 = 1_000 rows (wide varlen chunks >= 32 KiB -> ZSTD),
    // RG1 = 40 rows (tail row group < 32 KiB -> LZ4_RAW even on the same wide VARCHAR!).
    let n = 1_040usize;
    let rg_size = 1_000usize;

    let ts: Vec<i64> = (0..n)
        .map(|i| 1_700_000_000_000_000 + i as i64 * 1_000)
        .collect();
    let mono_int: Vec<i32> = (0..n).map(|i| 10_000 + i as i32 * 5).collect();
    let smooth_dbl: Vec<f64> = (0..n).map(|i| 100.0 + i as f64 * 0.0025).collect();
    let smooth_flt: Vec<f32> = (0..n).map(|i| 50.0 + i as f32 * 0.01).collect();
    let flags: Vec<u8> = (0..n).map(|i| (i % 2) as u8).collect();
    let uuids: Vec<[u8; 16]> = (0..n)
        .map(|i| {
            let mut b = [0u8; 16];
            b[..8].copy_from_slice(&(i as u64).to_le_bytes());
            b[8..].copy_from_slice(&((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)).to_le_bytes());
            b
        })
        .collect();

    // Wide high-cardinality VARCHAR (~96B/row -> ~96 KiB in RG0, ~3.8 KiB in RG1).
    let wide_vc_owned: Vec<String> = (0..n)
        .map(|i| {
            format!(
                "https://analytics.example.com/events/2026/05/session_{i:06}/page?utm_source=olap&k={i}"
            )
        })
        .collect();
    let wide_vc_refs: Vec<Option<&str>> = wide_vc_owned
        .iter()
        .enumerate()
        .map(|(i, s)| if i % 17 == 0 { None } else { Some(s.as_str()) })
        .collect();
    let (wide_vc_data, wide_vc_aux) = build_varchar_bufs(&wide_vc_refs);

    // Small inline VARCHAR (6B/row -> ~6 KiB < 32 KiB even in RG0 -> LZ4_RAW).
    let small_vc_owned: Vec<String> = (0..n).map(|i| format!("s{i:05}")).collect();
    let small_vc_refs: Vec<Option<&str>> =
        small_vc_owned.iter().map(|s| Some(s.as_str())).collect();
    let (small_vc_data, small_vc_aux) = build_varchar_bufs(&small_vc_refs);

    // All-NULL VARCHAR -> tiny RLE def-level page (< 32 KiB -> LZ4_RAW).
    let all_null_refs: Vec<Option<&str>> = vec![None; n];
    let (null_vc_data, null_vc_aux) = build_varchar_bufs(&all_null_refs);

    // Wide STRING (~96B/row -> >= 32 KiB in RG0 -> ZSTD).
    let (wide_str_data, wide_str_offs) = build_string_bufs(&wide_vc_refs);

    // Wide BINARY (~96B/row -> >= 32 KiB in RG0 -> ZSTD).
    let wide_bin_refs: Vec<Option<&[u8]>> = wide_vc_refs
        .iter()
        .map(|opt| opt.map(|s| s.as_bytes()))
        .collect();
    let (wide_bin_data, wide_bin_offs) = build_binary_bufs(&wide_bin_refs);

    // SYMBOL column with large strings (must ALWAYS stay LZ4_RAW under AUTO, never ZSTD).
    let sym_labels: Vec<String> = (0..256)
        .map(|i| format!("symbol_label_with_long_descriptive_name_{i:04}_padding_bytes"))
        .collect();
    let sym_label_refs: Vec<&str> = sym_labels.iter().map(String::as_str).collect();
    let (sym_chars, sym_offs) = common::encode::serialize_as_symbols(&sym_label_refs);
    let sym_keys: Vec<i32> = (0..n).map(|i| (i % 256) as i32).collect();

    // Per-column overrides (packed with +1 codec offset: 1=UNCOMPRESSED, 5=ZSTD, 6=LZ4_RAW, 7=AUTO).
    let ovr_lz4 = pack_config(0, 6, -1);
    let ovr_uncomp = pack_config(0, 1, -1);
    let ovr_zstd3 = pack_config(0, 5, 3);
    let ovr_auto3 = pack_config(0, 7, 3);

    let make_partition = |wide_ovr_cfg: i32| {
        let ts_col = Column::from_raw_data(
            0,
            "ts",
            ColumnType::new(ColumnTypeTag::Timestamp, 0).code(),
            0,
            n,
            as_bytes(&ts).as_ptr(),
            std::mem::size_of_val(ts.as_slice()),
            null(),
            0,
            null(),
            0,
            true,
            true,
            0,
        )
        .unwrap();
        let wide_vc_col = Column::from_raw_data(
            1,
            "wide_vc",
            ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
            0,
            n,
            wide_vc_data.as_ptr(),
            wide_vc_data.len(),
            as_bytes(&wide_vc_aux).as_ptr(),
            std::mem::size_of_val(wide_vc_aux.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        let small_vc_col = Column::from_raw_data(
            2,
            "small_vc",
            ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
            0,
            n,
            small_vc_data.as_ptr(),
            small_vc_data.len(),
            as_bytes(&small_vc_aux).as_ptr(),
            std::mem::size_of_val(small_vc_aux.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        let null_vc_col = Column::from_raw_data(
            3,
            "null_vc",
            ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
            0,
            n,
            null_vc_data.as_ptr(),
            null_vc_data.len(),
            as_bytes(&null_vc_aux).as_ptr(),
            std::mem::size_of_val(null_vc_aux.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        let wide_str_col = Column::from_raw_data(
            4,
            "wide_str",
            ColumnType::new(ColumnTypeTag::String, 0).code(),
            0,
            n,
            wide_str_data.as_ptr(),
            wide_str_data.len(),
            as_bytes(&wide_str_offs).as_ptr(),
            std::mem::size_of_val(wide_str_offs.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        let wide_bin_col = Column::from_raw_data(
            5,
            "wide_bin",
            ColumnType::new(ColumnTypeTag::Binary, 0).code(),
            0,
            n,
            wide_bin_data.as_ptr(),
            wide_bin_data.len(),
            as_bytes(&wide_bin_offs).as_ptr(),
            std::mem::size_of_val(wide_bin_offs.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        let sym_col = Column::from_raw_data(
            6,
            "sym",
            ColumnType::new(ColumnTypeTag::Symbol, 0).code(),
            0,
            n,
            as_bytes(&sym_keys).as_ptr(),
            std::mem::size_of_val(sym_keys.as_slice()),
            sym_chars.as_ptr(),
            sym_chars.len(),
            sym_offs.as_ptr(),
            sym_offs.len(),
            false,
            false,
            0,
        )
        .unwrap();
        let smooth_dbl_col = make_col(7, "smooth_dbl", ColumnTypeTag::Double, &smooth_dbl, 0);
        let smooth_flt_col = make_col(8, "smooth_flt", ColumnTypeTag::Float, &smooth_flt, 0);
        let mono_int_col = make_col(9, "mono_int", ColumnTypeTag::Int, &mono_int, 0);
        let flag_col = make_col(10, "flag", ColumnTypeTag::Boolean, &flags, 0);
        let uuid_col = make_col(11, "uid", ColumnTypeTag::Uuid, &uuids, 0);
        let ovr_lz4_vc_col = Column::from_raw_data(
            12,
            "ovr_vc",
            ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
            0,
            n,
            wide_vc_data.as_ptr(),
            wide_vc_data.len(),
            as_bytes(&wide_vc_aux).as_ptr(),
            std::mem::size_of_val(wide_vc_aux.as_slice()),
            null(),
            0,
            false,
            false,
            wide_ovr_cfg,
        )
        .unwrap();
        let ovr_uncomp_dbl_col = make_col(
            13,
            "ovr_uncomp_dbl",
            ColumnTypeTag::Double,
            &smooth_dbl,
            ovr_uncomp,
        );
        let ovr_zstd_int_col =
            make_col(14, "ovr_zstd_int", ColumnTypeTag::Int, &mono_int, ovr_zstd3);

        Partition {
            table: "auto_matrix".to_string(),
            columns: vec![
                ts_col,
                wide_vc_col,
                small_vc_col,
                null_vc_col,
                wide_str_col,
                wide_bin_col,
                sym_col,
                smooth_dbl_col,
                smooth_flt_col,
                mono_int_col,
                flag_col,
                uuid_col,
                ovr_lz4_vc_col,
                ovr_uncomp_dbl_col,
                ovr_zstd_int_col,
            ],
        }
    };

    for version in [Version::V1, Version::V2] {
        for auto_wire in [8i64, (3i64 << 32) | 8] {
            let policy = writer_compression_from_i64(auto_wire).unwrap();
            let mut buf = Cursor::new(Vec::new());
            ParquetWriter::new(&mut buf)
                .with_version(version)
                .with_compression(policy)
                .with_row_group_size(Some(rg_size))
                .finish(make_partition(ovr_lz4))
                .unwrap();
            let bytes = buf.into_inner();

            // RG 0 (1_000 rows): wide VARCHAR(1), wide STRING(4), wide BINARY(5) -> ZSTD.
            assert_eq!(column_compression(&bytes, 0, 1), Pq2Compression::Zstd);
            assert_eq!(column_compression(&bytes, 0, 4), Pq2Compression::Zstd);
            assert_eq!(column_compression(&bytes, 0, 5), Pq2Compression::Zstd);

            // RG 0: fixed-width, SYMBOL(6), small VARCHAR(2), all-NULL VARCHAR(3) -> LZ4_RAW.
            for col in [0usize, 2, 3, 6, 7, 8, 9, 10, 11] {
                assert_eq!(
                    column_compression(&bytes, 0, col),
                    Pq2Compression::Lz4Raw,
                    "RG0 col {col} must use LZ4_RAW under AUTO ({version:?}, wire={auto_wire})"
                );
            }

            // RG 0: BYTE_STREAM_SPLIT MUST activate on smooth_dbl(7) and smooth_flt(8) under AUTO!
            assert!(
                has_encoding(&bytes, 0, 7, Pq2Encoding::ByteStreamSplit),
                "smooth_dbl must use BYTE_STREAM_SPLIT under AUTO ({version:?})"
            );
            assert!(
                has_encoding(&bytes, 0, 8, Pq2Encoding::ByteStreamSplit),
                "smooth_flt must use BYTE_STREAM_SPLIT under AUTO ({version:?})"
            );

            // RG 0: explicit per-column overrides strictly honored.
            assert_eq!(column_compression(&bytes, 0, 12), Pq2Compression::Lz4Raw);
            assert_eq!(
                column_compression(&bytes, 0, 13),
                Pq2Compression::Uncompressed
            );
            assert!(
                !has_encoding(&bytes, 0, 13, Pq2Encoding::ByteStreamSplit),
                "per-column UNCOMPRESSED override must disable BYTE_STREAM_SPLIT"
            );
            assert_eq!(column_compression(&bytes, 0, 14), Pq2Compression::Zstd);

            // RG 1 (40 rows, < 32 KiB): wide varlen chunks dynamically fall back to LZ4_RAW!
            for col in [0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12] {
                assert_eq!(
                    column_compression(&bytes, 1, col),
                    Pq2Compression::Lz4Raw,
                    "small tail RG1 col {col} must use LZ4_RAW under AUTO"
                );
            }
            assert_eq!(column_compression(&bytes, 1, 14), Pq2Compression::Zstd);

            // Verify 100% readable by Arrow/parquet crate AND bit-for-bit values!
            let batches = read_parquet_batches(&bytes);
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, n);
            let mut row = 0usize;
            for batch in &batches {
                let vc = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .unwrap();
                let dbl = batch
                    .column(7)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    let expected_vc = wide_vc_refs[row];
                    assert_eq!(vc.is_valid(i), expected_vc.is_some());
                    if let Some(s) = expected_vc {
                        assert_eq!(vc.value(i), s);
                    }
                    assert_eq!(dbl.value(i).to_bits(), smooth_dbl[row].to_bits());
                    row += 1;
                }
            }
            assert_eq!(row, n);

            // Also verify readable by QuestDB's own ParquetDecoder across both row groups!
            let ta = TestAlloc::new();
            let alloc = ta.allocator();
            let mut reader = Cursor::new(&bytes);
            let decoder =
                ParquetDecoder::read(alloc.clone(), &mut reader, bytes.len() as u64).unwrap();
            assert_eq!(decoder.row_group_count, 2);
            let mut rgb = RowGroupBuffers::new(alloc);
            let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
            decoder
                .decode_row_group(
                    &mut ctx,
                    &mut rgb,
                    &[
                        (1, ColumnType::new(ColumnTypeTag::Varchar, 0)),
                        (7, ColumnType::new(ColumnTypeTag::Double, 0)),
                    ],
                    0,
                    0,
                    rg_size as u32,
                )
                .unwrap();
            let decoded_dbl: &[f64] = unsafe {
                std::slice::from_raw_parts(
                    rgb.column_buffers()[1].data_vec.as_ptr().cast::<f64>(),
                    rg_size,
                )
            };
            assert_eq!(decoded_dbl, &smooth_dbl[..rg_size]);
        }
    }

    // Explicit global codecs MUST NEVER be overridden (even on wide VARCHAR).
    for (explicit, expected_pq2) in [
        (CompressionOptions::Lz4Raw, Pq2Compression::Lz4Raw),
        (CompressionOptions::Snappy, Pq2Compression::Snappy),
        (
            CompressionOptions::Zstd(Some(ZstdLevel::try_new(1).unwrap())),
            Pq2Compression::Zstd,
        ),
        (
            CompressionOptions::Uncompressed,
            Pq2Compression::Uncompressed,
        ),
    ] {
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_compression(explicit)
            .with_row_group_size(Some(rg_size))
            .finish(make_partition(ovr_auto3))
            .unwrap();
        let bytes = buf.into_inner();
        // Columns without per-column override (0..=11) MUST keep the exact explicit codec.
        for col in 0..=11 {
            assert_eq!(
                column_compression(&bytes, 0, col),
                expected_pq2,
                "explicit global codec {explicit:?} must never be overridden on col {col}"
            );
        }
        // Per-column AUTO(3) override on col 12 (wide VARCHAR) picks ZSTD in RG0 and LZ4_RAW in RG1!
        assert_eq!(column_compression(&bytes, 0, 12), Pq2Compression::Zstd);
        assert_eq!(column_compression(&bytes, 1, 12), Pq2Compression::Lz4Raw);
    }

    // Verify WriterCompression::Auto directly via Rust API.
    let mut buf = Cursor::new(Vec::new());
    ParquetWriter::new(&mut buf)
        .with_compression(WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()))
        .with_row_group_size(Some(rg_size))
        .finish(make_partition(ovr_lz4))
        .unwrap();
    let bytes = buf.into_inner();
    assert_eq!(column_compression(&bytes, 0, 1), Pq2Compression::Zstd);
    assert_eq!(column_compression(&bytes, 0, 7), Pq2Compression::Lz4Raw);

    // Pin that ARRAY with raw_array_encoding = true (PhysicalType::ByteArray, > 32 KiB)
    // stays Lz4Raw under AUTO rather than being promoted to ZSTD.
    let arr_rows = 1_000usize;
    let arr_ts: Vec<i64> = (0..arr_rows)
        .map(|i| 1_700_000_000_000_000 + i as i64 * 1_000)
        .collect();
    let mut arr_data = Vec::new();
    let mut arr_aux: Vec<[u8; 16]> = Vec::with_capacity(arr_rows);
    for r in 0..arr_rows {
        let offset = arr_data.len();
        // 1D DOUBLE[] with 8 elements per row: 4B shape + 4B pad + 64B data = 72 KiB total (> 32 KiB).
        arr_data.extend_from_slice(&8i32.to_le_bytes());
        arr_data.extend_from_slice(&0i32.to_le_bytes());
        for e in 0..8usize {
            let v = (r as f64) * 0.25 + e as f64;
            arr_data.extend_from_slice(&v.to_le_bytes());
        }
        let size = arr_data.len() - offset;
        let mut entry = [0u8; 16];
        entry[0..8].copy_from_slice(&(offset as u64).to_le_bytes());
        entry[8..16].copy_from_slice(&(size as u64).to_le_bytes());
        arr_aux.push(entry);
    }
    let arr_url_owned: Vec<String> = (0..arr_rows)
        .map(|i| {
            format!("https://array-auto.example.org/events/2026/item_{i:06}?wide=true&payload=abc")
        })
        .collect();
    let arr_url_refs: Vec<Option<&str>> = arr_url_owned.iter().map(|s| Some(s.as_str())).collect();
    let (arr_url_data, arr_url_aux) = build_varchar_bufs(&arr_url_refs);

    let arr_col_type = qdb_core::col_type::encode_array_type(ColumnTypeTag::Double, 1).unwrap();
    let raw_arr_partition = Partition {
        table: "auto_raw_array".to_string(),
        columns: vec![
            Column::from_raw_data(
                0,
                "ts",
                ColumnType::new(ColumnTypeTag::Timestamp, 0).code(),
                0,
                arr_rows,
                as_bytes(&arr_ts).as_ptr(),
                std::mem::size_of_val(arr_ts.as_slice()),
                null(),
                0,
                null(),
                0,
                true,
                true,
                0,
            )
            .unwrap(),
            Column::from_raw_data(
                1,
                "wide_url",
                ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
                0,
                arr_rows,
                arr_url_data.as_ptr(),
                arr_url_data.len(),
                as_bytes(&arr_url_aux).as_ptr(),
                std::mem::size_of_val(arr_url_aux.as_slice()),
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
            Column::from_raw_data(
                2,
                "raw_arr",
                arr_col_type.code(),
                0,
                arr_rows,
                arr_data.as_ptr(),
                arr_data.len(),
                as_bytes(&arr_aux).as_ptr(),
                std::mem::size_of_val(arr_aux.as_slice()),
                null(),
                0,
                false,
                false,
                0,
            )
            .unwrap(),
        ],
    };

    let mut raw_arr_buf = Cursor::new(Vec::new());
    ParquetWriter::new(&mut raw_arr_buf)
        .with_raw_array_encoding(true)
        .with_compression(WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()))
        .finish(raw_arr_partition)
        .unwrap();
    let raw_arr_bytes = raw_arr_buf.into_inner();
    let raw_arr_meta = parquet2::read::read_metadata(&mut Cursor::new(&raw_arr_bytes)).unwrap();
    assert_eq!(
        raw_arr_meta.row_groups[0].columns()[2].physical_type(),
        parquet2::schema::types::PhysicalType::ByteArray,
        "raw_array_encoding=true must write ARRAY as PhysicalType::ByteArray"
    );
    assert_eq!(
        column_compression(&raw_arr_bytes, 0, 1),
        Pq2Compression::Zstd,
        "wide VARCHAR in raw-array table must use ZSTD under AUTO"
    );
    assert_eq!(
        column_compression(&raw_arr_bytes, 0, 2),
        Pq2Compression::Lz4Raw,
        "raw ARRAY (> 32 KiB ByteArray) must stay LZ4_RAW under AUTO"
    );

    let ta = TestAlloc::new();
    let alloc = ta.allocator();
    let mut reader = Cursor::new(&raw_arr_bytes);
    let decoder =
        ParquetDecoder::read(alloc.clone(), &mut reader, raw_arr_bytes.len() as u64).unwrap();
    let mut rgb = RowGroupBuffers::new(alloc);
    let mut ctx = DecodeContext::new(raw_arr_bytes.as_ptr(), raw_arr_bytes.len() as u64);
    decoder
        .decode_row_group(
            &mut ctx,
            &mut rgb,
            &[(2, arr_col_type)],
            0,
            0,
            arr_rows as u32,
        )
        .unwrap();
    assert_eq!(rgb.column_buffers()[0].aux_vec.len(), arr_rows * 16);
}

#[test]
fn high_entropy_short_circuit_with_auto_and_explicit_codecs_v1_and_v2() {
    use parquet2::compression::Compression as Pq2Compression;
    use questdbr::parquet_write::WriterCompression;

    // 4_096 rows x 64 bytes/row = 256 KiB of high-entropy binary payloads -> 4+ pages at 64 KiB page size.
    let n = 4_096usize;
    let mut rng = 0xCAFE_BABE_1234_5678u64;

    let ts: Vec<i64> = (0..n)
        .map(|i| 1_700_000_000_000_000 + i as i64 * 1_000)
        .collect();
    let rand_long: Vec<i64> = (0..n).map(|_| next_u64(&mut rng) as i64).collect();
    let rand_bin_owned: Vec<Vec<u8>> = (0..n)
        .map(|_| {
            let mut v = Vec::with_capacity(64);
            for _ in 0..8 {
                v.extend_from_slice(&next_u64(&mut rng).to_le_bytes());
            }
            v
        })
        .collect();
    let rand_bin_refs: Vec<Option<&[u8]>> =
        rand_bin_owned.iter().map(|v| Some(v.as_slice())).collect();
    let (rand_bin_data, rand_bin_offs) = build_binary_bufs(&rand_bin_refs);

    let url_owned: Vec<String> = (0..n)
        .map(|i| {
            format!(
                "https://cdn.example.org/assets/v2/bundle/module_{i:06}.js?cache=public&rev=2026"
            )
        })
        .collect();
    let url_refs: Vec<Option<&str>> = url_owned.iter().map(|s| Some(s.as_str())).collect();
    let (url_data, url_aux) = build_varchar_bufs(&url_refs);

    for version in [Version::V1, Version::V2] {
        let ts_col = Column::from_raw_data(
            0,
            "ts",
            ColumnType::new(ColumnTypeTag::Timestamp, 0).code(),
            0,
            n,
            as_bytes(&ts).as_ptr(),
            std::mem::size_of_val(ts.as_slice()),
            null(),
            0,
            null(),
            0,
            true,
            true,
            0,
        )
        .unwrap();
        let rand_long_col = make_col(1, "rand_long", ColumnTypeTag::Long, &rand_long, 0);
        let rand_bin_col = Column::from_raw_data(
            2,
            "rand_bin",
            ColumnType::new(ColumnTypeTag::Binary, 0).code(),
            0,
            n,
            rand_bin_data.as_ptr(),
            rand_bin_data.len(),
            as_bytes(&rand_bin_offs).as_ptr(),
            std::mem::size_of_val(rand_bin_offs.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();
        let url_col = Column::from_raw_data(
            3,
            "url",
            ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
            0,
            n,
            url_data.as_ptr(),
            url_data.len(),
            as_bytes(&url_aux).as_ptr(),
            std::mem::size_of_val(url_aux.as_slice()),
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_version(version)
            .with_compression(WriterCompression::Auto(ZstdLevel::try_new(1).unwrap()))
            .with_data_page_size(Some(64 * 1024))
            .with_min_compression_ratio(1.2)
            .finish(Partition {
                table: "high_entropy_auto".to_string(),
                columns: vec![ts_col, rand_long_col, rand_bin_col, url_col],
            })
            .unwrap();
        let bytes = buf.into_inner();

        // High-entropy random binary (2) and random i64 (1) fall back cleanly to Uncompressed.
        assert_eq!(
            column_compression(&bytes, 0, 1),
            Pq2Compression::Uncompressed,
            "high-entropy i64 must fall back to Uncompressed ({version:?})"
        );
        assert_eq!(
            column_compression(&bytes, 0, 2),
            Pq2Compression::Uncompressed,
            "high-entropy binary must short-circuit to Uncompressed ({version:?})"
        );
        // Compressible wide VARCHAR URL (3) stays ZSTD!
        assert_eq!(
            column_compression(&bytes, 0, 3),
            Pq2Compression::Zstd,
            "compressible wide VARCHAR must stay ZSTD ({version:?})"
        );

        // Verify full round-trip via BOTH Arrow/parquet crate AND qdbr ParquetDecoder!
        let batches = read_parquet_batches(&bytes);
        let mut row = 0usize;
        for batch in &batches {
            let rl = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let rb = batch
                .column(2)
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .unwrap();
            let u = batch
                .column(3)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                assert_eq!(rl.value(i), rand_long[row]);
                assert_eq!(rb.value(i), rand_bin_owned[row].as_slice());
                assert_eq!(u.value(i), url_owned[row].as_str());
                row += 1;
            }
        }
        assert_eq!(row, n);

        let ta = TestAlloc::new();
        let alloc = ta.allocator();
        let mut reader = Cursor::new(&bytes);
        let decoder = ParquetDecoder::read(alloc.clone(), &mut reader, bytes.len() as u64).unwrap();
        let mut rgb = RowGroupBuffers::new(alloc);
        let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
        decoder
            .decode_row_group(
                &mut ctx,
                &mut rgb,
                &[
                    (1, ColumnType::new(ColumnTypeTag::Long, 0)),
                    (2, ColumnType::new(ColumnTypeTag::Binary, 0)),
                    (3, ColumnType::new(ColumnTypeTag::Varchar, 0)),
                ],
                0,
                0,
                n as u32,
            )
            .unwrap();
        let decoded_long: &[i64] = unsafe {
            std::slice::from_raw_parts(rgb.column_buffers()[0].data_vec.as_ptr().cast::<i64>(), n)
        };
        assert_eq!(decoded_long, rand_long.as_slice());
    }
}
