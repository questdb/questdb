use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use num_traits::AsPrimitive;
use parquet2::compression::CompressionOptions;
use parquet2::encoding::hybrid_rle::{encode_bool, encode_u32};
use parquet2::encoding::Encoding;
use parquet2::metadata::Descriptor;
use parquet2::page::{DataPage, DataPageHeader, DataPageHeaderV1, DictPage, Page};
use parquet2::schema::types::{
    FieldInfo, ParquetType, PhysicalType, PrimitiveLogicalType, PrimitiveType,
};
use parquet2::schema::Repetition;
use parquet2::statistics::{serialize_statistics, PrimitiveStatistics};
use parquet2::types::NativeType;
use parquet2::write::Version;
use qdb_core::col_type::{encode_array_type, ColumnType, ColumnTypeTag};
use questdbr::allocator::{AcVec, MemTracking, QdbAllocator};
use questdbr::parquet::{QdbMetaCol, QdbMetaColFormat};
use questdbr::parquet_read::decode::decode_page;
use questdbr::parquet_read::page;
use questdbr::parquet_read::ColumnChunkBuffers;
use questdbr::parquet_write::bench::{
    array_to_raw_page, binary_to_page, boolean_to_page, bytes_to_page, int_slice_to_page_notnull,
    int_slice_to_page_nullable, slice_to_page_simd, string_to_page, symbol_to_pages,
    varchar_to_page, WriteOptions,
};
use questdbr::parquet_write::schema::column_type_to_parquet_type;
use questdbr::parquet_write::Nullable;
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;

const ROW_COUNT: usize = 100_000;
const NULL_PCTS: [u8; 2] = [0, 20];
const DICT_CARDINALITIES: [usize; 4] = [10, 100, 256, 1000];

const INT_ENCODINGS: [Encoding; 2] = [Encoding::Plain, Encoding::DeltaBinaryPacked];
const LEN_ENCODINGS: [Encoding; 2] = [Encoding::Plain, Encoding::DeltaLengthByteArray];

fn is_null_at(i: usize, null_pct: u8) -> bool {
    null_pct > 0 && (i % 100) < null_pct as usize
}

fn null_pcts(nullable: bool) -> &'static [u8] {
    if nullable {
        &NULL_PCTS
    } else {
        &NULL_PCTS[..1]
    }
}

#[derive(Debug, Copy, Clone)]
struct BenchGeoByte(i8);

impl Nullable for BenchGeoByte {
    fn is_null(&self) -> bool {
        self.0 == -1
    }
}

impl AsPrimitive<i32> for BenchGeoByte {
    fn as_(self) -> i32 {
        self.0 as i32
    }
}

#[derive(Debug, Copy, Clone)]
struct BenchGeoShort(i16);

impl Nullable for BenchGeoShort {
    fn is_null(&self) -> bool {
        self.0 == -1
    }
}

impl AsPrimitive<i32> for BenchGeoShort {
    fn as_(self) -> i32 {
        self.0 as i32
    }
}

#[derive(Debug, Copy, Clone)]
struct BenchGeoInt(i32);

impl Nullable for BenchGeoInt {
    fn is_null(&self) -> bool {
        self.0 == -1
    }
}

impl AsPrimitive<i32> for BenchGeoInt {
    fn as_(self) -> i32 {
        self.0
    }
}

#[derive(Debug, Copy, Clone)]
struct BenchGeoLong(i64);

impl Nullable for BenchGeoLong {
    fn is_null(&self) -> bool {
        self.0 == -1
    }
}

impl AsPrimitive<i64> for BenchGeoLong {
    fn as_(self) -> i64 {
        self.0
    }
}

#[derive(Debug, Copy, Clone)]
struct BenchIPv4(i32);

impl Nullable for BenchIPv4 {
    fn is_null(&self) -> bool {
        self.0 == 0
    }
}

impl AsPrimitive<i32> for BenchIPv4 {
    fn as_(self) -> i32 {
        self.0
    }
}

struct BenchAllocator {
    _mem_tracking: Box<MemTracking>,
    _tagged_used: Box<AtomicUsize>,
    allocator: QdbAllocator,
}

impl BenchAllocator {
    fn new() -> Self {
        let mem_tracking = Box::new(MemTracking::new());
        let tagged_used = Box::new(AtomicUsize::new(0));
        let allocator = QdbAllocator::new(&*mem_tracking, std::ptr::null(), &*tagged_used, 65);
        Self {
            _mem_tracking: mem_tracking,
            _tagged_used: tagged_used,
            allocator,
        }
    }

    fn allocator(&self) -> QdbAllocator {
        self.allocator.clone()
    }
}

struct BenchCase {
    name: String,
    page: DataPage,
    dict: Option<DictPage>,
    col_info: QdbMetaCol,
    row_count: usize,
}

struct DecodeBenchState {
    _alloc: BenchAllocator,
    bufs: ColumnChunkBuffers,
}

impl DecodeBenchState {
    fn new() -> Self {
        let alloc = BenchAllocator::new();
        let bufs = ColumnChunkBuffers::new(alloc.allocator());
        Self {
            _alloc: alloc,
            bufs,
        }
    }
}

fn write_options() -> WriteOptions {
    WriteOptions {
        write_statistics: true,
        version: Version::V1,
        compression: CompressionOptions::Uncompressed,
        row_group_size: None,
        data_page_size: None,
        raw_array_encoding: true,
        bloom_filter_fpp: 0.01,
        min_compression_ratio: 0.0,
    }
}

fn primitive_type_for(column_type: ColumnType) -> PrimitiveType {
    let raw_array_encoding = column_type.tag() == ColumnTypeTag::Array;
    let parquet_type =
        column_type_to_parquet_type(0, "col", column_type, false, raw_array_encoding)
            .expect("parquet type");

    match parquet_type {
        ParquetType::PrimitiveType(prim) => prim,
        ParquetType::GroupType { .. } => panic!("expected primitive type"),
    }
}

// Like `primitive_type_for`, but forces `Repetition::Required`. Used by the
// notnull encoder paths (`int_slice_to_page_notnull`), which assert that the
// parquet schema has Required repetition. Byte/Short/Char are now declared
// Optional at the schema level, so we override here just for the bench.
fn required_primitive_type_for(column_type: ColumnType) -> PrimitiveType {
    let raw_array_encoding = column_type.tag() == ColumnTypeTag::Array;
    let parquet_type = column_type_to_parquet_type(0, "col", column_type, true, raw_array_encoding)
        .expect("parquet type");

    match parquet_type {
        ParquetType::PrimitiveType(prim) => prim,
        ParquetType::GroupType { .. } => panic!("expected primitive type"),
    }
}

fn data_page_from(page: Page) -> DataPage {
    match page {
        Page::Data(page) => page,
        Page::Dict(_) => panic!("unexpected dict page"),
    }
}

fn enc_label(encoding: Encoding) -> &'static str {
    match encoding {
        Encoding::Plain => "plain",
        Encoding::DeltaBinaryPacked => "delta_bp",
        Encoding::DeltaLengthByteArray => "delta_len",
        Encoding::RleDictionary => "dict",
        Encoding::PlainDictionary => "dict_plain",
        _ => "enc",
    }
}

fn build_case(
    name: String,
    page: DataPage,
    dict: Option<DictPage>,
    column_type: ColumnType,
    format: Option<QdbMetaColFormat>,
    row_count: usize,
) -> BenchCase {
    build_case_ascii(name, page, dict, column_type, format, None, row_count)
}

fn build_case_ascii(
    name: String,
    page: DataPage,
    dict: Option<DictPage>,
    column_type: ColumnType,
    format: Option<QdbMetaColFormat>,
    ascii: Option<bool>,
    row_count: usize,
) -> BenchCase {
    BenchCase {
        name,
        page,
        dict,
        col_info: QdbMetaCol {
            column_type,
            column_top: 0,
            format,
            ascii,
            id: None,
        },
        row_count,
    }
}

fn make_i8_data(row_count: usize, null_pct: u8, null_value: i8) -> Vec<i8> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let base = if null_pct > 0 {
            (i % 120) as i8
        } else {
            (i as i8).wrapping_add(1)
        };
        let v = if is_null_at(i, null_pct) {
            null_value
        } else if base == null_value {
            base.wrapping_add(1)
        } else {
            base
        };
        data.push(v);
    }
    data
}

fn make_i16_data(row_count: usize, null_pct: u8, null_value: i16) -> Vec<i16> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let base = if null_pct > 0 {
            (i % 32000) as i16
        } else {
            (i as i16).wrapping_add(1)
        };
        let v = if is_null_at(i, null_pct) {
            null_value
        } else if base == null_value {
            base.wrapping_add(1)
        } else {
            base
        };
        data.push(v);
    }
    data
}

fn make_char_data(row_count: usize) -> Vec<u16> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        data.push((i as u16).wrapping_add(1));
    }
    data
}

fn make_i32_data(row_count: usize, null_pct: u8, null_value: i32) -> Vec<i32> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let v = if is_null_at(i, null_pct) {
            null_value
        } else {
            i as i32
        };
        data.push(v);
    }
    data
}

fn make_i64_data(row_count: usize, null_pct: u8, null_value: i64) -> Vec<i64> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let v = if is_null_at(i, null_pct) {
            null_value
        } else {
            i as i64
        };
        data.push(v);
    }
    data
}

/// Pseudo-random values from the whole range of the type.
fn make_random_i64_data(row_count: usize, null_pct: u8) -> Vec<i64> {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    (0..row_count)
        .map(|i| {
            state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            if is_null_at(i, null_pct) {
                i64::MIN
            } else {
                // The low bits of the state have short periods.
                (state ^ state >> 32) as i64
            }
        })
        .collect()
}

/// As [`make_random_i64_data`], for `i32`.
fn make_random_i32_data(row_count: usize, null_pct: u8) -> Vec<i32> {
    make_random_i64_data(row_count, null_pct)
        .into_iter()
        .map(|value| {
            if value == i64::MIN {
                i32::MIN
            } else {
                value as i32
            }
        })
        .collect()
}

/// Ascending values that differ by pseudo-random steps.
fn make_uneven_i64_data(row_count: usize, null_pct: u8, max_step: u64) -> Vec<i64> {
    let mut value = 1_700_000_000_000_000;
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    (0..row_count)
        .map(|i| {
            state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            value += ((state >> 32) % max_step) as i64;
            if is_null_at(i, null_pct) {
                i64::MIN
            } else {
                value
            }
        })
        .collect()
}

/// As [`make_uneven_i64_data`], for `i32`.
fn make_uneven_i32_data(row_count: usize, null_pct: u8, max_step: u64) -> Vec<i32> {
    make_uneven_i64_data(row_count, null_pct, max_step)
        .into_iter()
        .map(|value| match value {
            i64::MIN => i32::MIN,
            _ => (value - 1_700_000_000_000_000) as i32,
        })
        .collect()
}

fn decimal_primitive_type(
    physical_type: PhysicalType,
    precision: usize,
    scale: usize,
) -> PrimitiveType {
    PrimitiveType {
        field_info: FieldInfo {
            name: "dec_col".to_string(),
            repetition: Repetition::Optional,
            id: None,
        },
        logical_type: Some(PrimitiveLogicalType::Decimal(precision, scale)),
        converted_type: None,
        physical_type,
    }
}

fn decimal_col_type(precision: u8, scale: u8) -> ColumnType {
    ColumnType::new_decimal(precision, scale).expect("valid decimal column type")
}

fn make_decimal_i32_data(row_count: usize, null_pct: u8) -> Vec<i32> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let v = if is_null_at(i, null_pct) {
            i32::MIN
        } else {
            ((i as i32 % 60_001) - 30_000).wrapping_mul(17)
        };
        data.push(v);
    }
    data
}

fn make_decimal_i64_data(row_count: usize, null_pct: u8) -> Vec<i64> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let v = if is_null_at(i, null_pct) {
            i64::MIN
        } else {
            ((i as i64 % 2_000_001) - 1_000_000).wrapping_mul(1_003)
        };
        data.push(v);
    }
    data
}

fn be_from_i64(value: i64, len: usize) -> Vec<u8> {
    let sign = if value < 0 { 0xFF } else { 0x00 };
    let mut out = vec![sign; len];
    let be = value.to_be_bytes();
    if len >= be.len() {
        out[len - be.len()..].copy_from_slice(&be);
    } else {
        out.copy_from_slice(&be[be.len() - len..]);
    }
    out
}

fn make_decimal_var_data(row_count: usize, null_pct: u8, max_len: usize) -> BinaryData {
    let mut data = Vec::new();
    let mut offsets = Vec::with_capacity(row_count);
    for i in 0..row_count {
        offsets.push(data.len() as i64);
        if is_null_at(i, null_pct) {
            data.extend_from_slice(&(-1i64).to_le_bytes());
            continue;
        }
        let len = 1 + (i % max_len);
        let value = ((i as i64 % 20_001) - 10_000).wrapping_mul(13);
        let be = be_from_i64(value, len);
        data.extend_from_slice(&(be.len() as i64).to_le_bytes());
        data.extend_from_slice(&be);
    }
    BinaryData { data, offsets }
}

fn make_decimal_var_dict_values(cardinality: usize, max_len: usize) -> Vec<Vec<u8>> {
    (0..cardinality)
        .map(|i| {
            let len = 1 + (i % max_len);
            let value = ((i as i64 % 20_001) - 10_000).wrapping_mul(13);
            be_from_i64(value, len)
        })
        .collect()
}

fn decimal_flba_null_value<const N: usize>() -> [u8; N] {
    let mut null_value = [0u8; N];
    let null_bytes = i64::MIN.to_le_bytes();
    for i in 0..N {
        null_value[i] = null_bytes[i % null_bytes.len()];
    }
    null_value
}

fn make_decimal_flba_data<const N: usize>(row_count: usize, null_pct: u8) -> Vec<[u8; N]> {
    let null_value = decimal_flba_null_value::<N>();
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            data.push(null_value);
        } else {
            let value = ((i as i64 % 20_001) - 10_000).wrapping_mul(7);
            let mut be: [u8; N] = be_from_i64(value, N).try_into().expect("fixed length");
            if be == null_value {
                be[0] ^= 1;
            }
            data.push(be);
        }
    }
    data
}

fn make_decimal_flba_dict_values<const N: usize>(cardinality: usize) -> Vec<[u8; N]> {
    let null_value = decimal_flba_null_value::<N>();
    let mut values = Vec::with_capacity(cardinality);
    for i in 0..cardinality {
        let value = ((i as i64 % 20_001) - 10_000).wrapping_mul(7);
        let mut be: [u8; N] = be_from_i64(value, N).try_into().expect("fixed length");
        if be == null_value {
            be[0] ^= 1;
        }
        values.push(be);
    }
    values
}

fn make_f32_data(row_count: usize, null_pct: u8) -> Vec<f32> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let v = if is_null_at(i, null_pct) {
            f32::NAN
        } else {
            i as f32
        };
        data.push(v);
    }
    data
}

fn make_f64_data(row_count: usize, null_pct: u8) -> Vec<f64> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let v = if is_null_at(i, null_pct) {
            f64::NAN
        } else {
            i as f64
        };
        data.push(v);
    }
    data
}

fn make_boolean_data(row_count: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        data.push((i % 2) as u8);
    }
    data
}

fn boolean_to_rle_data_page(
    slice: &[u8],
    column_top: usize,
    primitive_type: PrimitiveType,
) -> DataPage {
    let num_rows = column_top + slice.len();
    let mut data_buffer = vec![0u8; 4];
    let payload_start = data_buffer.len();

    let iter = (0..num_rows).map(|i| {
        if i < column_top {
            false
        } else {
            slice[i - column_top] != 0
        }
    });
    encode_bool(&mut data_buffer, iter, num_rows).expect("encode boolean rle");

    let payload_len = (data_buffer.len() - payload_start) as i32;
    data_buffer[..4].copy_from_slice(&payload_len.to_le_bytes());

    let header = DataPageHeader::V1(DataPageHeaderV1 {
        num_values: num_rows as i32,
        encoding: Encoding::Rle.into(),
        definition_level_encoding: Encoding::Rle.into(),
        repetition_level_encoding: Encoding::Rle.into(),
        statistics: None,
    });

    DataPage::new(
        header,
        data_buffer,
        Descriptor {
            primitive_type,
            max_def_level: 0,
            max_rep_level: 0,
        },
        Some(num_rows),
    )
}

struct BinaryData {
    data: Vec<u8>,
    offsets: Vec<i64>,
}

fn make_binary_data(row_count: usize, null_pct: u8) -> BinaryData {
    let values: Vec<Vec<u8>> = (0..8)
        .map(|i| vec![i as u8; 8 + (i as usize % 5)])
        .collect();

    let mut data = Vec::new();
    let mut offsets = Vec::with_capacity(row_count);

    for i in 0..row_count {
        offsets.push(data.len() as i64);
        if is_null_at(i, null_pct) {
            data.extend_from_slice(&(-1i64).to_le_bytes());
        } else {
            let value = &values[i % values.len()];
            data.extend_from_slice(&(value.len() as i64).to_le_bytes());
            data.extend_from_slice(value);
        }
    }

    BinaryData { data, offsets }
}

struct StringData {
    data: Vec<u8>,
    offsets: Vec<i64>,
}

fn make_string_data(row_count: usize, null_pct: u8) -> StringData {
    let values: Vec<String> = (0..8).map(|i| format!("str{i}")).collect();

    let mut data = Vec::new();
    let mut offsets = Vec::with_capacity(row_count);

    for i in 0..row_count {
        offsets.push(data.len() as i64);
        if is_null_at(i, null_pct) {
            data.extend_from_slice(&(-1i32).to_le_bytes());
        } else {
            let value = &values[i % values.len()];
            let utf16: Vec<u16> = value.encode_utf16().collect();
            data.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
            for u in utf16 {
                data.extend_from_slice(&u.to_le_bytes());
            }
        }
    }

    StringData { data, offsets }
}

fn append_offset(aux: &mut Vec<u8>, offset: usize) {
    aux.extend_from_slice(&(offset as u16).to_le_bytes());
    aux.extend_from_slice(&((offset >> 16) as u32).to_le_bytes());
}

struct VarcharData {
    data: Vec<u8>,
    aux: Vec<[u8; 16]>,
}

fn make_varchar_data_sized(row_count: usize, null_pct: u8, str_len: usize) -> VarcharData {
    const HEADER_FLAG_INLINED: u8 = 1 << 0;
    const HEADER_FLAG_ASCII: u8 = 1 << 1;
    const HEADER_FLAG_ASCII_32: u32 = 1 << 1;
    const HEADER_FLAG_NULL: u8 = 1 << 2;
    const HEADER_FLAGS_WIDTH: u32 = 4;
    const VARCHAR_MAX_BYTES_FULLY_INLINED: usize = 9;
    const VARCHAR_INLINED_PREFIX_BYTES: usize = 6;

    let values: Vec<Vec<u8>> = (0..8)
        .map(|i| {
            let base = format!("v{i}");
            let mut v = base.into_bytes();
            while v.len() < str_len {
                v.push(b'a' + (v.len() % 26) as u8);
            }
            v.truncate(str_len);
            v
        })
        .collect();

    let mut data = Vec::new();
    let mut aux_bytes = Vec::with_capacity(row_count * 16);

    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            aux_bytes.push(HEADER_FLAG_NULL);
            aux_bytes.extend_from_slice(&[0u8; 9]);
            append_offset(&mut aux_bytes, data.len());
            continue;
        }

        let value = &values[i % values.len()];
        let size = value.len();
        if size <= VARCHAR_MAX_BYTES_FULLY_INLINED {
            let header = ((size as u8) << HEADER_FLAGS_WIDTH as u8)
                | HEADER_FLAG_INLINED
                | HEADER_FLAG_ASCII;
            aux_bytes.push(header);
            aux_bytes.extend_from_slice(value);
            if size < VARCHAR_MAX_BYTES_FULLY_INLINED {
                let pad = VARCHAR_MAX_BYTES_FULLY_INLINED - size;
                aux_bytes.resize(aux_bytes.len() + pad, 0u8);
            }
            append_offset(&mut aux_bytes, data.len());
        } else {
            let header = ((size as u32) << HEADER_FLAGS_WIDTH) | HEADER_FLAG_ASCII_32;
            aux_bytes.extend_from_slice(&header.to_le_bytes());
            aux_bytes.extend_from_slice(&value[..VARCHAR_INLINED_PREFIX_BYTES]);
            let offset = data.len();
            data.extend_from_slice(value);
            append_offset(&mut aux_bytes, offset);
        }
    }

    let aux: Vec<[u8; 16]> = aux_bytes.as_chunks::<16>().0.to_vec();

    VarcharData { data, aux }
}

struct ArrayData {
    data: Vec<u8>,
    aux: Vec<[u8; 16]>,
}

fn make_array_data(row_count: usize, null_pct: u8) -> ArrayData {
    let values: Vec<Vec<u8>> = (0..8)
        .map(|i| vec![i as u8; 16 + (i as usize % 4) * 8])
        .collect();

    let mut data = Vec::new();
    let mut aux = Vec::with_capacity(row_count);

    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            let mut entry = [0u8; 16];
            let offset = data.len() as u64;
            let size = 0u64;
            entry[..8].copy_from_slice(&offset.to_le_bytes());
            entry[8..].copy_from_slice(&size.to_le_bytes());
            aux.push(entry);
            continue;
        }

        let value = &values[i % values.len()];
        let offset = data.len() as u64;
        let size = value.len() as u64;
        let mut entry = [0u8; 16];
        entry[..8].copy_from_slice(&offset.to_le_bytes());
        entry[8..].copy_from_slice(&size.to_le_bytes());
        aux.push(entry);
        data.extend_from_slice(value);
    }

    ArrayData { data, aux }
}

struct SymbolData {
    keys: Vec<i32>,
    offsets: Vec<u64>,
    chars: Vec<u8>,
}

fn make_symbol_data(row_count: usize, null_pct: u8) -> SymbolData {
    let values: Vec<String> = (0..16).map(|i| format!("sym{i}")).collect();

    let mut symbol_chars = Vec::new();
    let mut symbol_offsets = Vec::new();
    for value in &values {
        symbol_offsets.push(symbol_chars.len() as u64);
        let utf16: Vec<u16> = value.encode_utf16().collect();
        symbol_chars.extend_from_slice(&(utf16.len() as u32).to_le_bytes());
        for u in utf16 {
            symbol_chars.extend_from_slice(&u.to_le_bytes());
        }
    }

    let mut keys = Vec::with_capacity(row_count);
    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            keys.push(-1i32);
        } else {
            keys.push((i % values.len()) as i32);
        }
    }

    SymbolData {
        keys,
        offsets: symbol_offsets,
        chars: symbol_chars,
    }
}

fn make_long128_data(row_count: usize, null_pct: u8) -> Vec<[u8; 16]> {
    let mut null_value = [0u8; 16];
    let null_bytes = i64::MIN.to_le_bytes();
    for i in 0..16 {
        null_value[i] = null_bytes[i % null_bytes.len()];
    }

    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            data.push(null_value);
        } else {
            data.push((i as u128).to_le_bytes());
        }
    }
    data
}

fn make_long256_data(row_count: usize, null_pct: u8) -> Vec<[u8; 32]> {
    let mut null_value = [0u8; 32];
    let null_bytes = i64::MIN.to_le_bytes();
    for i in 0..32 {
        null_value[i] = null_bytes[i % null_bytes.len()];
    }

    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            data.push(null_value);
        } else {
            let mut value = [0u8; 32];
            for (j, b) in value.iter_mut().enumerate() {
                *b = (i as u8).wrapping_add(j as u8);
            }
            data.push(value);
        }
    }
    data
}

fn int96_primitive_type() -> PrimitiveType {
    PrimitiveType::from_physical("col".to_string(), PhysicalType::Int96)
}

fn make_int96_data(row_count: usize, null_pct: u8) -> Vec<[u8; 12]> {
    const JULIAN_UNIX_EPOCH: u32 = 2_440_588;

    let null_value = {
        let mut v = [0u8; 12];
        let long_bytes = i64::MIN.to_le_bytes();
        for i in 0..12 {
            v[i] = long_bytes[i % long_bytes.len()];
        }
        v
    };

    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            data.push(null_value);
        } else {
            let julian_date = JULIAN_UNIX_EPOCH + 18000 + (i / 1000) as u32;
            let nanos_in_day = (i % 1000) as u64 * 1_000_000_000;
            let mut bytes = [0u8; 12];
            bytes[0..8].copy_from_slice(&nanos_in_day.to_le_bytes());
            bytes[8..12].copy_from_slice(&julian_date.to_le_bytes());
            if bytes == null_value {
                bytes[0] = 1;
            }
            data.push(bytes);
        }
    }
    data
}

fn make_int96_dict_data(row_count: usize, null_pct: u8, cardinality: usize) -> Vec<[u32; 3]> {
    const JULIAN_UNIX_EPOCH: u32 = 2_440_588;

    (0..row_count)
        .map(|i| {
            if is_null_at(i, null_pct) {
                [0u32; 3]
            } else {
                let j = i % cardinality;
                let julian_date = JULIAN_UNIX_EPOCH + 18000 + (j / 1000) as u32;
                let nanos_in_day = (j % 1000) as u64 * 1_000_000_000;
                [
                    nanos_in_day as u32,
                    (nanos_in_day >> 32) as u32,
                    julian_date,
                ]
            }
        })
        .collect()
}

fn make_byte_dict_data(row_count: usize, null_pct: u8, cardinality: usize) -> Vec<i32> {
    let card = cardinality.min(120);
    (0..row_count)
        .map(|i| {
            if is_null_at(i, null_pct) {
                0i32
            } else {
                ((i % card) + 1) as i32
            }
        })
        .collect()
}

fn make_short_dict_data(row_count: usize, null_pct: u8, cardinality: usize) -> Vec<i32> {
    (0..row_count)
        .map(|i| {
            if is_null_at(i, null_pct) {
                0i32
            } else {
                ((i % cardinality) + 1) as i32
            }
        })
        .collect()
}

fn make_i32_dict_data(row_count: usize, null_pct: u8, cardinality: usize) -> Vec<i32> {
    (0..row_count)
        .map(|i| {
            if is_null_at(i, null_pct) {
                i32::MIN
            } else {
                (i % cardinality) as i32
            }
        })
        .collect()
}

fn make_i64_dict_data(row_count: usize, null_pct: u8, cardinality: usize) -> Vec<i64> {
    (0..row_count)
        .map(|i| {
            if is_null_at(i, null_pct) {
                i64::MIN
            } else {
                (i % cardinality) as i64
            }
        })
        .collect()
}

fn make_f32_dict_data(row_count: usize, null_pct: u8, cardinality: usize) -> Vec<f32> {
    (0..row_count)
        .map(|i| {
            if is_null_at(i, null_pct) {
                f32::NAN
            } else {
                (i % cardinality) as f32
            }
        })
        .collect()
}

fn make_f64_dict_data(row_count: usize, null_pct: u8, cardinality: usize) -> Vec<f64> {
    (0..row_count)
        .map(|i| {
            if is_null_at(i, null_pct) {
                f64::NAN
            } else {
                (i % cardinality) as f64
            }
        })
        .collect()
}

fn dict_bit_width(max: u64) -> u8 {
    (64 - max.leading_zeros()) as u8
}

/// Build RLE dictionary-encoded DataPage + DictPage for fixed-size values.
///
/// Null rows (determined by `null_pct` and `is_null_at`) are excluded from the
/// dictionary and encoded via definition levels. Statistics (min/max/null_count)
/// are computed from the typed values.
fn build_fixed_rle_dict_pages<T: NativeType>(
    data: &[T],
    null_pct: u8,
    row_count: usize,
    primitive_type: PrimitiveType,
) -> (DataPage, DictPage) {
    let elem_size = std::mem::size_of::<T>();
    let raw_data: &[u8] = unsafe {
        std::slice::from_raw_parts(data.as_ptr() as *const u8, std::mem::size_of_val(data))
    };

    let mut dict_map: HashMap<&[u8], u32> = HashMap::new();
    let mut dict_entries: Vec<&[u8]> = Vec::new();
    let mut indices: Vec<u32> = Vec::new();
    let mut null_count = 0usize;
    let mut min_value: Option<T> = None;
    let mut max_value: Option<T> = None;

    for (i, &val) in data.iter().enumerate().take(row_count) {
        if is_null_at(i, null_pct) {
            null_count += 1;
            continue;
        }

        min_value = Some(match min_value {
            Some(m) => {
                if val.ord(&m) == std::cmp::Ordering::Less {
                    val
                } else {
                    m
                }
            }
            None => val,
        });
        max_value = Some(match max_value {
            Some(m) => {
                if val.ord(&m) == std::cmp::Ordering::Greater {
                    val
                } else {
                    m
                }
            }
            None => val,
        });

        let start = i * elem_size;
        let raw_val = &raw_data[start..start + elem_size];
        let idx = match dict_map.get(raw_val) {
            Some(&idx) => idx,
            None => {
                let idx = dict_entries.len() as u32;
                dict_map.insert(raw_val, idx);
                dict_entries.push(raw_val);
                idx
            }
        };
        indices.push(idx);
    }

    let mut dict_buffer = Vec::with_capacity(dict_entries.len() * elem_size);
    for entry in &dict_entries {
        dict_buffer.extend_from_slice(entry);
    }

    let max_key = if dict_entries.is_empty() {
        0u32
    } else {
        dict_entries.len() as u32 - 1
    };
    let bits_per_key = dict_bit_width(max_key as u64);

    // Build data page: definition levels (V1) + RLE-encoded indices
    let mut data_buffer = Vec::new();

    // Definition levels with V1 length prefix
    data_buffer.extend_from_slice(&[0u8; 4]);
    let dl_start = data_buffer.len();
    let def_levels = (0..row_count).map(|i| !is_null_at(i, null_pct));
    encode_bool(&mut data_buffer, def_levels, row_count).unwrap();
    let dl_len = (data_buffer.len() - dl_start) as i32;
    data_buffer[dl_start - 4..dl_start].copy_from_slice(&dl_len.to_le_bytes());

    // RLE-encoded dictionary indices
    let non_null_len = indices.len();
    data_buffer.push(bits_per_key);
    encode_u32(
        &mut data_buffer,
        indices.into_iter(),
        non_null_len,
        bits_per_key as u32,
    )
    .unwrap();

    let statistics = serialize_statistics(
        &(PrimitiveStatistics::<T> {
            primitive_type: primitive_type.clone(),
            null_count: Some(null_count as i64),
            distinct_count: None,
            min_value,
            max_value,
        }),
    );

    let header = DataPageHeader::V1(DataPageHeaderV1 {
        num_values: row_count as i32,
        encoding: Encoding::RleDictionary.into(),
        definition_level_encoding: Encoding::Rle.into(),
        repetition_level_encoding: Encoding::Rle.into(),
        statistics: Some(statistics),
    });
    let data_page = DataPage::new(
        header,
        data_buffer,
        Descriptor {
            primitive_type,
            max_def_level: 1,
            max_rep_level: 0,
        },
        Some(row_count),
    );

    let dict_page = DictPage::new(dict_buffer, dict_entries.len(), false);

    (data_page, dict_page)
}

/// Build RLE dictionary-encoded DataPage + DictPage for variable-length values.
///
/// `unique_values` provides the dictionary entries. Non-null row `i` maps to
/// `unique_values[i % unique_values.len()]`. The dict page stores entries in
/// the Parquet variable-length format (u32 LE length + bytes).
fn build_var_rle_dict_pages(
    unique_values: &[Vec<u8>],
    null_pct: u8,
    row_count: usize,
    primitive_type: PrimitiveType,
) -> (DataPage, DictPage) {
    let cardinality = unique_values.len();
    let mut indices: Vec<u32> = Vec::new();
    let mut null_count = 0usize;

    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            null_count += 1;
            continue;
        }
        indices.push((i % cardinality) as u32);
    }

    // Dict buffer: for each entry, u32 LE length + bytes
    let mut dict_buffer = Vec::new();
    for value in unique_values {
        dict_buffer.extend_from_slice(&(value.len() as u32).to_le_bytes());
        dict_buffer.extend_from_slice(value);
    }

    let max_key = if unique_values.is_empty() {
        0u32
    } else {
        unique_values.len() as u32 - 1
    };
    let bits_per_key = dict_bit_width(max_key as u64);

    // Build data page: definition levels (V1) + RLE-encoded indices
    let mut data_buffer = Vec::new();

    if null_count > 0 {
        // Definition levels with V1 length prefix
        data_buffer.extend_from_slice(&[0u8; 4]);
        let dl_start = data_buffer.len();
        let def_levels = (0..row_count).map(|i| !is_null_at(i, null_pct));
        encode_bool(&mut data_buffer, def_levels, row_count).unwrap();
        let dl_len = (data_buffer.len() - dl_start) as i32;
        data_buffer[dl_start - 4..dl_start].copy_from_slice(&dl_len.to_le_bytes());
    }

    // RLE-encoded dictionary indices
    let non_null_len = indices.len();
    data_buffer.push(bits_per_key);
    encode_u32(
        &mut data_buffer,
        indices.into_iter(),
        non_null_len,
        bits_per_key as u32,
    )
    .unwrap();

    let max_def_level = if null_count > 0 { 1 } else { 0 };

    let header = DataPageHeader::V1(DataPageHeaderV1 {
        num_values: row_count as i32,
        encoding: Encoding::RleDictionary.into(),
        definition_level_encoding: Encoding::Rle.into(),
        repetition_level_encoding: Encoding::Rle.into(),
        statistics: None,
    });
    let data_page = DataPage::new(
        header,
        data_buffer,
        Descriptor {
            primitive_type,
            max_def_level,
            max_rep_level: 0,
        },
        Some(row_count),
    );

    let dict_page = DictPage::new(dict_buffer, unique_values.len(), false);

    (data_page, dict_page)
}

/// Build RLE dictionary-encoded DataPage + DictPage for fixed-size byte values.
fn build_fixed_bytes_rle_dict_pages<const N: usize>(
    unique_values: &[[u8; N]],
    null_pct: u8,
    row_count: usize,
    primitive_type: PrimitiveType,
) -> (DataPage, DictPage) {
    let cardinality = unique_values.len();
    let mut indices: Vec<u32> = Vec::new();
    let mut null_count = 0usize;

    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            null_count += 1;
            continue;
        }
        indices.push((i % cardinality) as u32);
    }

    let mut dict_buffer = Vec::with_capacity(unique_values.len() * N);
    for value in unique_values {
        dict_buffer.extend_from_slice(value);
    }

    let max_key = if unique_values.is_empty() {
        0u32
    } else {
        unique_values.len() as u32 - 1
    };
    let bits_per_key = dict_bit_width(max_key as u64);

    let mut data_buffer = Vec::new();
    if null_count > 0 {
        data_buffer.extend_from_slice(&[0u8; 4]);
        let dl_start = data_buffer.len();
        let def_levels = (0..row_count).map(|i| !is_null_at(i, null_pct));
        encode_bool(&mut data_buffer, def_levels, row_count).expect("encode def levels");
        let dl_len = (data_buffer.len() - dl_start) as i32;
        data_buffer[dl_start - 4..dl_start].copy_from_slice(&dl_len.to_le_bytes());
    }

    let non_null_len = indices.len();
    data_buffer.push(bits_per_key);
    encode_u32(
        &mut data_buffer,
        indices.into_iter(),
        non_null_len,
        bits_per_key as u32,
    )
    .expect("encode indices");

    let max_def_level = if null_count > 0 { 1 } else { 0 };
    let header = DataPageHeader::V1(DataPageHeaderV1 {
        num_values: row_count as i32,
        encoding: Encoding::RleDictionary.into(),
        definition_level_encoding: Encoding::Rle.into(),
        repetition_level_encoding: Encoding::Rle.into(),
        statistics: None,
    });
    let data_page = DataPage::new(
        header,
        data_buffer,
        Descriptor {
            primitive_type,
            max_def_level,
            max_rep_level: 0,
        },
        Some(row_count),
    );

    let dict_page = DictPage::new(dict_buffer, unique_values.len(), false);
    (data_page, dict_page)
}

/// Number of f64 elements per array row in LIST-encoded array benchmarks.
const ARRAY_ELEMS_PER_ROW: usize = 4;

/// Build a plain DataPage for 1D `Double[]` using Parquet LIST encoding
/// (`PhysicalType::Double` with rep/def levels).
///
/// Schema: optional group col (LIST) { repeated group list { optional double element; } }
///   max_rep_level = 1, max_def_level = 3
///   def_level 0 = null array, 3 = non-null element
///
/// Each non-null row has `ARRAY_ELEMS_PER_ROW` non-null elements.
fn build_array_list_plain_page(row_count: usize, null_pct: u8) -> DataPage {
    let max_rep_level: i16 = 1;
    let max_def_level: i16 = 3;

    let mut rep_levels: Vec<u32> = Vec::new();
    let mut def_levels: Vec<u32> = Vec::new();
    let mut values: Vec<f64> = Vec::new();

    for i in 0..row_count {
        if is_null_at(i, null_pct) {
            rep_levels.push(0);
            def_levels.push(0);
        } else {
            for j in 0..ARRAY_ELEMS_PER_ROW {
                rep_levels.push(if j == 0 { 0 } else { 1 });
                def_levels.push(3);
                values.push((i * ARRAY_ELEMS_PER_ROW + j) as f64);
            }
        }
    }

    let num_values = rep_levels.len();

    let mut data_buffer = Vec::new();

    // Rep levels (V1 length-prefixed)
    data_buffer.extend_from_slice(&[0u8; 4]);
    let rl_start = data_buffer.len();
    encode_u32(&mut data_buffer, rep_levels.into_iter(), num_values, 1).unwrap();
    let rl_len = (data_buffer.len() - rl_start) as i32;
    data_buffer[rl_start - 4..rl_start].copy_from_slice(&rl_len.to_le_bytes());

    // Def levels (V1 length-prefixed)
    data_buffer.extend_from_slice(&[0u8; 4]);
    let dl_start = data_buffer.len();
    encode_u32(&mut data_buffer, def_levels.into_iter(), num_values, 2).unwrap();
    let dl_len = (data_buffer.len() - dl_start) as i32;
    data_buffer[dl_start - 4..dl_start].copy_from_slice(&dl_len.to_le_bytes());

    // Plain f64 values
    for v in &values {
        data_buffer.extend_from_slice(&v.to_le_bytes());
    }

    let primitive_type = PrimitiveType::from_physical("col".to_string(), PhysicalType::Double);

    let header = DataPageHeader::V1(DataPageHeaderV1 {
        num_values: num_values as i32,
        encoding: Encoding::Plain.into(),
        definition_level_encoding: Encoding::Rle.into(),
        repetition_level_encoding: Encoding::Rle.into(),
        statistics: None,
    });

    DataPage::new(
        header,
        data_buffer,
        Descriptor {
            primitive_type,
            max_def_level,
            max_rep_level,
        },
        Some(num_values),
    )
}

fn make_ipv4_data(row_count: usize, null_pct: u8) -> Vec<i32> {
    let mut data = Vec::with_capacity(row_count);
    for i in 0..row_count {
        let v = if is_null_at(i, null_pct) {
            0
        } else {
            (0x0A00_0000u32 + (i as u32 % 255) + 1) as i32
        };
        data.push(v);
    }
    data
}

macro_rules! simd_cases {
    ($cases:ident, $opts:ident, $name:literal, $tag:ident,
     $encodings:expr, |$np:ident| $data:expr) => {
        for &encoding in $encodings {
            let enc = enc_label(encoding);
            for &$np in null_pcts(true) {
                let data = $data;
                let ct = ColumnType::new(ColumnTypeTag::$tag, 0);
                let pt = primitive_type_for(ct);
                let page = data_page_from(
                    slice_to_page_simd(&data, 0, $opts.clone(), pt, encoding, None).expect("page"),
                );
                $cases.push(build_case(
                    format!(
                        concat!($name, "_{enc}_n{null_pct}"),
                        enc = enc,
                        null_pct = $np
                    ),
                    page,
                    None,
                    ct,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    };
}

macro_rules! int_notnull_cases {
    ($cases:ident, $opts:ident, $name:literal, $tag:ident,
     $T:ty, $U:ty, |$np:ident| $data:expr) => {
        for &encoding in &INT_ENCODINGS {
            let enc = enc_label(encoding);
            for &$np in null_pcts(false) {
                let data: Vec<$T> = $data;
                let ct = ColumnType::new(ColumnTypeTag::$tag, 0);
                let pt = required_primitive_type_for(ct);
                let page = data_page_from(
                    int_slice_to_page_notnull::<$T, $U>(
                        &data,
                        0,
                        $opts.clone(),
                        pt,
                        encoding,
                        None,
                    )
                    .expect("page"),
                );
                $cases.push(build_case(
                    format!(
                        concat!($name, "_{enc}_n{null_pct}"),
                        enc = enc,
                        null_pct = $np
                    ),
                    page,
                    None,
                    ct,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    };
}

macro_rules! int_nullable_cases {
    ($cases:ident, $opts:ident, $name:literal, $tag:ident,
     $T:ty, $U:ty, |$np:ident| $data:expr) => {
        for &encoding in &INT_ENCODINGS {
            let enc = enc_label(encoding);
            for &$np in null_pcts(true) {
                let data: Vec<$T> = $data;
                let ct = ColumnType::new(ColumnTypeTag::$tag, 0);
                let pt = primitive_type_for(ct);
                let page = data_page_from(
                    int_slice_to_page_nullable::<$T, $U, false>(
                        &data,
                        0,
                        $opts.clone(),
                        pt,
                        encoding,
                        None,
                    )
                    .expect("page"),
                );
                $cases.push(build_case(
                    format!(
                        concat!($name, "_{enc}_n{null_pct}"),
                        enc = enc,
                        null_pct = $np
                    ),
                    page,
                    None,
                    ct,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    };
}

macro_rules! bytes_cases {
    ($cases:ident, $opts:ident, $name:literal, $tag:ident,
     $swap:expr, |$np:ident| $data:expr) => {
        for &$np in null_pcts(true) {
            let data = $data;
            let ct = ColumnType::new(ColumnTypeTag::$tag, 0);
            let pt = primitive_type_for(ct);
            let page = data_page_from(
                bytes_to_page(&data, $swap, 0, $opts.clone(), pt, None).expect("page"),
            );
            $cases.push(build_case(
                format!(concat!($name, "_plain_n{null_pct}"), null_pct = $np),
                page,
                None,
                ct,
                None,
                ROW_COUNT,
            ));
        }
    };
}

macro_rules! fixed_dict_cases {
    ($cases:ident, $name:literal, $tag:ident, $T:ty,
     |$np:ident, $card:ident| $data:expr) => {
        for &$card in &DICT_CARDINALITIES {
            for &$np in null_pcts(true) {
                let data: Vec<$T> = $data;
                let ct = ColumnType::new(ColumnTypeTag::$tag, 0);
                let pt = primitive_type_for(ct);
                let (page, dict) = build_fixed_rle_dict_pages(&data, $np, ROW_COUNT, pt);
                $cases.push(build_case(
                    format!(
                        concat!($name, "_dict_c{card}_n{null_pct}"),
                        card = $card,
                        null_pct = $np,
                    ),
                    page,
                    Some(dict),
                    ct,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    };
}

macro_rules! decimal_flba_cases {
    ($cases:ident, $opts:ident, $src_len:expr, $precision:expr, $scale:expr, $label:literal) => {{
        let primitive_type = decimal_primitive_type(
            PhysicalType::FixedLenByteArray($src_len),
            $precision,
            $scale,
        );
        let column_type = decimal_col_type($precision as u8, $scale as u8);

        for &null_pct in null_pcts(true) {
            let data = make_decimal_flba_data::<$src_len>(ROW_COUNT, null_pct);
            let page = data_page_from(
                bytes_to_page(&data, false, 0, $opts.clone(), primitive_type.clone(), None)
                    .expect("page"),
            );
            $cases.push(build_case(
                format!(concat!($label, "_plain_n{null_pct}"), null_pct = null_pct),
                page,
                None,
                column_type,
                None,
                ROW_COUNT,
            ));
        }

        for &card in &DICT_CARDINALITIES {
            for &null_pct in null_pcts(true) {
                let values = make_decimal_flba_dict_values::<$src_len>(card);
                let (page, dict) = build_fixed_bytes_rle_dict_pages(
                    &values,
                    null_pct,
                    ROW_COUNT,
                    primitive_type.clone(),
                );
                $cases.push(build_case(
                    format!(
                        concat!($label, "_dict_c{card}_n{null_pct}"),
                        card = card,
                        null_pct = null_pct
                    ),
                    page,
                    Some(dict),
                    column_type,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    }};
}

fn build_cases() -> Vec<BenchCase> {
    let mut cases = Vec::new();
    let options = write_options();

    // Boolean — unique page function, not worth a macro
    for &null_pct in null_pcts(false) {
        let data = make_boolean_data(ROW_COUNT);
        let column_type = ColumnType::new(ColumnTypeTag::Boolean, 0);
        let primitive_type = primitive_type_for(column_type);
        let page = data_page_from(
            boolean_to_page(&data, 0, options, primitive_type.clone()).expect("page"),
        );
        cases.push(build_case(
            format!("boolean_plain_n{null_pct}"),
            page,
            None,
            column_type,
            None,
            ROW_COUNT,
        ));

        let rle_page = boolean_to_rle_data_page(&data, 0, primitive_type);
        cases.push(build_case(
            format!("boolean_rle_n{null_pct}"),
            rle_page,
            None,
            column_type,
            None,
            ROW_COUNT,
        ));
    }

    // Non-nullable integer types (widened via int_slice_to_page_notnull)
    int_notnull_cases!(cases, options, "byte", Byte, i8, i32, |np| make_i8_data(
        ROW_COUNT, np, 0
    ));
    int_notnull_cases!(cases, options, "short", Short, i16, i32, |np| {
        make_i16_data(ROW_COUNT, np, 0)
    });
    int_notnull_cases!(
        cases,
        options,
        "char",
        Char,
        u16,
        i32,
        |_np| make_char_data(ROW_COUNT)
    );

    // SIMD-path types (slice_to_page_simd)
    simd_cases!(cases, options, "int", Int, &INT_ENCODINGS, |np| {
        make_i32_data(ROW_COUNT, np, i32::MIN)
    });
    simd_cases!(cases, options, "long", Long, &INT_ENCODINGS, |np| {
        make_i64_data(ROW_COUNT, np, i64::MIN)
    });
    simd_cases!(cases, options, "date", Date, &INT_ENCODINGS, |np| {
        make_i64_data(ROW_COUNT, np, i64::MIN)
    });
    simd_cases!(
        cases,
        options,
        "timestamp",
        Timestamp,
        &INT_ENCODINGS,
        |np| make_i64_data(ROW_COUNT, np, i64::MIN)
    );
    // Evenly spaced values leave the delta encoding with nothing to pack.
    simd_cases!(
        cases,
        options,
        "timestamp_steps_below_100",
        Timestamp,
        &[Encoding::DeltaBinaryPacked],
        |np| make_uneven_i64_data(ROW_COUNT, np, 100)
    );
    simd_cases!(
        cases,
        options,
        "timestamp_steps_below_1m",
        Timestamp,
        &[Encoding::DeltaBinaryPacked],
        |np| make_uneven_i64_data(ROW_COUNT, np, 1_000_000)
    );
    simd_cases!(
        cases,
        options,
        "int_steps_below_100",
        Int,
        &[Encoding::DeltaBinaryPacked],
        |np| make_uneven_i32_data(ROW_COUNT, np, 100)
    );
    simd_cases!(
        cases,
        options,
        "int_random",
        Int,
        &[Encoding::DeltaBinaryPacked],
        |np| make_random_i32_data(ROW_COUNT, np)
    );
    simd_cases!(
        cases,
        options,
        "long_random",
        Long,
        &[Encoding::DeltaBinaryPacked],
        |np| make_random_i64_data(ROW_COUNT, np)
    );
    simd_cases!(
        cases,
        options,
        "timestamp_steps_below_1h",
        Timestamp,
        &[Encoding::DeltaBinaryPacked],
        |np| make_uneven_i64_data(ROW_COUNT, np, 3_600_000_000)
    );
    simd_cases!(cases, options, "float", Float, &[Encoding::Plain], |np| {
        make_f32_data(ROW_COUNT, np)
    });
    simd_cases!(cases, options, "double", Double, &[Encoding::Plain], |np| {
        make_f64_data(ROW_COUNT, np)
    });

    // Int96 timestamp (plain) — external Parquet files may use Int96 physical type
    {
        let int96_pt = int96_primitive_type();
        for &null_pct in null_pcts(true) {
            let data = make_int96_data(ROW_COUNT, null_pct);
            let page = data_page_from(
                bytes_to_page(&data, false, 0, options, int96_pt.clone(), None).expect("page"),
            );
            cases.push(build_case(
                format!("timestamp_int96_plain_n{null_pct}"),
                page,
                None,
                ColumnType::new(ColumnTypeTag::Timestamp, 0),
                None,
                ROW_COUNT,
            ));
        }
    }

    // RLE dictionary-encoded fixed-size types
    fixed_dict_cases!(cases, "byte", Byte, i32, |np, card| make_byte_dict_data(
        ROW_COUNT, np, card
    ));
    fixed_dict_cases!(cases, "short", Short, i32, |np, card| make_short_dict_data(
        ROW_COUNT, np, card
    ));
    fixed_dict_cases!(cases, "int", Int, i32, |np, card| make_i32_dict_data(
        ROW_COUNT, np, card
    ));
    fixed_dict_cases!(cases, "long", Long, i64, |np, card| make_i64_dict_data(
        ROW_COUNT, np, card
    ));
    fixed_dict_cases!(cases, "date", Date, i64, |np, card| make_i64_dict_data(
        ROW_COUNT, np, card
    ));
    fixed_dict_cases!(cases, "timestamp", Timestamp, i64, |np, card| {
        make_i64_dict_data(ROW_COUNT, np, card)
    });

    // Int96 timestamp (RLE dictionary)
    {
        let int96_pt = int96_primitive_type();
        for &card in &DICT_CARDINALITIES {
            for &null_pct in null_pcts(true) {
                let data = make_int96_dict_data(ROW_COUNT, null_pct, card);
                let ct = ColumnType::new(ColumnTypeTag::Timestamp, 0);
                let (page, dict) =
                    build_fixed_rle_dict_pages(&data, null_pct, ROW_COUNT, int96_pt.clone());
                cases.push(build_case(
                    format!(
                        "timestamp_int96_dict_c{card}_n{null_pct}",
                        card = card,
                        null_pct = null_pct,
                    ),
                    page,
                    Some(dict),
                    ct,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    }

    fixed_dict_cases!(cases, "float", Float, f32, |np, card| make_f32_dict_data(
        ROW_COUNT, np, card
    ));
    fixed_dict_cases!(cases, "double", Double, f64, |np, card| make_f64_dict_data(
        ROW_COUNT, np, card
    ));

    // Decimal (physical Int32) -> Decimal32
    {
        let precision = 9usize;
        let scale = 2usize;
        let primitive_type = decimal_primitive_type(PhysicalType::Int32, precision, scale);
        let column_type = decimal_col_type(precision as u8, scale as u8);

        for &null_pct in null_pcts(true) {
            let data = make_decimal_i32_data(ROW_COUNT, null_pct);
            let page = data_page_from(
                int_slice_to_page_nullable::<i32, i32, false>(
                    &data,
                    0,
                    options,
                    primitive_type.clone(),
                    Encoding::Plain,
                    None,
                )
                .expect("page"),
            );
            cases.push(build_case(
                format!("decimal_int32_plain_n{null_pct}"),
                page,
                None,
                column_type,
                None,
                ROW_COUNT,
            ));
        }

        for &card in &DICT_CARDINALITIES {
            for &null_pct in null_pcts(true) {
                let data = make_i32_dict_data(ROW_COUNT, null_pct, card);
                let (page, dict) =
                    build_fixed_rle_dict_pages(&data, null_pct, ROW_COUNT, primitive_type.clone());
                cases.push(build_case(
                    format!("decimal_int32_dict_c{card}_n{null_pct}"),
                    page,
                    Some(dict),
                    column_type,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    }

    // Decimal (physical Int64) -> Decimal64
    {
        let precision = 18usize;
        let scale = 3usize;
        let primitive_type = decimal_primitive_type(PhysicalType::Int64, precision, scale);
        let column_type = decimal_col_type(precision as u8, scale as u8);

        for &encoding in &INT_ENCODINGS {
            let enc = enc_label(encoding);
            for &null_pct in null_pcts(true) {
                let data = make_decimal_i64_data(ROW_COUNT, null_pct);
                let page = data_page_from(
                    int_slice_to_page_nullable::<i64, i64, false>(
                        &data,
                        0,
                        options,
                        primitive_type.clone(),
                        encoding,
                        None,
                    )
                    .expect("page"),
                );
                cases.push(build_case(
                    format!("decimal_int64_{enc}_n{null_pct}"),
                    page,
                    None,
                    column_type,
                    None,
                    ROW_COUNT,
                ));
            }
        }

        for &card in &DICT_CARDINALITIES {
            for &null_pct in null_pcts(true) {
                let data = make_i64_dict_data(ROW_COUNT, null_pct, card);
                let (page, dict) =
                    build_fixed_rle_dict_pages(&data, null_pct, ROW_COUNT, primitive_type.clone());
                cases.push(build_case(
                    format!("decimal_int64_dict_c{card}_n{null_pct}"),
                    page,
                    Some(dict),
                    column_type,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    }

    // Decimal (physical ByteArray) -> Decimal64 / Decimal128
    for (precision, scale, label) in [(18usize, 3usize, "dec64"), (30usize, 4usize, "dec128")] {
        let primitive_type = decimal_primitive_type(PhysicalType::ByteArray, precision, scale);
        let column_type = decimal_col_type(precision as u8, scale as u8);

        for &null_pct in null_pcts(true) {
            let data = make_decimal_var_data(ROW_COUNT, null_pct, 12);
            let page = data_page_from(
                binary_to_page(
                    &data.offsets,
                    &data.data,
                    0,
                    options,
                    primitive_type.clone(),
                    Encoding::Plain,
                    None,
                )
                .expect("page"),
            );
            cases.push(build_case(
                format!("decimal_byte_array_{label}_plain_n{null_pct}"),
                page,
                None,
                column_type,
                None,
                ROW_COUNT,
            ));
        }

        for &card in &DICT_CARDINALITIES {
            for &null_pct in null_pcts(true) {
                let values = make_decimal_var_dict_values(card, 12);
                let (page, dict) =
                    build_var_rle_dict_pages(&values, null_pct, ROW_COUNT, primitive_type.clone());
                cases.push(build_case(
                    format!("decimal_byte_array_{label}_dict_c{card}_n{null_pct}"),
                    page,
                    Some(dict),
                    column_type,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    }

    // Decimal (physical FixedLenByteArray), including odd src_len values.
    // Decimal64 target (precision 18): odd len < 8, exact 8, odd len > 8, and wider truncation case.
    decimal_flba_cases!(cases, options, 7, 18usize, 3usize, "decimal_flba7_dec64");
    decimal_flba_cases!(cases, options, 8, 18usize, 3usize, "decimal_flba8_dec64");
    decimal_flba_cases!(cases, options, 9, 18usize, 3usize, "decimal_flba9_dec64");
    decimal_flba_cases!(cases, options, 15, 18usize, 3usize, "decimal_flba15_dec64");
    decimal_flba_cases!(cases, options, 16, 18usize, 3usize, "decimal_flba16_dec64");

    // Decimal128 target (precision 30): odd len < 16, exact 16, odd len > 16.
    decimal_flba_cases!(cases, options, 15, 30usize, 4usize, "decimal_flba15_dec128");
    decimal_flba_cases!(cases, options, 16, 30usize, 4usize, "decimal_flba16_dec128");
    decimal_flba_cases!(cases, options, 17, 30usize, 4usize, "decimal_flba17_dec128");

    // Decimal256 target (precision 60): odd len close to 32 to exercise multi-word sign-extension.
    decimal_flba_cases!(cases, options, 31, 60usize, 6usize, "decimal_flba31_dec256");
    decimal_flba_cases!(cases, options, 32, 60usize, 6usize, "decimal_flba32_dec256");

    // Variable-length types — each uses a different page function with different args
    for &encoding in &LEN_ENCODINGS {
        let enc = enc_label(encoding);
        for &null_pct in null_pcts(true) {
            let data = make_string_data(ROW_COUNT, null_pct);
            let column_type = ColumnType::new(ColumnTypeTag::String, 0);
            let primitive_type = primitive_type_for(column_type);
            let page = data_page_from(
                string_to_page(
                    &data.offsets,
                    &data.data,
                    0,
                    options,
                    primitive_type,
                    encoding,
                    None,
                )
                .expect("page"),
            );
            cases.push(build_case(
                format!("string_{enc}_n{null_pct}"),
                page,
                None,
                column_type,
                None,
                ROW_COUNT,
            ));
        }
    }

    // String — RLE dictionary
    for &card in &DICT_CARDINALITIES {
        for &null_pct in null_pcts(true) {
            let values: Vec<Vec<u8>> = (0..card).map(|i| format!("str{i}").into_bytes()).collect();
            let column_type = ColumnType::new(ColumnTypeTag::String, 0);
            let primitive_type = primitive_type_for(column_type);
            let (page, dict) =
                build_var_rle_dict_pages(&values, null_pct, ROW_COUNT, primitive_type);
            cases.push(build_case(
                format!("string_dict_c{card}_n{null_pct}"),
                page,
                Some(dict),
                column_type,
                None,
                ROW_COUNT,
            ));
        }
    }

    for &encoding in &LEN_ENCODINGS {
        let enc = enc_label(encoding);
        for &str_len in &[2usize, 200] {
            for &null_pct in null_pcts(true) {
                let data = make_varchar_data_sized(ROW_COUNT, null_pct, str_len);
                let column_type = ColumnType::new(ColumnTypeTag::Varchar, 0);
                let primitive_type = primitive_type_for(column_type);
                let page = data_page_from(
                    varchar_to_page(
                        &data.aux,
                        &data.data,
                        0,
                        options,
                        primitive_type,
                        encoding,
                        None,
                    )
                    .expect("page"),
                );
                cases.push(build_case(
                    format!("varchar_{enc}_s{str_len}_n{null_pct}"),
                    page,
                    None,
                    column_type,
                    None,
                    ROW_COUNT,
                ));
            }
        }
    }

    // VarcharSlice — same page data as Varchar, decoded as VarcharSlice
    for &str_len in &[2usize, 200] {
        for &null_pct in null_pcts(true) {
            let data = make_varchar_data_sized(ROW_COUNT, null_pct, str_len);
            let varchar_type = ColumnType::new(ColumnTypeTag::Varchar, 0);
            let primitive_type = primitive_type_for(varchar_type);
            let page = data_page_from(
                varchar_to_page(
                    &data.aux,
                    &data.data,
                    0,
                    options,
                    primitive_type,
                    Encoding::DeltaLengthByteArray,
                    None,
                )
                .expect("page"),
            );
            let column_type = ColumnType::new(ColumnTypeTag::VarcharSlice, 0);
            cases.push(build_case_ascii(
                format!("varchar_slice_delta_len_s{str_len}_n{null_pct}"),
                page,
                None,
                column_type,
                None,
                Some(true),
                ROW_COUNT,
            ));
        }
    }

    // Varchar — RLE dictionary
    for &card in &DICT_CARDINALITIES {
        for &null_pct in null_pcts(true) {
            let values: Vec<Vec<u8>> = (0..card).map(|i| format!("v{i}").into_bytes()).collect();
            let column_type = ColumnType::new(ColumnTypeTag::Varchar, 0);
            let primitive_type = primitive_type_for(column_type);
            let (page, dict) =
                build_var_rle_dict_pages(&values, null_pct, ROW_COUNT, primitive_type);
            let slice_primitive_type = primitive_type_for(column_type);
            let (slice_page, slice_dict) =
                build_var_rle_dict_pages(&values, null_pct, ROW_COUNT, slice_primitive_type);
            cases.push(build_case_ascii(
                format!("varchar_slice_dict_c{card}_n{null_pct}"),
                slice_page,
                Some(slice_dict),
                ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
                None,
                Some(true),
                ROW_COUNT,
            ));
            cases.push(build_case(
                format!("varchar_dict_c{card}_n{null_pct}"),
                page,
                Some(dict),
                column_type,
                None,
                ROW_COUNT,
            ));
        }
    }

    for &encoding in &LEN_ENCODINGS {
        let enc = enc_label(encoding);
        for &null_pct in null_pcts(true) {
            let data = make_binary_data(ROW_COUNT, null_pct);
            let column_type = ColumnType::new(ColumnTypeTag::Binary, 0);
            let primitive_type = primitive_type_for(column_type);
            let page = data_page_from(
                binary_to_page(
                    &data.offsets,
                    &data.data,
                    0,
                    options,
                    primitive_type,
                    encoding,
                    None,
                )
                .expect("page"),
            );
            cases.push(build_case(
                format!("binary_{enc}_n{null_pct}"),
                page,
                None,
                column_type,
                None,
                ROW_COUNT,
            ));
        }
    }

    // Binary — RLE dictionary
    for &card in &DICT_CARDINALITIES {
        for &null_pct in null_pcts(true) {
            let values: Vec<Vec<u8>> = (0..card).map(|i| vec![i as u8; 8 + (i % 5)]).collect();
            let column_type = ColumnType::new(ColumnTypeTag::Binary, 0);
            let primitive_type = primitive_type_for(column_type);
            let (page, dict) =
                build_var_rle_dict_pages(&values, null_pct, ROW_COUNT, primitive_type);
            cases.push(build_case(
                format!("binary_dict_c{card}_n{null_pct}"),
                page,
                Some(dict),
                column_type,
                None,
                ROW_COUNT,
            ));
        }
    }

    for &encoding in &LEN_ENCODINGS {
        let enc = enc_label(encoding);
        for &null_pct in null_pcts(true) {
            let data = make_array_data(ROW_COUNT, null_pct);
            let column_type = encode_array_type(ColumnTypeTag::Double, 1).expect("array type");
            let primitive_type = primitive_type_for(column_type);
            let page = data_page_from(
                array_to_raw_page(&data.aux, &data.data, 0, options, primitive_type, encoding)
                    .expect("page"),
            );
            cases.push(build_case(
                format!("array_{enc}_n{null_pct}"),
                page,
                None,
                column_type,
                None,
                ROW_COUNT,
            ));
        }
    }

    // Array (LIST encoding, PhysicalType::Double) — plain
    {
        let column_type = encode_array_type(ColumnTypeTag::Double, 1).expect("array type");
        for &null_pct in null_pcts(true) {
            let page = build_array_list_plain_page(ROW_COUNT, null_pct);
            cases.push(build_case(
                format!("array_list_plain_n{null_pct}"),
                page,
                None,
                column_type,
                None,
                ROW_COUNT,
            ));
        }
    }

    // Symbol — unique pattern with dict page extraction
    for &null_pct in null_pcts(true) {
        let data = make_symbol_data(ROW_COUNT, null_pct);
        let column_type = ColumnType::new(ColumnTypeTag::Symbol, 0);
        let primitive_type = primitive_type_for(column_type);
        let mut dict = None;
        let mut data_page = None;
        let iter = symbol_to_pages(
            &data.keys,
            &data.offsets,
            &data.chars,
            0,
            options,
            primitive_type,
            false,
            None,
        )
        .expect("symbol pages");
        for page in iter {
            let page = page.expect("page");
            match page {
                Page::Dict(p) => dict = Some(p),
                Page::Data(p) => data_page = Some(p),
            }
        }
        let page = data_page.expect("data page");
        cases.push(build_case(
            format!("symbol_dict_n{null_pct}"),
            page,
            dict,
            column_type,
            Some(QdbMetaColFormat::LocalKeyIsGlobal),
            ROW_COUNT,
        ));
    }

    // Fixed-size byte array types
    bytes_cases!(cases, options, "long128", Long128, false, |np| {
        make_long128_data(ROW_COUNT, np)
    });
    bytes_cases!(cases, options, "uuid", Uuid, true, |np| make_long128_data(
        ROW_COUNT, np
    ));
    bytes_cases!(cases, options, "long256", Long256, false, |np| {
        make_long256_data(ROW_COUNT, np)
    });

    // Nullable integer types (int_slice_to_page_nullable)
    int_nullable_cases!(cases, options, "ipv4", IPv4, BenchIPv4, i32, |np| {
        make_ipv4_data(ROW_COUNT, np)
            .into_iter()
            .map(BenchIPv4)
            .collect()
    });
    int_nullable_cases!(
        cases,
        options,
        "geobyte",
        GeoByte,
        BenchGeoByte,
        i32,
        |np| make_i8_data(ROW_COUNT, np, -1)
            .into_iter()
            .map(BenchGeoByte)
            .collect()
    );
    int_nullable_cases!(
        cases,
        options,
        "geoshort",
        GeoShort,
        BenchGeoShort,
        i32,
        |np| make_i16_data(ROW_COUNT, np, -1)
            .into_iter()
            .map(BenchGeoShort)
            .collect()
    );
    int_nullable_cases!(cases, options, "geoint", GeoInt, BenchGeoInt, i32, |np| {
        make_i32_data(ROW_COUNT, np, -1)
            .into_iter()
            .map(BenchGeoInt)
            .collect()
    });
    int_nullable_cases!(
        cases,
        options,
        "geolong",
        GeoLong,
        BenchGeoLong,
        i64,
        |np| make_i64_data(ROW_COUNT, np, -1)
            .into_iter()
            .map(BenchGeoLong)
            .collect()
    );

    cases
}

fn bench_decode_page(c: &mut Criterion) {
    let cases = build_cases();
    let mut group = c.benchmark_group("decode_page");

    for case in cases {
        let BenchCase {
            name,
            page,
            dict,
            col_info,
            row_count,
        } = case;
        group.throughput(Throughput::Elements(row_count as u64));
        let state: &'static mut DecodeBenchState = Box::leak(Box::new(DecodeBenchState::new()));
        group.bench_function(name, move |b| {
            b.iter(|| {
                state.bufs.data_vec.clear();
                state.bufs.aux_vec.clear();
                decode_page_ref(
                    black_box(&page),
                    dict.as_ref(),
                    &mut state.bufs,
                    col_info,
                    0,
                    row_count,
                );
            })
        });
    }

    group.finish();
}

/// BYTE and SHORT pages as QuestDB writes them: Optional, the column top at definition level 0.
/// Each decodes as plain reads do and as the reads that record its column-top rows do.
fn bench_decode_page_top_rows(c: &mut Criterion) {
    let options = write_options();
    let mut group = c.benchmark_group("decode_page_top_rows");
    group.throughput(Throughput::Elements(ROW_COUNT as u64));
    for (name, tag) in [
        ("byte", ColumnTypeTag::Byte),
        ("short", ColumnTypeTag::Short),
    ] {
        for &encoding in &INT_ENCODINGS {
            for top in [0, ROW_COUNT / 5] {
                let column_type = ColumnType::new(tag, 0);
                let primitive_type = primitive_type_for(column_type);
                let page = if tag == ColumnTypeTag::Byte {
                    let data = make_i8_data(ROW_COUNT - top, 0, 0);
                    int_slice_to_page_nullable::<i8, i32, false>(
                        &data,
                        top,
                        options,
                        primitive_type,
                        encoding,
                        None,
                    )
                } else {
                    let data = make_i16_data(ROW_COUNT - top, 0, 0);
                    int_slice_to_page_nullable::<i16, i32, false>(
                        &data,
                        top,
                        options,
                        primitive_type,
                        encoding,
                        None,
                    )
                };
                let case: &'static BenchCase = Box::leak(Box::new(build_case(
                    format!("{name}_optional_{}_top{top}", enc_label(encoding)),
                    data_page_from(page.expect("page")),
                    None,
                    column_type,
                    None,
                    ROW_COUNT,
                )));
                for records in [false, true] {
                    let state: &'static mut DecodeBenchState =
                        Box::leak(Box::new(DecodeBenchState::new()));
                    let mut top_rows: AcVec<[u64; 2]> =
                        AcVec::new_in(state.bufs.data_vec.allocator().clone());
                    let page = page::DataPage {
                        header: &case.page.header,
                        buffer: &case.page.buffer,
                        descriptor: &case.page.descriptor,
                    };
                    let page: &'static page::DataPage = Box::leak(Box::new(page));
                    let col_info = case.col_info;
                    let name = if records {
                        format!("{}_records", case.name)
                    } else {
                        case.name.clone()
                    };
                    group.bench_function(name, move |b| {
                        b.iter(|| {
                            state.bufs.data_vec.clear();
                            top_rows.clear();
                            decode_page(
                                black_box(page),
                                None,
                                &mut state.bufs,
                                col_info,
                                0,
                                ROW_COUNT,
                                records.then_some(&mut top_rows),
                            )
                            .expect("decode_page");
                        })
                    });
                }
            }
        }
    }
    group.finish();
}

criterion_group!(benches, bench_decode_page, bench_decode_page_top_rows);
criterion_main!(benches);

pub fn decode_page_ref(
    page: &DataPage,
    dict: Option<&DictPage>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
) {
    let page = page::DataPage {
        header: &page.header,
        buffer: &page.buffer,
        descriptor: &page.descriptor,
    };

    let dict = dict.map(|d| page::DictPage {
        buffer: &d.buffer,
        num_values: d.num_values,
        is_sorted: d.is_sorted,
    });
    decode_page(
        black_box(&page),
        dict.as_ref(),
        bufs,
        col_info,
        row_lo,
        row_hi,
        None,
    )
    .expect("decode_page");
}
