use crate::common;

use std::io::Cursor;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use parquet::basic::{Encoding as ParquetEncoding, LogicalType, Repetition, Type as PhysicalType};
use parquet::data_type::{ByteArray, DoubleType};
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::file::writer::SerializedFileWriter;
use parquet::format::KeyValue;
use parquet::schema::types::Type;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use common::{
    decode_file, decode_file_filtered, encode_decode_byte_array, encode_decode_byte_array_filtered,
    every_other_row_filter, generate_nulls, optional_byte_array_schema, qdb_props_col_type,
    required_byte_array_schema, Encoding, Null, ALL_NULLS, COUNT, VERSIONS,
};
use qdb_core::col_type::{encode_array_type, ColumnType, ColumnTypeTag};
use questdbr::allocator::{Accounts, MemTracking};
use questdbr::parquet_read::{DecodeContext, ParquetDecoder, RowGroupBuffers};

// ---- Raw ByteArray arrays ----

fn generate_values(count: usize) -> Vec<ByteArray> {
    (0..count)
        .map(|i| {
            // Generate 1D double arrays of varying lengths (1-5 elements)
            let len = (i % 5) + 1;
            let mut bytes = Vec::with_capacity(len * 8);
            for j in 0..len {
                let val = (i * 10 + j) as f64;
                bytes.extend_from_slice(&val.to_le_bytes());
            }
            ByteArray::from(bytes)
        })
        .collect()
}

fn assert_raw_array(nulls: &[bool], data: &[u8], aux: &[u8]) {
    let row_count = nulls.len();
    assert_eq!(aux.len(), row_count * 16, "array aux size mismatch");

    let non_null_indices: Vec<usize> = (0..row_count).filter(|i| !nulls[*i]).collect();
    let mut nn_idx = 0;

    for (i, &is_null) in nulls.iter().enumerate().take(row_count) {
        let aux_base = i * 16;
        let offset = u64::from_le_bytes(aux[aux_base..aux_base + 8].try_into().unwrap()) as usize;
        let size =
            u64::from_le_bytes(aux[aux_base + 8..aux_base + 16].try_into().unwrap()) as usize;

        if is_null {
            assert_eq!(size, 0, "row {i}: null array should have size 0");
        } else {
            let orig = non_null_indices[nn_idx];
            let len = (orig % 5) + 1;
            let expected_size = len * 8;
            assert_eq!(size, expected_size, "row {i}: array size mismatch");

            let actual = &data[offset..offset + size];
            for j in 0..len {
                let expected_val = (orig * 10 + j) as f64;
                let actual_val = f64::from_le_bytes(actual[j * 8..(j + 1) * 8].try_into().unwrap());
                assert_eq!(
                    actual_val.to_bits(),
                    expected_val.to_bits(),
                    "row {i}: array element {j} mismatch"
                );
            }
            nn_idx += 1;
        }
    }
}

fn assert_raw_array_filtered(nulls: &[bool], data: &[u8], aux: &[u8], rows_filter: &[i64]) {
    let filtered_count = rows_filter.len();
    assert_eq!(
        aux.len(),
        filtered_count * 16,
        "filtered array aux size mismatch"
    );

    for (fi, &row) in rows_filter.iter().enumerate() {
        let i = row as usize;
        let aux_base = fi * 16;
        let offset = u64::from_le_bytes(aux[aux_base..aux_base + 8].try_into().unwrap()) as usize;
        let size =
            u64::from_le_bytes(aux[aux_base + 8..aux_base + 16].try_into().unwrap()) as usize;

        if nulls[i] {
            assert_eq!(
                size, 0,
                "filtered row {fi} (orig {i}): null array should have size 0"
            );
        } else {
            let orig = i; // the original row index determines the expected content
            let len = (orig % 5) + 1;
            let expected_size = len * 8;
            assert_eq!(
                size, expected_size,
                "filtered row {fi} (orig {i}): array size mismatch"
            );

            let actual = &data[offset..offset + size];
            for j in 0..len {
                let expected_val = (orig * 10 + j) as f64;
                let actual_val = f64::from_le_bytes(actual[j * 8..(j + 1) * 8].try_into().unwrap());
                assert_eq!(
                    actual_val.to_bits(),
                    expected_val.to_bits(),
                    "filtered row {fi} (orig {i}): array element {j} mismatch"
                );
            }
        }
    }
}

fn run_raw_array_test(name: &str, encoding: Encoding) {
    let col_type = encode_array_type(ColumnTypeTag::Double, 1).unwrap();
    for version in &VERSIONS {
        for null in &ALL_NULLS {
            eprintln!(
                "Testing {name} with version={version:?}, encoding={encoding:?}, null={null:?}"
            );

            let nulls = generate_nulls(COUNT, *null);
            let values = generate_values(COUNT);

            let schema = if matches!(null, Null::None) {
                required_byte_array_schema("col", None)
            } else {
                optional_byte_array_schema("col", None)
            };

            let props = qdb_props_col_type(col_type, *version, encoding);
            let (data, aux) = encode_decode_byte_array(&values, &nulls, schema, props);
            assert_raw_array(&nulls, &data, &aux);

            // Filtered decode test
            let rows_filter = every_other_row_filter(COUNT);
            let schema_f = if matches!(null, Null::None) {
                required_byte_array_schema("col", None)
            } else {
                optional_byte_array_schema("col", None)
            };
            let props_f = qdb_props_col_type(col_type, *version, encoding);
            let (data_f, aux_f) =
                encode_decode_byte_array_filtered(&values, &nulls, schema_f, props_f, &rows_filter);
            assert_raw_array_filtered(&nulls, &data_f, &aux_f, &rows_filter);
        }
    }
}

#[test]
fn test_array_raw_plain() {
    run_raw_array_test("RawArray", Encoding::Plain);
}

#[test]
fn test_array_raw_delta_length_byte_array() {
    run_raw_array_test("RawArray", Encoding::DeltaLengthByteArray);
}

// ---- Double-typed (LIST) arrays ----

/// Build a 1D LIST schema: optional/required group col (LIST) { repeated group list { optional double element; } }
fn list_double_schema(optional: bool) -> Type {
    let element = Arc::new(
        Type::primitive_type_builder("element", PhysicalType::DOUBLE)
            .build()
            .unwrap(),
    );
    let list = Arc::new(
        Type::group_type_builder("list")
            .with_repetition(Repetition::REPEATED)
            .with_fields(vec![element])
            .build()
            .unwrap(),
    );
    let col_rep = if optional {
        Repetition::OPTIONAL
    } else {
        Repetition::REQUIRED
    };
    let col = Arc::new(
        Type::group_type_builder("col")
            .with_repetition(col_rep)
            .with_logical_type(Some(LogicalType::List))
            .with_fields(vec![list])
            .build()
            .unwrap(),
    );
    Type::group_type_builder("schema")
        .with_fields(vec![col])
        .build()
        .unwrap()
}

/// Generate array contents for row `i`: (i % 5) + 1 doubles.
fn array_element_count(i: usize) -> usize {
    (i % 5) + 1
}

fn array_element_value(i: usize, j: usize) -> f64 {
    (i * 10 + j) as f64
}

/// Flatten arrays into (values, def_levels, rep_levels) for a 1D optional LIST.
/// Optional schema: max_def=3, max_rep=1.
///   null array   → (rep=0, def=0, no value)
///   first elem   → (rep=0, def=3, value)
///   next elems   → (rep=1, def=3, value)
fn flatten_arrays_optional(count: usize, nulls: &[bool]) -> (Vec<f64>, Vec<i16>, Vec<i16>) {
    let mut values = Vec::new();
    let mut def_levels = Vec::new();
    let mut rep_levels = Vec::new();
    for (i, &is_null) in nulls.iter().enumerate().take(count) {
        if is_null {
            def_levels.push(0);
            rep_levels.push(0);
        } else {
            let len = array_element_count(i);
            for j in 0..len {
                values.push(array_element_value(i, j));
                def_levels.push(3);
                rep_levels.push(if j == 0 { 0 } else { 1 });
            }
        }
    }
    (values, def_levels, rep_levels)
}

/// Flatten arrays for a 1D required LIST.
/// Required schema: max_def=2, max_rep=1.
///   first elem → (rep=0, def=2, value)
///   next elems → (rep=1, def=2, value)
fn flatten_arrays_required(count: usize) -> (Vec<f64>, Vec<i16>, Vec<i16>) {
    let mut values = Vec::new();
    let mut def_levels = Vec::new();
    let mut rep_levels = Vec::new();
    for i in 0..count {
        let len = array_element_count(i);
        for j in 0..len {
            values.push(array_element_value(i, j));
            def_levels.push(2);
            rep_levels.push(if j == 0 { 0 } else { 1 });
        }
    }
    (values, def_levels, rep_levels)
}

fn write_double_array_parquet(
    schema: Type,
    values: &[f64],
    def_levels: &[i16],
    rep_levels: &[i16],
    col_type: ColumnType,
    version: WriterVersion,
    encoding: Encoding,
) -> Vec<u8> {
    let props = qdb_props_col_type(col_type, version, encoding);
    let mut cursor = Cursor::new(Vec::new());
    let mut file_writer = SerializedFileWriter::new(&mut cursor, Arc::new(schema), Arc::new(props))
        .expect("create file writer");

    let mut row_group_writer = file_writer.next_row_group().expect("next row group");
    if let Some(mut col_writer) = row_group_writer.next_column().expect("next column") {
        let typed = col_writer.typed::<DoubleType>();
        typed
            .write_batch(values, Some(def_levels), Some(rep_levels))
            .expect("write_batch");
        col_writer.close().expect("close column writer");
    }
    row_group_writer.close().expect("close row group writer");
    file_writer.close().expect("close file writer");
    cursor.into_inner()
}

/// Assert decoded output from the Double-typed LIST path.
/// Decoded format per non-null array: [u32: element_count][u32: pad=0][f64 × element_count]
fn assert_double_array(nulls: &[bool], data: &[u8], aux: &[u8]) {
    let row_count = nulls.len();
    assert_eq!(aux.len(), row_count * 16, "array aux size mismatch");

    for (i, &is_null) in nulls.iter().enumerate().take(row_count) {
        let aux_base = i * 16;
        let offset = u64::from_le_bytes(aux[aux_base..aux_base + 8].try_into().unwrap()) as usize;
        let size =
            u64::from_le_bytes(aux[aux_base + 8..aux_base + 16].try_into().unwrap()) as usize;

        if is_null {
            assert_eq!(size, 0, "row {i}: null array should have size 0");
        } else {
            let len = array_element_count(i);
            let expected_size = 8 + 8 * len; // shape header + elements
            assert_eq!(size, expected_size, "row {i}: array size mismatch");

            let arr = &data[offset..offset + size];

            // Shape header: [element_count: u32, pad: u32]
            let elem_count = u32::from_le_bytes(arr[0..4].try_into().unwrap()) as usize;
            let pad = u32::from_le_bytes(arr[4..8].try_into().unwrap());
            assert_eq!(elem_count, len, "row {i}: element count mismatch");
            assert_eq!(pad, 0, "row {i}: padding should be 0");

            // Elements
            for j in 0..len {
                let expected = array_element_value(i, j);
                let actual =
                    f64::from_le_bytes(arr[8 + j * 8..8 + (j + 1) * 8].try_into().unwrap());
                assert_eq!(
                    actual.to_bits(),
                    expected.to_bits(),
                    "row {i}: element {j} mismatch"
                );
            }
        }
    }
}

fn assert_double_array_filtered(nulls: &[bool], data: &[u8], aux: &[u8], rows_filter: &[i64]) {
    let filtered_count = rows_filter.len();
    assert_eq!(
        aux.len(),
        filtered_count * 16,
        "filtered array aux size mismatch"
    );

    for (fi, &row) in rows_filter.iter().enumerate() {
        let i = row as usize;
        let aux_base = fi * 16;
        let offset = u64::from_le_bytes(aux[aux_base..aux_base + 8].try_into().unwrap()) as usize;
        let size =
            u64::from_le_bytes(aux[aux_base + 8..aux_base + 16].try_into().unwrap()) as usize;

        if nulls[i] {
            assert_eq!(
                size, 0,
                "filtered row {fi} (orig {i}): null array should have size 0"
            );
        } else {
            let len = array_element_count(i);
            let expected_size = 8 + 8 * len;
            assert_eq!(
                size, expected_size,
                "filtered row {fi} (orig {i}): array size mismatch"
            );

            let arr = &data[offset..offset + size];
            let elem_count = u32::from_le_bytes(arr[0..4].try_into().unwrap()) as usize;
            let pad = u32::from_le_bytes(arr[4..8].try_into().unwrap());
            assert_eq!(
                elem_count, len,
                "filtered row {fi} (orig {i}): element count mismatch"
            );
            assert_eq!(pad, 0, "filtered row {fi} (orig {i}): padding should be 0");

            for j in 0..len {
                let expected = array_element_value(i, j);
                let actual =
                    f64::from_le_bytes(arr[8 + j * 8..8 + (j + 1) * 8].try_into().unwrap());
                assert_eq!(
                    actual.to_bits(),
                    expected.to_bits(),
                    "filtered row {fi} (orig {i}): element {j} mismatch"
                );
            }
        }
    }
}

fn run_double_array_test(name: &str, encoding: Encoding) {
    let col_type = encode_array_type(ColumnTypeTag::Double, 1).unwrap();
    for version in &VERSIONS {
        for null in &ALL_NULLS {
            eprintln!(
                "Testing {name} with version={version:?}, encoding={encoding:?}, null={null:?}"
            );

            let nulls = generate_nulls(COUNT, *null);
            let (values, def_levels, rep_levels) = if matches!(null, Null::None) {
                flatten_arrays_required(COUNT)
            } else {
                flatten_arrays_optional(COUNT, &nulls)
            };
            let schema = list_double_schema(!matches!(null, Null::None));

            let buf = write_double_array_parquet(
                schema,
                &values,
                &def_levels,
                &rep_levels,
                col_type,
                *version,
                encoding,
            );
            let (data, aux) = decode_file(&buf);
            assert_double_array(&nulls, &data, &aux);

            // Filtered decode test
            let rows_filter = every_other_row_filter(COUNT);
            let (data_f, aux_f) = decode_file_filtered(&buf, &rows_filter);
            assert_double_array_filtered(&nulls, &data_f, &aux_f, &rows_filter);
        }
    }
}

#[test]
fn test_array_double_plain() {
    run_double_array_test("DoubleArray", Encoding::Plain);
}

#[test]
fn test_array_double_rle_dictionary() {
    run_double_array_test("DoubleArray", Encoding::RleDictionary);
}

// ---- 2D Double-typed (LIST of LIST) arrays ----

/// Build a 2D LIST schema:
///   optional group col (LIST) {
///     repeated group list {
///       optional group element (LIST) {
///         repeated group list {
///           optional double element;
///         }
///       }
///     }
///   }
/// max_rep_level = 2, max_def_level = 5 for optional outer
/// max_rep_level = 2, max_def_level = 4 for required outer
fn list_double_2d_schema(optional: bool) -> Type {
    let inner_element = Arc::new(
        Type::primitive_type_builder("element", PhysicalType::DOUBLE)
            .build()
            .unwrap(),
    );
    let inner_list = Arc::new(
        Type::group_type_builder("list")
            .with_repetition(Repetition::REPEATED)
            .with_fields(vec![inner_element])
            .build()
            .unwrap(),
    );
    let element_group = Arc::new(
        Type::group_type_builder("element")
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(Some(LogicalType::List))
            .with_fields(vec![inner_list])
            .build()
            .unwrap(),
    );
    let outer_list = Arc::new(
        Type::group_type_builder("list")
            .with_repetition(Repetition::REPEATED)
            .with_fields(vec![element_group])
            .build()
            .unwrap(),
    );
    let col_rep = if optional {
        Repetition::OPTIONAL
    } else {
        Repetition::REQUIRED
    };
    let col = Arc::new(
        Type::group_type_builder("col")
            .with_repetition(col_rep)
            .with_logical_type(Some(LogicalType::List))
            .with_fields(vec![outer_list])
            .build()
            .unwrap(),
    );
    Type::group_type_builder("schema")
        .with_fields(vec![col])
        .build()
        .unwrap()
}

/// Generate 2D array contents for row `i`:
/// Each row is a 2D array with (i % 3) + 1 sub-arrays,
/// each sub-array has (i % 2) + 1 elements (rectangular).
fn array_2d_dim0(i: usize) -> usize {
    (i % 3) + 1
}

fn array_2d_dim1(i: usize) -> usize {
    (i % 2) + 1
}

fn array_2d_element_value(i: usize, j: usize, k: usize) -> f64 {
    (i * 100 + j * 10 + k) as f64
}

/// Flatten 2D arrays into (values, def_levels, rep_levels) for optional outer LIST.
/// Schema levels for optional 2D LIST:
///   rep=0, def=0 → null outer array
///   rep=0, def=5 → first element of first sub-array of a new row
///   rep=1, def=5 → first element of a new sub-array in the same row
///   rep=2, def=5 → next element in the same sub-array
fn flatten_2d_arrays_optional(count: usize, nulls: &[bool]) -> (Vec<f64>, Vec<i16>, Vec<i16>) {
    let mut values = Vec::new();
    let mut def_levels = Vec::new();
    let mut rep_levels = Vec::new();
    for (i, &is_null) in nulls.iter().enumerate().take(count) {
        if is_null {
            def_levels.push(0);
            rep_levels.push(0);
        } else {
            let dim0 = array_2d_dim0(i);
            let dim1 = array_2d_dim1(i);
            for j in 0..dim0 {
                for k in 0..dim1 {
                    values.push(array_2d_element_value(i, j, k));
                    def_levels.push(5);
                    if j == 0 && k == 0 {
                        rep_levels.push(0); // new row
                    } else if k == 0 {
                        rep_levels.push(1); // new sub-array in same row
                    } else {
                        rep_levels.push(2); // next element in same sub-array
                    }
                }
            }
        }
    }
    (values, def_levels, rep_levels)
}

/// Flatten 2D arrays for required outer LIST.
/// Required schema: max_def=4, max_rep=2.
fn flatten_2d_arrays_required(count: usize) -> (Vec<f64>, Vec<i16>, Vec<i16>) {
    let mut values = Vec::new();
    let mut def_levels = Vec::new();
    let mut rep_levels = Vec::new();
    for i in 0..count {
        let dim0 = array_2d_dim0(i);
        let dim1 = array_2d_dim1(i);
        for j in 0..dim0 {
            for k in 0..dim1 {
                values.push(array_2d_element_value(i, j, k));
                def_levels.push(4);
                if j == 0 && k == 0 {
                    rep_levels.push(0);
                } else if k == 0 {
                    rep_levels.push(1);
                } else {
                    rep_levels.push(2);
                }
            }
        }
    }
    (values, def_levels, rep_levels)
}

/// Assert decoded output from the 2D Double-typed LIST path.
/// Decoded format per non-null 2D array: [u32: dim0][u32: dim1][f64 x total_elements]
fn assert_double_2d_array(nulls: &[bool], data: &[u8], aux: &[u8]) {
    let row_count = nulls.len();
    assert_eq!(aux.len(), row_count * 16, "2d array aux size mismatch");

    for (i, &is_null) in nulls.iter().enumerate().take(row_count) {
        let aux_base = i * 16;
        let offset = u64::from_le_bytes(aux[aux_base..aux_base + 8].try_into().unwrap()) as usize;
        let size =
            u64::from_le_bytes(aux[aux_base + 8..aux_base + 16].try_into().unwrap()) as usize;

        if is_null {
            assert_eq!(size, 0, "row {i}: null 2d array should have size 0");
        } else {
            let dim0 = array_2d_dim0(i);
            let dim1 = array_2d_dim1(i);
            let total_elements = dim0 * dim1;
            let expected_size = 8 + 8 * total_elements; // shape header + elements
            assert_eq!(size, expected_size, "row {i}: 2d array size mismatch");

            let arr = &data[offset..offset + size];

            // Shape header: [dim0: u32, dim1: u32]
            let actual_dim0 = u32::from_le_bytes(arr[0..4].try_into().unwrap()) as usize;
            let actual_dim1 = u32::from_le_bytes(arr[4..8].try_into().unwrap()) as usize;
            assert_eq!(actual_dim0, dim0, "row {i}: dim0 mismatch");
            assert_eq!(actual_dim1, dim1, "row {i}: dim1 mismatch");

            // Elements (row-major: sub-array 0 elements, then sub-array 1, etc.)
            let mut elem_idx = 0;
            for j in 0..dim0 {
                for k in 0..dim1 {
                    let expected = array_2d_element_value(i, j, k);
                    let actual = f64::from_le_bytes(
                        arr[8 + elem_idx * 8..8 + (elem_idx + 1) * 8]
                            .try_into()
                            .unwrap(),
                    );
                    assert_eq!(
                        actual.to_bits(),
                        expected.to_bits(),
                        "row {i}: 2d element [{j}][{k}] mismatch"
                    );
                    elem_idx += 1;
                }
            }
        }
    }
}

fn assert_double_2d_array_filtered(nulls: &[bool], data: &[u8], aux: &[u8], rows_filter: &[i64]) {
    let filtered_count = rows_filter.len();
    assert_eq!(
        aux.len(),
        filtered_count * 16,
        "filtered 2d array aux size mismatch"
    );

    for (fi, &row) in rows_filter.iter().enumerate() {
        let i = row as usize;
        let aux_base = fi * 16;
        let offset = u64::from_le_bytes(aux[aux_base..aux_base + 8].try_into().unwrap()) as usize;
        let size =
            u64::from_le_bytes(aux[aux_base + 8..aux_base + 16].try_into().unwrap()) as usize;

        if nulls[i] {
            assert_eq!(
                size, 0,
                "filtered row {fi} (orig {i}): null 2d array should have size 0"
            );
        } else {
            let dim0 = array_2d_dim0(i);
            let dim1 = array_2d_dim1(i);
            let total_elements = dim0 * dim1;
            let expected_size = 8 + 8 * total_elements;
            assert_eq!(
                size, expected_size,
                "filtered row {fi} (orig {i}): 2d array size mismatch"
            );

            let arr = &data[offset..offset + size];
            let actual_dim0 = u32::from_le_bytes(arr[0..4].try_into().unwrap()) as usize;
            let actual_dim1 = u32::from_le_bytes(arr[4..8].try_into().unwrap()) as usize;
            assert_eq!(
                actual_dim0, dim0,
                "filtered row {fi} (orig {i}): dim0 mismatch"
            );
            assert_eq!(
                actual_dim1, dim1,
                "filtered row {fi} (orig {i}): dim1 mismatch"
            );

            let mut elem_idx = 0;
            for j in 0..dim0 {
                for k in 0..dim1 {
                    let expected = array_2d_element_value(i, j, k);
                    let actual = f64::from_le_bytes(
                        arr[8 + elem_idx * 8..8 + (elem_idx + 1) * 8]
                            .try_into()
                            .unwrap(),
                    );
                    assert_eq!(
                        actual.to_bits(),
                        expected.to_bits(),
                        "filtered row {fi} (orig {i}): 2d element [{j}][{k}] mismatch"
                    );
                    elem_idx += 1;
                }
            }
        }
    }
}

const COUNT_2D: usize = 10_000;

fn run_double_2d_array_test(name: &str, encoding: Encoding) {
    let col_type = encode_array_type(ColumnTypeTag::Double, 2).unwrap();
    for version in &VERSIONS {
        for null in &ALL_NULLS {
            eprintln!(
                "Testing {name} with version={version:?}, encoding={encoding:?}, null={null:?}"
            );

            let nulls = generate_nulls(COUNT_2D, *null);
            let (values, def_levels, rep_levels) = if matches!(null, Null::None) {
                flatten_2d_arrays_required(COUNT_2D)
            } else {
                flatten_2d_arrays_optional(COUNT_2D, &nulls)
            };
            let schema = list_double_2d_schema(!matches!(null, Null::None));

            let buf = write_double_array_parquet(
                schema,
                &values,
                &def_levels,
                &rep_levels,
                col_type,
                *version,
                encoding,
            );
            let (data, aux) = decode_file(&buf);
            assert_double_2d_array(&nulls, &data, &aux);

            // Filtered decode test
            let rows_filter = every_other_row_filter(COUNT_2D);
            let (data_f, aux_f) = decode_file_filtered(&buf, &rows_filter);
            assert_double_2d_array_filtered(&nulls, &data_f, &aux_f, &rows_filter);
        }
    }
}

#[test]
fn test_array_2d_double_plain() {
    run_double_2d_array_test("Double2DArray", Encoding::Plain);
}

#[test]
fn test_array_2d_double_rle_dictionary() {
    run_double_2d_array_test("Double2DArray", Encoding::RleDictionary);
}

// ---- Randomized N-D Double-typed (LIST) fuzz tests ----

#[derive(Clone, Copy, Debug)]
enum ListSchemaKind {
    QuestDbOptional,
    ArrowOptional,
    QuestDbRequired,
}

impl ListSchemaKind {
    fn max_def(self, dims: usize) -> i16 {
        match self {
            Self::QuestDbOptional => (dims + 2) as i16,
            Self::ArrowOptional => (2 * dims + 1) as i16,
            Self::QuestDbRequired => (dims + 1) as i16,
        }
    }

    fn empty_def(self, prefix: usize) -> i16 {
        match self {
            Self::QuestDbOptional => (prefix + 1) as i16,
            Self::ArrowOptional => (2 * prefix + 1) as i16,
            Self::QuestDbRequired => unreachable!("required outer LIST has no empty rows"),
        }
    }
}

fn list_double_nd_schema(dims: usize, kind: ListSchemaKind) -> Type {
    let mut node = Arc::new(
        Type::primitive_type_builder("element", PhysicalType::DOUBLE)
            .with_repetition(Repetition::OPTIONAL)
            .build()
            .unwrap(),
    );
    for depth in (0..dims).rev() {
        let list = Arc::new(
            Type::group_type_builder("list")
                .with_repetition(Repetition::REPEATED)
                .with_fields(vec![node])
                .build()
                .unwrap(),
        );
        let (name, rep) = match (depth == 0, kind) {
            (true, ListSchemaKind::QuestDbRequired) => ("col", Repetition::REQUIRED),
            (true, _) => ("col", Repetition::OPTIONAL),
            (false, ListSchemaKind::ArrowOptional) => ("element", Repetition::OPTIONAL),
            (false, _) => ("element", Repetition::REQUIRED),
        };
        node = Arc::new(
            Type::group_type_builder(name)
                .with_repetition(rep)
                .with_logical_type(Some(LogicalType::List))
                .with_fields(vec![list])
                .build()
                .unwrap(),
        );
    }
    Type::group_type_builder("schema")
        .with_fields(vec![node])
        .build()
        .unwrap()
}

#[derive(Clone, Debug)]
enum FuzzArray {
    Null,
    Empty(Vec<u32>),
    Values {
        shape: Vec<u32>,
        elements: Vec<Option<f64>>,
    },
}

fn push_nd_rep_levels(shape: &[u32], rep_levels: &mut Vec<i16>) {
    if shape.is_empty() {
        rep_levels.push(0);
        return;
    }
    let total: usize = shape.iter().map(|&d| d as usize).product();
    let mut coords = vec![0u32; shape.len()];
    for flat in 0..total {
        if flat == 0 {
            rep_levels.push(0);
        } else {
            let mut changed = 0;
            for d in (0..shape.len()).rev() {
                coords[d] += 1;
                if coords[d] < shape[d] {
                    changed = d;
                    break;
                }
                coords[d] = 0;
            }
            rep_levels.push((changed + 1) as i16);
        }
    }
}

fn flatten_nd_arrays(
    rows: &[FuzzArray],
    dims: usize,
    kind: ListSchemaKind,
) -> (Vec<f64>, Vec<i16>, Vec<i16>) {
    let max_def = kind.max_def(dims);
    let mut values = Vec::new();
    let mut def_levels = Vec::new();
    let mut rep_levels = Vec::new();
    for row in rows {
        match row {
            FuzzArray::Null => {
                rep_levels.push(0);
                def_levels.push(0);
            }
            FuzzArray::Empty(shape) => {
                let prefix = shape.iter().position(|&d| d == 0).unwrap();
                let empty_def = kind.empty_def(prefix);
                let before = rep_levels.len();
                push_nd_rep_levels(&shape[..prefix], &mut rep_levels);
                def_levels.resize(def_levels.len() + (rep_levels.len() - before), empty_def);
            }
            FuzzArray::Values { shape, elements } => {
                push_nd_rep_levels(shape, &mut rep_levels);
                for elem in elements {
                    if let Some(v) = elem {
                        def_levels.push(max_def);
                        values.push(*v);
                    } else {
                        def_levels.push(max_def - 1);
                    }
                }
            }
        }
    }
    (values, def_levels, rep_levels)
}

fn random_double(rng: &mut StdRng, pool: Option<&[f64]>, next_id: &mut usize) -> f64 {
    if let Some(pool) = pool {
        return pool[rng.random_range(0..pool.len())];
    }
    *next_id += 1;
    match rng.random_range(0..20) {
        0 => -0.0,
        1 => 0.0,
        2 => f64::INFINITY,
        3 => f64::NEG_INFINITY,
        4 => f64::MIN_POSITIVE,
        _ => (*next_id as f64) * if rng.random_bool(0.5) { 1.25 } else { -0.75 },
    }
}

fn fill_random_dims(rng: &mut StdRng, target: &mut [u32], budget: usize, cap: usize) -> usize {
    let mut order: Vec<usize> = (0..target.len()).collect();
    for i in (1..order.len()).rev() {
        order.swap(i, rng.random_range(0..=i));
    }
    let mut prod = 1usize;
    for d in order {
        let max_d = (budget / prod).clamp(1, cap);
        let len = rng.random_range(1..=max_d) as u32;
        target[d] = len;
        prod *= len as usize;
    }
    prod
}

fn generate_fuzz_rows(rng: &mut StdRng, dims: usize, kind: ListSchemaKind) -> Vec<FuzzArray> {
    let max_rows = if dims <= 2 { 350 } else { 180 };
    let row_count = rng.random_range(1..=max_rows);
    let (null_prob, empty_prob) = match kind {
        ListSchemaKind::QuestDbRequired => (0.0, 0.0),
        ListSchemaKind::QuestDbOptional | ListSchemaKind::ArrowOptional => (
            [0.0, 0.05, 0.25, 0.5, 1.0][rng.random_range(0..5)],
            [0.0, 0.15, 0.4][rng.random_range(0..3)],
        ),
    };
    let leaf_null_prob = [0.0, 0.15, 0.5, 1.0][rng.random_range(0..4)];
    const LOW_CARD_POOL: [f64; 4] = [-0.0, 42.5, f64::INFINITY, -1e-9];
    let low_card_pool = rng
        .random_bool(0.4)
        .then(|| &LOW_CARD_POOL[..rng.random_range(1..=LOW_CARD_POOL.len())]);

    let mut rows = Vec::with_capacity(row_count);
    let mut next_id = 0usize;
    while rows.len() < row_count {
        let p: f64 = rng.random();
        let row = if p < null_prob {
            FuzzArray::Null
        } else if p < null_prob + empty_prob {
            let prefix = rng.random_range(0..dims);
            let mut shape = vec![0u32; dims];
            fill_random_dims(rng, &mut shape[..prefix], 32, 6);
            FuzzArray::Empty(shape)
        } else {
            let mut shape = vec![1u32; dims];
            let (budget, cap) = if dims == 1 && rng.random_bool(0.15) {
                let b = rng.random_range(64..=140);
                (b, b)
            } else if dims == 2 && rng.random_bool(0.15) {
                (rng.random_range(48..=96), 72)
            } else {
                let b = rng.random_range(1..=24);
                (b, if dims == 1 { b } else { 5 })
            };
            let prod = fill_random_dims(rng, &mut shape, budget, cap);
            let mut elements = Vec::with_capacity(prod);
            for _ in 0..prod {
                if rng.random_bool(leaf_null_prob) {
                    elements.push(None);
                } else {
                    elements.push(Some(random_double(rng, low_card_pool, &mut next_id)));
                }
            }
            FuzzArray::Values { shape, elements }
        };

        // Occasional short bursts of identical rows to exercise RLE level runs.
        let repeat = if rng.random_bool(0.15) {
            rng.random_range(2..=10).min(row_count - rows.len())
        } else {
            1
        };
        for _ in 0..repeat {
            rows.push(row.clone());
        }
    }
    rows
}

fn generate_fuzz_filter(rng: &mut StdRng, len: usize) -> Vec<i64> {
    if len == 0 {
        return Vec::new();
    }
    match rng.random_range(0..6) {
        0 => Vec::new(),
        1 => vec![rng.random_range(0..len) as i64],
        2 => (0..len)
            .filter(|_| rng.random_bool(0.1))
            .map(|i| i as i64)
            .collect(),
        3 => (0..len)
            .filter(|_| rng.random_bool(0.5))
            .map(|i| i as i64)
            .collect(),
        4 => {
            let start = rng.random_range(0..len);
            let end = rng.random_range(start..=len);
            (start..end).map(|i| i as i64).collect()
        }
        _ => {
            let mut out = Vec::new();
            let mut idx = rng.random_range(0..len.min(5));
            while idx < len {
                let burst = rng.random_range(1..=4);
                for k in 0..burst {
                    if idx + k < len {
                        out.push((idx + k) as i64);
                    }
                }
                idx += burst + rng.random_range(1..=80);
            }
            out
        }
    }
}

fn assert_fuzz_arrays(ctx: &str, dims: usize, expected: &[FuzzArray], data: &[u8], aux: &[u8]) {
    assert_eq!(
        aux.len(),
        expected.len() * 16,
        "{ctx}: aux length mismatch (expected {} rows)",
        expected.len()
    );
    let shape_size = (dims * 4 + 7) & !7;
    let mut want = Vec::new();
    for (row_idx, row) in expected.iter().enumerate() {
        let base = row_idx * 16;
        let offset = u64::from_le_bytes(aux[base..base + 8].try_into().unwrap()) as usize;
        let size = u64::from_le_bytes(aux[base + 8..base + 16].try_into().unwrap()) as usize;
        match row {
            FuzzArray::Null => {
                assert_eq!(size, 0, "{ctx}: row {row_idx} expected NULL (size 0)");
            }
            FuzzArray::Empty(shape) | FuzzArray::Values { shape, .. } => {
                want.clear();
                for &d in shape {
                    want.extend_from_slice(&d.to_le_bytes());
                }
                want.resize(shape_size, 0);
                if let FuzzArray::Values { elements, .. } = row {
                    for elem in elements {
                        let bits = elem.unwrap_or(f64::NAN).to_bits();
                        want.extend_from_slice(&bits.to_le_bytes());
                    }
                }
                assert_eq!(size, want.len(), "{ctx}: row {row_idx} size mismatch");
                assert_eq!(
                    &data[offset..offset + size],
                    want.as_slice(),
                    "{ctx}: row {row_idx} data mismatch (expected shape {shape:?})"
                );
            }
        }
    }
}

fn run_fuzz_case(base_seed: u64, seed: u64, case_idx: usize, dims: usize, kind: ListSchemaKind) {
    let mut rng = StdRng::seed_from_u64(seed);
    let version = VERSIONS[rng.random_range(0..VERSIONS.len())];
    let use_dict = rng.random_bool(0.5);
    let page_size = [64, 128, 256, 1024, 65_536][rng.random_range(0..5)];
    let batch_size = [8, 32, 128, 1024][rng.random_range(0..4)];
    let dict_limit = [64, 256, 1024, 1_048_576][rng.random_range(0..4)];
    let rows = generate_fuzz_rows(&mut rng, dims, kind);
    let (values, def_levels, rep_levels) = flatten_nd_arrays(&rows, dims, kind);

    let col_type = encode_array_type(ColumnTypeTag::Double, dims as i32).unwrap();
    let qdb_json = format!(
        r#"{{"version":1,"schema":[{{"column_type":{},"column_top":0}}]}}"#,
        col_type.code()
    );
    let mut builder = WriterProperties::builder()
        .set_writer_version(version)
        .set_data_page_size_limit(page_size)
        .set_write_batch_size(batch_size)
        .set_key_value_metadata(Some(vec![KeyValue::new("questdb".to_string(), qdb_json)]));
    builder = if use_dict {
        builder
            .set_dictionary_enabled(true)
            .set_dictionary_page_size_limit(dict_limit)
    } else {
        builder
            .set_dictionary_enabled(false)
            .set_encoding(ParquetEncoding::PLAIN)
    };
    let props = builder.build();
    let schema = list_double_nd_schema(dims, kind);

    let mut cursor = Cursor::new(Vec::new());
    let mut file_writer =
        SerializedFileWriter::new(&mut cursor, Arc::new(schema), Arc::new(props)).unwrap();
    let mut rg_writer = file_writer.next_row_group().unwrap();
    if let Some(mut col_writer) = rg_writer.next_column().unwrap() {
        col_writer
            .typed::<DoubleType>()
            .write_batch(&values, Some(&def_levels), Some(&rep_levels))
            .unwrap();
        col_writer.close().unwrap();
    }
    rg_writer.close().unwrap();
    file_writer.close().unwrap();
    let buf = cursor.into_inner();

    let ctx_label = format!(
        "QDB_FUZZ_SEED={base_seed} case={case_idx} case_seed={seed} dims={dims} kind={kind:?} ver={version:?} dict={use_dict} page={page_size} batch={batch_size} rows={}",
        rows.len()
    );

    let mem_tracking = Box::new(MemTracking::new());
    let tagged_used = Box::new(AtomicUsize::new(0));
    let accounts = Box::new(Accounts::new(
        &*mem_tracking,
        std::ptr::null(),
        &*tagged_used,
        65,
    ));
    let allocator = accounts.allocator();
    {
        let buf_len = buf.len() as u64;
        let mut reader = Cursor::new(buf.as_slice());
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)
            .unwrap_or_else(|e| panic!("{ctx_label}: ParquetDecoder::read failed: {e}"));
        assert_eq!(decoder.row_group_count, 1, "{ctx_label}");
        assert_eq!(
            decoder.row_group_sizes[0] as usize,
            rows.len(),
            "{ctx_label}"
        );

        let columns = [(0i32, col_type)];
        let mut rgb = RowGroupBuffers::new(allocator.clone());
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);

        decoder
            .decode_row_group(&mut ctx, &mut rgb, &columns, 0, 0, rows.len() as u32)
            .unwrap_or_else(|e| panic!("{ctx_label}: full decode failed: {e}"));
        let bufs = &rgb.column_buffers()[0];
        assert_fuzz_arrays(
            &format!("{ctx_label} [full]"),
            dims,
            &rows,
            &bufs.data_vec,
            &bufs.aux_vec,
        );

        let lo = rng.random_range(0..=rows.len());
        let hi = rng.random_range(lo..=rows.len());
        decoder
            .decode_row_group(&mut ctx, &mut rgb, &columns, 0, lo as u32, hi as u32)
            .unwrap_or_else(|e| panic!("{ctx_label}: slice {lo}..{hi} failed: {e}"));
        let bufs = &rgb.column_buffers()[0];
        assert_fuzz_arrays(
            &format!("{ctx_label} [slice {lo}..{hi}]"),
            dims,
            &rows[lo..hi],
            &bufs.data_vec,
            &bufs.aux_vec,
        );

        for _ in 0..3 {
            let flo = rng.random_range(0..=rows.len());
            let fhi = rng.random_range(flo..=rows.len());
            let filter = generate_fuzz_filter(&mut rng, fhi - flo);

            decoder
                .decode_row_group_filtered::<false>(
                    &mut ctx, &mut rgb, 0, &columns, 0, flo as u32, fhi as u32, &filter,
                )
                .unwrap_or_else(|e| {
                    panic!("{ctx_label}: filtered compact {flo}..{fhi} filter={filter:?}: {e}")
                });
            let compact_expected: Vec<FuzzArray> = filter
                .iter()
                .map(|&r| rows[flo + r as usize].clone())
                .collect();
            let bufs = &rgb.column_buffers()[0];
            assert_fuzz_arrays(
                &format!("{ctx_label} [compact {flo}..{fhi}]"),
                dims,
                &compact_expected,
                &bufs.data_vec,
                &bufs.aux_vec,
            );

            decoder
                .decode_row_group_filtered::<true>(
                    &mut ctx, &mut rgb, 0, &columns, 0, flo as u32, fhi as u32, &filter,
                )
                .unwrap_or_else(|e| {
                    panic!("{ctx_label}: filtered fill_nulls {flo}..{fhi} filter={filter:?}: {e}")
                });
            let mut fill_expected = vec![FuzzArray::Null; fhi - flo];
            for &r in &filter {
                let idx = r as usize;
                fill_expected[idx] = rows[flo + idx].clone();
            }
            let bufs = &rgb.column_buffers()[0];
            assert_fuzz_arrays(
                &format!("{ctx_label} [fill_nulls {flo}..{fhi}]"),
                dims,
                &fill_expected,
                &bufs.data_vec,
                &bufs.aux_vec,
            );
        }
    }
    assert_eq!(
        tagged_used.load(Ordering::Relaxed),
        0,
        "{ctx_label}: allocator leaked bytes"
    );
}

#[test]
fn test_array_list_decode_fuzz() {
    let base_seed: u64 = match std::env::var("QDB_FUZZ_SEED") {
        Ok(s) => s.parse().expect("invalid QDB_FUZZ_SEED"),
        Err(_) => rand::rng().random(),
    };
    let iters: usize = match std::env::var("QDB_FUZZ_ITERS") {
        Ok(s) => s.parse().expect("invalid QDB_FUZZ_ITERS"),
        Err(_) => 72,
    };
    println!("test_array_list_decode_fuzz: QDB_FUZZ_SEED={base_seed} QDB_FUZZ_ITERS={iters}");

    // Covers D=1 (1b), D=2 (2b), 3D (2b), 4D/5D even/odd (3b), and 8D (4b).
    const DIMS: [usize; 6] = [1, 2, 3, 4, 5, 8];
    const KINDS: [ListSchemaKind; 3] = [
        ListSchemaKind::QuestDbOptional,
        ListSchemaKind::ArrowOptional,
        ListSchemaKind::QuestDbRequired,
    ];
    let mut master = StdRng::seed_from_u64(base_seed);
    for i in 0..iters {
        let dims = DIMS[i % DIMS.len()];
        let kind = KINDS[(i / DIMS.len()) % KINDS.len()];
        let case_seed: u64 = master.random();
        run_fuzz_case(base_seed, case_seed, i, dims, kind);
    }
}
