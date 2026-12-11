use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use qdb_core::col_type::{ColumnType, ColumnTypeTag};
use questdbr::parquet_write::dedup_sort::is_dedup_key_ordered;
use questdbr::parquet_write::schema::{Column, ParquetEncodingConfig, Partition};
use std::hint::black_box;

const ROW_COUNT: usize = 2_000_000;
const RG_SIZE: usize = 100_000;

fn leak_bytes(bytes: Vec<u8>) -> &'static [u8] {
    Box::leak(bytes.into_boxed_slice())
}

fn make_fixed_col(id: i32, tag: ColumnTypeTag, data: &'static [u8], is_ts: bool) -> Column {
    Column {
        id,
        name: "c",
        data_type: ColumnType::new(tag, 0),
        row_count: data.len() / tag.fixed_size().unwrap_or(8),
        column_top: 0,
        primary_data: data,
        secondary_data: &[],
        symbol_offsets: &[],
        designated_timestamp: is_ts,
        not_null_hint: false,
        strided_timestamp_16: false,
        designated_timestamp_ascending: false,
        dense_symbol_dictionary: false,
        parquet_encoding_config: ParquetEncodingConfig::default(),
    }
}

fn make_varchar_col(id: i32, rows: usize, tie_group: usize) -> Column {
    let mut aux = Vec::with_capacity(rows * 16);
    for i in 0..rows {
        let mut entry = [0u8; 16];
        let v = (i % tie_group) as u32;
        // 8-byte inline ASCII key sorted lexicographically within each tie group.
        entry[0] = (8u8 << 4) | 1;
        let digits = format!("{v:08}");
        entry[1..9].copy_from_slice(digits.as_bytes());
        aux.extend_from_slice(&entry);
    }
    Column {
        id,
        name: "v",
        data_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
        row_count: rows,
        column_top: 0,
        primary_data: &[],
        secondary_data: leak_bytes(aux),
        symbol_offsets: &[],
        designated_timestamp: false,
        not_null_hint: false,
        strided_timestamp_16: false,
        designated_timestamp_ascending: false,
        dense_symbol_dictionary: false,
        parquet_encoding_config: ParquetEncodingConfig::default(),
    }
}

fn build_partition(
    rows: usize,
    total_cols: usize,
    tie_group: usize,
    keys_last: bool,
    varchar_key: bool,
) -> (Partition, Vec<i32>) {
    let ts_bytes = leak_bytes(
        (0..rows)
            .flat_map(|i| ((i / tie_group) as i64).to_le_bytes())
            .collect(),
    );
    let k1_bytes = leak_bytes(
        (0..rows)
            .flat_map(|i| ((i % tie_group) as i64).to_le_bytes())
            .collect(),
    );
    let k2_bytes = leak_bytes(
        (0..rows)
            .flat_map(|i| ((i % tie_group) as i32).to_le_bytes())
            .collect(),
    );
    let dummy_bytes = leak_bytes(vec![0u8; rows * 8]);

    let mut columns = Vec::with_capacity(total_cols);
    let key_ids = if keys_last {
        columns.push(make_fixed_col(0, ColumnTypeTag::Timestamp, ts_bytes, true));
        for id in 1..(total_cols - 2) {
            columns.push(make_fixed_col(
                id as i32,
                ColumnTypeTag::Long,
                dummy_bytes,
                false,
            ));
        }
        let id1 = (total_cols - 2) as i32;
        let id2 = (total_cols - 1) as i32;
        columns.push(make_fixed_col(id1, ColumnTypeTag::Long, k1_bytes, false));
        columns.push(make_fixed_col(id2, ColumnTypeTag::Int, k2_bytes, false));
        vec![id1, id2]
    } else if varchar_key {
        columns.push(make_fixed_col(0, ColumnTypeTag::Timestamp, ts_bytes, true));
        columns.push(make_varchar_col(1, rows, tie_group));
        for id in 2..total_cols {
            columns.push(make_fixed_col(
                id as i32,
                ColumnTypeTag::Long,
                dummy_bytes,
                false,
            ));
        }
        vec![1]
    } else {
        columns.push(make_fixed_col(0, ColumnTypeTag::Timestamp, ts_bytes, true));
        columns.push(make_fixed_col(1, ColumnTypeTag::Long, k1_bytes, false));
        columns.push(make_fixed_col(2, ColumnTypeTag::Int, k2_bytes, false));
        for id in 3..total_cols {
            columns.push(make_fixed_col(
                id as i32,
                ColumnTypeTag::Long,
                dummy_bytes,
                false,
            ));
        }
        vec![1, 2]
    };

    (
        Partition {
            table: "bench".to_owned(),
            columns,
        },
        key_ids,
    )
}

fn bench_is_dedup_key_ordered(c: &mut Criterion) {
    let mut group = c.benchmark_group("is_dedup_key_ordered");
    group.throughput(Throughput::Elements(ROW_COUNT as u64));

    let cases = [
        ("5cols_unique_ts_2keys", 5, 1, false, false, 2),
        ("5cols_tied10_1key", 5, 10, false, false, 1),
        ("5cols_tied10_2keys", 5, 10, false, false, 2),
        ("5cols_tied10_varchar", 5, 10, false, true, 1),
        ("200cols_last_tied10_2keys", 200, 10, true, false, 2),
    ];

    for (name, total_cols, tie_group, keys_last, varchar_key, num_keys) in cases {
        let (partition, key_ids) =
            build_partition(ROW_COUNT, total_cols, tie_group, keys_last, varchar_key);
        let key_ids = &key_ids[..num_keys];
        group.bench_function(name, |b| {
            b.iter(|| {
                for lo in (0..ROW_COUNT).step_by(RG_SIZE) {
                    let ordered = is_dedup_key_ordered(
                        black_box(&[(&partition, lo, (lo + RG_SIZE).min(ROW_COUNT))]),
                        black_box(key_ids),
                    )
                    .expect("is_dedup_key_ordered");
                    debug_assert!(ordered);
                }
            });
        });
    }

    group.finish();
}

criterion_group!(benches, bench_is_dedup_key_ordered);
criterion_main!(benches);
