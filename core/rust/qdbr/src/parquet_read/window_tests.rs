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

//! The decode paths that keep a page out of the way of the CPU caches: windows of VARCHAR rows,
//! filtered VARCHAR rows copied from a stream, and PLAIN pages decompressed into the column buffer.
//! Each test writes known values through the QuestDB writer, reads them through the entry points
//! that the JNI layer calls, and compares the buffers, as Java reads them, with the values.

use crate::allocator::{AcVec, TestAllocatorState};
use crate::parquet::error::ParquetResult;
use crate::parquet::tests::ColumnTypeTagExt;
use crate::parquet_read::parquet_meta_decode::{
    decode_row_group, decode_row_group_filtered, decode_row_group_window, ColumnChunkSource,
};
use crate::parquet_read::top_rows_tests::{leak, with_parquet_meta, TestFile};
use crate::parquet_read::{ColumnChunkBuffers, DecodeContext, RowGroupBuffers};
use crate::parquet_write::file::ParquetWriter;
use crate::parquet_write::schema::{Column, ParquetEncodingConfig, Partition};
use crate::parquet_write::varchar::{append_varchar, append_varchar_null};
use parquet2::compression::{BrotliLevel, CompressionOptions};
use parquet2::write::Version;
use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

type Strings = Vec<Option<Vec<u8>>>;

const VARCHAR_SLICE: ColumnType = ColumnType::new(ColumnTypeTag::VarcharSlice, 0);
const LONG: ColumnType = ColumnType::new(ColumnTypeTag::Long, 0);

#[derive(Clone, Copy)]
struct TestColumn {
    column_type: ColumnType,
    data: &'static [u8],
    aux: &'static [u8],
    column_top: usize,
    encoding: ParquetEncodingConfig,
}

fn varchar_column(strings: &Strings) -> TestColumn {
    let tas = TestAllocatorState::new();
    let mut data = AcVec::new_in(tas.allocator());
    let mut aux = AcVec::new_in(tas.allocator());
    for string in strings {
        match string {
            Some(string) => append_varchar(&mut aux, &mut data, string).unwrap(),
            None => append_varchar_null(&mut aux, &data).unwrap(),
        }
    }
    TestColumn {
        column_type: ColumnTypeTag::Varchar.into_type(),
        data: leak(data.to_vec()),
        aux: leak(aux.to_vec()),
        column_top: 0,
        encoding: ParquetEncodingConfig::default(),
    }
}

fn fixed_column<T: Copy + 'static>(tag: ColumnTypeTag, values: &[T]) -> TestColumn {
    TestColumn {
        column_type: tag.into_type(),
        data: leak(values.to_vec()),
        aux: &[],
        column_top: 0,
        encoding: ParquetEncodingConfig::default(),
    }
}

/// Writes the columns into one row group, with pages of `data_page_size` bytes.
fn write_file(
    columns: &[TestColumn],
    row_count: usize,
    version: Version,
    compression: CompressionOptions,
    data_page_size: Option<usize>,
) -> TestFile {
    let columns = columns
        .iter()
        .enumerate()
        .map(|(i, column)| {
            Column::from_raw_data(
                i as i32,
                ["a", "b", "c"][i],
                column.column_type.code(),
                column.column_top as i64,
                row_count,
                column.data.as_ptr(),
                column.data.len(),
                column.aux.as_ptr(),
                column.aux.len(),
                std::ptr::null(),
                0,
                false,
                false,
                column.encoding.raw(),
            )
            .unwrap()
        })
        .collect();
    let mut parquet = Vec::new();
    ParquetWriter::new(&mut parquet)
        .with_version(version)
        .with_statistics(true)
        .with_compression(compression)
        .with_row_group_size(Some(row_count))
        .with_data_page_size(data_page_size)
        .finish(Partition { table: "t".to_string(), columns })
        .unwrap();
    with_parquet_meta(parquet)
}

/// Strings of random words, with a share of `null_percent` NULLs, among them empty, short,
/// non-ASCII and very long ones.
fn random_strings(rnd: &mut StdRng, row_count: usize, null_percent: u32) -> Strings {
    const WORDS: [&str; 8] = [
        "https://",
        "questdb",
        ".io/",
        "?q=",
        "caf\u{e9}",
        "\u{1f980}",
        "0123456789",
        "/a/b",
    ];
    (0..row_count)
        .map(|_| {
            if rnd.random_range(0..100) < null_percent {
                return None;
            }
            let words = match rnd.random_range(0..1000) {
                0 => 5_000,
                1..100 => 0,
                100..900 => rnd.random_range(1..20),
                _ => rnd.random_range(20..100),
            };
            let mut string = Vec::new();
            for _ in 0..words {
                string.extend_from_slice(WORDS[rnd.random_range(0..WORDS.len())].as_bytes());
                string.extend_from_slice(rnd.random_range(0..1000u32).to_string().as_bytes());
            }
            Some(string)
        })
        .collect()
}

/// Reads entry `row` of a VARCHAR_SLICE column the way Java does.
fn read_string(bufs: &ColumnChunkBuffers, row: usize) -> Option<Vec<u8>> {
    assert!(
        (row + 1) * 16 <= bufs.aux_size,
        "row {row} is out of the aux buffer"
    );
    // SAFETY: the caller reads a row that the decode wrote.
    unsafe {
        let entry = bufs.aux_ptr.wrapping_add(row * 16).cast::<u64>();
        let header = entry.read_unaligned();
        let address = entry.add(1).read_unaligned() as *const u8;
        if header == 4 {
            return None;
        }
        assert_eq!(header >> 32, 0);
        assert_eq!(header & 1, 1);
        let string = std::slice::from_raw_parts(address, (header >> 4) as usize).to_vec();
        if header & 2 != 0 {
            assert!(string.is_ascii());
        }
        Some(string)
    }
}

fn read_longs(bufs: &ColumnChunkBuffers) -> Vec<i64> {
    // SAFETY: `refresh_ptrs` published the range.
    let bytes = unsafe { std::slice::from_raw_parts(bufs.data_ptr, bufs.data_size) };
    let (values, rest) = bytes.as_chunks::<8>();
    assert!(rest.is_empty());
    values
        .iter()
        .map(|value| i64::from_le_bytes(*value))
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn decode_window(
    file: &TestFile,
    ctx: &mut DecodeContext,
    bufs: &mut RowGroupBuffers,
    col_pairs: &[(i32, ColumnType)],
    row_lo: usize,
    row_hi: usize,
    window_lo: usize,
    window_size: usize,
) -> ParquetResult<usize> {
    decode_row_group_window(
        ctx,
        bufs,
        &file.parquet,
        &file.parquet_meta_reader(),
        col_pairs,
        0,
        row_lo,
        row_hi,
        window_lo,
        window_size,
    )
}

/// Decodes the rows `[row_lo, row_hi)` in windows, checks each window and the rows it retains, and
/// returns the number of windows.
fn check_windows(
    file: &TestFile,
    strings: &Strings,
    longs: &[i64],
    row_lo: usize,
    row_hi: usize,
    window_size: usize,
    rnd: &mut StdRng,
) -> usize {
    let tas = TestAllocatorState::new();
    let mut ctx = file.decode_context();
    let mut bufs = RowGroupBuffers::new(tas.allocator());
    let col_pairs = [(0, VARCHAR_SLICE), (1, LONG)];
    // The second round reuses the buffers of the first.
    let mut window_count = 0;
    for retained_percent in [30, 0] {
        window_count = 0;
        let mut window_lo = row_lo;
        let mut retained_rows = Vec::new();
        while window_lo < row_hi {
            let window_hi = decode_window(
                file,
                &mut ctx,
                &mut bufs,
                &col_pairs,
                row_lo,
                row_hi,
                window_lo,
                window_size,
            )
            .unwrap();
            assert!(window_hi > window_lo && window_hi <= row_hi);
            window_count += 1;
            for (i, string) in strings[window_lo..window_hi].iter().enumerate() {
                let row = window_lo + i;
                assert_eq!(
                    &read_string(&bufs.column_bufs[0], row - row_lo),
                    string,
                    "row {row} of the window [{window_lo}, {window_hi})"
                );
            }
            assert_eq!(read_longs(&bufs.column_bufs[1]), &longs[row_lo..row_hi]);
            if window_lo == row_lo && window_hi == row_hi {
                return 1;
            }
            let rows: Vec<i64> = (window_lo..window_hi)
                .filter(|_| rnd.random_range(0..100) < retained_percent)
                .map(|row| (row - row_lo) as i64)
                .collect();
            bufs.retain_window_rows(&rows, row_hi - row_lo).unwrap();
            retained_rows.extend(rows);
            window_lo = window_hi;
        }
        bufs.finish_windows().unwrap();
        for row in retained_rows {
            assert_eq!(
                read_string(&bufs.column_bufs[0], row as usize),
                strings[row_lo + row as usize],
                "retained row {row}"
            );
        }
        assert_eq!(read_longs(&bufs.column_bufs[1]), &longs[row_lo..row_hi]);
    }
    window_count
}

const LZ4: CompressionOptions = CompressionOptions::Lz4Raw;

/// A VARCHAR and a LONG column with the values they were written from.
fn random_file(
    rnd: &mut StdRng,
    row_count: usize,
    null_percent: u32,
    version: Version,
) -> (TestFile, Strings, Vec<i64>) {
    let strings = random_strings(rnd, row_count, null_percent);
    let longs: Vec<i64> = (0..row_count)
        .map(|_| rnd.random_range(0..1_000_000))
        .collect();
    let columns = [
        varchar_column(&strings),
        fixed_column(ColumnTypeTag::Long, &longs),
    ];
    let file = write_file(&columns, row_count, version, LZ4, None);
    (file, strings, longs)
}

#[test]
fn windows_read_the_written_strings() {
    let mut rnd = StdRng::seed_from_u64(0x5ca1ab1e);
    for version in [Version::V1, Version::V2] {
        for null_percent in [0, 1, 50, 99] {
            const ROWS: usize = 6_000;
            let (file, strings, longs) = random_file(&mut rnd, ROWS, null_percent, version);
            for (row_lo, row_hi) in [(0, ROWS), (0, 1_500), (2_345, ROWS), (4_000, 5_999)] {
                for window_size in [1, 10_000, 100_000] {
                    let count = check_windows(
                        &file,
                        &strings,
                        &longs,
                        row_lo,
                        row_hi,
                        window_size,
                        &mut rnd,
                    );
                    if window_size == 1 {
                        assert_eq!(count, (row_hi - row_lo).div_ceil(64));
                    } else if window_size == 10_000 && null_percent < 99 {
                        assert!(
                            count > 1,
                            "{null_percent}% NULLs, rows [{row_lo}, {row_hi})"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn windows_read_long_runs_of_nulls_and_empty_strings() {
    // Runs of definition levels, a column top among them, instead of a bitmap.
    const ROWS: usize = 5_000;
    let mut rnd = StdRng::seed_from_u64(7);
    let mut strings = random_strings(&mut rnd, ROWS, 0);
    strings[..1_000].fill(None);
    strings[2_000..2_900].fill(None);
    strings[3_000..3_500].fill(Some(Vec::new()));
    strings[4_990..].fill(None);
    let longs: Vec<i64> = (0..ROWS as i64).collect();
    let columns = [
        varchar_column(&strings),
        fixed_column(ColumnTypeTag::Long, &longs),
    ];
    for version in [Version::V1, Version::V2] {
        let file = write_file(&columns, ROWS, version, LZ4, None);
        for (row_lo, row_hi) in [(0, ROWS), (500, 2_500), (2_100, 2_800), (3_100, 3_400)] {
            check_windows(&file, &strings, &longs, row_lo, row_hi, 5_000, &mut rnd);
        }
    }
}

#[test]
fn window_decode_reads_other_pages_whole() {
    let mut rnd = StdRng::seed_from_u64(11);
    const ROWS: usize = 3_000;
    let (file, strings, longs) = random_file(&mut rnd, ROWS, 10, Version::V1);
    // The strings are fewer than a few windows.
    let count = check_windows(&file, &strings, &longs, 0, ROWS, 1 << 20, &mut rnd);
    assert_eq!(count, 1);
    // Another codec.
    let columns = [
        varchar_column(&strings),
        fixed_column(ColumnTypeTag::Long, &longs),
    ];
    for compression in [
        CompressionOptions::Uncompressed,
        CompressionOptions::Snappy,
        CompressionOptions::Zstd(None),
        CompressionOptions::Brotli(Some(BrotliLevel::default())),
    ] {
        let file = write_file(&columns, ROWS, Version::V1, compression, None);
        let count = check_windows(&file, &strings, &longs, 0, ROWS, 1_000, &mut rnd);
        assert_eq!(count, 1, "{compression:?}");
    }
    // All strings are NULL, so the chunk has no page to open.
    let nulls: Strings = vec![None; ROWS];
    let columns = [
        varchar_column(&nulls),
        fixed_column(ColumnTypeTag::Long, &longs),
    ];
    let file = write_file(&columns, ROWS, Version::V1, LZ4, None);
    let tas = TestAllocatorState::new();
    let mut bufs = RowGroupBuffers::new(tas.allocator());
    let col_pairs = [(0, VARCHAR_SLICE), (1, LONG)];
    let mut ctx = file.decode_context();
    let hi = decode_window(&file, &mut ctx, &mut bufs, &col_pairs, 0, ROWS, 0, 1).unwrap();
    assert_eq!(hi, ROWS);
    assert_eq!(bufs.column_bufs[0].aux_size, 0);
}

#[test]
fn windows_must_follow_each_other() {
    let mut rnd = StdRng::seed_from_u64(3);
    const ROWS: usize = 4_000;
    let (file, strings, _) = random_file(&mut rnd, ROWS, 5, Version::V1);
    let tas = TestAllocatorState::new();
    let mut ctx = file.decode_context();
    let mut bufs = RowGroupBuffers::new(tas.allocator());
    let col_pairs = [(0, VARCHAR_SLICE), (1, LONG)];
    let mut window = |bufs: &mut RowGroupBuffers, window_lo: usize| {
        decode_window(
            &file, &mut ctx, bufs, &col_pairs, 100, ROWS, window_lo, 10_000,
        )
        .map_err(|error| error.to_string())
    };

    let error = window(&mut bufs, 200).unwrap_err();
    assert!(
        error.contains("no window of row group 0 is open"),
        "{error}"
    );
    for window_lo in [99, ROWS] {
        let error = window(&mut bufs, window_lo).unwrap_err();
        assert!(error.contains("out of range [100,4000)"), "{error}");
    }

    let window_hi = window(&mut bufs, 100).unwrap();
    for row in [-1, window_hi as i64 - 100, i64::MAX] {
        let error = bufs.retain_window_rows(&[row], ROWS - 100).unwrap_err();
        assert!(
            error.to_string().contains("out of the decoded window"),
            "{error}"
        );
    }
    let error = bufs
        .retain_window_rows(&[0], window_hi - 101)
        .unwrap_err()
        .to_string();
    assert!(error.contains("rows of the frame"), "{error}");
    // The first call sizes the frame for the calls after it.
    bufs.retain_window_rows(&[0], window_hi - 100).unwrap();
    let error = bufs
        .retain_window_rows(&[0], ROWS - 100)
        .unwrap_err()
        .to_string();
    assert!(error.contains("the frame has 3900 rows"), "{error}");
    let error = window(&mut bufs, window_hi + 1).unwrap_err();
    assert!(error.contains("does not follow the last window"), "{error}");
    // The error closed the page.
    let error = window(&mut bufs, window_hi).unwrap_err();
    assert!(
        error.contains("no window of row group 0 is open"),
        "{error}"
    );

    // The buffers open the page again.
    let window_hi = window(&mut bufs, 100).unwrap();
    assert_eq!(read_string(&bufs.column_bufs[0], 0), strings[100]);
    window(&mut bufs, window_hi).unwrap();
    assert_eq!(
        read_string(&bufs.column_bufs[0], window_hi - 100),
        strings[window_hi]
    );
}

#[test]
fn filtered_decode_streams_large_varchar_pages() {
    let mut rnd = StdRng::seed_from_u64(0xf117e6);
    const ROWS: usize = 12_000;
    for version in [Version::V1, Version::V2] {
        for null_percent in [0, 20] {
            let (file, strings, longs) = random_file(&mut rnd, ROWS, null_percent, version);
            for (row_lo, row_hi) in [(0, ROWS), (1_234, 9_876)] {
                let rows = (row_hi - row_lo) as i64;
                let sparse = (0..rows)
                    .filter(|_| rnd.random_range(0..500) == 0)
                    .collect();
                let filters: [Vec<i64>; 6] = [
                    vec![0],
                    vec![rows - 1],
                    vec![0, 1, rows / 2, rows - 1],
                    (0..rows).collect(),
                    (rows / 3..rows / 2).collect(),
                    sparse,
                ];
                for filter in &filters {
                    check_filtered(&file, &strings, &longs, row_lo, row_hi, filter);
                }
            }
        }
    }
}

fn check_filtered(
    file: &TestFile,
    strings: &Strings,
    longs: &[i64],
    row_lo: usize,
    row_hi: usize,
    filter: &[i64],
) {
    let tas = TestAllocatorState::new();
    let col_pairs = [(0, VARCHAR_SLICE), (1, LONG)];
    let row_count = row_hi - row_lo;
    let mut ctx = file.decode_context();
    let mut bufs = RowGroupBuffers::new(tas.allocator());

    let decoded = decode_row_group_filtered::<false>(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&file.parquet),
        &file.parquet_meta_reader(),
        0,
        &col_pairs,
        0,
        row_lo,
        row_hi,
        filter,
    )
    .unwrap();
    assert_eq!(decoded, filter.len());
    assert_eq!(bufs.column_bufs[0].aux_size, filter.len() * 16);
    let read = read_longs(&bufs.column_bufs[1]);
    assert_eq!(read.len(), filter.len());
    for (i, &row) in filter.iter().enumerate() {
        let source_row = row_lo + row as usize;
        assert_eq!(read_string(&bufs.column_bufs[0], i), strings[source_row]);
        assert_eq!(read[i], longs[source_row]);
    }
    if filter.len() == 1 && filter[0] == 0 && strings[row_lo].is_some() {
        let copied: usize = bufs.column_bufs[0].page_buffers.iter().map(Vec::len).sum();
        assert_eq!(copied, strings[row_lo].as_ref().map_or(0, Vec::len));
    }

    for leaves_gaps in [false, true] {
        ctx.leaves_gaps = leaves_gaps;
        let decoded = decode_row_group_filtered::<true>(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&file.parquet),
            &file.parquet_meta_reader(),
            0,
            &col_pairs,
            0,
            row_lo,
            row_hi,
            filter,
        )
        .unwrap();
        assert_eq!(decoded, row_count);
        assert_eq!(bufs.column_bufs[0].aux_size, row_count * 16);
        assert_eq!(bufs.column_bufs[1].data_size, row_count * 8);
        let mut next = filter.iter().peekable();
        for row in 0..row_count {
            let passes = next
                .next_if(|&&filter_row| filter_row == row as i64)
                .is_some();
            // SAFETY: the row lies in the buffer; the assertion on `passes` keeps rows that the
            // decode left unwritten out.
            let read_long = || unsafe {
                let address = bufs.column_bufs[1].data_ptr.add(row * 8);
                address.cast::<i64>().read_unaligned()
            };
            if passes {
                assert_eq!(
                    read_string(&bufs.column_bufs[0], row),
                    strings[row_lo + row]
                );
                assert_eq!(read_long(), longs[row_lo + row]);
            } else if !leaves_gaps {
                assert_eq!(read_string(&bufs.column_bufs[0], row), None);
                assert_eq!(read_long(), nulls::LONG);
            }
        }
    }
}

#[test]
fn filtered_decode_rejects_bad_filter_rows() {
    let mut rnd = StdRng::seed_from_u64(5);
    const ROWS: usize = 12_000;
    let (file, strings, _) = random_file(&mut rnd, ROWS, 0, Version::V1);
    let tas = TestAllocatorState::new();
    let mut ctx = file.decode_context();
    let mut bufs = RowGroupBuffers::new(tas.allocator());
    let mut decode = |bufs: &mut RowGroupBuffers, filter: &[i64]| {
        decode_row_group_filtered::<false>(
            &mut ctx,
            bufs,
            ColumnChunkSource::File(&file.parquet),
            &file.parquet_meta_reader(),
            0,
            &[(0, VARCHAR_SLICE)],
            0,
            10,
            ROWS,
            filter,
        )
        .map_err(|error| error.to_string())
    };
    for filter in [
        [5, 4].as_slice(),
        &[5, 5],
        &[-1],
        &[ROWS as i64 - 10],
        &[i64::MAX],
    ] {
        let error = decode(&mut bufs, filter).unwrap_err();
        assert!(
            error.contains("is out of order or out of the rows"),
            "{error}"
        );
    }
    assert_eq!(decode(&mut bufs, &[4, 5]).unwrap(), 2);
    assert_eq!(read_string(&bufs.column_bufs[0], 1), strings[15]);
}

/// Decodes a fixed-size column whole and returns the bytes, and whether the decode went through
/// the scratch buffer of the context.
fn decode_fixed(
    file: &TestFile,
    column_type: ColumnType,
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<(Vec<u8>, bool)> {
    let tas = TestAllocatorState::new();
    let mut ctx = file.decode_context();
    let mut bufs = RowGroupBuffers::new(tas.allocator());
    decode_row_group(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&file.parquet),
        &file.parquet_meta_reader(),
        &[(0, column_type)],
        0,
        row_lo,
        row_hi,
    )?;
    let bufs = &bufs.column_bufs[0];
    // SAFETY: `refresh_ptrs` published the range.
    let bytes = unsafe { std::slice::from_raw_parts(bufs.data_ptr, bufs.data_size) };
    Ok((bytes.to_vec(), !ctx.decompress_buffer.is_empty()))
}

#[test]
fn plain_pages_decompress_into_the_column() {
    const ROWS: usize = 50_000;
    let mut rnd = StdRng::seed_from_u64(0x9147);
    let longs: Vec<i64> = (0..ROWS as i64)
        .map(|i| i * 3 + rnd.random_range(0..9))
        .collect();
    // 0 is the NULL of IPv4.
    let ints: Vec<i32> = (0..ROWS).map(|_| rnd.random_range(1..5_000)).collect();
    let doubles: Vec<f64> = ints.iter().map(|&v| f64::from(v) / 4.0).collect();
    let floats: Vec<f32> = ints.iter().map(|&v| v as f32 / 2.0).collect();
    let columns = [
        fixed_column(ColumnTypeTag::Long, &longs),
        fixed_column(ColumnTypeTag::Date, &longs),
        fixed_column(ColumnTypeTag::Timestamp, &longs),
        fixed_column(ColumnTypeTag::GeoLong, &longs),
        fixed_column(ColumnTypeTag::Double, &doubles),
        fixed_column(ColumnTypeTag::Int, &ints),
        fixed_column(ColumnTypeTag::IPv4, &ints),
        fixed_column(ColumnTypeTag::GeoInt, &ints),
        fixed_column(ColumnTypeTag::Float, &floats),
    ];
    for column in columns {
        let value_size = column.data.len() / ROWS;
        let column_type = column.column_type;
        let expected = column.data;
        for version in [Version::V1, Version::V2] {
            // A page of 4 KB fits in the caches, so it takes the scratch buffer.
            for data_page_size in [None, Some(200_000), Some(4_096)] {
                let column = TestColumn { ..column };
                let file = write_file(&[column], ROWS, version, LZ4, data_page_size);
                for (row_lo, row_hi) in [
                    (0, ROWS),
                    (0, 40_001),
                    (0, 10),
                    (17, ROWS),
                    (20_000, 30_000),
                ] {
                    let (decoded, _) = decode_fixed(&file, column_type, row_lo, row_hi).unwrap();
                    assert!(
                        decoded == expected[row_lo * value_size..row_hi * value_size],
                        "{column_type:?} {version:?} {data_page_size:?} [{row_lo}, {row_hi})"
                    );
                }
                let (_, used_scratch) = decode_fixed(&file, column_type, 0, ROWS).unwrap();
                assert_eq!(
                    used_scratch,
                    data_page_size == Some(4_096),
                    "{column_type:?} {version:?} {data_page_size:?}"
                );
            }
        }
    }
}

#[test]
fn plain_pages_with_nulls_or_conversions_read_the_written_values() {
    const ROWS: usize = 50_000;
    let mut longs: Vec<i64> = (0..ROWS as i64).map(|i| i / 5).collect();
    for version in [Version::V1, Version::V2] {
        // DATE to TIMESTAMP scales the values after the decode, in place.
        let file = write_file(
            &[fixed_column(ColumnTypeTag::Date, &longs)],
            ROWS,
            version,
            LZ4,
            None,
        );
        let timestamp = ColumnTypeTag::Timestamp.into_type();
        let (decoded, _) = decode_fixed(&file, timestamp, 0, ROWS).unwrap();
        let expected: Vec<u8> = longs
            .iter()
            .flat_map(|v| (v * 1_000).to_le_bytes())
            .collect();
        assert!(decoded == expected);

        let file = write_file(
            &[fixed_column(ColumnTypeTag::Long, &longs)],
            ROWS,
            version,
            LZ4,
            None,
        );
        let double = ColumnTypeTag::Double.into_type();
        let (decoded, _) = decode_fixed(&file, double, 0, ROWS).unwrap();
        let expected: Vec<u8> = longs
            .iter()
            .flat_map(|&v| (v as f64).to_le_bytes())
            .collect();
        assert!(decoded == expected);
    }

    let columns: [fn(&mut Vec<i64>); 3] = [
        |longs| longs[..20_000].fill(nulls::LONG),
        |longs| longs[49_999] = nulls::LONG,
        |longs| longs.iter_mut().step_by(7).for_each(|v| *v = nulls::LONG),
    ];
    for add_nulls in columns {
        add_nulls(&mut longs);
        let expected: Vec<u8> = longs.iter().flat_map(|v| v.to_le_bytes()).collect();
        for version in [Version::V1, Version::V2] {
            let column = fixed_column(ColumnTypeTag::Long, &longs);
            let file = write_file(&[column], ROWS, version, LZ4, None);
            for (row_lo, row_hi) in [(0, ROWS), (0, 49_999), (123, 45_678)] {
                let (decoded, used_scratch) = decode_fixed(&file, LONG, row_lo, row_hi).unwrap();
                assert!(decoded == expected[row_lo * 8..row_hi * 8]);
                assert!(used_scratch);
            }
        }
    }
}

/// Corrupt pages must fail or read some wrong values, but never touch memory out of bounds. The
/// address sanitizer checks the latter; here a wild access crashes at best.
#[test]
fn corrupt_pages_fail_cleanly() {
    let mut rnd = StdRng::seed_from_u64(0xbad);
    const ROWS: usize = 12_000;
    let mut error_count = 0;
    for version in [Version::V1, Version::V2] {
        let (file, _, _) = random_file(&mut rnd, ROWS, 10, version);
        let longs: Vec<i64> = (0..40_000).map(|i| i / 3).collect();
        let columns = [fixed_column(ColumnTypeTag::Long, &longs)];
        let long_file = write_file(&columns, longs.len(), version, LZ4, None);
        for round in 0..300 {
            let mut corrupt = file.clone();
            // Half of the rounds hit the start of the first page: its header, levels and lengths.
            let limit = if round % 2 == 0 {
                300
            } else {
                corrupt.parquet.len() * 3 / 4
            };
            for _ in 0..rnd.random_range(1..4) {
                let at = rnd.random_range(4..limit);
                corrupt.parquet[at] = rnd.random_range(0..=255);
            }
            let tas = TestAllocatorState::new();
            let mut ctx = corrupt.decode_context();
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let mut window_lo = 0;
            while window_lo < ROWS {
                let col_pairs = [(0, VARCHAR_SLICE)];
                match decode_window(
                    &corrupt, &mut ctx, &mut bufs, &col_pairs, 0, ROWS, window_lo, 20_000,
                ) {
                    Ok(window_hi) => {
                        for row in window_lo..window_hi {
                            read_string(&bufs.column_bufs[0], row);
                        }
                        window_lo = window_hi;
                    }
                    Err(_) => {
                        error_count += 1;
                        break;
                    }
                }
            }
            let filter: Vec<i64> = (0..ROWS as i64).step_by(101).collect();
            let result = decode_row_group_filtered::<false>(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&corrupt.parquet),
                &corrupt.parquet_meta_reader(),
                0,
                &[(0, VARCHAR_SLICE)],
                0,
                0,
                ROWS,
                &filter,
            );
            if result.is_ok() {
                for row in 0..filter.len() {
                    read_string(&bufs.column_bufs[0], row);
                }
            }

            let mut corrupt = long_file.clone();
            let at = rnd.random_range(4..corrupt.parquet.len() * 3 / 4);
            corrupt.parquet[at] = rnd.random_range(0..=255);
            if let Ok((decoded, _)) = decode_fixed(&corrupt, LONG, 0, longs.len()) {
                assert_eq!(decoded.len(), longs.len() * 8);
            }
        }
    }
    assert!(error_count > 100, "{error_count}");
}

#[test]
fn windows_count_the_entries_of_short_strings() {
    const ROWS: usize = 50_000;
    const WINDOW_SIZE: usize = 64 * 1024;
    let longs = vec![0i64; ROWS];
    for (length, expected_rows) in [(0usize, 4_096), (16, 2_048), (112, 512)] {
        let strings: Strings = (0..ROWS).map(|_| Some(vec![b'a'; length])).collect();
        let columns = [
            varchar_column(&strings),
            fixed_column(ColumnTypeTag::Long, &longs),
        ];
        let file = write_file(&columns, ROWS, Version::V2, LZ4, None);
        let tas = TestAllocatorState::new();
        let mut ctx = file.decode_context();
        let mut bufs = RowGroupBuffers::new(tas.allocator());
        let window_hi = decode_window(
            &file,
            &mut ctx,
            &mut bufs,
            &[(0, VARCHAR_SLICE)],
            0,
            ROWS,
            0,
            WINDOW_SIZE,
        )
        .unwrap();
        if length == 0 {
            // The page is too small for windows.
            assert_eq!(window_hi, ROWS);
        } else {
            // Equal lengths take next to no space.
            let rows = expected_rows - expected_rows / 50..=expected_rows;
            assert!(rows.contains(&window_hi), "{length} bytes: {window_hi}");
        }
    }
}

#[test]
fn filtered_decode_with_gaps_reads_every_encoding() {
    const PLAIN: i32 = 1;
    const RLE_DICTIONARY: i32 = 2;
    const DELTA_LENGTH_BYTE_ARRAY: i32 = 3;
    const DELTA_BINARY_PACKED: i32 = 4;
    const ROWS: usize = 5_000;
    let mut rnd = StdRng::seed_from_u64(0x6a95);
    for (with_nulls, version) in [
        (false, Version::V1),
        (true, Version::V1),
        (true, Version::V2),
    ] {
        // Few distinct values, so that dictionaries pay off.
        let mut value = |null: i64| match rnd.random_range(0..5) {
            0 if with_nulls => null,
            _ => rnd.random_range(-100..100),
        };
        let longs: Vec<i64> = (0..ROWS).map(|_| value(nulls::LONG)).collect();
        let ints: Vec<i32> = (0..ROWS).map(|_| value(nulls::INT as i64) as i32).collect();
        let shorts: Vec<i16> = (0..ROWS).map(|_| value(0) as i16).collect();
        let booleans: Vec<u8> = (0..ROWS).map(|_| (value(1) & 1) as u8).collect();
        let doubles: Vec<f64> = longs
            .iter()
            .map(|&long| {
                if long == nulls::LONG {
                    f64::NAN
                } else {
                    long as f64 / 8.0
                }
            })
            .collect();
        let strings: Strings = longs
            .iter()
            .map(|&long| (long != nulls::LONG).then(|| format!("value {long}").into_bytes()))
            .collect();
        let columns: [(TestColumn, usize, &[i32]); 6] = [
            (
                fixed_column(ColumnTypeTag::Long, &longs),
                8,
                &[PLAIN, RLE_DICTIONARY, DELTA_BINARY_PACKED],
            ),
            (
                fixed_column(ColumnTypeTag::Int, &ints),
                4,
                &[PLAIN, RLE_DICTIONARY, DELTA_BINARY_PACKED],
            ),
            (
                fixed_column(ColumnTypeTag::Short, &shorts),
                2,
                &[PLAIN, RLE_DICTIONARY, DELTA_BINARY_PACKED],
            ),
            (fixed_column(ColumnTypeTag::Boolean, &booleans), 1, &[PLAIN]),
            (
                fixed_column(ColumnTypeTag::Double, &doubles),
                8,
                &[PLAIN, RLE_DICTIONARY],
            ),
            (
                varchar_column(&strings),
                0,
                &[RLE_DICTIONARY, DELTA_LENGTH_BYTE_ARRAY],
            ),
        ];
        for (mut column, size, encodings) in columns {
            for &encoding in encodings {
                column.encoding = ParquetEncodingConfig::new(encoding, 0, -1);
                let source = column.data;
                let to_type = if size == 0 {
                    VARCHAR_SLICE
                } else {
                    column.column_type
                };
                let file = write_file(&[column], ROWS, version, LZ4, None);
                for (row_lo, row_hi) in [(0, ROWS), (700, 4_321)] {
                    for one_in in [1, 3, 40, 1_000] {
                        let filter: Vec<i64> = (0..(row_hi - row_lo) as i64)
                            .filter(|_| rnd.random_range(0..one_in) == 0)
                            .collect();
                        let tas = TestAllocatorState::new();
                        let mut ctx = file.decode_context();
                        ctx.leaves_gaps = true;
                        let mut bufs = RowGroupBuffers::new(tas.allocator());
                        let decoded = decode_row_group_filtered::<true>(
                            &mut ctx,
                            &mut bufs,
                            ColumnChunkSource::File(&file.parquet),
                            &file.parquet_meta_reader(),
                            0,
                            &[(0, to_type)],
                            0,
                            row_lo,
                            row_hi,
                            &filter,
                        )
                        .unwrap();
                        assert_eq!(decoded, row_hi - row_lo);
                        let bufs = &bufs.column_bufs[0];
                        for &row in &filter {
                            let row = row as usize;
                            let source_row = row_lo + row;
                            if size == 0 {
                                assert_eq!(read_string(bufs, row), strings[source_row]);
                                continue;
                            }
                            assert!((row + 1) * size <= bufs.data_size);
                            // SAFETY: the row lies in the buffer, and the decode wrote it.
                            let value = unsafe {
                                std::slice::from_raw_parts(bufs.data_ptr.add(row * size), size)
                            };
                            assert_eq!(
                                value,
                                &source[source_row * size..][..size],
                                "row {source_row}, encoding {encoding}, {to_type:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn pages_that_declare_more_rows_than_their_row_group_are_not_streamed() {
    // A stream allocates an entry for each declared value, so a corrupt count of a small page could
    // take gigabytes. The general decoder reads the rows of the row group only.
    const ROWS: usize = 12_345;
    const DECLARED: u64 = 1_048_575;
    let mut rnd = StdRng::seed_from_u64(0xdec1);
    let (mut file, strings, _) = random_file(&mut rnd, ROWS, 10, Version::V1);

    let varint = |value: u64| {
        let mut bytes = [0u8; 10];
        let size = parquet2::encoding::uleb128::encode(value << 1, &mut bytes);
        bytes[..size].to_vec()
    };
    let find = |bytes: &[u8], from: usize, value: &[u8]| {
        let at = bytes[from..].windows(value.len()).position(|b| b == value);
        from + at.unwrap()
    };
    let (rows, declared) = (varint(ROWS as u64), varint(DECLARED));
    assert_eq!(rows.len(), declared.len());
    let at = find(&file.parquet, 0, &rows);
    assert!(at < 100, "{at} is past the first page header");
    file.parquet[at..at + rows.len()].copy_from_slice(&declared);
    // The row group stores its row count, and then the number of values of the first column.
    let rows = (ROWS as u64).to_le_bytes();
    let at = find(&file.parquet_meta, 0, &rows);
    let at = find(&file.parquet_meta, at + 8, &rows);
    file.parquet_meta[at..at + 8].copy_from_slice(&DECLARED.to_le_bytes());
    let reader = file.parquet_meta_reader();
    let row_group = reader.row_group(0).unwrap();
    assert_eq!(row_group.num_rows(), ROWS as u64);
    assert_eq!(row_group.column_chunk(0).unwrap().num_values, DECLARED);

    let tas = TestAllocatorState::new();
    let mut ctx = file.decode_context();
    let mut bufs = RowGroupBuffers::new(tas.allocator());
    let col_pairs = [(0, VARCHAR_SLICE)];
    let window_hi = decode_window(&file, &mut ctx, &mut bufs, &col_pairs, 0, ROWS, 0, 20_000);
    assert_eq!(window_hi.unwrap(), ROWS);
    for (row, string) in strings.iter().enumerate() {
        assert_eq!(&read_string(&bufs.column_bufs[0], row), string);
    }
    let filter: Vec<i64> = (0..ROWS as i64).step_by(101).collect();
    decode_row_group_filtered::<false>(
        &mut ctx,
        &mut bufs,
        ColumnChunkSource::File(&file.parquet),
        &file.parquet_meta_reader(),
        0,
        &col_pairs,
        0,
        0,
        ROWS,
        &filter,
    )
    .unwrap();
    for (i, &row) in filter.iter().enumerate() {
        assert_eq!(read_string(&bufs.column_bufs[0], i), strings[row as usize]);
    }
}
