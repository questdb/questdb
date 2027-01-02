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

//! How the decodes of a column chunk take the memory of their output: once for all pages, as much
//! as the rows need, and without copying what an earlier decode left in the buffers.

use crate::allocator::{AcVec, TestAllocatorState};
use crate::parquet::error::ParquetResult;
use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol, QDB_META_KEY};
use crate::parquet::tests::ColumnTypeTagExt;
use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
use crate::parquet_metadata::ParquetMetaReader;
use crate::parquet_read::column_chunk::ColumnChunk;
use crate::parquet_read::decode_column::{
    decode_column_chunk_filtered_with_options, decode_column_chunk_with_options, page_value_bytes,
    reconstruct_descriptor, DecodeColumnOptions,
};
use crate::parquet_read::decode_progress::{DecodeProgress, WindowDecode, WindowPages};
use crate::parquet_read::page_index::{FilePageIndex, ValidatedOffsetIndex};
use crate::parquet_read::parquet_meta_decode::{decode_row_group_range, ColumnChunkSource};
use crate::parquet_read::{ColumnChunkBuffers, DecodeContext, RowGroupBuffers};
use parquet::basic::{Compression, Encoding, Repetition, Type as PhysicalType};
use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::file::writer::SerializedFileWriter;
use parquet::format::KeyValue;
use parquet::schema::types::{ColumnPath, Type};
use parquet2::metadata::FileMetaData;
use parquet2::read::{read_metadata_with_size, SlicedPage};
use qdb_core::col_type::ColumnTypeTag;
use std::io::Cursor;
use std::ops::Range;
use std::sync::Arc;

const ROWS: usize = 1_200;
const PAGE_ROWS: usize = 100;
const ROW_GROUPS: usize = 4;

/// The columns of the file: LONG in a dictionary and in plain pages, and texts in each encoding.
const LONG_DICT: usize = 0;
const LONG_PLAIN: usize = 1;
const TEXT_DICT: usize = 2;
const TEXT_PLAIN: usize = 3;
const TEXT_LENGTHS: usize = 4;
const TEXT_PREFIXES: usize = 5;
const COLUMNS: usize = 6;

/// The value of row `row` of `column`: NULL in every 7th row, and some hundred bytes of a text now
/// and then, whose pages then differ in size.
fn value(column: usize, row: usize) -> Option<Vec<u8>> {
    let value = match column {
        LONG_DICT => ((row % 37) as i64).to_le_bytes().to_vec(),
        LONG_PLAIN => (row as i64 * 1_000_003).to_le_bytes().to_vec(),
        TEXT_DICT => format!("key-{:09}", row % 29).into_bytes(),
        _ => format!("text-{row:09}-{}", "x".repeat(row * row % 90)).into_bytes(),
    };
    (!row.is_multiple_of(7)).then_some(value)
}

struct File {
    bytes: Vec<u8>,
    metadata: FileMetaData,
    qdb_meta: QdbMeta,
    offset_indexes: Vec<Arc<ValidatedOffsetIndex>>,
}

impl File {
    fn new(version: WriterVersion, compression: Compression) -> Self {
        let mut qdb_meta = QdbMeta::new(COLUMNS);
        let mut fields = Vec::new();
        for column in 0..COLUMNS {
            let is_long = column <= LONG_PLAIN;
            let (tag, physical_type) = match is_long {
                true => (ColumnTypeTag::Long, PhysicalType::INT64),
                false => (ColumnTypeTag::Varchar, PhysicalType::BYTE_ARRAY),
            };
            qdb_meta.schema.push(col_info(tag));
            let field = Type::primitive_type_builder(&format!("c{column}"), physical_type)
                .with_id(Some(column as i32))
                .with_repetition(Repetition::OPTIONAL)
                .build();
            fields.push(Arc::new(field.unwrap()));
        }
        let schema = Type::group_type_builder("schema").with_fields(fields);
        let mut props = WriterProperties::builder()
            .set_writer_version(version)
            .set_compression(compression)
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(PAGE_ROWS)
            .set_key_value_metadata(Some(vec![KeyValue::new(
                QDB_META_KEY.to_string(),
                qdb_meta.serialize().unwrap(),
            )]));
        for (column, encoding) in [
            (LONG_PLAIN, Encoding::PLAIN),
            (TEXT_PLAIN, Encoding::PLAIN),
            (TEXT_LENGTHS, Encoding::DELTA_LENGTH_BYTE_ARRAY),
            (TEXT_PREFIXES, Encoding::DELTA_BYTE_ARRAY),
        ] {
            let path = ColumnPath::from(format!("c{column}"));
            props = props
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_encoding(path, encoding);
        }
        let mut cursor = Cursor::new(Vec::new());
        let mut writer = SerializedFileWriter::new(
            &mut cursor,
            Arc::new(schema.build().unwrap()),
            Arc::new(props.build()),
        )
        .unwrap();
        for _ in 0..ROW_GROUPS {
            let mut group = writer.next_row_group().unwrap();
            for column in 0..COLUMNS {
                let values: Vec<_> = (0..ROWS).filter_map(|row| value(column, row)).collect();
                let levels: Vec<_> = (0..ROWS)
                    .map(|row| value(column, row).is_some() as i16)
                    .collect();
                let mut target = group.next_column().unwrap().unwrap();
                if column <= LONG_PLAIN {
                    let values: Vec<_> = values
                        .iter()
                        .map(|v| i64::from_le_bytes(v[..].try_into().unwrap()))
                        .collect();
                    let target = target.typed::<Int64Type>();
                    target.write_batch(&values, Some(&levels), None).unwrap();
                } else {
                    let values: Vec<_> = values.into_iter().map(ByteArray::from).collect();
                    let target = target.typed::<ByteArrayType>();
                    target.write_batch(&values, Some(&levels), None).unwrap();
                }
                target.close().unwrap();
            }
            group.close().unwrap();
        }
        writer.close().unwrap();
        let bytes = cursor.into_inner();
        let size = bytes.len() as u64;
        let metadata = read_metadata_with_size(&mut Cursor::new(&bytes), size).unwrap();
        let index_tas = TestAllocatorState::new();
        let index = FilePageIndex::from_file_metadata(&metadata, index_tas.allocator()).unwrap();
        let offset_indexes = (0..COLUMNS)
            .map(|column| {
                let (start, len) = metadata.row_groups[0].columns()[column].byte_range();
                let index = index
                    .get_or_load_offset_index_from_file(0, column, &bytes, start, len, ROWS)
                    .unwrap();
                assert_eq!(ROWS / PAGE_ROWS, index.pages.len());
                index
            })
            .collect();
        Self { bytes, metadata, qdb_meta, offset_indexes }
    }

    fn chunk(&self, column: usize) -> ColumnChunk<'_> {
        let chunk = &self.metadata.row_groups[0].columns()[column];
        let (start, len) = chunk.byte_range();
        ColumnChunk {
            bytes: self.bytes[start as usize..(start + len) as usize].into(),
            compression: chunk.compression(),
            descriptor: reconstruct_descriptor(
                if column <= LONG_PLAIN { 2 } else { 6 },
                0,
                0,
                1,
                parquet2::schema::Repetition::Optional,
            ),
            num_values: chunk.num_values(),
        }
    }
}

fn col_info(tag: ColumnTypeTag) -> QdbMetaCol {
    QdbMetaCol {
        column_type: tag.into_type(),
        column_top: 0,
        format: None,
        ascii: None,
        id: None,
    }
}

/// How a decode finds the pages of its rows.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Path {
    /// Through the progress of a row group decoded in windows.
    Window,
    /// By the offset index of the file.
    Seek,
    /// By the headers of all pages, in order.
    Sequential,
}

/// The rows of a range that a decode takes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Rows {
    All,
    /// Every third.
    Packed,
    /// Every third, and NULL for the others.
    Filled,
}

/// The rows of some pages, the first and the last in part, of a part of a page and of a whole one.
const RANGES: [Range<usize>; 3] = [150..1_050, 310..391, 400..500];

const PATHS: [(Path, Rows); 8] = [
    (Path::Window, Rows::All),
    (Path::Window, Rows::Packed),
    (Path::Seek, Rows::All),
    (Path::Seek, Rows::Packed),
    (Path::Seek, Rows::Filled),
    (Path::Sequential, Rows::All),
    (Path::Sequential, Rows::Packed),
    (Path::Sequential, Rows::Filled),
];

impl Rows {
    /// The rows of the output of a decode of `range`, `None` for one that the filter leaves out.
    fn list(self, range: &Range<usize>) -> Vec<Option<usize>> {
        let rows = range.clone();
        match self {
            Rows::All => rows.map(Some).collect(),
            Rows::Packed => rows.step_by(3).map(Some).collect(),
            Rows::Filled => rows
                .map(|row| ((row - range.start).is_multiple_of(3)).then_some(row))
                .collect(),
        }
    }
}

/// The buffers of a column with the progress of its decode, whose directory is in the memory of
/// the same query.
struct Decode {
    tas: TestAllocatorState,
    bufs: ColumnChunkBuffers,
    progress: DecodeProgress,
    pages: WindowPages,
}

impl Decode {
    fn new() -> Self {
        let tas = TestAllocatorState::new().with_memory_tracker();
        Self {
            bufs: ColumnChunkBuffers::new(tas.allocator()),
            tas,
            progress: DecodeProgress::default(),
            pages: WindowPages::default(),
        }
    }

    fn run(
        &mut self,
        file: &File,
        (path, rows): (Path, Rows),
        range: &Range<usize>,
        column: usize,
        tag: ColumnTypeTag,
        want_dict_codes: bool,
    ) -> ParquetResult<()> {
        let index = (path != Path::Sequential).then(|| &*file.offset_indexes[column]);
        self.run_with(
            file,
            (path, rows),
            range,
            column,
            tag,
            want_dict_codes,
            index,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn run_with(
        &mut self,
        file: &File,
        (path, rows): (Path, Rows),
        range: &Range<usize>,
        column: usize,
        tag: ColumnTypeTag,
        want_dict_codes: bool,
        offset_index: Option<&ValidatedOffsetIndex>,
    ) -> ParquetResult<()> {
        let mut ctx = DecodeContext::new(file.bytes.as_ptr(), file.bytes.len() as u64);
        let filter: Vec<i64> = (0..range.len() as i64).step_by(3).collect();
        self.pages.release();
        let opts = DecodeColumnOptions {
            row_lo: range.start,
            row_hi: range.end,
            column_name: "c",
            row_group_index: 0,
            reset_bufs: true,
            records_top_rows: false,
            window: (path == Path::Window)
                .then(|| WindowDecode::of(&mut self.progress, column as i32, &mut self.pages)),
            offset_index,
            page_index: None,
            col_index: column,
            allow_borrowed_data: false,
            allow_borrowed_varchar: true,
            want_dict_codes,
            want_aux_only: false,
            defer_varchar_slice_fixup: false,
            is_returning_chunk_rows: false,
        };
        let (bufs, chunk, info) = (&mut self.bufs, file.chunk(column), col_info(tag));
        match rows {
            Rows::All => decode_column_chunk_with_options(&mut ctx, bufs, chunk, info, opts)?,
            Rows::Packed => decode_column_chunk_filtered_with_options::<false>(
                &mut ctx, bufs, chunk, info, &filter, opts,
            )?,
            Rows::Filled => decode_column_chunk_filtered_with_options::<true>(
                &mut ctx, bufs, chunk, info, &filter, opts,
            )?,
        };
        Ok(())
    }

    /// The values in the buffers.
    fn values(&self, tag: ColumnTypeTag) -> Vec<Option<Vec<u8>>> {
        values(&self.bufs, tag)
    }
}

/// The values that a decode of a column of type `tag` left in the buffers.
pub(super) fn values(bufs: &ColumnChunkBuffers, tag: ColumnTypeTag) -> Vec<Option<Vec<u8>>> {
    let data = &bufs.data_vec[..];
    // SAFETY: a decode leaves the address and the size of the entries, which the buffers keep.
    let aux = match bufs.aux_size {
        0 => &[],
        size => unsafe { std::slice::from_raw_parts(bufs.aux_ptr, size) },
    };
    let word = |bytes: &[u8]| u64::from_le_bytes(bytes[..8].try_into().unwrap()) as usize;
    let entries = aux.as_chunks::<16>().0;
    let slice = |entry: &[u8; 16]| {
        let header = word(entry) as u32;
        let (len, address) = ((header >> 4) as usize, word(&entry[8..]) as *const u8);
        // SAFETY: an entry points at `len` bytes of the pages, the file or the buffers.
        (header & 4 == 0).then(|| unsafe { std::slice::from_raw_parts(address, len) }.to_vec())
    };
    let offsets = || aux.as_chunks::<8>().0.iter().map(|offset| word(offset));
    let spans = || offsets().zip(offsets().skip(1));
    match tag {
        ColumnTypeTag::Long => {
            let longs = data.as_chunks::<8>().0.iter();
            longs
                .map(|v| (*v != i64::MIN.to_le_bytes()).then(|| v.to_vec()))
                .collect()
        }
        ColumnTypeTag::VarcharSlice if bufs.dict_id != 0 => {
            let codes = data.as_chunks::<4>().0.iter();
            codes
                .map(|code| usize::try_from(i32::from_le_bytes(*code)).ok())
                .map(|code| code.and_then(|code| slice(&entries[code])))
                .collect()
        }
        ColumnTypeTag::VarcharSlice => entries.iter().map(slice).collect(),
        // no text of the file is so short that it lies in its entry
        ColumnTypeTag::Varchar => {
            let varchar = |entry: &[u8; 16]| {
                let header = word(entry) as u32;
                let (len, offset) = ((header >> 4) as usize, word(&entry[8..]) >> 16);
                (header & 4 == 0).then(|| data[offset..offset + len].to_vec())
            };
            entries.iter().map(varchar).collect()
        }
        ColumnTypeTag::Array => {
            let array = |entry: &[u8; 16]| {
                let (offset, len) = (word(entry), word(&entry[8..]));
                (len != 0).then(|| data[offset..offset + len].to_vec())
            };
            entries.iter().map(array).collect()
        }
        ColumnTypeTag::Binary => spans()
            .map(|(lo, hi)| (hi - lo, &data[lo..hi]))
            .map(|(_, v)| (v[..8] != [0xff; 8]).then(|| v[8..].to_vec()))
            .collect(),
        ColumnTypeTag::String => spans()
            .map(|(lo, hi)| &data[lo..hi])
            .map(|v| {
                let chars = v[4..].as_chunks::<2>().0.iter();
                (v[..4] != [0xff; 4]).then(|| {
                    let chars: Vec<u16> = chars.map(|c| u16::from_le_bytes(*c)).collect();
                    String::from_utf16(&chars).unwrap().into_bytes()
                })
            })
            .collect(),
        _ => unreachable!("{tag:?}"),
    }
}

fn expected(column: usize, rows: Rows, range: &Range<usize>) -> Vec<Option<Vec<u8>>> {
    rows.list(range)
        .into_iter()
        .map(|row| row.and_then(|row| value(column, row)))
        .collect()
}

fn files() -> Vec<(String, File)> {
    let mut files = Vec::new();
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
            let name = format!("{version:?} {compression:?}");
            files.push((name, File::new(version, compression)));
        }
    }
    files
}

/// The buffer that takes a fixed size for each row gets the bytes of the rows, whatever the path
/// that decodes them, whatever the number of pages that hold them and whatever the buffer held: one
/// that is too small lets go of its memory instead of growing to twice its size with a copy of bytes
/// nobody reads, and one that is large enough stays.
#[test]
fn a_buffer_takes_what_its_rows_need() -> ParquetResult<()> {
    use ColumnTypeTag::*;
    for (name, file) in files() {
        for (path, range) in PATHS
            .iter()
            .flat_map(|&path| RANGES.iter().map(move |range| (path, range)))
        {
            for (column, tag, want_dict_codes, width) in [
                (LONG_DICT, Long, false, 8),
                (LONG_PLAIN, Long, false, 8),
                (TEXT_DICT, VarcharSlice, true, 4),
                (TEXT_DICT, VarcharSlice, false, 16),
                (TEXT_PLAIN, VarcharSlice, false, 16),
                (TEXT_LENGTHS, VarcharSlice, false, 16),
                (TEXT_PREFIXES, VarcharSlice, false, 16),
                (TEXT_PLAIN, Varchar, false, 16),
                (TEXT_PLAIN, Array, false, 16),
                (TEXT_PLAIN, String, false, 8),
                (TEXT_PLAIN, Binary, false, 8),
            ] {
                let is_data = tag == Long || want_dict_codes;
                let has_first_offset = matches!(tag, String | Binary);
                let need = (path.1.list(range).len() + usize::from(has_first_offset)) * width;
                for held in [0, need - 10 * width, need, 3 * need] {
                    let case = format!(
                        "{name}, {path:?}, rows {range:?}, column {column} as {tag:?}, \
                         codes {want_dict_codes}, {held} bytes held for {need}"
                    );
                    let mut decode = Decode::new();
                    let vec = AcVec::with_capacity_in(held, decode.tas.allocator())?;
                    match is_data {
                        true => decode.bufs.data_vec = vec,
                        false => decode.bufs.aux_vec = vec,
                    }
                    decode.run(&file, path, range, column, tag, want_dict_codes)?;
                    assert_eq!(
                        expected(column, path.1, range),
                        decode.values(tag),
                        "{case}"
                    );
                    assert_eq!(want_dict_codes, decode.bufs.dict_id != 0, "{case}");
                    let bufs = &decode.bufs;
                    let vec = if is_data {
                        &bufs.data_vec
                    } else {
                        &bufs.aux_vec
                    };
                    assert_eq!(need, vec.len(), "{case}");
                    assert_eq!(need.max(held), vec.capacity(), "{case}");
                    // The bytes of the values come in one allocation, too. A packed decode without
                    // an index does not know which pages it takes, and values that share their
                    // prefixes are longer than the page that holds them.
                    let has_values = matches!(tag, Varchar | Array | String | Binary);
                    if !(column == TEXT_PREFIXES
                        || has_values && path == (Path::Sequential, Rows::Packed))
                    {
                        assert_eq!(0, decode.tas.realloc_count(), "{case}");
                    }
                }
            }
        }
    }
    Ok(())
}

/// The header of a page is parsed once, by the first window that needs it: each window finds the
/// headers that an earlier one needed destroyed.
#[test]
fn no_window_reads_a_header_again() -> ParquetResult<()> {
    use ColumnTypeTag::*;
    // the windows of a page, some of them with rows of the next one
    const WINDOW_ROWS: usize = 35;
    for (name, mut file) in files() {
        let bytes = file.bytes.clone();
        for (column, tag, want_dict_codes) in [
            (LONG_DICT, Long, false),
            (LONG_PLAIN, Long, false),
            (TEXT_DICT, VarcharSlice, true),
            (TEXT_DICT, VarcharSlice, false),
            (TEXT_PLAIN, VarcharSlice, false),
            (TEXT_LENGTHS, Varchar, false),
        ] {
            let start = file.metadata.row_groups[0].columns()[column].byte_range().0 as usize;
            // the bytes of each header in the file, with the rows of the page, none for a dictionary
            let mut headers = Vec::new();
            let chunk = file.chunk(column);
            let (mut at, mut row) = (0, 0);
            while row < ROWS {
                let (page, body) = chunk.read_header_at(at)?.unwrap();
                let rows = match page {
                    SlicedPage::Dict(_) => 0,
                    SlicedPage::Data(page) => page.num_values(),
                };
                headers.push((start + at..start + body.start, row..row + rows));
                (at, row) = (body.end, row + rows);
            }
            let index = file.offset_indexes[column].clone();
            for (has_index, is_descending, rows) in [
                (false, false, Rows::All),
                (false, true, Rows::Packed),
                (true, false, Rows::Packed),
                (true, true, Rows::All),
            ] {
                let case = format!(
                    "{name}, column {column} as {tag:?}, codes {want_dict_codes}, \
                     index {has_index}, descending {is_descending}, {rows:?}"
                );
                let mut decode = Decode::new();
                decode.progress.begin(is_descending);
                let mut windows: Vec<_> = (0..ROWS)
                    .step_by(WINDOW_ROWS)
                    .map(|lo| lo..ROWS.min(lo + WINDOW_ROWS))
                    .collect();
                if is_descending {
                    windows.reverse();
                }
                for window in &windows {
                    decode.run_with(
                        &file,
                        (Path::Window, rows),
                        window,
                        column,
                        tag,
                        want_dict_codes,
                        has_index.then_some(&*index),
                    )?;
                    let expected = expected(column, rows, window);
                    assert_eq!(expected, decode.values(tag), "{case}, rows {window:?}");
                    assert_eq!(want_dict_codes, decode.bufs.dict_id != 0, "{case}");
                    // without an index the first window reads the headers of all pages
                    for (header, rows) in &headers {
                        let is_read = !has_index
                            || rows.is_empty()
                            || rows.start < window.end && window.start < rows.end;
                        if is_read {
                            file.bytes[header.clone()].fill(0xFF);
                        }
                    }
                }
                file.bytes.copy_from_slice(&bytes);
            }
        }
    }
    Ok(())
}

/// A decode that has no memory for the values of all pages at once takes it page by page, so it
/// succeeds under every limit under which the decode of one page after the other does.
#[test]
fn a_decode_short_of_memory_grows_page_by_page() -> ParquetResult<()> {
    let file = File::new(WriterVersion::PARQUET_1_0, Compression::LZ4_RAW);
    let tag = ColumnTypeTag::Varchar;
    let chunk = file.chunk(TEXT_PLAIN);
    let index = &file.offset_indexes[TEXT_PLAIN];
    let decode = |limit: usize, chunks: &[(Range<usize>, usize)]| {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let mut ctx = DecodeContext::new(file.bytes.as_ptr(), file.bytes.len() as u64);
        for (at, (bytes, rows)) in chunks.iter().enumerate() {
            decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                ColumnChunk {
                    bytes: chunk.bytes.whole()?[bytes.clone()].into(),
                    compression: chunk.compression,
                    descriptor: chunk.descriptor.clone(),
                    num_values: *rows as i64,
                },
                col_info(tag),
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: *rows,
                    column_name: "c",
                    row_group_index: 0,
                    reset_bufs: at == 0,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
        }
        ParquetResult::Ok(values(&bufs, tag))
    };
    let whole = [(0..chunk.bytes.len(), ROWS)];
    let pages: Vec<_> = index
        .pages
        .iter()
        .map(|page| (page.byte_range(), page.row_count))
        .collect();
    let expected: Vec<_> = (0..ROWS).map(|row| value(TEXT_PLAIN, row)).collect();
    let mut is_short = false;
    for limit in (ROWS * 16..ROWS * 16 + 200_000).step_by(1_000) {
        if let Ok(values) = decode(limit, &pages) {
            assert_eq!(expected, values, "{limit}");
            assert_eq!(expected, decode(limit, &whole)?, "{limit}");
        } else {
            is_short = true;
        }
    }
    assert!(is_short, "the smallest limit is large enough");
    Ok(())
}

/// Values of up to 9 bytes lie in the entries of a VARCHAR, so they take no room of their own.
#[test]
fn short_varchars_take_no_room_for_all_pages() {
    let tas = TestAllocatorState::new();
    let mut bufs = ColumnChunkBuffers::new(tas.allocator());
    crate::parquet_read::decode_column::reserve_page_values(
        &mut bufs,
        ColumnTypeTag::Varchar,
        1_000,
        1_000 * (4 + 9),
    );
    assert_eq!(0, bufs.data_vec.capacity());
}

/// The headers of the pages to come may claim any size: they count for what the bytes they have in
/// the file can hold, not for what they claim.
#[test]
fn a_page_counts_for_no_more_than_its_bytes_can_hold() {
    let tag = ColumnTypeTag::Varchar;
    let claimed = i32::MAX as usize;
    assert_eq!(6_400, page_value_bytes(tag, false, false, claimed, 100));
    assert_eq!(500, page_value_bytes(tag, false, false, 500, 100));
    assert_eq!(0, page_value_bytes(tag, true, false, 500, 100));
    assert_eq!(0, page_value_bytes(tag, false, true, 500, 100));
    let tag = ColumnTypeTag::Long;
    assert_eq!(0, page_value_bytes(tag, false, false, 500, 100));
}

/// The row groups of a range take their room once the first has told how many rows one has.
#[test]
fn a_range_of_row_groups_grows_once() -> ParquetResult<()> {
    for (name, file) in files() {
        let (meta, meta_size) = convert_from_parquet(
            &file.metadata,
            Some(&file.qdb_meta),
            0,
            0,
            &NoBloomFilterSource,
            None,
        )?;
        let reader = ParquetMetaReader::from_file_size(&meta, meta_size)?;
        for column in [LONG_DICT, LONG_PLAIN] {
            let tas = TestAllocatorState::new();
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let mut ctx = DecodeContext::new(file.bytes.as_ptr(), file.bytes.len() as u64);
            let rows = decode_row_group_range(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&file.bytes),
                &reader,
                &[(column as i32, ColumnTypeTag::Long.into_type())],
                0,
                ROW_GROUPS - 1,
            )?;
            assert_eq!(ROW_GROUPS * ROWS, rows);
            let expected: Vec<_> = (0..ROW_GROUPS * ROWS)
                .map(|row| value(column, row % ROWS))
                .collect();
            let bufs = &bufs.column_bufs[0];
            assert_eq!(expected, values(bufs, ColumnTypeTag::Long), "{name}");
            assert_eq!(rows * 8, bufs.data_vec.capacity(), "{name}");
            assert_eq!(1, tas.realloc_count(), "{name}");
        }
    }
    Ok(())
}

/// M3: A sparse filter over a multi-page STRING column must reserve data bytes proportionally
/// to the kept rows rather than 2x the sum of all touched pages.
#[test]
fn filtered_string_reserves_proportionally_to_kept_rows() -> ParquetResult<()> {
    let file = File::new(WriterVersion::PARQUET_1_0, Compression::LZ4_RAW);
    let index = &file.offset_indexes[TEXT_PLAIN];
    // Pick 1 row from every page (far fewer than ROWS total).
    let filter: Vec<i64> = index
        .pages
        .iter()
        .map(|p| (p.first_row_index + p.row_count / 2) as i64)
        .collect();
    let expected: Vec<_> = filter
        .iter()
        .map(|&r| value(TEXT_PLAIN, r as usize))
        .collect();

    let total_uncompressed_bytes: usize = index.pages.iter().map(|p| p.compressed_size).sum();
    // Tight tracker limit: far below 2x the full chunk's UTF-8 bytes, yet plenty for the kept rows.
    let tight_limit = (total_uncompressed_bytes / 2).max(16_384);

    // 1. Direct-seek OffsetIndex filtered decode (FILL_NULLS = false).
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(tight_limit);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let mut ctx = DecodeContext::new(file.bytes.as_ptr(), file.bytes.len() as u64);
        let decoded =
            crate::parquet_read::decode_column::decode_column_chunk_filtered_with_options::<false>(
                &mut ctx,
                &mut bufs,
                file.chunk(TEXT_PLAIN),
                col_info(ColumnTypeTag::String),
                &filter,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: ROWS,
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: Some(index),
                    page_index: None,
                    col_index: TEXT_PLAIN,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
        assert_eq!(decoded, filter.len());
        assert_eq!(values(&bufs, ColumnTypeTag::String), expected);
        assert!(
            bufs.data_vec.capacity() < total_uncompressed_bytes,
            "data_vec capacity {} should be proportional to kept rows, not full pages ({})",
            bufs.data_vec.capacity(),
            total_uncompressed_bytes
        );
    }

    // 2. Windowed DecodeProgress filtered decode.
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(tight_limit);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let mut ctx = DecodeContext::new(file.bytes.as_ptr(), file.bytes.len() as u64);
        let mut progress = DecodeProgress::default();
        progress.begin(false);
        let mut window_pages = WindowPages::default();
        let decoded =
            crate::parquet_read::decode_column::decode_column_chunk_filtered_with_options::<false>(
                &mut ctx,
                &mut bufs,
                file.chunk(TEXT_PLAIN),
                col_info(ColumnTypeTag::String),
                &filter,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: ROWS,
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(
                        &mut progress,
                        TEXT_PLAIN as i32,
                        &mut window_pages,
                    )),
                    offset_index: Some(index),
                    page_index: None,
                    col_index: TEXT_PLAIN,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
        assert_eq!(decoded, filter.len());
        assert_eq!(values(&bufs, ColumnTypeTag::String), expected);
        assert!(
            bufs.data_vec.capacity() < total_uncompressed_bytes,
            "windowed data_vec capacity {} should be proportional to kept rows ({})",
            bufs.data_vec.capacity(),
            total_uncompressed_bytes
        );
    }
    Ok(())
}
