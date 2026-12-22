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

//! Where the decode of the column chunks of a row group stands between row windows, which
//! ascend or descend and decode the rows of a range or those a filter keeps. Each window finds
//! its pages in a directory of the chunk's pages, read once from their headers; the dictionary
//! and the page of the window's edge row whose rows continue past it, in the direction of the
//! windows, stay decompressed. So every page of the row group is decompressed once whatever the
//! number of windows. A kept page is a [`SharedPage`], which the windows whose VarcharSlice
//! values point into it share with the progress.

use std::sync::Arc;

use crate::allocator::{AcVec, QdbAllocator};
use crate::parquet::error::{fmt_err, ParquetResult};
use qdb_core::col_type::ColumnType;

/// The progress of each decoded column of one row group, by the decode slot of the column.
#[derive(Default)]
pub struct DecodeProgress {
    chunks: Vec<ChunkProgress>,
    is_descending: bool,
}

impl DecodeProgress {
    pub fn chunk(&mut self, slot: usize) -> &mut ChunkProgress {
        if self.chunks.len() <= slot {
            self.chunks.resize_with(slot + 1, ChunkProgress::default);
        }
        let chunk = &mut self.chunks[slot];
        chunk.is_descending = self.is_descending;
        chunk
    }

    /// Forgets where the decodes stand, as [`Self::forget`] does, for windows that ascend, or
    /// descend when `is_descending`.
    pub fn begin(&mut self, is_descending: bool) {
        self.forget();
        self.is_descending = is_descending;
    }

    /// The data and dictionary pages the decodes through this progress have decompressed.
    pub fn decompressed_pages(&self) -> u64 {
        self.chunks.iter().map(|c| c.decompressed_pages).sum()
    }

    /// Forgets where the decodes stand and lets go of the pages kept for them, keeping the
    /// counter: the next decode of each chunk starts at its first page.
    pub fn forget(&mut self) {
        for chunk in self.chunks.iter_mut() {
            chunk.discard();
        }
    }
}

#[derive(Default)]
pub struct ChunkProgress {
    state: Option<ChunkState>,
    decompressed_pages: u64,
    is_descending: bool,
}

impl ChunkProgress {
    /// Forgets where the decode of the chunk stands and lets go of its kept pages.
    pub(crate) fn discard(&mut self) {
        self.state = None;
    }

    /// Begins the decode of a window of `chunk`: it resumes with the directory of the chunk's
    /// pages and the pages kept, unless the previous decode through the progress read another
    /// chunk, row group or type, when it reads the chunk's directory first, into memory of
    /// `allocator`.
    pub(crate) fn begin(
        &mut self,
        chunk: &[u8],
        row_group: usize,
        column_type: ColumnType,
        allocator: &QdbAllocator,
    ) -> ParquetResult<ProgressParts<'_>> {
        let identity = ChunkIdentity {
            addr: chunk.as_ptr() as usize,
            len: chunk.len(),
            row_group,
            column_type,
        };
        let ChunkProgress { state, decompressed_pages, is_descending } = self;
        let is_resumed = state.as_ref().is_some_and(|s| s.identity == identity);
        if !is_resumed {
            // the directory of the previous chunk keeps its capacity for this one's
            let mut pages = state
                .take()
                .map_or_else(|| AcVec::new_in(allocator.clone()), |s| s.pages);
            pages.clear();
            *state = Some(ChunkState {
                identity,
                dict: None,
                is_dict_counted: false,
                page: None,
                pages,
            });
        }
        let state = state
            .as_mut()
            .ok_or_else(|| fmt_err!(InvalidLayout, "decode progress without a state"))?;
        Ok(ProgressParts {
            state,
            is_resumed,
            is_descending: *is_descending,
            decompressed_pages,
        })
    }
}

/// The parts of a [`ChunkProgress`] a decode reads and writes, borrowed apart.
pub(crate) struct ProgressParts<'a> {
    pub(crate) state: &'a mut ChunkState,
    pub(crate) is_resumed: bool,
    pub(crate) is_descending: bool,
    pub(crate) decompressed_pages: &'a mut u64,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) struct ChunkIdentity {
    addr: usize,
    len: usize,
    row_group: usize,
    column_type: ColumnType,
}

pub(crate) struct ChunkState {
    identity: ChunkIdentity,
    pub(crate) dict: Option<KeptDict>,
    /// Whether the buffers of a window have counted the decompressed dictionary as created, which
    /// the window that first holds it does.
    pub(crate) is_dict_counted: bool,
    /// The page of the edge row of the last decoded window whose rows continue past it, in the
    /// direction of the windows.
    pub(crate) page: Option<KeptPage>,
    /// The data pages of the chunk in row order, which the first window reads from the page
    /// headers.
    pub(crate) pages: AcVec<PageEntry>,
}

impl ChunkState {
    /// The bytes of the decompressed pages that a decode of rows `[first_row, end_row)` through
    /// the progress holds: the dictionary, the pages of those rows that the decoded values point
    /// into, and the largest of their other pages, which the decode keeps while its rows continue
    /// past the window.
    pub(crate) fn window_bytes(&self, first_row: usize, end_row: usize) -> usize {
        let dict = match self.dict.as_ref().map(|d| &d.bytes) {
            Some(KeptBytes::Shared(page)) => page.capacity(),
            _ => 0,
        };
        dict + PageEntry::window_bytes(&self.pages, first_row, end_row)
    }
}

/// Where a data page of a chunk is and the rows it holds.
#[derive(Clone, Copy)]
pub(crate) struct PageEntry {
    /// The byte offset in the chunk of the page header.
    pub(crate) offset: usize,
    /// The values of the data pages before the page.
    pub(crate) seen_values: i64,
    pub(crate) row: usize,
    pub(crate) rows: usize,
    /// The bytes the page takes decompressed while a decode keeps it or its values point into
    /// it; 0 for a page the decode reads where it lies in the chunk.
    pub(crate) bytes: usize,
    /// Whether the decoded values point into the page: VarcharSlice values of a plain or
    /// delta-length page.
    pub(crate) is_referenced: bool,
}

impl PageEntry {
    /// The bytes of the pages among `pages`, in row order, of rows `[first_row, end_row)` that a
    /// decode of those rows holds at once: those its values point into and the largest other.
    pub(crate) fn window_bytes(pages: &[PageEntry], first_row: usize, end_row: usize) -> usize {
        let pages = &pages[pages.partition_point(|p| p.row + p.rows <= first_row)..];
        let (referenced, other) = pages[..pages.partition_point(|p| p.row < end_row)]
            .iter()
            .fold((0usize, 0usize), |(referenced, other), page| {
                if page.is_referenced {
                    (referenced.saturating_add(page.bytes), other)
                } else {
                    (referenced, other.max(page.bytes))
                }
            });
        referenced.saturating_add(other)
    }
}

/// Where the bytes of a kept page are.
#[derive(Clone)]
pub(crate) enum KeptBytes {
    /// In the chunk itself, at this offset and length: the page needed no decompression.
    Chunk(usize, usize),
    /// Decompressed, in a page the progress shares with the windows that point into it.
    Shared(Arc<SharedPage>),
}

impl KeptBytes {
    pub(crate) fn bytes<'a>(&'a self, chunk: &'a [u8]) -> ParquetResult<&'a [u8]> {
        match self {
            KeptBytes::Chunk(start, len) => start
                .checked_add(*len)
                .and_then(|end| chunk.get(*start..end))
                .ok_or_else(|| fmt_err!(InvalidLayout, "kept page outside its column chunk")),
            KeptBytes::Shared(page) => Ok(page.bytes()),
        }
    }
}

pub(crate) struct KeptDict {
    pub(crate) bytes: KeptBytes,
    pub(crate) num_values: usize,
    pub(crate) is_sorted: bool,
}

pub(crate) struct KeptPage {
    pub(crate) bytes: KeptBytes,
    /// Whether the decoded values point into the page bytes, which each window then holds:
    /// VarcharSlice values of a plain or delta-length page.
    pub(crate) is_referenced: bool,
    pub(crate) row: usize,
}

/// Decompressed page bytes that a decode progress and the buffers of the windows whose
/// VarcharSlice values point into them share; the query is charged their capacity until the
/// last of them lets go.
pub struct SharedPage {
    allocator: QdbAllocator,
    bytes: Vec<u8>,
}

impl SharedPage {
    /// Reserves `size` bytes against the query of `allocator` and fills a page of them with
    /// `fill`; a failed fill cancels the reservation.
    pub(crate) fn fill(
        size: usize,
        allocator: &QdbAllocator,
        fill: impl FnOnce(&mut Vec<u8>) -> ParquetResult<()>,
    ) -> ParquetResult<Arc<SharedPage>> {
        allocator.charge_tracked(size)?;
        let mut bytes = Vec::new();
        let filled = bytes
            .try_reserve_exact(size)
            .map_err(|_| {
                fmt_err!(
                    OutOfMemory(None),
                    "cannot allocate {} bytes for a decompressed page",
                    size
                )
            })
            .and_then(|_| fill(&mut bytes));
        // the reservation covers the capacity the fill ends with
        let capacity = bytes.capacity();
        if let Err(error) = filled {
            allocator.credit_tracked(size);
            return Err(error);
        }
        if capacity > size {
            if let Err(error) = allocator.charge_tracked(capacity - size) {
                allocator.credit_tracked(size);
                return Err(error.into());
            }
        } else {
            allocator.credit_tracked(size - capacity);
        }
        Ok(Arc::new(SharedPage { allocator: allocator.clone(), bytes }))
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn capacity(&self) -> usize {
        self.bytes.capacity()
    }
}

// SAFETY: the bytes do not change once the page exists, and the allocator only credits the query's
// counters, which the decodes of a query already update from many threads, atomically. The last
// of the progress and the windows' buffers to let go of a page may run on any thread.
unsafe impl Send for SharedPage {}
unsafe impl Sync for SharedPage {}

impl Drop for SharedPage {
    fn drop(&mut self) {
        self.allocator.credit_tracked(self.bytes.capacity());
    }
}

/// The shared pages that the VarcharSlice values of a chunk decoded through a progress point into.
/// The row group buffers keep them beside the chunk's buffers, see
/// `RowGroupBuffers::decode_slot`, so a chunk that no decode through a progress filled carries
/// none of this state.
#[derive(Default)]
pub struct WindowPages {
    pages: Vec<Arc<SharedPage>>,
    /// The bytes of the pages in proportion to the rows of each page the decode holds: what the
    /// values take for each decoded row, whatever the sizes of the pages and however many windows
    /// share them.
    row_bytes: usize,
    /// The capacity of the pages the chunk's decode decompressed, which the retained capacity of
    /// the buffers counts: a page that later windows also hold counts once, in the window that
    /// decompressed it.
    created_capacity: usize,
}

impl WindowPages {
    /// Holds `page`; `is_created` when this decode decompressed it, so that the buffers count its
    /// capacity.
    pub(crate) fn share(&mut self, page: &Arc<SharedPage>, is_created: bool) {
        if is_created {
            self.created_capacity += page.capacity();
        }
        self.pages.push(page.clone());
    }

    /// Counts `rows` of the `page_rows` rows of a page of `page_bytes` bytes that the values point
    /// into, see `row_bytes`.
    pub(crate) fn count_rows(&mut self, page_bytes: usize, rows: usize, page_rows: usize) {
        let share = (page_bytes as u128 * rows as u128 / page_rows.max(1) as u128) as usize;
        self.row_bytes = self.row_bytes.saturating_add(share);
    }

    /// Lets go of the pages, which no value of the chunk points into once the chunk is reset or its
    /// values are copied out of them.
    pub(crate) fn release(&mut self) {
        self.pages.clear();
        self.row_bytes = 0;
        self.created_capacity = 0;
    }

    pub(crate) fn row_bytes(&self) -> usize {
        self.row_bytes
    }

    pub(crate) fn created_capacity(&self) -> usize {
        self.created_capacity
    }

    #[cfg(test)]
    pub(crate) fn pages(&self) -> &[Arc<SharedPage>] {
        &self.pages
    }
}

/// The progress through which a decode reads a window of a chunk, and the pages the chunk keeps
/// for the window.
pub struct WindowDecode<'a> {
    pub progress: &'a mut ChunkProgress,
    pub pages: &'a mut WindowPages,
}

pub(crate) fn chunk_bytes(chunk: &[u8], bytes: &[u8]) -> Option<(usize, usize)> {
    let start = chunk.as_ptr() as usize;
    let addr = bytes.as_ptr() as usize;
    if addr >= start && addr + bytes.len() <= start + chunk.len() {
        Some((addr - start, bytes.len()))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{DecodeProgress, SharedPage, WindowPages};
    use crate::allocator::TestAllocatorState;
    use crate::parquet::error::ParquetResult;
    use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol, QDB_META_KEY};
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
    use crate::parquet_metadata::ParquetMetaReader;
    use crate::parquet_read::parquet_meta_decode::{
        decode_row_group, decode_row_group_filtered, window_page_bytes, ColumnChunkSource,
    };
    use crate::parquet_read::{DecodeContext, ParquetDecoder, RowGroupBuffers};
    use parquet::basic::{Compression, Encoding, Repetition, Type as PhysicalType};
    use parquet::column::page::Page;
    use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::format::KeyValue;
    use parquet::schema::types::Type;
    use parquet2::read::read_metadata_with_size;
    use qdb_core::col_type::ColumnTypeTag;
    use std::io::Cursor;
    use std::sync::Arc;

    const ROWS: usize = 1_000;
    const PAGE_ROWS: usize = 100;

    /// A file of one row group of `ROWS` rows in pages of at most `PAGE_ROWS` rows: LONG `l` with
    /// a NULL every 7th row, and VARCHAR `v` with a NULL every 5th row, whose values repeat
    /// every 13 rows when `is_repeated`, so a dictionary holds them.
    struct File {
        parquet: Vec<u8>,
        parquet_meta: Vec<u8>,
        parquet_meta_size: u64,
        is_repeated: bool,
    }

    impl File {
        fn write(
            version: WriterVersion,
            compression: Compression,
            varchar_encoding: Option<Encoding>,
            is_repeated: bool,
        ) -> File {
            File::write_pages(
                version,
                compression,
                varchar_encoding,
                is_repeated,
                PAGE_ROWS,
            )
        }

        /// A file like [`File::write`] whose pages hold at most `page_rows` rows.
        fn write_pages(
            version: WriterVersion,
            compression: Compression,
            varchar_encoding: Option<Encoding>,
            is_repeated: bool,
            page_rows: usize,
        ) -> File {
            let mut qdb_meta = QdbMeta::new(2);
            for tag in [ColumnTypeTag::Long, ColumnTypeTag::Varchar] {
                qdb_meta.schema.push(QdbMetaCol {
                    column_type: tag.into_type(),
                    column_top: 0,
                    format: None,
                    ascii: None,
                    id: None,
                });
            }
            let schema = Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![
                        Arc::new(
                            Type::primitive_type_builder("l", PhysicalType::INT64)
                                .with_id(Some(0))
                                .with_repetition(Repetition::OPTIONAL)
                                .build()
                                .unwrap(),
                        ),
                        Arc::new(
                            Type::primitive_type_builder("v", PhysicalType::BYTE_ARRAY)
                                .with_id(Some(1))
                                .with_repetition(Repetition::OPTIONAL)
                                .build()
                                .unwrap(),
                        ),
                    ])
                    .build()
                    .unwrap(),
            );
            let mut props = WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(compression)
                .set_data_page_row_count_limit(page_rows)
                .set_write_batch_size(page_rows)
                .set_dictionary_enabled(varchar_encoding.is_none())
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    QDB_META_KEY.to_string(),
                    qdb_meta.serialize().unwrap(),
                )]));
            if let Some(encoding) = varchar_encoding {
                props = props.set_column_encoding("v".into(), encoding);
            }
            let mut cursor = Cursor::new(Vec::new());
            let mut writer =
                SerializedFileWriter::new(&mut cursor, schema, Arc::new(props.build())).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let longs: Vec<i64> = (0..ROWS).filter(|r| r % 7 != 0).map(|r| r as i64).collect();
            let long_defs: Vec<i16> = (0..ROWS).map(|r| i16::from(r % 7 != 0)).collect();
            let mut column = rg.next_column().unwrap().unwrap();
            column
                .typed::<Int64Type>()
                .write_batch(&longs, Some(&long_defs), None)
                .unwrap();
            column.close().unwrap();
            let varchars: Vec<ByteArray> = (0..ROWS)
                .filter(|r| r % 5 != 0)
                .map(|r| ByteArray::from(varchar(r, is_repeated).as_str()))
                .collect();
            let varchar_defs: Vec<i16> = (0..ROWS).map(|r| i16::from(r % 5 != 0)).collect();
            let mut column = rg.next_column().unwrap().unwrap();
            column
                .typed::<ByteArrayType>()
                .write_batch(&varchars, Some(&varchar_defs), None)
                .unwrap();
            column.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
            let parquet = cursor.into_inner();
            let metadata =
                read_metadata_with_size(&mut Cursor::new(&parquet), parquet.len() as u64).unwrap();
            let (parquet_meta, parquet_meta_size) =
                convert_from_parquet(&metadata, Some(&qdb_meta), 0, 0, &NoBloomFilterSource, None)
                    .unwrap();
            File {
                parquet,
                parquet_meta,
                parquet_meta_size,
                is_repeated,
            }
        }

        /// Decodes `windows` of the row group, each into buffers of its own and through a decode
        /// context of its own, with `progress` set on each context, and checks every window against
        /// the rows the file holds once all of them are decoded.
        fn decode(
            &self,
            windows: &[(usize, usize)],
            progress: Option<&mut DecodeProgress>,
        ) -> ParquetResult<()> {
            let tas = TestAllocatorState::new();
            let decoded = self.decode_into(&tas, windows, progress)?;
            self.check(windows, &decoded);
            Ok(())
        }

        fn decode_into(
            &self,
            tas: &TestAllocatorState,
            windows: &[(usize, usize)],
            progress: Option<&mut DecodeProgress>,
        ) -> ParquetResult<Vec<RowGroupBuffers>> {
            let reader =
                ParquetMetaReader::from_file_size(&self.parquet_meta, self.parquet_meta_size)?;
            let columns = [
                (0, ColumnTypeTag::Long.into_type()),
                (1, ColumnTypeTag::VarcharSlice.into_type()),
            ];
            let progress_ptr = progress.map_or(std::ptr::null_mut(), |p| p as *mut DecodeProgress);
            let mut decoded = Vec::new();
            for &(lo, hi) in windows {
                let mut bufs = RowGroupBuffers::new(tas.allocator());
                let mut ctx = DecodeContext::new(self.parquet.as_ptr(), self.parquet.len() as u64);
                ctx.progress = progress_ptr;
                decode_row_group(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&self.parquet),
                    &reader,
                    &columns,
                    0,
                    lo,
                    hi,
                )?;
                decoded.push(bufs);
            }
            Ok(decoded)
        }

        /// The bytes of the pages that the decode of rows `[lo, hi)` through `progress` would hold,
        /// as the `_pm` decoder measures them, and as the footer decoder measures them through a
        /// progress of its own that begins anew.
        fn measure(
            &self,
            tas: &TestAllocatorState,
            lo: usize,
            hi: usize,
            progress: &mut DecodeProgress,
        ) -> ParquetResult<(usize, usize)> {
            let columns = [
                (0, ColumnTypeTag::Long.into_type()),
                (1, ColumnTypeTag::VarcharSlice.into_type()),
            ];
            let allocator = tas.allocator();
            let mut ctx = DecodeContext::new(self.parquet.as_ptr(), self.parquet.len() as u64);
            ctx.progress = progress as *mut DecodeProgress;
            let reader =
                ParquetMetaReader::from_file_size(&self.parquet_meta, self.parquet_meta_size)?;
            let pm = window_page_bytes(
                &mut ctx,
                &allocator,
                ColumnChunkSource::File(&self.parquet),
                &reader,
                &columns,
                0,
                lo,
                hi,
            )?;
            let mut footer_progress = DecodeProgress::default();
            let mut ctx = DecodeContext::new(self.parquet.as_ptr(), self.parquet.len() as u64);
            ctx.progress = &mut footer_progress as *mut DecodeProgress;
            let decoder = ParquetDecoder::read(
                tas.allocator(),
                &mut Cursor::new(&self.parquet),
                self.parquet.len() as u64,
            )?;
            let footer = decoder
                .window_page_bytes(&mut ctx, &allocator, &columns, 0, lo as u32, hi as u32)?;
            Ok((pm, footer))
        }

        fn check(&self, windows: &[(usize, usize)], decoded: &[RowGroupBuffers]) {
            for (&(lo, hi), bufs) in windows.iter().zip(decoded.iter()) {
                let longs: Vec<Option<i64>> = bufs.column_bufs[0]
                    .data_vec
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|c| i64::from_le_bytes(*c))
                    .map(|v| (v != i64::MIN).then_some(v))
                    .collect();
                let expected: Vec<Option<i64>> =
                    (lo..hi).map(|r| (r % 7 != 0).then_some(r as i64)).collect();
                assert_eq!(expected, longs, "l of window [{lo}, {hi})");
                let varchars: Vec<Option<String>> = bufs.column_bufs[1]
                    .aux_vec
                    .as_chunks::<16>()
                    .0
                    .iter()
                    .map(|entry| read_varchar_slice(entry))
                    .collect();
                let expected: Vec<Option<String>> = (lo..hi)
                    .map(|r| (r % 5 != 0).then(|| varchar(r, self.is_repeated)))
                    .collect();
                assert_eq!(expected, varchars, "v of window [{lo}, {hi})");
            }
        }
    }

    fn varchar(row: usize, is_repeated: bool) -> String {
        if is_repeated {
            format!("key-{}", row % 13)
        } else {
            format!("value-{row:05}-{}", "x".repeat(row % 11))
        }
    }

    fn read_varchar_slice(entry: &[u8]) -> Option<String> {
        let header = u32::from_le_bytes(entry[0..4].try_into().unwrap());
        if header == 4 {
            return None;
        }
        let len = (header >> 4) as usize;
        let ptr = u64::from_le_bytes(entry[8..16].try_into().unwrap()) as *const u8;
        // SAFETY: a VarcharSlice entry points at `len` bytes its buffers or the file keep.
        let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
        Some(String::from_utf8(bytes.to_vec()).unwrap())
    }

    fn windows(size: usize) -> Vec<(usize, usize)> {
        (0..ROWS)
            .step_by(size)
            .map(|lo| (lo, (lo + size).min(ROWS)))
            .collect()
    }

    /// The files of each page layout the decode reads differently: compressed and uncompressed,
    /// V1 and V2 pages, VARCHAR values a dictionary, plain or delta-length pages hold.
    fn files() -> Vec<(String, File)> {
        let mut files = Vec::new();
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
                for (encoding, is_repeated) in [
                    (None, true),
                    (Some(Encoding::PLAIN), false),
                    (Some(Encoding::DELTA_LENGTH_BYTE_ARRAY), false),
                ] {
                    files.push((
                        format!("{version:?} {compression:?} {encoding:?}"),
                        File::write(version, compression, encoding, is_repeated),
                    ));
                }
            }
        }
        files
    }

    #[test]
    fn windows_decompress_each_page_once() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut whole = DecodeProgress::default();
            file.decode(&[(0, ROWS)], Some(&mut whole))?;
            let pages = whole.decompressed_pages();
            let is_compressed = !name.contains("UNCOMPRESSED");
            // ten data pages of each column, and the dictionary of a repeated VARCHAR
            assert_eq!(pages >= 20, is_compressed, "{name}: {pages} pages");
            // windows inside a page, across page boundaries and on them
            for size in [1, 37, 99, 100, 101, 250, ROWS] {
                let mut progress = DecodeProgress::default();
                file.decode(&windows(size), Some(&mut progress))?;
                assert_eq!(
                    pages,
                    progress.decompressed_pages(),
                    "{name}, windows of {size}"
                );
            }
            // the same windows without a progress read the same rows
            file.decode(&windows(37), None)?;
        }
        Ok(())
    }

    /// The windows of `size` rows of the row group from its last rows down to its first.
    fn descending_windows(size: usize) -> Vec<(usize, usize)> {
        let mut windows = windows(size);
        windows.reverse();
        windows
    }

    #[test]
    fn descending_windows_decompress_each_page_once() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut whole = DecodeProgress::default();
            file.decode(&[(0, ROWS)], Some(&mut whole))?;
            let pages = whole.decompressed_pages();
            // windows inside a page, across page boundaries and on them, from the last rows down
            for size in [1, 37, 99, 100, 101, 250, ROWS] {
                let mut progress = DecodeProgress::default();
                progress.begin(true);
                file.decode(&descending_windows(size), Some(&mut progress))?;
                assert_eq!(
                    pages,
                    progress.decompressed_pages(),
                    "{name}, descending windows of {size}"
                );
            }
            // a progress that begins ascending again resumes forward
            let mut progress = DecodeProgress::default();
            progress.begin(true);
            file.decode(&descending_windows(250), Some(&mut progress))?;
            progress.begin(false);
            file.decode(&windows(250), Some(&mut progress))?;
            assert_eq!(2 * pages, progress.decompressed_pages(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn descending_windows_keep_one_page_below_the_window() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut progress = DecodeProgress::default();
            progress.begin(true);
            // the window ends inside the page of rows [400, 500), which stays for the window below
            file.decode(&[(450, ROWS)], Some(&mut progress))?;
            for chunk in progress.chunks.iter() {
                let state = chunk.state.as_ref().unwrap();
                let page = state.page.as_ref().unwrap();
                assert_eq!(400, page.row, "{name}");
                assert_eq!(ROWS / PAGE_ROWS, state.pages.len(), "{name}");
            }
            // a window on a page boundary keeps no page
            file.decode(&[(300, 450)], Some(&mut progress))?;
            assert!(
                progress
                    .chunks
                    .iter()
                    .all(|c| c.state.as_ref().unwrap().page.is_none()),
                "{name}"
            );
            // a window that skips rows reads its pages from the directory
            file.decode(&[(0, 120)], Some(&mut progress))?;
        }
        Ok(())
    }

    /// Decodes the rows of each window, packed, each window into buffers of its own and through
    /// `progress`, copying the VarcharSlice values out of their pages when `copies`, and checks
    /// the rows each window holds.
    fn decode_filtered_windows(
        file: &File,
        windows: &[Vec<i64>],
        progress: &mut DecodeProgress,
        copies: bool,
    ) -> ParquetResult<()> {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let reader = ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let columns = [
            (0, ColumnTypeTag::Long.into_type()),
            (1, ColumnTypeTag::VarcharSlice.into_type()),
        ];
        let mut decoded = Vec::new();
        for rows in windows {
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
            ctx.progress = progress as *mut DecodeProgress;
            ctx.copies_varchar_slices = copies;
            assert_eq!(
                rows.len(),
                decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&file.parquet),
                    &reader,
                    0,
                    &columns,
                    0,
                    0,
                    ROWS,
                    rows,
                )?
            );
            decoded.push(bufs);
        }
        progress.forget();
        for (rows, bufs) in windows.iter().zip(decoded.iter()) {
            let longs: Vec<Option<i64>> = bufs.column_bufs[0]
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_le_bytes(*c))
                .map(|v| (v != i64::MIN).then_some(v))
                .collect();
            let expected: Vec<Option<i64>> =
                rows.iter().map(|&r| (r % 7 != 0).then_some(r)).collect();
            assert_eq!(expected, longs);
            let varchars: Vec<Option<String>> = bufs.column_bufs[1]
                .aux_vec
                .as_chunks::<16>()
                .0
                .iter()
                .map(|entry| read_varchar_slice(entry))
                .collect();
            let expected: Vec<Option<String>> = rows
                .iter()
                .map(|&r| (r % 5 != 0).then(|| varchar(r as usize, file.is_repeated)))
                .collect();
            assert_eq!(expected, varchars);
            if copies {
                assert!(bufs.window_pages[1].pages().is_empty());
            }
        }
        // each window pays for what it keeps, the pages its values point into included
        let retained: usize = decoded.iter().map(|b| b.retained_capacity(true)).sum();
        assert_eq!(retained, tas.tracker_used());
        drop(decoded);
        assert_eq!(0, tas.tracker_used());
        Ok(())
    }

    #[test]
    fn filtered_windows_decompress_each_page_once() -> ParquetResult<()> {
        // every third row of [0, 640) and every 41st row after it: the windows of 25 rows split pages
        // between them, and the sparse rows leave pages with no row
        let rows: Vec<i64> = (0..640)
            .step_by(3)
            .chain((640..ROWS as i64).step_by(41))
            .collect();
        for (name, file) in files() {
            for copies in [false, true] {
                let mut whole = DecodeProgress::default();
                decode_filtered_windows(&file, std::slice::from_ref(&rows), &mut whole, copies)?;
                let pages = whole.decompressed_pages();
                let windows: Vec<Vec<i64>> = rows.chunks(25).map(<[i64]>::to_vec).collect();
                let mut progress = DecodeProgress::default();
                progress.begin(false);
                decode_filtered_windows(&file, &windows, &mut progress, copies)?;
                assert_eq!(
                    pages,
                    progress.decompressed_pages(),
                    "{name}, copies {copies}"
                );
                let mut descending = windows.clone();
                descending.reverse();
                let mut progress = DecodeProgress::default();
                progress.begin(true);
                decode_filtered_windows(&file, &descending, &mut progress, copies)?;
                assert_eq!(
                    pages,
                    progress.decompressed_pages(),
                    "{name}, descending, copies {copies}"
                );
            }
            // the page of rows [900, 1000) holds no selected row and none decompresses
            let mut sparse = DecodeProgress::default();
            sparse.begin(false);
            decode_filtered_windows(&file, &[vec![5, 850], vec![851]], &mut sparse, false)?;
            let mut window = DecodeProgress::default();
            decode_filtered_windows(&file, &[vec![5], vec![850, 851]], &mut window, false)?;
            assert_eq!(
                sparse.decompressed_pages(),
                window.decompressed_pages(),
                "{name}"
            );
        }
        Ok(())
    }

    #[test]
    fn decode_before_the_kept_rows_decompresses_its_pages_again() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut progress = DecodeProgress::default();
            file.decode(&[(0, 150), (150, 420)], Some(&mut progress))?;
            let pages = progress.decompressed_pages();
            // a window that starts before the kept page decompresses its pages again: those of rows
            // [100, 200), then [200, 400) and the kept [400, 500), which the window lets go of
            file.decode(&[(120, 130), (130, 600)], Some(&mut progress))?;
            let is_compressed = !name.contains("UNCOMPRESSED");
            assert_eq!(
                is_compressed,
                progress.decompressed_pages() > pages,
                "{name}"
            );
            // a forgotten progress starts over at the same window
            progress.forget();
            file.decode(&[(130, 600), (600, ROWS)], Some(&mut progress))?;
        }
        Ok(())
    }

    #[test]
    fn progress_of_another_chunk_starts_over() -> ParquetResult<()> {
        let first = File::write(WriterVersion::PARQUET_2_0, Compression::LZ4_RAW, None, true);
        let second = File::write(
            WriterVersion::PARQUET_2_0,
            Compression::LZ4_RAW,
            Some(Encoding::PLAIN),
            false,
        );
        let mut progress = DecodeProgress::default();
        first.decode(&[(0, 450)], Some(&mut progress))?;
        // the windows past those of the first file read the second file's chunks from their start
        second.decode(&[(450, 700), (700, ROWS)], Some(&mut progress))?;
        Ok(())
    }

    #[test]
    fn windows_share_the_pages_their_values_point_into() -> ParquetResult<()> {
        for (name, file) in files() {
            for is_descending in [false, true] {
                let tas = TestAllocatorState::new().with_memory_tracker();
                let mut progress = DecodeProgress::default();
                progress.begin(is_descending);
                // every page spans about three windows, which point into one copy of it
                let windows = if is_descending {
                    descending_windows(37)
                } else {
                    windows(37)
                };
                let decoded = file.decode_into(&tas, &windows, Some(&mut progress))?;
                // the windows keep their pages after the progress let go of them, and the query pays
                // for each page once: the retained capacity of the windows counts it in the window
                // that decompressed it
                progress.forget();
                file.check(&windows, &decoded);
                let retained: usize = decoded.iter().map(|b| b.retained_capacity(true)).sum();
                assert_eq!(
                    retained,
                    tas.tracker_used(),
                    "{name}, descending {is_descending}"
                );
                drop(decoded);
                assert_eq!(0, tas.tracker_used(), "{name}, descending {is_descending}");
            }
        }
        Ok(())
    }

    #[test]
    fn reset_keeps_the_capacity_and_lets_go_of_the_pages() -> ParquetResult<()> {
        for (name, file) in files() {
            let tas = TestAllocatorState::new().with_memory_tracker();
            let mut progress = DecodeProgress::default();
            let windows = windows(37);
            let mut decoded = file.decode_into(&tas, &windows, Some(&mut progress))?;
            progress.forget();
            let mut capacities = Vec::new();
            for bufs in decoded.iter_mut() {
                assert!(bufs.row_bytes() > 0, "{name}");
                for col in bufs.column_bufs.iter() {
                    capacities.push((col.data_vec.capacity(), col.aux_vec.capacity()));
                }
                bufs.reset();
            }
            // the buffers keep the capacity of their values and offsets and nothing else: the pages
            // the windows shared are gone, and the query pays for what the buffers retain
            let mut kept = capacities.iter();
            for bufs in decoded.iter() {
                assert_eq!(0, bufs.row_bytes(), "{name}");
                for col in bufs.column_bufs.iter() {
                    assert_eq!(
                        Some(&(col.data_vec.capacity(), col.aux_vec.capacity())),
                        kept.next(),
                        "{name}"
                    );
                    assert!(col.page_buffers.is_empty(), "{name}");
                    assert_eq!(0, col.page_buffers_charged, "{name}");
                }
                assert!(
                    bufs.window_pages
                        .iter()
                        .all(|pages| pages.pages().is_empty()),
                    "{name}"
                );
            }
            let retained: usize = decoded.iter().map(|b| b.retained_capacity(true)).sum();
            let values: usize = capacities.iter().map(|(data, aux)| data + aux).sum();
            assert_eq!(retained, tas.tracker_used(), "{name}");
            assert!(retained >= values, "{name}");
            // a buffer decodes its window again into the capacity it kept
            let used = tas.tracker_used();
            let reader =
                ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
            let columns = [
                (0, ColumnTypeTag::Long.into_type()),
                (1, ColumnTypeTag::VarcharSlice.into_type()),
            ];
            let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
            let (lo, hi) = windows[0];
            decode_row_group(
                &mut ctx,
                &mut decoded[0],
                ColumnChunkSource::File(&file.parquet),
                &reader,
                &columns,
                0,
                lo,
                hi,
            )?;
            file.check(&windows[..1], &decoded[..1]);
            let pages = decoded[0]
                .column_bufs
                .iter()
                .map(|c| c.page_buffers_charged)
                .chain(
                    decoded[0]
                        .window_pages
                        .iter()
                        .map(WindowPages::created_capacity),
                )
                .sum::<usize>();
            assert_eq!(used + pages, tas.tracker_used(), "{name}");
            drop(decoded);
            assert_eq!(0, tas.tracker_used(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn decode_over_the_limit_fails_and_frees_its_pages() -> ParquetResult<()> {
        let file = File::write(
            WriterVersion::PARQUET_2_0,
            Compression::LZ4_RAW,
            Some(Encoding::PLAIN),
            false,
        );
        for is_descending in [false, true] {
            let windows = if is_descending {
                descending_windows(37)
            } else {
                windows(37)
            };
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(1_024);
            let mut progress = DecodeProgress::default();
            progress.begin(is_descending);
            let result = file.decode_into(&tas, &windows, Some(&mut progress));
            assert!(result.is_err());
            assert!(progress.chunks.iter().all(|c| c.state.is_none()));
            assert_eq!(0, tas.tracker_used());
            // the same progress decodes the windows once the limit allows them
            tas.set_tracker_limit(usize::MAX);
            file.decode(&windows, Some(&mut progress))?;
        }
        Ok(())
    }

    /// A decode without a progress keeps no pages beside the buffers of its slots, and a decode
    /// without one into the slots a window filled lets go of the pages the window kept there, in
    /// the `_pm` decoder and in the footer decoder alike.
    #[test]
    fn decode_without_progress_keeps_no_window_pages() -> ParquetResult<()> {
        let columns = [
            (0, ColumnTypeTag::Long.into_type()),
            (1, ColumnTypeTag::VarcharSlice.into_type()),
        ];
        let (lo, hi) = (150, 650);
        let mut released = 0;
        for (name, file) in files() {
            let reader =
                ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
            let tas = TestAllocatorState::new();
            let footer = ParquetDecoder::read(
                tas.allocator(),
                &mut Cursor::new(&file.parquet),
                file.parquet.len() as u64,
            )?;
            for is_footer in [false, true] {
                let decode = |bufs: &mut RowGroupBuffers, progress: Option<&mut DecodeProgress>| {
                    let mut ctx =
                        DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
                    ctx.progress = progress.map_or(std::ptr::null_mut(), |p| p as *mut _);
                    if is_footer {
                        footer.decode_row_group(&mut ctx, bufs, &columns, 0, lo as u32, hi as u32)
                    } else {
                        decode_row_group(
                            &mut ctx,
                            bufs,
                            ColumnChunkSource::File(&file.parquet),
                            &reader,
                            &columns,
                            0,
                            lo,
                            hi,
                        )
                    }
                };
                let mut plain = RowGroupBuffers::new(tas.allocator());
                decode(&mut plain, None)?;
                assert_eq!(0, plain.window_pages.capacity(), "{name} {is_footer}");
                let mut bufs = RowGroupBuffers::new(tas.allocator());
                let mut progress = DecodeProgress::default();
                decode(&mut bufs, Some(&mut progress))?;
                file.check(&[(lo, hi)], std::slice::from_ref(&bufs));
                progress.forget();
                let kept: Vec<Arc<SharedPage>> = bufs
                    .window_pages
                    .iter()
                    .flat_map(|pages| pages.pages().iter().cloned())
                    .collect();
                decode(&mut bufs, None)?;
                file.check(&[(lo, hi)], std::slice::from_ref(&bufs));
                for page in kept.iter() {
                    assert_eq!(1, Arc::strong_count(page), "{name} {is_footer}");
                }
                released += kept.len();
                for pages in bufs.window_pages.iter() {
                    assert!(pages.pages().is_empty(), "{name} {is_footer}");
                    assert_eq!(0, pages.row_bytes(), "{name} {is_footer}");
                    assert_eq!(0, pages.created_capacity(), "{name} {is_footer}");
                }
                assert_eq!(plain.row_bytes(), bufs.row_bytes(), "{name} {is_footer}");
            }
        }
        assert!(released > 0, "windows kept pages");
        Ok(())
    }

    #[test]
    fn windows_count_each_shared_page_once() -> ParquetResult<()> {
        let file = File::write(
            WriterVersion::PARQUET_2_0,
            Compression::LZ4_RAW,
            Some(Encoding::PLAIN),
            false,
        );
        let tas = TestAllocatorState::new();
        let mut progress = DecodeProgress::default();
        let decoded = file.decode_into(&tas, &windows(37), Some(&mut progress))?;
        let mut pages: Vec<(*const SharedPage, usize)> = Vec::new();
        let mut references = 0;
        for bufs in decoded.iter() {
            for page in bufs.window_pages[1].pages().iter() {
                references += 1;
                let key = (Arc::as_ptr(page), page.capacity());
                if !pages.contains(&key) {
                    pages.push(key);
                }
            }
        }
        assert!(references > pages.len(), "windows share pages");
        // the windows split the bytes of each page in proportion to the rows they decode from it
        let shares: usize = decoded.iter().map(|b| b.window_pages[1].row_bytes()).sum();
        let page_bytes: usize = decoded
            .iter()
            .flat_map(|b| b.window_pages[1].pages().iter())
            .fold(Vec::new(), |mut distinct: Vec<*const SharedPage>, page| {
                if !distinct.contains(&Arc::as_ptr(page)) {
                    distinct.push(Arc::as_ptr(page));
                }
                distinct
            })
            .iter()
            .map(|&page| unsafe { &*page }.bytes().len())
            .sum();
        assert!(
            shares <= page_bytes && shares + decoded.len() * 2 >= page_bytes,
            "{shares} of {page_bytes}"
        );
        let counted: usize = decoded
            .iter()
            .map(|b| b.window_pages[1].created_capacity())
            .sum();
        assert_eq!(
            pages.iter().map(|(_, capacity)| capacity).sum::<usize>(),
            counted
        );
        Ok(())
    }

    #[test]
    fn compact_decode_copies_kept_varchar_values() -> ParquetResult<()> {
        let rows: Vec<i64> = vec![0, 3, 5, 77, 500, 998, 999];
        for (name, file) in files() {
            for copies in [false, true] {
                let tas = TestAllocatorState::new().with_memory_tracker();
                let reader =
                    ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
                let mut bufs = RowGroupBuffers::new(tas.allocator());
                let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
                ctx.copies_varchar_slices = copies;
                decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&file.parquet),
                    &reader,
                    0,
                    &[(1, ColumnTypeTag::VarcharSlice.into_type())],
                    0,
                    0,
                    ROWS,
                    &rows,
                )?;
                let chunk = &bufs.column_bufs[0];
                let values: Vec<Option<String>> = chunk
                    .aux_vec
                    .as_chunks::<16>()
                    .0
                    .iter()
                    .map(|entry| read_varchar_slice(entry))
                    .collect();
                let expected: Vec<Option<String>> = rows
                    .iter()
                    .map(|&r| r as usize)
                    .map(|r| (r % 5 != 0).then(|| varchar(r, file.is_repeated)))
                    .collect();
                assert_eq!(expected, values, "{name}, copies {copies}");
                let kept_bytes: usize = expected.iter().flatten().map(|v| v.len()).sum();
                if copies {
                    // the chunk holds the bytes of its rows alone, and every value points into them
                    assert!(chunk.page_buffers.is_empty(), "{name}");
                    assert_eq!(kept_bytes, chunk.data_vec.len(), "{name}");
                    let data = chunk.data_vec.as_ptr() as usize
                        ..chunk.data_vec.as_ptr() as usize + kept_bytes;
                    for entry in chunk.aux_vec.as_chunks::<16>().0 {
                        let addr = u64::from_le_bytes(entry[8..16].try_into().unwrap()) as usize;
                        let len =
                            (u32::from_le_bytes(entry[0..4].try_into().unwrap()) >> 4) as usize;
                        assert!(
                            len == 0 || (data.contains(&addr) && addr + len <= data.end),
                            "{name}"
                        );
                    }
                    // the query pays for no page of the chunk any more
                    assert_eq!(0, chunk.page_buffers_charged, "{name}");
                } else {
                    assert!(
                        chunk.data_vec.len() < kept_bytes || kept_bytes == 0,
                        "{name}"
                    );
                }
            }
        }
        Ok(())
    }

    /// A data page of a column as the `parquet` crate reads it: its first row, rows, decompressed
    /// bytes, encoding and whether it is compressed.
    struct PageInfo {
        row: usize,
        rows: usize,
        size: usize,
        encoding: Encoding,
        is_compressed: bool,
    }

    /// The data pages of a column and the decompressed bytes of its compressed dictionary.
    struct ColumnPages {
        pages: Vec<PageInfo>,
        dict: usize,
    }

    /// The pages of the columns of the row group of `parquet` as the `parquet` crate reads them.
    struct Pages {
        columns: Vec<ColumnPages>,
    }

    impl Pages {
        fn read(parquet: &[u8]) -> Pages {
            let reader = SerializedFileReader::new(bytes::Bytes::from(parquet.to_vec())).unwrap();
            let row_group = reader.get_row_group(0).unwrap();
            let mut columns = Vec::new();
            for column in 0..2 {
                let is_compressed = reader.metadata().row_group(0).column(column).compression()
                    != Compression::UNCOMPRESSED;
                let mut pages = Vec::new();
                let mut dict = 0;
                let mut row = 0;
                for page in row_group.get_column_page_reader(column).unwrap() {
                    match page.unwrap() {
                        Page::DictionaryPage { buf, .. } => {
                            if is_compressed {
                                dict = buf.len();
                            }
                        }
                        Page::DataPage { buf, num_values, encoding, .. } => {
                            let rows = num_values as usize;
                            pages.push(PageInfo {
                                row,
                                rows,
                                size: buf.len(),
                                encoding,
                                is_compressed,
                            });
                            row += rows;
                        }
                        Page::DataPageV2 { buf, num_rows, encoding, is_compressed: c, .. } => {
                            let rows = num_rows as usize;
                            pages.push(PageInfo {
                                row,
                                rows,
                                size: buf.len(),
                                encoding,
                                is_compressed: is_compressed && c,
                            });
                            row += rows;
                        }
                    }
                }
                columns.push(ColumnPages { pages, dict });
            }
            Pages { columns }
        }

        /// The pages a decode of rows `[lo, hi)` through a progress holds: the dictionaries, the
        /// pages of `v` its VarcharSlice values point into and the largest other compressed page
        /// of each column.
        fn window_bytes(&self, lo: usize, hi: usize) -> usize {
            let mut bytes = 0;
            for (column, ColumnPages { pages, dict }) in self.columns.iter().enumerate() {
                let is_varchar = column == 1;
                bytes += dict;
                let mut other = 0;
                for page in pages.iter().filter(|p| p.row < hi && p.row + p.rows > lo) {
                    let is_referenced = is_varchar
                        && page.is_compressed
                        && !matches!(
                            page.encoding,
                            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                        );
                    if is_referenced {
                        bytes += page.size;
                    } else if page.is_compressed {
                        other = other.max(page.size);
                    }
                }
                bytes += other;
            }
            bytes
        }
    }

    #[test]
    fn window_page_bytes_are_the_pages_the_window_holds() -> ParquetResult<()> {
        for page_rows in [PAGE_ROWS, ROWS] {
            for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
                for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
                    for (encoding, is_repeated) in [
                        (None, true),
                        (Some(Encoding::PLAIN), false),
                        (Some(Encoding::DELTA_LENGTH_BYTE_ARRAY), false),
                    ] {
                        let name = format!("{version:?} {compression:?} {encoding:?} {page_rows}");
                        let file = File::write_pages(
                            version,
                            compression,
                            encoding,
                            is_repeated,
                            page_rows,
                        );
                        let pages = Pages::read(&file.parquet);
                        let mut whole = DecodeProgress::default();
                        file.decode(&[(0, ROWS)], Some(&mut whole))?;
                        for size in [1, 37, 100, 101, 250, ROWS] {
                            let tas = TestAllocatorState::new();
                            let mut progress = DecodeProgress::default();
                            for (lo, hi) in windows(size) {
                                let expected = pages.window_bytes(lo, hi);
                                assert_eq!(
                                    (expected, expected),
                                    file.measure(&tas, lo, hi, &mut progress)?,
                                    "{name}, window [{lo}, {hi})"
                                );
                                let decoded =
                                    file.decode_into(&tas, &[(lo, hi)], Some(&mut progress))?;
                                file.check(&[(lo, hi)], &decoded);
                            }
                            // the decodes resume the directories the measures read
                            assert_eq!(
                                whole.decompressed_pages(),
                                progress.decompressed_pages(),
                                "{name}, windows of {size}"
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn window_page_bytes_bound_the_pages_the_decode_charges() -> ParquetResult<()> {
        for page_rows in [PAGE_ROWS, ROWS] {
            let file = File::write_pages(
                WriterVersion::PARQUET_2_0,
                Compression::LZ4_RAW,
                Some(Encoding::PLAIN),
                false,
                page_rows,
            );
            for size in [37, 250] {
                let tas = TestAllocatorState::new().with_memory_tracker();
                let mut progress = DecodeProgress::default();
                for (lo, hi) in windows(size) {
                    let (measured, _) = file.measure(&tas, lo, hi, &mut progress)?;
                    let before = tas.tracker_used();
                    let decoded = file.decode_into(&tas, &[(lo, hi)], Some(&mut progress))?;
                    // what the decode charged beyond the buffers of the window's values, offsets and
                    // descriptors: the pages it decompressed into the buffers and into the progress
                    let created: usize = decoded[0]
                        .window_pages
                        .iter()
                        .map(WindowPages::created_capacity)
                        .sum();
                    let buffers = decoded[0].retained_capacity(true) - created;
                    let used = tas.tracker_used();
                    assert!(
                        used <= before + buffers + measured,
                        "pages of {page_rows}, window [{lo}, {hi}): {used} > {before} + {buffers} + {measured}"
                    );
                }
            }
        }
        Ok(())
    }
}
