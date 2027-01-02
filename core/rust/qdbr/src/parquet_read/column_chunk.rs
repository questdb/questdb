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

//! A column chunk of a row group: its bytes, wherever they come from, and its pages.
//!
//! The bytes are those of a mapping of the file, which has all of them, or lie in memory that
//! the owner of the chunk fills with ranges it reads from the file, each at its place. Either way
//! a chunk is one slice and one decoder reads both. A decode of a chunk that is read tells which
//! ranges its rows need, see [`crate::parquet_read::decode_progress::ChunkState::list_missing`],
//! and takes no byte of a page that is not there.

use crate::parquet::error::{fmt_err, ParquetResult};
use parquet2::compression::Compression;
use parquet2::metadata::Descriptor;
use parquet2::read::{SlicePageReader, SlicedPage};
use std::cell::Cell;
use std::marker::PhantomData;
use std::ops::Range;
use std::ptr::NonNull;

/// The bytes `[lo, hi)` of a file.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ByteRange {
    pub lo: u64,
    pub hi: u64,
}

/// Memory for the bytes `range` of a file, each at its place.
#[repr(C)]
pub struct Extent {
    range: ByteRange,
    address: *const u8,
}

/// The parts of a file that the reader of a row group has memory for, and those of them that it
/// has read. Java lays this out, and keeps it and what it points to for the calls that take it.
#[repr(C)]
pub struct FileExtents {
    /// Ascending and apart. Each column chunk that a call takes lies in one of them.
    extents: *const Extent,
    extent_count: u64,
    /// The ranges of the file read so far, ascending and apart.
    reads: *const ByteRange,
    read_count: u64,
    /// The bytes that a read takes along rather than leave out, as another read costs more.
    gap_bytes: u64,
    /// What to read before the last call can go on, see [`FileExtents::set_missing`].
    missing: Cell<*const ByteRange>,
    missing_count: Cell<u64>,
    /// Not 0 once decoded values point into the memory of the extents.
    is_referenced: Cell<u64>,
}

impl FileExtents {
    /// The bytes `range` of the file, which one extent has to hold.
    fn chunk(&self, range: Range<u64>) -> ParquetResult<ChunkBytes<'_>> {
        // SAFETY: Java keeps the extents for the call.
        let extents = unsafe { slice_of(self.extents, self.extent_count) };
        let at = extents.partition_point(|extent| extent.range.hi < range.end);
        match extents.get(at) {
            Some(extent)
                if extent.range.lo <= range.start
                    && range.start <= range.end
                    && range.end <= extent.range.hi =>
            {
                let offset = (range.start - extent.range.lo) as usize;
                let length = (range.end - range.start) as usize;
                let ptr = if length == 0 {
                    NonNull::dangling()
                } else {
                    if extent.address.is_null() {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "extent for range {}..{} has null address",
                            range.start,
                            range.end
                        ));
                    }
                    // SAFETY: extent.address is non-null and covers extent.range, which holds range.
                    unsafe { NonNull::new_unchecked(extent.address.add(offset) as *mut u8) }
                };
                Ok(ChunkBytes {
                    ptr,
                    len: length,
                    _marker: PhantomData,
                    source: Some((self, range.start)),
                })
            }
            _ => Err(fmt_err!(
                InvalidLayout,
                "column chunk range {}..{} outside the extents of its file",
                range.start,
                range.end
            )),
        }
    }

    pub fn gap_bytes(&self) -> usize {
        self.gap_bytes as usize
    }

    /// Tells the owner which ranges to read before the call can go on, or none when it is done.
    /// Sorts `missing` and joins its ranges; the caller keeps it until its next call.
    pub fn set_missing(&self, missing: &mut Vec<ByteRange>) {
        missing.sort_unstable_by_key(|range| range.lo);
        missing.dedup_by(|next, range| {
            let is_joined = next.lo <= range.hi;
            if is_joined {
                range.hi = range.hi.max(next.hi);
            }
            is_joined
        });
        self.missing.set(missing.as_ptr());
        self.missing_count.set(missing.len() as u64);
    }

    /// The ranges read so far.
    fn reads(&self) -> &[ByteRange] {
        // SAFETY: Java keeps the ranges for the call.
        unsafe { slice_of(self.reads, self.read_count) }
    }
}

/// The bytes of a column chunk, see the module.
///
/// Stores a raw `(NonNull<u8>, usize)` instead of `&[u8]` so unread extents backed by
/// uninitialized memory are never materialized as a Rust byte slice until proven ready.
#[derive(Clone, Copy)]
pub struct ChunkBytes<'a> {
    ptr: NonNull<u8>,
    len: usize,
    _marker: PhantomData<&'a [u8]>,
    /// The extents that tell which bytes are there, and the byte of the file that the chunk
    /// starts at; `None` when all bytes are there.
    source: Option<(&'a FileExtents, u64)>,
}

impl<'a> From<&'a [u8]> for ChunkBytes<'a> {
    /// A chunk of which all bytes are there.
    fn from(bytes: &'a [u8]) -> Self {
        let ptr = if bytes.is_empty() {
            NonNull::dangling()
        } else {
            // SAFETY: non-empty slice has a valid non-null pointer.
            unsafe { NonNull::new_unchecked(bytes.as_ptr() as *mut u8) }
        };
        Self {
            ptr,
            len: bytes.len(),
            _marker: PhantomData,
            source: None,
        }
    }
}

impl<'a> ChunkBytes<'a> {
    /// The bytes `[start, start + length)` of the file of `extents`.
    pub fn read(extents: &'a FileExtents, start: usize, length: usize) -> ParquetResult<Self> {
        let start = start as u64;
        let end = start.checked_add(length as u64).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "column chunk range {} + {} overflows u64",
                start,
                length
            )
        })?;
        extents.chunk(start..end)
    }

    pub fn address(&self) -> usize {
        self.ptr.as_ptr() as usize
    }

    #[inline]
    pub(crate) fn is_extents(&self) -> bool {
        self.source.is_some()
    }

    pub(crate) fn extents_addr(&self) -> usize {
        self.source
            .map_or(0, |(extents, _)| extents as *const FileExtents as usize)
    }

    pub(crate) fn file_offset(&self) -> u64 {
        self.source.map_or(0, |(_, offset)| offset)
    }

    /// Whether the bytes `range` are all there.
    pub fn is_ready(&self, range: Range<usize>) -> bool {
        range.start <= range.end && range.end <= self.len && self.ready(range.start) >= range.len()
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Adds the parts of `range` that are not there to `missing`, as ranges of the file.
    pub fn list_unread(&self, range: Range<usize>, missing: &mut Vec<ByteRange>) {
        let Some((extents, start)) = self.source else {
            return;
        };
        if range.start >= self.len || range.start >= range.end {
            return;
        }
        let mut lo = start.saturating_add(range.start as u64);
        let hi = start.saturating_add(range.end.min(self.len) as u64);
        let reads = extents.reads();
        for read in &reads[reads.partition_point(|read| read.hi <= lo)..] {
            if read.lo >= hi {
                break;
            }
            if lo < read.lo {
                missing.push(ByteRange { lo, hi: read.lo });
            }
            lo = read.hi;
        }
        if lo < hi {
            missing.push(ByteRange { lo, hi });
        }
    }

    /// The bytes from `offset` on that are there without a gap.
    pub fn ready(&self, offset: usize) -> usize {
        let rest = self.len.saturating_sub(offset);
        if rest == 0 {
            return 0;
        }
        let Some((extents, start)) = self.source else {
            return rest;
        };
        let Some(offset) = start.checked_add(offset as u64) else {
            return 0;
        };
        let reads = extents.reads();
        match reads.get(reads.partition_point(|read| read.hi <= offset)) {
            Some(read) if read.lo <= offset => rest.min((read.hi - offset) as usize),
            _ => 0,
        }
    }

    /// Tells the owner of the bytes that decoded values point into them.
    pub fn refer(&self) {
        if let Some((extents, _)) = self.source {
            extents.is_referenced.set(1);
        }
    }

    /// The bytes `range` of the chunk; an error unless all of them are ready.
    pub fn slice(&self, range: Range<usize>) -> ParquetResult<&'a [u8]> {
        self.require(range.clone())?;
        if range.is_empty() {
            return Ok(&[]);
        }
        // SAFETY: `require` verified `range` is within `0..self.len` and completely initialized.
        Ok(unsafe { std::slice::from_raw_parts(self.ptr.as_ptr().add(range.start), range.len()) })
    }

    /// All bytes of the chunk; an error unless they are there.
    pub fn whole(&self) -> ParquetResult<&'a [u8]> {
        self.slice(0..self.len)
    }

    fn require(&self, range: Range<usize>) -> ParquetResult<()> {
        if self.is_ready(range.clone()) {
            return Ok(());
        }
        Err(fmt_err!(
            InvalidLayout,
            "bytes {}..{} of a column chunk of {} bytes were not read",
            range.start,
            range.end,
            self.len
        ))
    }
}

/// A column chunk and what its metadata tells of its pages.
pub struct ColumnChunk<'a> {
    pub bytes: ChunkBytes<'a>,
    pub compression: Compression,
    pub descriptor: Descriptor,
    pub num_values: i64,
}

impl<'a> ColumnChunk<'a> {
    /// Parses the page header starting at `offset` from the initialized ready bytes alone,
    /// returning `Ok(None)` when more header bytes must be read and `Err(_)` immediately on any
    /// structural header error. The range is that of the bytes of the page past its header.
    pub fn read_header_at(
        &self,
        offset: usize,
    ) -> ParquetResult<Option<(SlicedPage<'a>, Range<usize>)>> {
        let remaining = self.bytes.len().saturating_sub(offset);
        let ready_len = self.bytes.ready(offset);
        if ready_len == 0 && remaining > 0 {
            return Ok(None);
        }
        let ready = self.bytes.slice(offset..offset + ready_len)?;
        let page = SlicePageReader::read_header_within(
            ready,
            remaining,
            self.compression,
            &self.descriptor,
            self.bytes.len(),
        )?;
        Ok(page.map(|(page, body)| (page, offset + body.start..offset + body.end)))
    }

    /// The pages of the chunk from the byte `offset` on, which `seen_values` values precede.
    /// Requires all bytes of the chunk from `offset` to its end to be ready.
    pub fn pages(&self, offset: usize, seen_values: i64) -> ParquetResult<SlicePageReader<'a>> {
        let length = self.bytes.len();
        let slice = self.bytes.slice(offset..length)?;
        Ok(SlicePageReader::from_parts(
            slice,
            0,
            slice.len(),
            self.compression,
            self.descriptor.clone(),
            self.num_values - seen_values,
            length,
        )?)
    }
}

/// # Safety
/// `items` points to `count` items that live for `'a`, or `count` is 0.
unsafe fn slice_of<'a, T>(items: *const T, count: u64) -> &'a [T] {
    if count == 0 {
        &[]
    } else {
        // SAFETY: forwarded to the caller.
        unsafe { std::slice::from_raw_parts(items, count as usize) }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A file whose bytes are there as far as a test read them. The others are poisoned, so
    /// that a decode which takes one fails.
    pub(crate) struct ReadFile {
        file: Vec<u8>,
        memory: Vec<u8>,
        extent: Box<Extent>,
        reads: Vec<ByteRange>,
        extents: FileExtents,
        rounds: usize,
    }

    impl ReadFile {
        pub(crate) fn new(file: &[u8], gap_bytes: u64) -> Self {
            let mut memory = vec![0xEE; file.len()];
            let extent = Box::new(Extent {
                range: ByteRange { lo: 0, hi: file.len() as u64 },
                address: memory.as_mut_ptr(),
            });
            let extents = FileExtents {
                extents: &*extent,
                extent_count: 1,
                reads: std::ptr::null(),
                read_count: 0,
                gap_bytes,
                missing: Cell::new(std::ptr::null()),
                missing_count: Cell::new(0),
                is_referenced: Cell::new(0),
            };
            Self {
                file: file.to_vec(),
                memory,
                extent,
                reads: Vec::new(),
                extents,
                rounds: 0,
            }
        }

        pub(crate) fn extents(&self) -> &FileExtents {
            &self.extents
        }

        pub(crate) fn evict_reads(&mut self) {
            self.reads.clear();
            self.memory.fill(0xEE);
            self.extents.reads = std::ptr::null();
            self.extents.read_count = 0;
        }

        pub(crate) fn is_referenced(&self) -> bool {
            self.extents.is_referenced.get() != 0
        }

        pub(crate) fn memory_addr(&self) -> usize {
            self.memory.as_ptr() as usize
        }

        /// Reads the ranges that the last call missed, and returns whether there were any. None
        /// may hold a byte that was read before.
        pub(crate) fn read_missing(&mut self) -> bool {
            let (missing, count) = (self.extents.missing.get(), self.extents.missing_count.get());
            // SAFETY: the list of the call that set the ranges still has them.
            let missing = unsafe { slice_of(missing, count) }.to_vec();
            for range in &missing {
                self.read(range.lo..range.hi);
            }
            self.rounds += usize::from(!missing.is_empty());
            !missing.is_empty()
        }

        /// The ranges read so far.
        pub(crate) fn reads(&self) -> Vec<(u64, u64)> {
            self.reads.iter().map(|read| (read.lo, read.hi)).collect()
        }

        /// How often a call missed something.
        pub(crate) fn rounds(&self) -> usize {
            self.rounds
        }

        fn read(&mut self, range: Range<u64>) {
            assert!(range.start < range.end && range.end <= self.extent.range.hi);
            let is_apart = |read: &ByteRange| read.hi <= range.start || range.end <= read.lo;
            assert!(self.reads.iter().all(is_apart), "{range:?} read twice");
            let bytes = range.start as usize..range.end as usize;
            self.memory[bytes.clone()].copy_from_slice(&self.file[bytes]);
            self.reads
                .push(ByteRange { lo: range.start, hi: range.end });
            self.reads.sort_by_key(|read| read.lo);
            self.reads.dedup_by(|next, read| {
                let is_adjacent = read.hi == next.lo;
                if is_adjacent {
                    read.hi = next.hi;
                }
                is_adjacent
            });
            self.extents.reads = self.reads.as_ptr();
            self.extents.read_count = self.reads.len() as u64;
        }
    }

    fn file_of(ranges: &[Range<u64>]) -> ReadFile {
        let bytes: Vec<u8> = (0..100).collect();
        let mut file = ReadFile::new(&bytes, 0);
        for range in ranges {
            file.read(range.clone());
        }
        file
    }

    #[test]
    fn a_chunk_tells_the_bytes_that_were_read() -> ParquetResult<()> {
        let file = file_of(&[10..20, 30..60]);
        let chunk = ChunkBytes::read(file.extents(), 15, 35)?;
        assert_eq!(35, chunk.len());
        assert_eq!(
            [5, 1, 0, 0, 20, 1, 0],
            [0, 4, 5, 14, 15, 34, 35].map(|at| chunk.ready(at))
        );
        let unread = |range| {
            let mut missing = Vec::new();
            chunk.list_unread(range, &mut missing);
            missing.iter().map(|m| (m.lo, m.hi)).collect::<Vec<_>>()
        };
        assert_eq!(vec![(20, 30)], unread(0..35));
        assert_eq!(vec![(22, 25)], unread(7..10));
        assert!(unread(16..90).is_empty());
        assert!(chunk.is_ready(0..5) && chunk.is_ready(34..35) && !chunk.is_ready(0..6));
        assert!(chunk.whole().is_err());
        assert_eq!(20, ChunkBytes::read(file.extents(), 30, 20)?.whole()?.len());
        Ok(())
    }

    #[test]
    fn a_chunk_outside_the_extents_is_an_error() {
        let file = file_of(&[]);
        assert!(ChunkBytes::read(file.extents(), 90, 11).is_err());
        assert!(ChunkBytes::read(file.extents(), usize::MAX, 11).is_err());
        assert!(ChunkBytes::read(file.extents(), 0, 100).is_ok());
    }

    #[test]
    fn a_mapped_chunk_has_all_its_bytes() -> ParquetResult<()> {
        let bytes = [1, 2, 3];
        let chunk = ChunkBytes::from(&bytes[..]);
        assert_eq!([3, 1, 0, 0], [0, 2, 3, 4].map(|at| chunk.ready(at)));
        assert_eq!(&bytes, chunk.whole()?);
        let mut missing = Vec::new();
        chunk.list_unread(0..3, &mut missing);
        assert!(missing.is_empty() && !chunk.is_ready(2..4));
        Ok(())
    }

    #[test]
    fn missing_ranges_join() {
        let file = file_of(&[]);
        let mut missing: Vec<ByteRange> = [(40, 50), (0, 10), (10, 12), (5, 11), (45, 47)]
            .map(|(lo, hi)| ByteRange { lo, hi })
            .to_vec();
        file.extents().set_missing(&mut missing);
        assert_eq!(
            vec![ByteRange { lo: 0, hi: 12 }, ByteRange { lo: 40, hi: 50 }],
            missing
        );
    }

    #[test]
    fn zero_length_and_null_extents_handled_safely() -> ParquetResult<()> {
        let extent = Extent {
            range: ByteRange { lo: 0, hi: 16 },
            address: std::ptr::null(),
        };
        let extents = FileExtents {
            extents: &extent,
            extent_count: 1,
            reads: std::ptr::null(),
            read_count: 0,
            gap_bytes: 0,
            missing: Cell::new(std::ptr::null()),
            missing_count: Cell::new(0),
            is_referenced: Cell::new(0),
        };
        // Zero-length chunk uses NonNull::dangling() even if extent address is null.
        let empty = ChunkBytes::read(&extents, 0, 0)?;
        assert_eq!(empty.slice(0..0)?, &[] as &[u8]);
        // Non-zero chunk over null address must fail cleanly.
        let err = ChunkBytes::read(&extents, 0, 8).err().unwrap();
        assert!(format!("{err}").contains("null address"), "{err}");
        Ok(())
    }

    #[test]
    fn read_header_at_rejects_a_page_that_ends_past_the_chunk() {
        use parquet2::schema::types::{FieldInfo, PhysicalType, PrimitiveType};
        use parquet2::schema::Repetition;
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{DataPageHeader, Encoding, PageHeader, PageType};

        let header = PageHeader {
            type_: PageType::DATA_PAGE,
            uncompressed_page_size: 500,
            compressed_page_size: 500,
            crc: None,
            data_page_header: Some(DataPageHeader {
                num_values: 1,
                encoding: Encoding::PLAIN,
                definition_level_encoding: Encoding::RLE,
                repetition_level_encoding: Encoding::RLE,
                statistics: None,
            }),
            index_page_header: None,
            dictionary_page_header: None,
            data_page_header_v2: None,
        };
        let mut bytes = Vec::new();
        {
            let mut prot = TCompactOutputProtocol::new(&mut bytes);
            header.write_to_out_protocol(&mut prot).unwrap();
        }
        let header_len = bytes.len();
        bytes.resize(header_len + 500, 0xAA);
        let descriptor = Descriptor {
            primitive_type: PrimitiveType {
                field_info: FieldInfo {
                    name: "c".to_string(),
                    repetition: Repetition::Required,
                    id: None,
                },
                logical_type: None,
                converted_type: None,
                physical_type: PhysicalType::Int64,
            },
            max_def_level: 0,
            max_rep_level: 0,
        };
        let chunk = |len: usize| ColumnChunk {
            bytes: ChunkBytes::from(&bytes[..len]),
            compression: Compression::Uncompressed,
            descriptor: descriptor.clone(),
            num_values: 1,
        };
        let whole = chunk(header_len + 500);
        let (_, body) = whole.read_header_at(0).unwrap().unwrap();
        assert_eq!(header_len..header_len + 500, body);
        // the page claims more bytes than the chunk has after its header, and at all
        for (len, message) in [
            (header_len + 499, "wrong page size"),
            (header_len + 8, "memory use threshold"),
        ] {
            let err = chunk(len).read_header_at(0).unwrap_err();
            assert!(format!("{err}").contains(message), "{len}: {err}");
        }
    }

    #[test]
    fn read_header_at_propagates_structural_error_when_partial() {
        use parquet2::schema::types::{FieldInfo, PhysicalType, PrimitiveType};
        use parquet2::schema::Repetition;

        // 0xFF is an invalid Thrift compact field delta / type header byte.
        let mut raw = vec![0xFFu8; 100];
        raw[0] = 0x1F; // invalid field type 15 in compact protocol
        let mut read = ReadFile::new(&raw, 0);
        read.read(0..16); // only 16 of 100 bytes ready (ready < remaining)
        let descriptor = Descriptor {
            primitive_type: PrimitiveType {
                field_info: FieldInfo {
                    name: "c".to_string(),
                    repetition: Repetition::Required,
                    id: None,
                },
                logical_type: None,
                converted_type: None,
                physical_type: PhysicalType::Int64,
            },
            max_def_level: 0,
            max_rep_level: 0,
        };
        let chunk = ColumnChunk {
            bytes: ChunkBytes::read(read.extents(), 0, 100).unwrap(),
            compression: Compression::Uncompressed,
            descriptor,
            num_values: 1,
        };
        let result = chunk.read_header_at(0);
        assert!(
            result.is_err(),
            "structural Thrift header error must propagate immediately, not return Ok(None)"
        );
    }

    #[test]
    fn chunk_bytes_read_rejects_u64_overflow_and_ready_at_end_is_zero() {
        let raw = [1u8; 16];
        let read = ReadFile::new(&raw, 0);
        let err = match ChunkBytes::read(read.extents(), usize::MAX - 4, 16) {
            Ok(_) => panic!("expected overflow error"),
            Err(err) => err,
        };
        assert!(
            format!("{err}").contains("overflow"),
            "expected overflow error, got: {err}"
        );

        let mapped = ChunkBytes::from(&raw[..]);
        assert_eq!(mapped.ready(raw.len()), 0);
        assert_eq!(mapped.ready(raw.len() + 64), 0);
    }
}
