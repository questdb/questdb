use std::convert::TryInto;
use std::io::Cursor;
use std::ops::Range;

use crate::compression::Compression;
use crate::error::{Error, Result};
use crate::metadata::{ColumnChunkMetaData, Descriptor};
use crate::page::{DataPageHeader, PageType, ParquetPageHeader};
use crate::parquet_bridge::DataPageHeaderExt;
use crate::parquet_bridge::Encoding;
use parquet_format_safe::thrift::protocol::TCompactInputProtocol;
use parquet_format_safe::thrift::{Error as ThriftError, TransportErrorKind};

use super::header_skip::{read_page_header_skip, PAGE_TYPE_DATA, PAGE_TYPE_DATA_V2};

#[derive(Debug)]
pub struct SlicedDictPage<'a> {
    pub buffer: &'a [u8],
    pub compression: Compression,
    pub uncompressed_size: usize,
    pub num_values: usize,
    pub is_sorted: bool,
}

#[derive(Debug)]
pub struct SlicedDataPage<'a> {
    pub header: DataPageHeader,
    pub buffer: &'a [u8],
    pub compression: Compression,
    pub uncompressed_size: usize,
    pub descriptor: Descriptor,
}

impl SlicedDataPage<'_> {
    pub fn num_values(&self) -> usize {
        self.header.num_values()
    }

    pub fn encoding(&self) -> Encoding {
        match &self.header {
            DataPageHeader::V1(d) => d.encoding(),
            DataPageHeader::V2(d) => d.encoding(),
        }
    }
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum SlicedPage<'a> {
    Dict(SlicedDictPage<'a>),
    Data(SlicedDataPage<'a>),
}

pub struct SlicePageReader<'a> {
    data: &'a [u8],
    offset: usize,
    end: usize,
    compression: Compression,
    descriptor: Descriptor,
    seen_num_values: i64,
    total_num_values: i64,
    max_page_size: usize,
}

impl<'a> SlicePageReader<'a> {
    pub fn new(data: &'a [u8], column: &ColumnChunkMetaData, max_page_size: usize) -> Result<Self> {
        let (col_start, col_len) = column.byte_range();
        Self::from_parts(
            data,
            col_start as usize,
            col_len as usize,
            column.compression(),
            column.descriptor().descriptor.clone(),
            column.num_values(),
            max_page_size,
        )
    }

    pub fn from_parts(
        data: &'a [u8],
        col_start: usize,
        col_len: usize,
        compression: Compression,
        descriptor: Descriptor,
        num_values: i64,
        max_page_size: usize,
    ) -> Result<Self> {
        let col_end = col_start.checked_add(col_len).ok_or_else(|| {
            Error::oos(format!(
                "Column chunk range {} + {} overflows usize",
                col_start, col_len
            ))
        })?;
        if col_end > data.len() {
            return Err(Error::oos(format!(
                "Column chunk range {}..{} exceeds data length {}",
                col_start,
                col_end,
                data.len()
            )));
        }
        Ok(Self {
            data,
            offset: col_start,
            end: col_end,
            compression,
            descriptor,
            seen_num_values: 0,
            total_num_values: num_values,
            max_page_size,
        })
    }

    /// The offset in the data past the last page that was read.
    pub fn offset(&self) -> usize {
        self.offset
    }

    /// Parses one page header from `ready` (the initialized prefix starting at the current chunk
    /// offset) while verifying the full page fits within `remaining` bytes of the chunk.
    ///
    /// Returns `Ok(None)` only when `ready` ends mid-Thrift-header before `remaining` (caller
    /// must read more bytes). Any structural header error returns `Err(_)` immediately. When the
    /// page body lies wholly inside `ready`, the returned page buffer slices `ready`; otherwise
    /// the buffer is `&[]` so unread/uninitialized bytes are never materialized as `&[u8]`. The
    /// range tells where the body lies, from the start of the header on.
    pub fn read_header_within(
        ready: &'a [u8],
        remaining: usize,
        compression: Compression,
        descriptor: &Descriptor,
        max_page_size: usize,
    ) -> Result<Option<(SlicedPage<'a>, Range<usize>)>> {
        if ready.is_empty() && remaining > 0 {
            return Ok(None);
        }
        let mut cursor = Cursor::new(ready);
        let page_header = {
            let mut prot = TCompactInputProtocol::new(&mut cursor, max_page_size);
            match ParquetPageHeader::read_from_in_protocol(&mut prot) {
                Ok(header) => header,
                Err(ThriftError::Transport(ref transport))
                    if transport.kind == TransportErrorKind::EndOfFile
                        && ready.len() < remaining =>
                {
                    return Ok(None);
                }
                Err(err) => return Err(err.into()),
            }
        };
        let header_size = cursor.position() as usize;
        let read_size: usize = page_header.compressed_page_size.try_into()?;
        if read_size > max_page_size {
            return Err(Error::WouldOverAllocate);
        }
        let total_size = header_size.checked_add(read_size).ok_or_else(|| {
            Error::oos("The page header reported the wrong page size".to_string())
        })?;
        if total_size > remaining {
            return Err(Error::oos(
                "The page header reported the wrong page size".to_string(),
            ));
        }
        let page_data = if total_size <= ready.len() {
            &ready[header_size..total_size]
        } else {
            &[]
        };
        let page = Self::build_page(
            page_header,
            page_data,
            compression,
            descriptor,
            max_page_size,
        )?;
        Ok(Some((page, header_size..total_size)))
    }

    /// Skips the data pages ahead that hold no more than `max_rows` rows together, reading only
    /// the header fields that count a page's rows and locate the next page, and returns the rows
    /// it skipped. It stops at the first page that would take it past `max_rows`, at a page that
    /// is not a data page, at a V1 page of a column with repetition levels, whose rows only its
    /// levels count, and at the end of the chunk. A caller that reads a row range of the chunk
    /// thus reaches the first page of the range without parsing the full header of every page
    /// before it.
    pub fn skip_data_pages(&mut self, max_rows: usize) -> Result<usize> {
        let mut skipped = 0usize;
        while skipped < max_rows
            && self.seen_num_values < self.total_num_values
            && self.offset < self.end
        {
            let header = read_page_header_skip(&self.data[self.offset..self.end])?;
            let rows = match header.page_type {
                PAGE_TYPE_DATA if self.descriptor.max_rep_level == 0 => header.num_values,
                PAGE_TYPE_DATA_V2 => header.num_rows,
                _ => None,
            };
            let (Some(rows), Some(num_values)) = (rows, header.num_values) else {
                break;
            };
            let rows: usize = rows.try_into()?;
            let num_values: u32 = num_values.try_into()?;
            if rows > max_rows - skipped {
                break;
            }
            let read_size: usize = header.compressed_page_size.try_into()?;
            if read_size > self.max_page_size {
                return Err(Error::WouldOverAllocate);
            }
            let next_offset = self
                .offset
                .checked_add(header.header_len)
                .and_then(|o| o.checked_add(read_size))
                .filter(|&o| o <= self.end)
                .ok_or_else(|| {
                    Error::oos("The page header reported the wrong page size".to_string())
                })?;
            let next_seen_num_values = self
                .seen_num_values
                .checked_add(i64::from(num_values))
                .ok_or_else(|| Error::oos("The page header reported too many values"))?;
            self.offset = next_offset;
            self.seen_num_values = next_seen_num_values;
            skipped += rows;
        }
        Ok(skipped)
    }

    fn read_next(&mut self) -> Result<Option<SlicedPage<'a>>> {
        if self.seen_num_values >= self.total_num_values {
            return Ok(None);
        }

        let mut cursor = Cursor::new(&self.data[self.offset..self.end]);
        let page_header = {
            let mut prot = TCompactInputProtocol::new(&mut cursor, self.max_page_size);
            ParquetPageHeader::read_from_in_protocol(&mut prot)?
        };
        let header_size = cursor.position() as usize;
        let body_start = self.offset.checked_add(header_size).ok_or_else(|| {
            Error::oos("The page header reported the wrong page size".to_string())
        })?;

        let read_size: usize = page_header.compressed_page_size.try_into()?;
        if read_size > self.max_page_size {
            return Err(Error::WouldOverAllocate);
        }

        let page_end = body_start.checked_add(read_size).ok_or_else(|| {
            Error::oos("The page header reported the wrong page size".to_string())
        })?;
        if page_end > self.end {
            return Err(Error::oos(
                "The page header reported the wrong page size".to_string(),
            ));
        }

        let page_data = &self.data[body_start..page_end];
        let page = Self::build_page(
            page_header,
            page_data,
            self.compression,
            &self.descriptor,
            self.max_page_size,
        )?;
        let next_seen = if let SlicedPage::Data(data_page) = &page {
            let page_values: i64 = data_page
                .num_values()
                .try_into()
                .map_err(|_| Error::oos("The page header reported too many values".to_string()))?;
            self.seen_num_values
                .checked_add(page_values)
                .ok_or_else(|| {
                    Error::oos("The total number of page values overflows i64".to_string())
                })?
        } else {
            self.seen_num_values
        };
        self.offset = page_end;
        self.seen_num_values = next_seen;
        Ok(Some(page))
    }

    fn build_page(
        page_header: ParquetPageHeader,
        page_data: &'a [u8],
        compression: Compression,
        descriptor: &Descriptor,
        max_page_size: usize,
    ) -> Result<SlicedPage<'a>> {
        // Floor for compressed pages whose caller passes the compressed chunk length
        // as `max_page_size`, while rejecting oversized uncompressed_page_size headers.
        const MAX_UNCOMPRESSED_PAGE_SIZE_FLOOR: usize = 256 * 1024 * 1024;
        let type_: PageType = page_header.type_.try_into()?;
        let uncompressed_page_size: usize = page_header.uncompressed_page_size.try_into()?;
        if uncompressed_page_size > max_page_size.max(MAX_UNCOMPRESSED_PAGE_SIZE_FLOOR) {
            return Err(Error::WouldOverAllocate);
        }

        match type_ {
            PageType::DictionaryPage => {
                let dict_header =
                    page_header.dictionary_page_header.as_ref().ok_or_else(|| {
                        Error::oos(
                            "The page header type is a dictionary page but the dictionary header is empty",
                        )
                    })?;
                let is_sorted = dict_header.is_sorted.unwrap_or(false);

                Ok(SlicedPage::Dict(SlicedDictPage {
                    buffer: page_data,
                    compression,
                    uncompressed_size: uncompressed_page_size,
                    num_values: dict_header.num_values.try_into()?,
                    is_sorted,
                }))
            }
            PageType::DataPage => {
                let header = page_header.data_page_header.ok_or_else(|| {
                    Error::oos(
                        "The page header type is a v1 data page but the v1 data header is empty",
                    )
                })?;
                let _: usize = header.num_values.try_into()?;
                let _: Encoding = header.encoding.try_into()?;
                let _: Encoding = header.repetition_level_encoding.try_into()?;
                let _: Encoding = header.definition_level_encoding.try_into()?;

                Ok(SlicedPage::Data(SlicedDataPage {
                    header: DataPageHeader::V1(header),
                    buffer: page_data,
                    compression,
                    uncompressed_size: uncompressed_page_size,
                    descriptor: descriptor.clone(),
                }))
            }
            PageType::DataPageV2 => {
                let header = page_header.data_page_header_v2.ok_or_else(|| {
                    Error::oos(
                        "The page header type is a v2 data page but the v2 data header is empty",
                    )
                })?;
                let _: usize = header.num_values.try_into()?;
                let _: usize = header.num_rows.try_into()?;
                let _: usize = header.num_nulls.try_into()?;
                let _: Encoding = header.encoding.try_into()?;

                Ok(SlicedPage::Data(SlicedDataPage {
                    header: DataPageHeader::V2(header),
                    buffer: page_data,
                    compression,
                    uncompressed_size: uncompressed_page_size,
                    descriptor: descriptor.clone(),
                }))
            }
        }
    }
}

impl<'a> Iterator for SlicePageReader<'a> {
    type Item = Result<SlicedPage<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.read_next().transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::Compression;
    use crate::metadata::Descriptor;
    use crate::schema::types::{FieldInfo, PhysicalType, PrimitiveType};
    use crate::schema::Repetition;

    fn test_descriptor() -> Descriptor {
        Descriptor {
            primitive_type: PrimitiveType {
                field_info: FieldInfo {
                    name: "test".to_string(),
                    repetition: Repetition::Required,
                    id: None,
                },
                logical_type: None,
                converted_type: None,
                physical_type: PhysicalType::Int64,
            },
            max_def_level: 0,
            max_rep_level: 0,
        }
    }

    fn descriptor_with_rep_level(max_rep_level: i16) -> Descriptor {
        let mut d = test_descriptor();
        d.max_rep_level = max_rep_level;
        d
    }

    enum TestPage {
        Dict,
        V1 { values: i32 },
        V2 { values: i32, rows: i32 },
    }

    // A chunk of uncompressed pages; each body is `size` bytes holding the page's index.
    fn chunk(pages: &[TestPage], size: usize) -> Vec<u8> {
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{
            DataPageHeader, DataPageHeaderV2, DictionaryPageHeader, Encoding, PageHeader,
            PageType as TPageType,
        };
        let mut out = Vec::new();
        for (i, page) in pages.iter().enumerate() {
            let mut header = PageHeader {
                type_: TPageType::DATA_PAGE,
                uncompressed_page_size: size as i32,
                compressed_page_size: size as i32,
                crc: None,
                data_page_header: None,
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: None,
            };
            match page {
                TestPage::Dict => {
                    header.type_ = TPageType::DICTIONARY_PAGE;
                    header.dictionary_page_header = Some(DictionaryPageHeader {
                        num_values: 1,
                        encoding: Encoding::PLAIN,
                        is_sorted: None,
                    });
                }
                TestPage::V1 { values } => {
                    header.data_page_header = Some(DataPageHeader {
                        num_values: *values,
                        encoding: Encoding::PLAIN,
                        definition_level_encoding: Encoding::RLE,
                        repetition_level_encoding: Encoding::RLE,
                        statistics: None,
                    });
                }
                TestPage::V2 { values, rows } => {
                    header.type_ = TPageType::DATA_PAGE_V2;
                    header.data_page_header_v2 = Some(DataPageHeaderV2 {
                        num_values: *values,
                        num_nulls: 0,
                        num_rows: *rows,
                        encoding: Encoding::PLAIN,
                        definition_levels_byte_length: 0,
                        repetition_levels_byte_length: 0,
                        is_compressed: Some(false),
                        statistics: None,
                    });
                }
            }
            let mut protocol = TCompactOutputProtocol::new(&mut out);
            header.write_to_out_protocol(&mut protocol).unwrap();
            out.extend(std::iter::repeat_n(i as u8, size));
        }
        out
    }

    fn reader(data: &[u8], descriptor: Descriptor, total_values: i64) -> SlicePageReader<'_> {
        SlicePageReader::from_parts(
            data,
            0,
            data.len(),
            Compression::Uncompressed,
            descriptor,
            total_values,
            1 << 20,
        )
        .unwrap()
    }

    // The index of the page that the reader yields next, from its body.
    fn next_page_index(reader: &mut SlicePageReader<'_>) -> Option<u8> {
        reader.next().map(|page| match page.unwrap() {
            SlicedPage::Dict(p) => p.buffer[0],
            SlicedPage::Data(p) => p.buffer[0],
        })
    }

    fn v1_pages(n: usize, values: i32) -> Vec<TestPage> {
        (0..n).map(|_| TestPage::V1 { values }).collect()
    }

    #[test]
    fn skip_data_pages_stops_at_the_page_holding_the_row() {
        let data = chunk(&v1_pages(5, 10), 7);
        for (max_rows, skipped, next) in
            [(0, 0, 0), (9, 0, 0), (10, 10, 1), (25, 20, 2), (49, 40, 4)]
        {
            let mut r = reader(&data, test_descriptor(), 50);
            assert_eq!(
                r.skip_data_pages(max_rows).unwrap(),
                skipped,
                "max_rows {max_rows}"
            );
            assert_eq!(next_page_index(&mut r), Some(next), "max_rows {max_rows}");
        }
    }

    #[test]
    fn skip_data_pages_past_the_last_page_ends_the_chunk() {
        let data = chunk(&v1_pages(5, 10), 7);
        let mut r = reader(&data, test_descriptor(), 50);
        assert_eq!(r.skip_data_pages(usize::MAX).unwrap(), 50);
        assert!(r.next().is_none());
        assert_eq!(r.skip_data_pages(usize::MAX).unwrap(), 0);
    }

    #[test]
    fn skip_data_pages_keeps_the_dictionary_page() {
        let mut pages = vec![TestPage::Dict];
        pages.extend(v1_pages(3, 10));
        let data = chunk(&pages, 5);
        let mut r = reader(&data, test_descriptor(), 30);
        assert_eq!(r.skip_data_pages(100).unwrap(), 0);
        assert_eq!(next_page_index(&mut r), Some(0));
        assert_eq!(r.skip_data_pages(20).unwrap(), 20);
        assert_eq!(next_page_index(&mut r), Some(3));
    }

    #[test]
    fn skip_data_pages_counts_v2_rows_not_values() {
        let pages: Vec<_> = (0..4)
            .map(|_| TestPage::V2 {
                values: 30,
                rows: 10,
            })
            .collect();
        let data = chunk(&pages, 3);
        // A repeated column: V2 pages still count their rows.
        let mut r = reader(&data, descriptor_with_rep_level(1), 120);
        assert_eq!(r.skip_data_pages(25).unwrap(), 20);
        assert_eq!(next_page_index(&mut r), Some(2));
        assert_eq!(r.skip_data_pages(usize::MAX).unwrap(), 10);
        assert!(r.next().is_none());
    }

    #[test]
    fn skip_data_pages_cannot_count_v1_rows_of_a_repeated_column() {
        let data = chunk(&v1_pages(3, 10), 4);
        let mut r = reader(&data, descriptor_with_rep_level(1), 30);
        assert_eq!(r.skip_data_pages(usize::MAX).unwrap(), 0);
        assert_eq!(next_page_index(&mut r), Some(0));
    }

    #[test]
    fn skip_data_pages_rejects_a_page_past_the_chunk() {
        let data = chunk(&v1_pages(2, 10), 6);
        // The chunk ends inside the second page's body.
        let mut r = SlicePageReader::from_parts(
            &data,
            0,
            data.len() - 1,
            Compression::Uncompressed,
            test_descriptor(),
            20,
            1 << 20,
        )
        .unwrap();
        let err = r.skip_data_pages(usize::MAX).unwrap_err();
        assert!(err.to_string().contains("wrong page size"), "{err}");
    }

    #[test]
    fn skip_data_pages_rejects_a_page_over_the_size_limit() {
        let data = chunk(&v1_pages(2, 10), 64);
        let mut r = SlicePageReader::from_parts(
            &data,
            0,
            data.len(),
            Compression::Uncompressed,
            test_descriptor(),
            20,
            63,
        )
        .unwrap();
        assert!(matches!(
            r.skip_data_pages(usize::MAX),
            Err(Error::WouldOverAllocate)
        ));
    }

    #[test]
    fn skip_data_pages_rejects_a_corrupt_header() {
        let mut data = chunk(&v1_pages(2, 10), 6);
        data[0] = 0x1d; // field 1 with an unknown type
        let mut r = reader(&data, test_descriptor(), 20);
        assert!(r.skip_data_pages(usize::MAX).is_err());
    }

    #[test]
    fn skip_data_pages_zero_does_not_read_header() {
        let mut data = chunk(&v1_pages(1, 10), 6);
        data[0] = 0x1d; // field 1 with an unknown type
        let mut r = reader(&data, test_descriptor(), 10);
        assert_eq!(r.skip_data_pages(0).unwrap(), 0);
        assert!(r.skip_data_pages(1).is_err());
    }

    #[test]
    fn skip_data_pages_exact_boundary_does_not_read_next_header() {
        let mut data = chunk(&v1_pages(1, 10), 6);
        data.push(0x1d); // corrupt header for the following page
        let mut r = reader(&data, test_descriptor(), 20);
        assert_eq!(r.skip_data_pages(10).unwrap(), 10);
        assert!(r.skip_data_pages(1).is_err());
    }

    #[test]
    fn skip_data_pages_exact_boundary_does_not_skip_following_zero_row_page() {
        let data = chunk(
            &[
                TestPage::V1 { values: 10 },
                TestPage::V1 { values: 0 },
                TestPage::V1 { values: 10 },
            ],
            6,
        );
        let mut r = reader(&data, test_descriptor(), 20);
        assert_eq!(r.skip_data_pages(10).unwrap(), 10);
        assert_eq!(next_page_index(&mut r), Some(1));
    }

    #[test]
    fn skip_data_pages_rejects_negative_v2_num_values() {
        let data = chunk(
            &[TestPage::V2 {
                values: -1,
                rows: 10,
            }],
            6,
        );
        let mut r = reader(&data, test_descriptor(), 10);
        let err = r.skip_data_pages(10).unwrap_err();
        assert!(
            err.to_string().contains("Number must be zero or positive"),
            "{err}"
        );
    }

    #[test]
    fn skip_data_pages_rejects_seen_num_values_overflow() {
        let data = chunk(&v1_pages(1, 10), 6);
        let mut r = reader(&data, test_descriptor(), i64::MAX);
        r.seen_num_values = i64::MAX - 5;
        let err = r.skip_data_pages(10).unwrap_err();
        assert!(err.to_string().contains("too many values"), "{err}");
    }

    #[test]
    fn from_parts_range_out_of_bounds() {
        let data = vec![0u8; 100];
        let result = SlicePageReader::from_parts(
            &data,
            50, // col_start
            60, // col_len: 50 + 60 = 110 > 100
            Compression::Uncompressed,
            test_descriptor(),
            1,
            1024,
        );
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("expected an error for out-of-bounds range"),
        };
        let msg = err.to_string();
        assert!(
            msg.contains("exceeds data length"),
            "expected 'exceeds data length' in error, got: {msg}",
        );
    }

    #[test]
    fn from_parts_zero_length_no_values() {
        let data = vec![0u8; 100];
        let mut reader = SlicePageReader::from_parts(
            &data,
            0,
            0, // col_len = 0
            Compression::Uncompressed,
            test_descriptor(),
            0, // num_values = 0
            1024,
        )
        .unwrap();
        assert!(
            reader.next().is_none(),
            "expected no pages from a zero-length, zero-values reader",
        );
    }

    fn encode_header(header: &ParquetPageHeader) -> Vec<u8> {
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        let mut buf = Vec::new();
        let mut prot = TCompactOutputProtocol::new(&mut buf);
        header.write_to_out_protocol(&mut prot).unwrap();
        buf
    }

    fn v1_header(
        num_values: i32,
        compressed: i32,
        encoding: parquet_format_safe::Encoding,
    ) -> ParquetPageHeader {
        ParquetPageHeader {
            type_: parquet_format_safe::PageType::DATA_PAGE,
            uncompressed_page_size: compressed,
            compressed_page_size: compressed,
            crc: None,
            data_page_header: Some(parquet_format_safe::DataPageHeader {
                num_values,
                encoding,
                definition_level_encoding: parquet_format_safe::Encoding::RLE,
                repetition_level_encoding: parquet_format_safe::Encoding::RLE,
                statistics: None,
            }),
            index_page_header: None,
            dictionary_page_header: None,
            data_page_header_v2: None,
        }
    }

    fn v2_header(num_values: i32, compressed: i32) -> ParquetPageHeader {
        ParquetPageHeader {
            type_: parquet_format_safe::PageType::DATA_PAGE_V2,
            uncompressed_page_size: compressed,
            compressed_page_size: compressed,
            crc: None,
            data_page_header: None,
            index_page_header: None,
            dictionary_page_header: None,
            data_page_header_v2: Some(parquet_format_safe::DataPageHeaderV2 {
                num_values,
                num_nulls: 0,
                num_rows: num_values,
                encoding: parquet_format_safe::Encoding::PLAIN,
                definition_levels_byte_length: 0,
                repetition_levels_byte_length: 0,
                is_compressed: Some(false),
                statistics: None,
            }),
        }
    }

    fn dict_header(num_values: i32, compressed: i32) -> ParquetPageHeader {
        ParquetPageHeader {
            type_: parquet_format_safe::PageType::DICTIONARY_PAGE,
            uncompressed_page_size: compressed,
            compressed_page_size: compressed,
            crc: None,
            data_page_header: None,
            index_page_header: None,
            dictionary_page_header: Some(parquet_format_safe::DictionaryPageHeader {
                num_values,
                encoding: parquet_format_safe::Encoding::PLAIN,
                is_sorted: Some(true),
            }),
            data_page_header_v2: None,
        }
    }

    #[test]
    fn read_next_reads_dict_and_data_pages_and_preserves_state_on_error() {
        let mut data = Vec::new();
        data.extend_from_slice(&encode_header(&dict_header(2, 4)));
        data.extend_from_slice(b"DICT");
        let after_dict = data.len();
        data.extend_from_slice(&encode_header(&v1_header(
            3,
            3,
            parquet_format_safe::Encoding::PLAIN,
        )));
        data.extend_from_slice(b"ABC");
        let after_v1 = data.len();
        data.extend_from_slice(&encode_header(&v2_header(2, 2)));
        data.extend_from_slice(b"DE");
        let after_v2 = data.len();

        let mut reader = SlicePageReader::from_parts(
            &data,
            0,
            data.len(),
            Compression::Uncompressed,
            test_descriptor(),
            5,
            1024,
        )
        .unwrap();

        match reader.next().unwrap().unwrap() {
            SlicedPage::Dict(d) => {
                assert_eq!(d.num_values, 2);
                assert!(d.is_sorted);
                assert_eq!(d.buffer, b"DICT");
            }
            _ => panic!("expected dict page"),
        }
        assert_eq!(reader.offset(), after_dict);
        assert_eq!(reader.seen_num_values, 0);

        match reader.next().unwrap().unwrap() {
            SlicedPage::Data(p) => {
                assert_eq!(p.num_values(), 3);
                assert_eq!(p.buffer, b"ABC");
            }
            _ => panic!("expected v1 data page"),
        }
        assert_eq!(reader.offset(), after_v1);
        assert_eq!(reader.seen_num_values, 3);

        match reader.next().unwrap().unwrap() {
            SlicedPage::Data(p) => {
                assert_eq!(p.num_values(), 2);
                assert_eq!(p.buffer, b"DE");
            }
            _ => panic!("expected v2 data page"),
        }
        assert_eq!(reader.offset(), after_v2);
        assert_eq!(reader.seen_num_values, 5);
        assert!(reader.next().is_none());

        // Malformed header cases must not mutate offset() or seen_num_values.
        let mut missing_v1 = v1_header(1, 2, parquet_format_safe::Encoding::PLAIN);
        missing_v1.data_page_header = None;
        let bad_cases = vec![
            encode_header(&missing_v1),
            encode_header(&v1_header(1, 2, parquet_format_safe::Encoding(999))),
            encode_header(&v1_header(-1, 2, parquet_format_safe::Encoding::PLAIN)),
            encode_header(&v2_header(-5, 2)),
            encode_header(&v1_header(1, 2048, parquet_format_safe::Encoding::PLAIN)),
        ];
        for mut bad in bad_cases {
            bad.extend_from_slice(b"XY");
            let mut reader = SlicePageReader::from_parts(
                &bad,
                0,
                bad.len(),
                Compression::Uncompressed,
                test_descriptor(),
                10,
                1024,
            )
            .unwrap();
            assert!(reader.next().unwrap().is_err());
            assert_eq!(reader.offset(), 0, "offset must stay unchanged on error");
            assert_eq!(
                reader.seen_num_values, 0,
                "seen_num_values must stay unchanged on error"
            );
        }
    }

    #[test]
    fn read_next_rejects_seen_num_values_overflow() {
        let mut data = encode_header(&v1_header(10, 1, parquet_format_safe::Encoding::PLAIN));
        data.push(0);
        let mut reader = SlicePageReader::from_parts(
            &data,
            0,
            data.len(),
            Compression::Uncompressed,
            test_descriptor(),
            i64::MAX,
            1024,
        )
        .unwrap();
        reader.seen_num_values = i64::MAX - 5;
        let err = reader.next().unwrap().unwrap_err();
        assert!(err.to_string().contains("overflows i64"), "{err}");
        assert_eq!(reader.offset(), 0);
        assert_eq!(reader.seen_num_values, i64::MAX - 5);
    }

    #[test]
    fn read_header_within_handles_eof_partial_body_and_negative_num_values() {
        let desc = test_descriptor();
        let header_bytes = encode_header(&v1_header(4, 5, parquet_format_safe::Encoding::PLAIN));
        let mut full = header_bytes.clone();
        full.extend_from_slice(b"hello");

        // Empty ready slice with remaining > 0 -> Ok(None)
        assert!(SlicePageReader::read_header_within(
            &[],
            full.len(),
            Compression::Uncompressed,
            &desc,
            1024,
        )
        .unwrap()
        .is_none());

        // Mid-header EOF before remaining -> Ok(None)
        let cut = header_bytes.len() - 1;
        assert!(SlicePageReader::read_header_within(
            &full[..cut],
            full.len(),
            Compression::Uncompressed,
            &desc,
            1024,
        )
        .unwrap()
        .is_none());

        // Same truncated header at remaining -> Err
        assert!(SlicePageReader::read_header_within(
            &full[..cut],
            cut,
            Compression::Uncompressed,
            &desc,
            1024,
        )
        .is_err());

        // Complete header but partial body -> empty buffer with full body range
        let (page, range) = SlicePageReader::read_header_within(
            &full[..header_bytes.len() + 2],
            full.len(),
            Compression::Uncompressed,
            &desc,
            1024,
        )
        .unwrap()
        .unwrap();
        assert_eq!(range, header_bytes.len()..full.len());
        match page {
            SlicedPage::Data(p) => {
                assert_eq!(p.num_values(), 4);
                assert!(p.buffer.is_empty());
            }
            _ => panic!("expected data page"),
        }

        // Negative num_values in V1 and V2 headers rejected immediately
        for bad in [
            v1_header(-1, 0, parquet_format_safe::Encoding::PLAIN),
            v2_header(-1, 0),
        ] {
            let bytes = encode_header(&bad);
            assert!(SlicePageReader::read_header_within(
                &bytes,
                bytes.len(),
                Compression::Uncompressed,
                &desc,
                1024,
            )
            .is_err());
        }
    }

    #[test]
    fn from_parts_rejects_range_overflow_and_huge_uncompressed_page_size() {
        let data = vec![0u8; 64];
        let overflow = SlicePageReader::from_parts(
            &data,
            usize::MAX - 8,
            16,
            Compression::Uncompressed,
            test_descriptor(),
            1,
            1024,
        );
        assert!(overflow.is_err());

        let mut oversized = v1_header(1, 2, parquet_format_safe::Encoding::PLAIN);
        oversized.uncompressed_page_size = i32::MAX;
        let mut bytes = encode_header(&oversized);
        bytes.extend_from_slice(b"AB");
        let mut reader = SlicePageReader::from_parts(
            &bytes,
            0,
            bytes.len(),
            Compression::Zstd,
            test_descriptor(),
            1,
            1024,
        )
        .unwrap();
        assert!(matches!(reader.next(), Some(Err(Error::WouldOverAllocate))));
    }
}
