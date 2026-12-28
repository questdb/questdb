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

use super::reader::get_page_header;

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
        let col_end = col_start + col_len;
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
        let _ = get_page_header(&page_header)?;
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
        let page = Self::build_page(page_header, page_data, compression, descriptor)?;
        Ok(Some((page, header_size..total_size)))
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
        self.offset += header_size;

        self.seen_num_values += get_page_header(&page_header)?
            .map(|x| x.num_values() as i64)
            .unwrap_or_default();

        let read_size: usize = page_header.compressed_page_size.try_into()?;
        if read_size > self.max_page_size {
            return Err(Error::WouldOverAllocate);
        }

        let page_end = self.offset.checked_add(read_size).ok_or_else(|| {
            Error::oos("The page header reported the wrong page size".to_string())
        })?;
        if page_end > self.end {
            return Err(Error::oos(
                "The page header reported the wrong page size".to_string(),
            ));
        }

        let page_data = &self.data[self.offset..page_end];
        self.offset = page_end;

        Ok(Some(Self::build_page(
            page_header,
            page_data,
            self.compression,
            &self.descriptor,
        )?))
    }

    fn build_page(
        page_header: ParquetPageHeader,
        page_data: &'a [u8],
        compression: Compression,
        descriptor: &Descriptor,
    ) -> Result<SlicedPage<'a>> {
        let type_: PageType = page_header.type_.try_into()?;
        let uncompressed_page_size: usize = page_header.uncompressed_page_size.try_into()?;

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
}
