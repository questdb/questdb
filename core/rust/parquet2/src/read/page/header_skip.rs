//! Reads the few fields of a Thrift compact-encoded page header that locate the next page and
//! count the page's rows, without allocating. Skipping a page this way costs a pass over its
//! header bytes, where a full `PageHeader` read also allocates its statistics and validates
//! fields that a page the reader skips never needs.

use crate::error::{Error, Result};

// Page types, see PageType in parquet.thrift.
pub(super) const PAGE_TYPE_DATA: i32 = 0;
pub(super) const PAGE_TYPE_DATA_V2: i32 = 3;

// Thrift compact protocol type ids.
const CT_BOOLEAN_TRUE: u8 = 1;
const CT_BOOLEAN_FALSE: u8 = 2;
const CT_BYTE: u8 = 3;
const CT_I16: u8 = 4;
const CT_I32: u8 = 5;
const CT_I64: u8 = 6;
const CT_DOUBLE: u8 = 7;
const CT_BINARY: u8 = 8;
const CT_LIST: u8 = 9;
const CT_SET: u8 = 10;
const CT_MAP: u8 = 11;
const CT_STRUCT: u8 = 12;

// A page header nests three structs deep (PageHeader, DataPageHeader, Statistics); the limit
// leaves room for fields a future format adds, and stops a hostile header before the stack.
const MAX_DEPTH: u32 = 16;

/// The fields of a page header that skipping a page needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PageHeaderSkip {
    /// Bytes of the header itself; the page body follows it.
    pub header_len: usize,
    pub page_type: i32,
    pub compressed_page_size: i32,
    /// `num_values` of the V1 or V2 data page header, `None` for other pages or when absent.
    pub num_values: Option<i32>,
    /// `num_rows` of the V2 data page header, `None` otherwise.
    pub num_rows: Option<i32>,
}

struct Compact<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl Compact<'_> {
    fn byte(&mut self) -> Result<u8> {
        let b = *self
            .buf
            .get(self.pos)
            .ok_or_else(|| Error::oos("page header is truncated"))?;
        self.pos += 1;
        Ok(b)
    }

    fn advance(&mut self, n: u64) -> Result<()> {
        let end = usize::try_from(n)
            .ok()
            .and_then(|n| self.pos.checked_add(n))
            .filter(|&end| end <= self.buf.len())
            .ok_or_else(|| Error::oos("page header is truncated"))?;
        self.pos = end;
        Ok(())
    }

    fn varint(&mut self) -> Result<u64> {
        let mut value = 0u64;
        for shift in (0..63).step_by(7) {
            let b = self.byte()?;
            value |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(value);
            }
        }
        let b = self.byte()?;
        if b > 1 {
            return Err(Error::oos(if b & 0x80 != 0 {
                "page header holds a varint longer than 10 bytes"
            } else {
                "page header holds a varint out of range"
            }));
        }
        Ok(value | (u64::from(b) << 63))
    }

    fn i32(&mut self) -> Result<i32> {
        let v = self.varint()?;
        let v = ((v >> 1) as i64) ^ -((v & 1) as i64);
        i32::try_from(v).map_err(|_| Error::oos("page header holds an i32 out of range"))
    }

    /// Reads a field header; returns `None` at the struct's stop field.
    fn field(&mut self, last_id: &mut i16) -> Result<Option<(i16, u8)>> {
        let b = self.byte()?;
        if b == 0 {
            return Ok(None);
        }
        let field_type = b & 0x0f;
        let delta = (b >> 4) as i16;
        let id = if delta != 0 {
            last_id
                .checked_add(delta)
                .ok_or_else(|| Error::oos("page header holds a field id out of range"))?
        } else {
            let v = self.varint()?;
            let v = ((v >> 1) as i64) ^ -((v & 1) as i64);
            i16::try_from(v).map_err(|_| Error::oos("page header holds a field id out of range"))?
        };
        *last_id = id;
        Ok(Some((id, field_type)))
    }

    fn skip(&mut self, field_type: u8, depth: u32) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::oos(
                "page header nests deeper than the reader allows",
            ));
        }
        match field_type {
            CT_BOOLEAN_TRUE | CT_BOOLEAN_FALSE => Ok(()),
            CT_BYTE => self.advance(1),
            CT_I16 | CT_I32 | CT_I64 => self.varint().map(|_| ()),
            CT_DOUBLE => self.advance(8),
            CT_BINARY => {
                let len = self.varint()?;
                self.advance(len)
            }
            CT_LIST | CT_SET => {
                let b = self.byte()?;
                let element_type = b & 0x0f;
                let size = match b >> 4 {
                    15 => self.varint()?,
                    n => u64::from(n),
                };
                for _ in 0..size {
                    self.skip_element(element_type, depth + 1)?;
                }
                Ok(())
            }
            CT_MAP => {
                let size = self.varint()?;
                if size == 0 {
                    return Ok(());
                }
                let types = self.byte()?;
                for _ in 0..size {
                    self.skip_element(types >> 4, depth + 1)?;
                    self.skip_element(types & 0x0f, depth + 1)?;
                }
                Ok(())
            }
            CT_STRUCT => {
                let mut last_id = 0i16;
                while let Some((_, t)) = self.field(&mut last_id)? {
                    self.skip(t, depth + 1)?;
                }
                Ok(())
            }
            other => Err(Error::oos(format!(
                "page header holds an unknown Thrift type {other}"
            ))),
        }
    }

    // A boolean inside a list, set or map takes a byte of its own, unlike a boolean field,
    // whose value is its type id.
    fn skip_element(&mut self, element_type: u8, depth: u32) -> Result<()> {
        if element_type == CT_BOOLEAN_TRUE || element_type == CT_BOOLEAN_FALSE {
            self.advance(1)
        } else {
            self.skip(element_type, depth)
        }
    }

    /// Reads a V1 or V2 data page header struct for its `num_values` and, for V2, `num_rows`.
    fn data_page_header(&mut self, is_v2: bool) -> Result<(Option<i32>, Option<i32>)> {
        let mut num_values = None;
        let mut num_rows = None;
        let mut last_id = 0i16;
        while let Some((id, t)) = self.field(&mut last_id)? {
            match (id, t) {
                (1, CT_I32) => num_values = Some(self.i32()?),
                (3, CT_I32) if is_v2 => num_rows = Some(self.i32()?),
                _ => self.skip(t, 2)?,
            }
        }
        Ok((num_values, num_rows))
    }
}

/// Reads the page header at the start of `buf`. Fails when the header is truncated or malformed,
/// or lacks its type or compressed size.
pub(super) fn read_page_header_skip(buf: &[u8]) -> Result<PageHeaderSkip> {
    let mut p = Compact { buf, pos: 0 };
    let mut page_type = None;
    let mut compressed_page_size = None;
    let mut v1_num_values = None;
    let mut v2_counts = (None, None);
    let mut last_id = 0i16;
    while let Some((id, t)) = p.field(&mut last_id)? {
        match (id, t) {
            (1, CT_I32) => page_type = Some(p.i32()?),
            (3, CT_I32) => compressed_page_size = Some(p.i32()?),
            (5, CT_STRUCT) => v1_num_values = p.data_page_header(false)?.0,
            (8, CT_STRUCT) => v2_counts = p.data_page_header(true)?,
            _ => p.skip(t, 1)?,
        }
    }
    let page_type = page_type.ok_or_else(|| Error::oos("page header has no page type"))?;
    let compressed_page_size = compressed_page_size
        .ok_or_else(|| Error::oos("page header has no compressed page size"))?;
    let (num_values, num_rows) = match page_type {
        PAGE_TYPE_DATA => (v1_num_values, None),
        PAGE_TYPE_DATA_V2 => v2_counts,
        _ => (None, None),
    };
    Ok(PageHeaderSkip {
        header_len: p.pos,
        page_type,
        compressed_page_size,
        num_values,
        num_rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
    use parquet_format_safe::{
        DataPageHeader, DataPageHeaderV2, DictionaryPageHeader, Encoding, PageHeader, PageType,
        Statistics,
    };

    fn encode(header: &PageHeader) -> Vec<u8> {
        let mut out = Vec::new();
        let mut protocol = TCompactOutputProtocol::new(&mut out);
        header.write_to_out_protocol(&mut protocol).unwrap();
        out
    }

    fn statistics() -> Statistics {
        Statistics {
            max: Some(vec![9; 40]),
            min: Some(vec![1; 3]),
            null_count: Some(7),
            distinct_count: Some(3),
            max_value: Some(vec![9; 200]),
            min_value: Some(vec![]),
            is_max_value_exact: Some(true),
            is_min_value_exact: Some(false),
        }
    }

    fn v1(num_values: i32, compressed: i32) -> PageHeader {
        PageHeader {
            type_: PageType::DATA_PAGE,
            uncompressed_page_size: compressed * 2,
            compressed_page_size: compressed,
            crc: Some(-17),
            data_page_header: Some(DataPageHeader {
                num_values,
                encoding: Encoding::PLAIN,
                definition_level_encoding: Encoding::RLE,
                repetition_level_encoding: Encoding::RLE,
                statistics: Some(statistics()),
            }),
            index_page_header: None,
            dictionary_page_header: None,
            data_page_header_v2: None,
        }
    }

    fn v2(num_values: i32, num_rows: i32, compressed: i32) -> PageHeader {
        PageHeader {
            type_: PageType::DATA_PAGE_V2,
            uncompressed_page_size: compressed,
            compressed_page_size: compressed,
            crc: None,
            data_page_header: None,
            index_page_header: None,
            dictionary_page_header: None,
            data_page_header_v2: Some(DataPageHeaderV2 {
                num_values,
                num_nulls: 5,
                num_rows,
                encoding: Encoding::DELTA_LENGTH_BYTE_ARRAY,
                definition_levels_byte_length: 12,
                repetition_levels_byte_length: 0,
                is_compressed: Some(true),
                statistics: Some(statistics()),
            }),
        }
    }

    #[test]
    fn reads_v1_header_with_statistics() {
        let bytes = encode(&v1(4096, 70_000));
        let h = read_page_header_skip(&bytes).unwrap();
        assert_eq!(
            h,
            PageHeaderSkip {
                header_len: bytes.len(),
                page_type: PAGE_TYPE_DATA,
                compressed_page_size: 70_000,
                num_values: Some(4096),
                num_rows: None,
            }
        );
    }

    #[test]
    fn reads_v2_header_with_statistics() {
        let bytes = encode(&v2(5000, 4096, i32::MAX));
        let h = read_page_header_skip(&bytes).unwrap();
        assert_eq!(h.header_len, bytes.len());
        assert_eq!(h.page_type, PAGE_TYPE_DATA_V2);
        assert_eq!(h.compressed_page_size, i32::MAX);
        assert_eq!(h.num_values, Some(5000));
        assert_eq!(h.num_rows, Some(4096));
    }

    #[test]
    fn reads_dictionary_header_without_row_counts() {
        let header = PageHeader {
            type_: PageType::DICTIONARY_PAGE,
            uncompressed_page_size: 10,
            compressed_page_size: 8,
            crc: None,
            data_page_header: None,
            index_page_header: None,
            dictionary_page_header: Some(DictionaryPageHeader {
                num_values: 3,
                encoding: Encoding::PLAIN,
                is_sorted: Some(true),
            }),
            data_page_header_v2: None,
        };
        let bytes = encode(&header);
        let h = read_page_header_skip(&bytes).unwrap();
        assert_eq!(h.header_len, bytes.len());
        assert_eq!(h.page_type, 2);
        assert_eq!(h.compressed_page_size, 8);
        assert_eq!(h.num_values, None);
        assert_eq!(h.num_rows, None);
    }

    #[test]
    fn ignores_bytes_after_the_header() {
        let mut bytes = encode(&v1(1, 1));
        let len = bytes.len();
        bytes.extend_from_slice(&[0xff; 32]);
        assert_eq!(read_page_header_skip(&bytes).unwrap().header_len, len);
    }

    #[test]
    fn rejects_every_truncation() {
        let bytes = encode(&v2(5000, 4096, 1000));
        for len in 0..bytes.len() {
            let err = read_page_header_skip(&bytes[..len]).unwrap_err();
            assert!(err.to_string().contains("truncated"), "len {len}: {err}");
        }
    }

    #[test]
    fn rejects_overlong_varint() {
        // field 1 (delta 1, i32), then an 11-byte varint
        let mut bytes = vec![0x15];
        bytes.extend_from_slice(&[0x80; 11]);
        let err = read_page_header_skip(&bytes).unwrap_err();
        assert!(err.to_string().contains("longer than 10 bytes"), "{err}");
    }

    #[test]
    fn rejects_deep_nesting() {
        // delta 1, struct, 64 times
        let mut bytes = vec![0x1c; 64];
        bytes.extend_from_slice(&[0; 64]);
        let err = read_page_header_skip(&bytes).unwrap_err();
        assert!(err.to_string().contains("nests deeper"), "{err}");
    }

    #[test]
    fn rejects_unknown_type() {
        let bytes = [0x1d, 0x00]; // field 1 with type 13
        let err = read_page_header_skip(&bytes).unwrap_err();
        assert!(err.to_string().contains("unknown Thrift type 13"), "{err}");
    }

    #[test]
    fn reads_data_page_without_its_data_header() {
        let mut header = v1(1, 1);
        header.data_page_header = None;
        let h = read_page_header_skip(&encode(&header)).unwrap();
        assert_eq!(h.page_type, PAGE_TYPE_DATA);
        assert_eq!(h.num_values, None);
    }

    #[test]
    fn rejects_header_without_type_or_size() {
        let err = read_page_header_skip(&[0x00]).unwrap_err();
        assert!(err.to_string().contains("no page type"), "{err}");
        let err = read_page_header_skip(&[0x15, 0x00, 0x00]).unwrap_err();
        assert!(err.to_string().contains("no compressed page size"), "{err}");
    }

    #[test]
    fn skips_lists_maps_and_long_field_ids() {
        // field id 200 (long form) of type list<i32> with 20 elements, a map<binary, bool>,
        // a list<bool>, then the type and size fields.
        let mut bytes = vec![0x09];
        bytes.extend_from_slice(&[0x90, 0x03]); // zigzag(200) = 400
        bytes.push(0xf5); // size 15+, element i32
        bytes.push(20);
        bytes.extend(std::iter::repeat_n(0x02, 20));
        bytes.push(0x0b); // field id varint follows, type map
        bytes.extend_from_slice(&[0x92, 0x03]); // zigzag(201) = 402
        bytes.push(2); // map size
        bytes.push(0x81); // key binary, value bool
        bytes.extend_from_slice(&[1, b'a', 1, 1, b'b', 2]);
        bytes.push(0x09); // long field id, list
        bytes.extend_from_slice(&[0x94, 0x03]); // zigzag(202) = 404
        bytes.push(0x31); // 3 elements of type bool
        bytes.extend_from_slice(&[1, 2, 1]);
        bytes.push(0x05); // long field id, i32
        bytes.push(0x02); // zigzag(1) = 2 -> field 1
        bytes.push(0x06); // zigzag(3) = DATA_PAGE_V2
        bytes.push(0x25); // delta 2 -> field 3, i32
        bytes.push(0x14); // zigzag(10) = 20
        bytes.push(0x00);
        let h = read_page_header_skip(&bytes).unwrap();
        assert_eq!(h.header_len, bytes.len());
        assert_eq!(h.page_type, PAGE_TYPE_DATA_V2);
        assert_eq!(h.compressed_page_size, 10);
    }

    #[test]
    fn isolates_v1_and_v2_data_headers() {
        let v1_struct = v1(10, 100).data_page_header;
        let v2_struct = v2(20, 15, 100).data_page_header_v2;
        let cases = [
            (PageType::DATA_PAGE, false, true, None, None),
            (PageType::DATA_PAGE, true, true, Some(10), None),
            (PageType::DATA_PAGE_V2, true, false, None, None),
            (PageType::DICTIONARY_PAGE, true, true, None, None),
        ];
        for (type_, has_v1, has_v2, expected_values, expected_rows) in cases {
            let mut header = v1(10, 100);
            header.type_ = type_;
            header.data_page_header = has_v1.then(|| v1_struct.clone()).flatten();
            header.data_page_header_v2 = has_v2.then(|| v2_struct.clone()).flatten();
            let h = read_page_header_skip(&encode(&header)).unwrap();
            assert_eq!((h.num_values, h.num_rows), (expected_values, expected_rows));
        }
    }

    #[test]
    fn rejects_varint_overflow_in_tenth_byte() {
        // Field 1 (i32) with 10-byte varint whose 10th byte has bits 1..6 set (0x02),
        // followed by field 3 (compressed_page_size = 1) and stop byte.
        let mut bytes = vec![0x15];
        bytes.extend_from_slice(&[0x80; 9]);
        bytes.extend_from_slice(&[0x02, 0x25, 0x02, 0x00]);
        let err = read_page_header_skip(&bytes).unwrap_err();
        assert!(err.to_string().contains("varint out of range"), "{err}");

        // Valid 10-byte varint with 10th byte == 0x01 (u64::MAX in a skipped i64 field).
        let mut bytes = vec![0x96]; // field 9 (delta 9), i64
        bytes.extend_from_slice(&[0xff; 9]);
        bytes.push(0x01);
        bytes.extend_from_slice(&[0x05, 0x02, 0x00]); // field 1 = DATA_PAGE
        bytes.extend_from_slice(&[0x25, 0x02, 0x00]); // field 3 = 1, stop
        let h = read_page_header_skip(&bytes).unwrap();
        assert_eq!(h.page_type, PAGE_TYPE_DATA);
        assert_eq!(h.compressed_page_size, 1);
    }

    #[test]
    fn rejects_field_id_delta_overflow() {
        let bytes = [
            0x01, 0xfe, 0xff, 0x03, // long-form field id zigzag(i16::MAX), bool true
            0x11, // delta +1 -> overflow
            0x05, 0x02, 0x00, // field 1 = DATA_PAGE
            0x25, 0x02, // field 3 = 1
            0x00, // stop
        ];
        let err = read_page_header_skip(&bytes).unwrap_err();
        assert!(err.to_string().contains("field id out of range"), "{err}");
    }
}
