//! Decompresses a PLAIN page straight into the column buffer.
//!
//! The values of a fixed-size column without NULLs have the same bytes in a PLAIN page and in the
//! column buffer. Decompressing the page first and copying its values then writes each value twice,
//! and a page of a row group is large enough that both copies miss the L2 cache.
//!
//! A V1 page compresses its definition levels together with the values, so the values start a few
//! bytes into the decompressed page. The decoder moves the first bytes of the page over the levels
//! once it has decoded so many that no LZ4 match can refer to the levels any more, and decodes the
//! rest in place.

use parquet2::compression::Compression;
use parquet2::encoding::Encoding;
use parquet2::page::DataPageHeader;
use parquet2::read::SlicedDataPage;
use parquet2::schema::types::PhysicalType;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};

use crate::allocator::AcVec;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::decode::{sliced_data_requires_decompression, split_levels};
use crate::parquet_read::lz4_stream::{Lz4Stream, HISTORY_SIZE};

/// Bytes that hold the definition levels of a V1 page without NULLs: the length of the levels, and
/// a single run with a varint length and a one-byte level.
const MAX_LEVELS_SIZE: usize = 4 + 5 + 1;

/// Values of this size or less take the general decoder: they fit in the L2 cache twice.
const MAX_COPIED_SIZE: usize = 2 * HISTORY_SIZE;

/// Appends the first `row_count` values of `page` to `data` and returns `true`, or returns `false`
/// and leaves `data` as it was when the page needs the general decoder: it has NULLs, another
/// encoding or codec, values that the column stores differently, or few rows.
pub(crate) fn decode_plain_page(
    page: &SlicedDataPage<'_>,
    column_type: ColumnType,
    row_count: usize,
    data: &mut AcVec<u8>,
) -> ParquetResult<bool> {
    if page.compression != Compression::Lz4Raw
        || page.encoding() != Encoding::Plain
        || page.descriptor.max_rep_level > 0
        || row_count == 0
        || row_count > page.num_values()
        || !sliced_data_requires_decompression(page)
    {
        return Ok(false);
    }
    let physical_type = page.descriptor.primitive_type.physical_type;
    let Some(value_size) = stored_value_size(physical_type, column_type) else {
        return Ok(false);
    };
    let values_size = row_count * value_size;
    if values_size <= MAX_COPIED_SIZE {
        return Ok(false);
    }
    let has_levels = page.descriptor.max_def_level > 0;
    let is_v2 = matches!(&page.header, DataPageHeader::V2(_));
    if has_levels && is_v2 && page.header.null_count() != Some(0) {
        return Ok(false);
    }

    let (levels, block) = split_levels(page)?;
    let page_size = page.uncompressed_size - levels.len();
    let start = data.len();
    let mut lz4 = Lz4Stream::default();
    let mut levels_size = 0;
    data.reserve(values_size)?;
    if has_levels && !is_v2 {
        lz4.decode_append_at(block, data, start, page_size.min(MAX_LEVELS_SIZE))?;
        match levels_size_without_nulls(&data[start..], page.num_values()) {
            Some(size) => levels_size = size,
            None => {
                data.truncate(start);
                return Ok(false);
            }
        }
    }
    if page_size - levels_size < values_size {
        // The general decoder reports what is missing.
        data.truncate(start);
        return Ok(false);
    }

    let end = start + values_size;
    if levels_size > 0 {
        let head = levels_size + HISTORY_SIZE;
        let decoded = data.len() - start;
        lz4.decode_append_at(block, data, start, head - decoded)?;
        data.copy_within(start + levels_size.., start);
        data.truncate(start + HISTORY_SIZE);
    }
    let missing = end - data.len();
    if levels_size + values_size < page_size {
        return lz4
            .decode_append_at(block, data, start, missing)
            .map(|()| true);
    }
    lz4.decode_rest_at(block, data, start, missing)?;
    if !lz4.is_finished(block) {
        return Err(fmt_err!(
            Layout,
            "could not decompress LZ4_RAW page: its data is longer than the page header declares"
        ));
    }
    Ok(true)
}

/// The size of a value when a PLAIN page and the column buffer store the same bytes for it.
fn stored_value_size(physical_type: PhysicalType, column_type: ColumnType) -> Option<usize> {
    use ColumnTypeTag as Tag;
    match (physical_type, column_type.tag()) {
        (PhysicalType::Int32, Tag::Int | Tag::IPv4 | Tag::GeoInt | Tag::Decimal32)
        | (PhysicalType::Float, Tag::Float) => Some(4),
        (
            PhysicalType::Int64,
            Tag::Long | Tag::Date | Tag::Timestamp | Tag::GeoLong | Tag::Decimal64,
        )
        | (PhysicalType::Double, Tag::Double) => Some(8),
        _ => None,
    }
}

/// Returns the size of the definition levels at the start of a V1 page when they are a single run
/// that covers `row_count` rows and has no NULL.
fn levels_size_without_nulls(page: &[u8], row_count: usize) -> Option<usize> {
    let (length, levels) = page.split_first_chunk::<4>()?;
    let length = u32::from_le_bytes(*length) as usize;
    let levels = levels.get(..length)?;
    let mut header = 0u64;
    for (i, &byte) in levels.iter().enumerate() {
        header |= u64::from(byte & 0x7f) << (7 * i);
        if byte < 0x80 {
            let is_run = header & 1 == 0;
            let has_all_rows = (header >> 1) as usize >= row_count;
            return (is_run && has_all_rows && levels.get(i + 1..) == Some([1].as_slice()))
                .then_some(4 + length);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use parquet2::metadata::Descriptor;
    use parquet2::page::DataPageHeaderV1;
    use parquet2::schema::types::PrimitiveType;

    const ROWS: usize = 50_000;

    /// Decodes a V1 page of the longs 0, `step`, 2 * `step` and so on that has these definition
    /// levels. Its header declares `size_change` more bytes than the page has.
    fn decode(
        levels: &[u8],
        step: i64,
        rows: usize,
        size_change: isize,
    ) -> ParquetResult<Option<Vec<i64>>> {
        let mut page = (levels.len() as u32).to_le_bytes().to_vec();
        page.extend_from_slice(levels);
        for value in 0..rows as i64 {
            page.extend_from_slice(&(value * step).to_le_bytes());
        }
        let block = lz4::block::compress(&page, None, false).unwrap();
        let page = SlicedDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: ROWS as i32,
                encoding: Encoding::Plain.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            buffer: &block,
            compression: Compression::Lz4Raw,
            uncompressed_size: page.len().checked_add_signed(size_change).unwrap(),
            descriptor: Descriptor {
                primitive_type: PrimitiveType::from_physical("a".into(), PhysicalType::Int64),
                max_def_level: 1,
                max_rep_level: 0,
            },
        };
        let tas = TestAllocatorState::new();
        let mut data = AcVec::new_in(tas.allocator());
        data.extend_from_slice(b"before")?;
        let long = ColumnType::new(ColumnTypeTag::Long, 0);
        let is_decoded = decode_plain_page(&page, long, ROWS, &mut data)?;
        assert_eq!(&data[..6], b"before");
        if !is_decoded {
            assert_eq!(data.len(), 6);
            return Ok(None);
        }
        let (values, rest) = data[6..].as_chunks::<8>();
        assert!(rest.is_empty());
        Ok(Some(
            values
                .iter()
                .map(|&bytes| i64::from_le_bytes(bytes))
                .collect(),
        ))
    }

    /// A run of `row_count` rows that have a value.
    fn run(row_count: usize) -> Vec<u8> {
        let mut header = [0u8; 10];
        let size = parquet2::encoding::uleb128::encode((row_count as u64) << 1, &mut header);
        let mut levels = header[..size].to_vec();
        levels.push(1);
        levels
    }

    #[test]
    fn reads_a_page_without_nulls() {
        let expected: Vec<i64> = (0..ROWS as i64).map(|value| value * 3).collect();
        assert_eq!(
            decode(&run(ROWS), 3, ROWS, 0).unwrap().as_ref(),
            Some(&expected)
        );
        // A run may cover more rows than the page has.
        assert_eq!(decode(&run(ROWS + 7), 3, ROWS, 0).unwrap(), Some(expected));
    }

    #[test]
    fn leaves_other_levels_to_the_general_decoder() {
        // Too few rows, NULLs, a header without an end, no levels, and more than one run.
        for levels in [
            run(ROWS - 1),
            [&run(ROWS)[..3], &[0]].concat(),
            vec![0x80, 0x80],
            vec![],
            [run(ROWS), run(1)].concat(),
        ] {
            assert_eq!(decode(&levels, 3, ROWS, 0).unwrap(), None, "{levels:?}");
        }
        // The header declares fewer bytes than the values take.
        assert_eq!(decode(&run(ROWS), 3, ROWS, -1).unwrap(), None);
    }

    #[test]
    fn rejects_a_block_longer_than_its_page() {
        // Equal values give one match over the whole page, and others many sequences.
        for (step, message) in [
            (0, "its data is longer than the page header declares"),
            (3, "its data is corrupt"),
        ] {
            let error = decode(&run(ROWS), step, ROWS + 1_000, -8_000)
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{error}");
        }
    }
}
