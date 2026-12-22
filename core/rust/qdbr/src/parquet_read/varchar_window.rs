//! Decodes a large VARCHAR page a window of rows at a time.
//!
//! A `DELTA_LENGTH_BYTE_ARRAY` page stores the lengths of all its strings ahead of their bytes.
//! [`VarcharWindowStream`] decodes the lengths when it opens the page, and then decompresses the
//! bytes of each window into the same small buffer, so that a query reads the strings from the CPU
//! cache instead of spilling the whole decompressed page to DRAM. See `lz4_stream`.

use std::ops::Range;
use std::ptr;

use parquet2::compression::Compression;
use parquet2::deserialize::HybridEncoded;
use parquet2::encoding::Encoding;
use parquet2::metadata::Descriptor;
use parquet2::read::{SlicePageReader, SlicedDataPage, SlicedPage};

use crate::allocator::AcVec;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::decode::{
    decode_null_bitmap, sliced_data_requires_decompression, split_levels,
};
use crate::parquet_read::decoders::{decode_delta_pack, MiniblockIterator, PACK_SIZE};
use crate::parquet_read::lz4_stream::{Lz4Stream, HISTORY_SIZE};
use crate::parquet_read::page::{split_buffer, DataPage};
use crate::parquet_read::varchar_entries::{
    expand_lengths, not_enough_lengths, total_length, write_entries, write_entry, AUX_ENTRY_SIZE,
    LENGTHS_PADDING, NULL_LENGTH,
};
use crate::parquet_read::ColumnChunkBuffers;

const MAX_VARCHAR_LENGTH: u32 = (1 << 28) - 1; // 28 bits for length in header
/// The bytes `VarcharWindowStream::skip_rows` decodes at a time.
const SKIP_WINDOW_SIZE: usize = 4 * HISTORY_SIZE;

/// The only data page of a column chunk, which a [`VarcharWindowStream`] can decode.
pub(crate) struct WindowedPage<'a> {
    page: SlicedDataPage<'a>,
    /// The LZ4 block of the page in the column chunk.
    block: Range<usize>,
}

impl<'a> WindowedPage<'a> {
    /// Returns the page of the chunk when windows can decode it: a single LZ4_RAW page of
    /// DELTA_LENGTH_BYTE_ARRAY strings that holds all `num_values` rows. QuestDB writes the
    /// VARCHAR and STRING columns of a row group so.
    pub(crate) fn find(
        col_data: &'a [u8],
        compression: Compression,
        descriptor: Descriptor,
        num_values: i64,
    ) -> ParquetResult<Option<Self>> {
        if compression != Compression::Lz4Raw || descriptor.max_rep_level > 0 {
            return Ok(None);
        }
        let col_len = col_data.len();
        let mut reader = SlicePageReader::from_parts(
            col_data,
            0,
            col_len,
            compression,
            descriptor,
            num_values,
            col_len,
        )?;
        let Some(SlicedPage::Data(page)) = reader.next().transpose()? else {
            return Ok(None);
        };
        if page.encoding() != Encoding::DeltaLengthByteArray
            || i64::try_from(page.num_values()) != Ok(num_values)
            || !sliced_data_requires_decompression(&page)
        {
            return Ok(None);
        }
        let (levels, input) = split_levels(&page)?;
        let page_start = page.buffer.as_ptr() as usize - col_data.as_ptr() as usize;
        let block_start = page_start + levels.len();
        let block = block_start..block_start + input.len();
        Ok(Some(Self { page, block }))
    }

    pub(crate) fn uncompressed_size(&self) -> usize {
        self.page.uncompressed_size
    }
}

/// Decodes the rows of a page from first to last. The strings of the current window live in
/// `ColumnChunkBuffers::data_vec`, where the entries of `aux_vec` point.
pub(crate) struct VarcharWindowStream {
    lz4: Lz4Stream,
    block: Range<usize>,
    /// Bytes of the page after its levels that `lz4` has not decoded yet.
    bytes_left: usize,
    is_ascii: bool,
    /// The string length of each row, [`NULL_LENGTH`] for NULL.
    lengths: AcVec<i32>,
    /// The next row to decode.
    row: usize,
    /// Position of the string of `row` in `data_vec`, which may lie past its end.
    value_pos: usize,
}

impl VarcharWindowStream {
    /// Opens the page and decodes its string lengths. Leaves `bufs` with the start of the page.
    pub(crate) fn open(
        windowed_page: &WindowedPage<'_>,
        col_data: &[u8],
        is_ascii: bool,
        bufs: &mut ColumnChunkBuffers,
    ) -> ParquetResult<Self> {
        let WindowedPage { page, block } = windowed_page;
        let block_data = block_slice(col_data, block)?;
        let row_count = page.num_values();
        let (levels, _) = split_levels(page)?;
        let data = &mut bufs.data_vec;
        data.clear();
        data.extend_from_slice(levels)?;

        let mut lz4 = Lz4Stream::default();
        let mut lengths = AcVec::new_in(data.allocator().clone());
        lengths.reserve(row_count + LENGTHS_PADDING)?;
        // The levels and lengths seldom take more than 11 bits per row; decode more when they do.
        let mut prefix = (1024 + row_count + row_count / 2).max(levels.len());
        loop {
            prefix = prefix.min(page.uncompressed_size);
            lz4.decode_append(block_data, data, prefix - data.len())?;
            let data_page = DataPage {
                header: &page.header,
                descriptor: &page.descriptor,
                buffer: data,
            };
            let is_whole = prefix == page.uncompressed_size;
            match decode_lengths(&data_page, row_count, &mut lengths) {
                // A varint that the prefix cuts off reads as a smaller number, and leaves nothing
                // after the lengths.
                Ok(value_pos) if value_pos < prefix || is_whole => {
                    let value_size = page.uncompressed_size - value_pos;
                    if total_length(&lengths) > value_size {
                        return Err(fmt_err!(Layout, "string data extends beyond page boundary"));
                    }
                    return Ok(Self {
                        lz4,
                        block: block.clone(),
                        bytes_left: page.uncompressed_size - prefix,
                        is_ascii,
                        lengths,
                        row: 0,
                        value_pos,
                    });
                }
                Err(error) if is_whole => return Err(error),
                _ => prefix = prefix.saturating_mul(2),
            }
        }
    }

    /// The next row to decode.
    pub(crate) fn row(&self) -> usize {
        self.row
    }

    /// Appends the next `count` bytes of the page to `data`, and up to one LZ4 sequence more.
    fn decode_bytes(
        &mut self,
        col_data: &[u8],
        count: usize,
        data: &mut AcVec<u8>,
    ) -> ParquetResult<()> {
        // `open` checked that the page holds the bytes of all strings.
        if count == 0 || count > self.bytes_left {
            return Err(fmt_err!(Layout, "string data extends beyond page boundary"));
        }
        let block = block_slice(col_data, &self.block)?;
        self.bytes_left -= self
            .lz4
            .decode_append_ahead(block, data, count, self.bytes_left)?;
        if self.bytes_left == 0 && !self.lz4.is_finished(block) {
            return Err(fmt_err!(
                Layout,
                "could not decompress LZ4_RAW page: its data is longer than the page header declares"
            ));
        }
        Ok(())
    }

    /// Decodes the rows from the current one up to `row_hi` into `bufs`, over the rows of the
    /// window before. `col_data` is the column chunk that `open` took.
    pub(crate) fn decode_rows(
        &mut self,
        col_data: &[u8],
        row_hi: usize,
        bufs: &mut ColumnChunkBuffers,
    ) -> ParquetResult<()> {
        let lengths = self.lengths.get(self.row..row_hi).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "row window [{}, {}) exceeds the {} rows of the page",
                self.row,
                row_hi,
                self.lengths.len()
            )
        })?;
        let size = total_length(lengths);

        let data = &mut bufs.data_vec;
        if self.value_pos + size > data.len() {
            self.drop_read_bytes(data);
            let missing = self.value_pos + size - data.len();
            self.decode_bytes(col_data, missing, data)?;
        }

        let lengths = &self.lengths[self.row..row_hi];
        let aux = &mut bufs.aux_vec;
        aux.clear();
        aux.reserve(lengths.len() * AUX_ENTRY_SIZE)?;
        // SAFETY: the strings of the window lie in `data`, and `aux` has room for the entries.
        unsafe {
            let value = data.as_ptr().add(self.value_pos);
            write_entries(aux.as_mut_ptr(), lengths, ascii_flag(self.is_ascii), value);
            aux.set_len(lengths.len() * AUX_ENTRY_SIZE);
        }
        self.value_pos += size;
        self.row = row_hi;
        Ok(())
    }

    /// Drops the bytes before `value_pos` from `data`, except for the history of the LZ4 stream.
    fn drop_read_bytes(&mut self, data: &mut AcVec<u8>) {
        let keep_from = self.value_pos.min(data.len().saturating_sub(HISTORY_SIZE));
        let kept = data.len() - keep_from;
        data.copy_within(keep_from.., 0);
        data.truncate(kept);
        self.value_pos -= keep_from;
    }

    /// Makes the next `size` bytes of strings available at `value_pos`. Decodes the page a step at
    /// a time up to there, also when `value_pos` lies past the bytes in `data`.
    fn fill(&mut self, col_data: &[u8], size: usize, data: &mut AcVec<u8>) -> ParquetResult<()> {
        while self.value_pos + size > data.len() {
            self.drop_read_bytes(data);
            let step = SKIP_WINDOW_SIZE.max(size).min(self.bytes_left);
            self.decode_bytes(col_data, step, data)?;
        }
        Ok(())
    }

    /// Moves to `row`, a small window at a time.
    pub(crate) fn skip_rows(
        &mut self,
        col_data: &[u8],
        row: usize,
        bufs: &mut ColumnChunkBuffers,
    ) -> ParquetResult<()> {
        while self.row < row {
            let mut row_hi = self.row;
            let mut size = 0usize;
            while row_hi < row && size < SKIP_WINDOW_SIZE {
                size += self.lengths.get(row_hi).copied().unwrap_or(0).max(0) as usize;
                row_hi += 1;
            }
            self.decode_rows(col_data, row_hi, bufs)?;
        }
        Ok(())
    }
}

/// Where [`decode_filtered_rows`] puts the entries of the rows that pass the filter.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowLayout {
    /// Next to each other.
    Adjacent,
    /// At their rows among the entries of all rows, of which the others are NULL.
    NullGaps,
    /// At their rows among the entries of all rows, of which the others stay unwritten.
    UndefinedGaps,
}

/// Decodes the rows of a page that pass a filter and copies their strings out of it. Only a small
/// part of the page is in memory at a time, and the rows after the last one of the filter are not
/// decompressed at all.
///
/// `rows_filter` holds ascending rows relative to `row_lo`. Returns the number of entries.
#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_filtered_rows(
    windowed_page: &WindowedPage<'_>,
    col_data: &[u8],
    is_ascii: bool,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    row_layout: RowLayout,
    bufs: &mut ColumnChunkBuffers,
) -> ParquetResult<usize> {
    let mut stream = VarcharWindowStream::open(windowed_page, col_data, is_ascii, bufs)?;
    let row_hi = row_hi.min(stream.lengths.len());
    let mut size = 0usize;
    let mut next_row = row_lo;
    for &filter_row in rows_filter {
        let row = usize::try_from(filter_row)
            .unwrap_or(usize::MAX)
            .saturating_add(row_lo);
        if row < next_row || row >= row_hi {
            return Err(fmt_err!(
                InvalidLayout,
                "filter row {} is out of order or out of the rows [{}, {})",
                filter_row,
                row_lo,
                row_hi
            ));
        }
        size += stream.lengths[row].max(0) as usize;
        next_row = row + 1;
    }

    let keeps_positions = row_layout != RowLayout::Adjacent;
    let entry_count = if keeps_positions {
        row_hi.saturating_sub(row_lo)
    } else {
        rows_filter.len()
    };
    bufs.aux_vec.clear();
    bufs.aux_vec.reserve(entry_count * AUX_ENTRY_SIZE)?;
    if row_layout == RowLayout::NullGaps {
        let entries = bufs.aux_vec.as_mut_ptr().cast::<[u64; 2]>();
        for i in 0..entry_count {
            // SAFETY: `aux_vec` has room for `entry_count` entries.
            unsafe { write_entry(entries.add(i).cast(), NULL_LENGTH, 0, ptr::null()) };
        }
    }
    let mut strings = bufs.allocate_page_buffer(size)?;
    let mut copy_rows = || -> ParquetResult<()> {
        for (i, &filter_row) in rows_filter.iter().enumerate() {
            let row = row_lo + filter_row as usize;
            for &length in &stream.lengths[stream.row..row] {
                stream.value_pos += length.max(0) as usize;
            }
            stream.row = row + 1;
            let length = stream.lengths[row];
            let size = length.max(0) as usize;
            stream.fill(col_data, size, &mut bufs.data_vec)?;
            let at = strings.len();
            let entry = if keeps_positions { row - row_lo } else { i };
            // SAFETY: `strings` has room for the strings of all filter rows, summed above, `fill`
            // decoded `size` bytes at `value_pos`, and `aux_vec` has room for `entry_count` entries.
            unsafe {
                let string = strings.as_mut_ptr().add(at);
                let value = bufs.data_vec.as_ptr().add(stream.value_pos);
                ptr::copy_nonoverlapping(value, string, size);
                strings.set_len(at + size);
                let entry = bufs.aux_vec.as_mut_ptr().add(entry * AUX_ENTRY_SIZE);
                write_entry(entry.cast(), length, ascii_flag(is_ascii), string);
            }
            stream.value_pos += size;
        }
        Ok(())
    };
    let result = copy_rows();
    bufs.page_buffers.push(strings);
    result?;
    // SAFETY: the capacity is reserved. No reader reads the entries of `UndefinedGaps` that stay
    // uninitialized: they belong to rows that do not pass the filter.
    unsafe { bufs.aux_vec.set_len(entry_count * AUX_ENTRY_SIZE) };
    bufs.refresh_ptrs()?;
    Ok(entry_count)
}

fn ascii_flag(is_ascii: bool) -> u32 {
    if is_ascii {
        2
    } else {
        0
    }
}

fn block_slice<'a>(col_data: &'a [u8], block: &Range<usize>) -> ParquetResult<&'a [u8]> {
    col_data
        .get(block.clone())
        .ok_or_else(|| fmt_err!(InvalidLayout, "LZ4_RAW page exceeds its column chunk"))
}

/// Decodes the string length of each row of `page` into `lengths` and returns the position of the
/// first string in the page. Fails when `page` holds only a part of the levels and lengths.
fn decode_lengths(
    page: &DataPage<'_>,
    row_count: usize,
    lengths: &mut AcVec<i32>,
) -> ParquetResult<usize> {
    let values = split_buffer(page)?.2;
    let (iterator, first_length) = MiniblockIterator::<i32>::try_new(values)?;
    let end = iterator.get_end_pointer()?;
    let value_pos = end as usize - page.buffer.as_ptr() as usize;

    // The lengths of the strings go to the end of the list and move to their rows from there.
    lengths.clear();
    lengths.resize(row_count + LENGTHS_PADDING, 0)?;
    let string_count = iterator.value_count().min(row_count);
    let first = row_count - string_count;
    decode_string_lengths(iterator, first_length, &mut lengths[first..row_count])?;

    if let Some(runs) = decode_null_bitmap(page, row_count)? {
        let mut row = 0;
        let mut next = first;
        for run in runs {
            match run? {
                HybridEncoded::Bitmap(bits, count) => {
                    let count = count.min(row_count - row);
                    next = expand_lengths(lengths, row, next, bits, count)?;
                    row += count;
                }
                HybridEncoded::Repeated(is_set, count) => {
                    let count = count.min(row_count - row);
                    if is_set {
                        if count > row_count - next {
                            return Err(not_enough_lengths());
                        }
                        lengths.copy_within(next..next + count, row);
                        next += count;
                    } else {
                        lengths[row..row + count].fill(NULL_LENGTH);
                    }
                    row += count;
                }
            }
        }
        if row < row_count || next < row_count {
            // With strings left over, the NULLs above may have overwritten unread lengths.
            return Err(fmt_err!(
                Layout,
                "definition levels cover {} of {} rows and {} of {} strings",
                row,
                row_count,
                next - first,
                string_count
            ));
        }
    } else if string_count < row_count {
        return Err(not_enough_lengths());
    }
    lengths.truncate(row_count);
    Ok(value_pos)
}

/// Decodes DELTA_BINARY_PACKED string lengths, as many as `lengths` takes.
fn decode_string_lengths(
    mut iterator: MiniblockIterator<'_, i32>,
    first_length: i32,
    lengths: &mut [i32],
) -> ParquetResult<()> {
    let Some((first, rest)) = lengths.split_first_mut() else {
        return Ok(());
    };
    let mut length = first_length;
    *first = length;
    let packs_per_miniblock = iterator.miniblock_size / PACK_SIZE;
    let mut packs = rest.chunks_mut(PACK_SIZE);
    'miniblocks: while packs.len() > 0 {
        let miniblock = iterator.next_miniblock()?.ok_or_else(not_enough_lengths)?;
        let min_delta = iterator.min_delta;
        let num_bits = miniblock.num_bits as usize;
        // decode_delta_pack panics on a wider field, which only a corrupt page has.
        if num_bits > 32 {
            return Err(fmt_err!(
                Layout,
                "DELTA_LENGTH_BYTE_ARRAY bit width {} exceeds 32-bit length width",
                num_bits
            ));
        }
        let pack_size = PACK_SIZE * num_bits / 8;
        for i in 0..packs_per_miniblock {
            let Some(pack) = packs.next() else {
                break 'miniblocks;
            };
            let data = miniblock
                .data
                .get(i * pack_size..)
                .filter(|data| data.len() >= pack_size)
                .ok_or_else(|| {
                    fmt_err!(
                        Layout,
                        "DELTA_LENGTH_BYTE_ARRAY pack exceeds miniblock size"
                    )
                })?;
            if pack.len() == PACK_SIZE {
                // SAFETY: `pack` has room for a pack.
                length = unsafe {
                    decode_delta_pack(data, num_bits, min_delta, length, pack.as_mut_ptr())
                };
            } else {
                let mut values = [0; PACK_SIZE];
                // SAFETY: `values` has room for a pack.
                unsafe {
                    decode_delta_pack(data, num_bits, min_delta, length, values.as_mut_ptr())
                };
                pack.copy_from_slice(&values[..pack.len()]);
            }
        }
    }
    // All bits that any length has. The longest valid length has every bit that a valid one can.
    // This is a pass of its own, because a vector load of lengths that the CPU has just stored one
    // by one has to wait until they reach the cache.
    let mut bits = 0;
    for &length in lengths.iter() {
        bits |= length as u32;
    }
    if bits > MAX_VARCHAR_LENGTH {
        // A negative length counts as more than any valid one.
        let longest = lengths.iter().map(|&length| length as u32).max();
        return Err(fmt_err!(
            Layout,
            "invalid string length in DELTA_LENGTH_BYTE_ARRAY page: {}",
            longest.unwrap_or(0) as i32
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use parquet2::encoding::delta_length_byte_array;
    use parquet2::encoding::hybrid_rle::encode_bool;
    use parquet2::encoding::uleb128;
    use parquet2::page::{DataPageHeader, DataPageHeaderV1};
    use parquet2::schema::types::{PhysicalType, PrimitiveType};

    /// A piece of the definition levels: a run of equal ones, or a bitmap.
    enum Levels {
        Run(bool, usize),
        Bitmap(Vec<bool>),
    }

    use Levels::{Bitmap, Run};

    /// A V1 page with these definition levels, or without any, and these strings.
    fn encode_page<S: AsRef<[u8]>>(levels: Option<&[Levels]>, strings: &[S]) -> Vec<u8> {
        let mut page = Vec::new();
        if let Some(levels) = levels {
            let mut encoded = Vec::new();
            for piece in levels {
                match piece {
                    Run(is_set, count) => {
                        let mut header = [0u8; 10];
                        let size = uleb128::encode((*count as u64) << 1, &mut header);
                        encoded.extend_from_slice(&header[..size]);
                        encoded.push(*is_set as u8);
                    }
                    Bitmap(bits) => {
                        encode_bool(&mut encoded, bits.iter().copied(), bits.len()).unwrap()
                    }
                }
            }
            page.extend((encoded.len() as u32).to_le_bytes());
            page.extend(encoded);
        }
        delta_length_byte_array::encode(strings.iter(), &mut page);
        page
    }

    fn page_header(row_count: usize) -> DataPageHeader {
        DataPageHeader::V1(DataPageHeaderV1 {
            num_values: row_count as i32,
            encoding: Encoding::DeltaLengthByteArray.into(),
            definition_level_encoding: Encoding::Rle.into(),
            repetition_level_encoding: Encoding::Rle.into(),
            statistics: None,
        })
    }

    fn descriptor(max_def_level: i16) -> Descriptor {
        Descriptor {
            primitive_type: PrimitiveType::from_physical("a".into(), PhysicalType::ByteArray),
            max_def_level,
            max_rep_level: 0,
        }
    }

    /// Decodes the lengths of a page with these levels, which declares `row_count` rows and holds
    /// `string_count` strings of 0, 1, 2 and so on bytes.
    fn lengths_of(
        levels: &[Levels],
        row_count: usize,
        string_count: usize,
    ) -> ParquetResult<Vec<i32>> {
        let strings: Vec<Vec<u8>> = (0..string_count).map(|i| vec![b'a'; i]).collect();
        let buffer = encode_page(Some(levels), &strings);
        let page = DataPage {
            header: &page_header(row_count),
            descriptor: &descriptor(1),
            buffer: &buffer,
        };
        let tas = TestAllocatorState::new();
        let mut lengths = AcVec::new_in(tas.allocator());
        let value_pos = decode_lengths(&page, row_count, &mut lengths)?;
        assert_eq!(buffer.len() - value_pos, (0..string_count).sum::<usize>());
        Ok(lengths.to_vec())
    }

    /// Decodes all rows of a page and returns their strings. The header of the page declares
    /// `size_change` more bytes than the page has.
    fn decode_strings<S: AsRef<[u8]>>(
        levels: Option<&[Levels]>,
        row_count: usize,
        strings: &[S],
        size_change: isize,
    ) -> ParquetResult<Vec<Option<Vec<u8>>>> {
        let page = encode_page(levels, strings);
        let block = lz4::block::compress(&page, None, false).unwrap();
        let windowed_page = WindowedPage {
            page: SlicedDataPage {
                header: page_header(row_count),
                buffer: &block,
                compression: Compression::Lz4Raw,
                uncompressed_size: page.len().checked_add_signed(size_change).unwrap(),
                descriptor: descriptor(levels.is_some() as i16),
            },
            block: 0..block.len(),
        };
        let tas = TestAllocatorState::new();
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let mut stream = VarcharWindowStream::open(&windowed_page, &block, true, &mut bufs)?;
        assert!(stream
            .decode_rows(&block, row_count + 1, &mut bufs)
            .is_err());
        stream.decode_rows(&block, row_count, &mut bufs)?;
        let entries = bufs.aux_vec.as_chunks::<16>().0;
        assert_eq!(entries.len(), row_count);
        Ok(entries
            .iter()
            .map(|entry| {
                let entry = u128::from_le_bytes(*entry);
                let size = (entry as u32 >> 4) as usize;
                // SAFETY: the entry of a row that is not NULL points at its string.
                (entry & 4 == 0).then(|| unsafe {
                    std::slice::from_raw_parts((entry >> 64) as u64 as *const u8, size).to_vec()
                })
            })
            .collect())
    }

    #[test]
    fn a_length_across_the_first_bytes_of_the_page_is_read_whole() {
        // The levels take 2 bytes per row, more than `open` expects, so that for some of the row
        // counts the bytes it decodes first end inside the only length.
        let string: Vec<u8> = (0..300_000u32).flat_map(|i| i.to_le_bytes()).collect();
        for row_count in 1_990..2_060 {
            let mut levels: Vec<Levels> = (1..row_count).map(|_| Run(false, 1)).collect();
            levels.push(Run(true, 1));
            let rows = decode_strings(Some(&levels), row_count, &[&string], 0).unwrap();
            assert!(rows[..row_count - 1].iter().all(Option::is_none));
            assert!(
                rows[row_count - 1].as_ref() == Some(&string),
                "{row_count} rows"
            );
        }
    }

    #[test]
    fn strings_must_fit_the_page() {
        let text =
            "a string that is long enough to stay behind the first bytes of the page".repeat(200);
        let strings = [text.as_str(), "b", "", text.as_str()];
        let rows = decode_strings(None, 4, &strings, 0).unwrap();
        assert_eq!(rows, strings.map(|string| Some(string.into())));
        let error = decode_strings(None, 4, &strings, -1)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("string data extends beyond page boundary"),
            "{error}"
        );
    }

    #[test]
    fn lengths_move_to_their_rows_for_runs_and_bitmaps() {
        // QuestDB writes bitmaps, and other writers mix both.
        let bits = |count: usize| (0..count).map(|i| i % 3 != 1).collect::<Vec<_>>();
        let cases: [&[Levels]; 6] = [
            &[Run(true, 100)],
            &[Run(false, 100)],
            &[Run(false, 40), Run(true, 60)],
            &[Run(true, 60), Run(false, 40)],
            &[
                Run(true, 9),
                Bitmap(bits(64)),
                Run(false, 200),
                Run(true, 77),
            ],
            &[
                Bitmap(bits(8)),
                Run(false, 1),
                Run(true, 1),
                Bitmap(bits(16)),
            ],
        ];
        for (i, levels) in cases.into_iter().enumerate() {
            let mut is_set = Vec::new();
            for piece in levels {
                match piece {
                    Run(value, count) => is_set.extend(vec![*value; *count]),
                    Bitmap(bits) => is_set.extend(bits),
                }
            }
            let mut next = 0;
            let expected: Vec<i32> = is_set
                .iter()
                .map(|&is_set| {
                    next += is_set as i32;
                    if is_set {
                        next - 1
                    } else {
                        NULL_LENGTH
                    }
                })
                .collect();
            let lengths = lengths_of(levels, is_set.len(), next as usize).unwrap();
            assert_eq!(lengths, expected, "case {i}");
        }
    }

    #[test]
    fn levels_must_match_the_strings() {
        let error = |levels: &[Levels], row_count, string_count| {
            lengths_of(levels, row_count, string_count)
                .unwrap_err()
                .to_string()
        };
        // More rows than strings.
        let not_enough = "not enough values to iterate";
        assert!(error(&[Run(true, 100)], 100, 99).contains(not_enough));
        assert!(error(&[Bitmap(vec![true; 96])], 96, 95).contains(not_enough));
        // Fewer rows with a string than strings.
        assert_eq!(
            error(&[Run(true, 50), Run(false, 50)], 100, 60),
            "definition levels cover 100 of 100 rows and 50 of 60 strings"
        );
        // Levels for a part of the rows.
        assert_eq!(
            error(&[Run(true, 50)], 100, 50),
            "definition levels cover 50 of 100 rows and 50 of 50 strings"
        );
    }
}
