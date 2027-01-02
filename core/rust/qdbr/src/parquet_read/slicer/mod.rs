pub mod rle;

#[cfg(test)]
mod tests;

use crate::allocator::{AcVec, AllocFailure};
use crate::kernel::simd::Tier;
use crate::parquet::error::{fmt_err, ParquetError, ParquetResult};
use crate::parquet_read::column_sink::rows::SPILL_MARKER;
use crate::parquet_read::column_sink::Pushable;
use crate::parquet_read::decode::make_room;
use crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier;
use crate::parquet_read::decoders::{
    decode_i32_chunk, DeltaLengthValues, DeltaPacks, MiniblockIterator, PACK,
};
use crate::parquet_read::page::{DeltaBytesResume, ValuePosition};
use crate::parquet_read::ColumnChunkBuffers;
use crate::parquet_write::varchar::{
    HEADER_FLAGS_WIDTH, HEADER_FLAG_ASCII, HEADER_FLAG_INLINED, LENGTH_LIMIT_BYTES,
    SLICE_NULL_HEADER,
};

use std::cell::RefCell;
use std::mem::size_of;
use std::ptr;

/// Trait for types that can receive bytes (used by DataPageSlicer)
pub trait ByteSink {
    fn extend_from_slice(&mut self, data: &[u8]) -> ParquetResult<()>;
    fn extend_from_slice_safe(&mut self, data: &[u8]) -> ParquetResult<()>;
}

pub trait Converter<const N: usize> {
    fn convert<S: ByteSink>(input: &[u8], output: &mut S) -> ParquetResult<()>;
}

impl ByteSink for AcVec<u8> {
    #[inline(always)]
    fn extend_from_slice(&mut self, data: &[u8]) -> ParquetResult<()> {
        // SAFETY: Caller ensures capacity via reserve()
        unsafe {
            let len = self.len();
            ptr::copy_nonoverlapping(data.as_ptr(), self.as_mut_ptr().add(len), data.len());
            self.set_len(len + data.len());
        }
        Ok(())
    }

    #[inline]
    fn extend_from_slice_safe(&mut self, data: &[u8]) -> ParquetResult<()> {
        AcVec::extend_from_slice(self, data).map_err(|_| {
            fmt_err!(
                OutOfMemory(Some(AllocFailure::OutOfMemory {
                    requested_size: data.len()
                })),
                "AcVec capacity overflow"
            )
        })
    }
}

impl ByteSink for Vec<u8> {
    #[inline]
    fn extend_from_slice(&mut self, data: &[u8]) -> ParquetResult<()> {
        // SAFETY: Caller ensures capacity via reserve()
        unsafe {
            let len = self.len();
            ptr::copy_nonoverlapping(data.as_ptr(), self.as_mut_ptr().add(len), data.len());
            self.set_len(len + data.len());
        }
        Ok(())
    }

    #[inline]
    fn extend_from_slice_safe(&mut self, data: &[u8]) -> ParquetResult<()> {
        Vec::extend_from_slice(self, data);
        Ok(())
    }
}

pub trait DataPageSlicer {
    fn next(&mut self) -> ParquetResult<&[u8]>;
    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()>;
    /// Only called by fixed-size column decoders.
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()>;
    /// Returns a contiguous chunk of `count` fixed-size values if available.
    /// Implementations that cannot provide borrowed contiguous slices return `None`.
    fn next_raw_slice(&mut self, _count: usize) -> Option<&[u8]> {
        None
    }
    fn skip(&mut self, count: usize) -> ParquetResult<()>;
    fn count(&self) -> usize;
    /// How many bytes the values have that are left, about.
    fn data_size(&mut self) -> ParquetResult<usize>;

    /// Estimated byte size for `value_rows` values drawn from `page_rows` remaining rows.
    /// Scales whole-page slicers proportionally so filtered decodes do not over-reserve.
    fn data_size_for(&mut self, value_rows: usize, page_rows: usize) -> ParquetResult<usize> {
        let full = self.data_size()?;
        if page_rows > 0 && value_rows < page_rows {
            Ok(((full as u128 * value_rows as u128).div_ceil(page_rows as u128)) as usize)
        } else {
            Ok(full)
        }
    }

    /// Returns the unread tail of the buffer starting at the next value, together with the byte
    /// length of that value (`len <= tail.len()`). Callers may read up to `tail.len()` bytes
    /// starting at `tail.as_ptr()` for SIMD fast paths without violating slice provenance.
    #[inline(always)]
    fn next_tail(&mut self) -> ParquetResult<(&[u8], usize)> {
        let value = self.next()?;
        Ok((value, value.len()))
    }

    /// See `Pushable::position`.
    fn position(&self, _read: usize) -> ValuePosition {
        ValuePosition::default()
    }

    /// See `Pushable::resume`.
    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.skip(at.values)
    }
}

pub struct DataPageFixedSlicer<'a, const N: usize> {
    data: &'a [u8],
    pos: usize,
    sliced_row_count: usize,
}

impl<const N: usize> DataPageSlicer for DataPageFixedSlicer<'_, N> {
    #[inline]
    fn next(&mut self) -> ParquetResult<&[u8]> {
        // Bounds-check the slice: a foreign or corrupt page whose element count
        // (driven by the definition/repetition levels) exceeds the values buffer
        // must not index out of bounds and panic, aborting the JVM across JNI.
        let res = self
            .data
            .get(self.pos..self.pos + N)
            .ok_or_else(|| fmt_err!(Layout, "fixed value exceeds values buffer"))?;
        self.pos += N;
        Ok(res)
    }

    #[inline]
    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        let res = self
            .data
            .get(self.pos..self.pos + N)
            .ok_or_else(|| fmt_err!(Layout, "fixed value exceeds values buffer"))?;
        self.pos += N;
        dest.extend_from_slice(res)
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        let len = N * count;
        let res = self
            .data
            .get(self.pos..self.pos + len)
            .ok_or_else(|| fmt_err!(Layout, "fixed value slice exceeds values buffer"))?;
        self.pos += len;
        dest.extend_from_slice(res)
    }

    #[inline]
    fn next_raw_slice(&mut self, count: usize) -> Option<&[u8]> {
        let len = N * count;
        // Returns None (the trait's "cannot provide a borrowed slice" signal)
        // rather than indexing out of bounds and panicking on a foreign/corrupt
        // page.
        let res = self.data.get(self.pos..self.pos + len)?;
        self.pos += len;
        Some(res)
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        let bytes = N.saturating_mul(count);
        if bytes > self.data.len() - self.pos {
            return Err(fmt_err!(Layout, "fixed value skip exceeds values buffer"));
        }
        self.pos += bytes;
        Ok(())
    }

    fn count(&self) -> usize {
        self.sliced_row_count
    }

    fn data_size(&mut self) -> ParquetResult<usize> {
        Ok(self.sliced_row_count * N)
    }

    fn data_size_for(&mut self, value_rows: usize, _page_rows: usize) -> ParquetResult<usize> {
        Ok(value_rows * N)
    }
}

impl<'a, const N: usize> DataPageFixedSlicer<'a, N> {
    pub fn new(data: &'a [u8], row_count: usize) -> Self {
        Self { data, pos: 0, sliced_row_count: row_count }
    }
}

#[cfg(test)]
#[inline]
fn checked_len(value: i64) -> ParquetResult<i32> {
    let len = i32::try_from(value).map_err(|_| fmt_err!(Layout, "delta length out of range"))?;
    if len < 0 {
        return Err(fmt_err!(Layout, "negative delta length"));
    }
    Ok(len)
}

#[cfg(test)]
fn collect_checked_lengths<E>(
    iter: impl Iterator<Item = Result<i64, E>>,
    limit: usize,
    what: &'static str,
) -> ParquetResult<Vec<i32>> {
    let mut lengths: Vec<i32> = Vec::new();
    lengths.try_reserve_exact(limit).map_err(|_| {
        fmt_err!(
            OutOfMemory(None),
            "cannot allocate {limit} delta {what} values"
        )
    })?;
    for value in iter.take(limit) {
        let value = value.map_err(|_| fmt_err!(Layout, "not enough {what} values to iterate"))?;
        lengths.push(checked_len(value)?);
    }
    Ok(lengths)
}

/// The values of a DELTA_LENGTH_BYTE_ARRAY page, see [`DeltaLengthValues`].
pub struct DeltaLengthArraySlicer<'a> {
    values: DeltaLengthValues<'a, { i32::MAX as u32 }>,
    sliced_row_count: usize,
}

impl DataPageSlicer for DeltaLengthArraySlicer<'_> {
    #[inline(always)]
    fn next(&mut self) -> ParquetResult<&[u8]> {
        self.values.next()
    }

    #[inline]
    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        dest.extend_from_slice(self.values.next()?)
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        for _ in 0..count {
            self.next_into(dest)?;
        }
        Ok(())
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.values.skip(count)
    }

    fn count(&self) -> usize {
        self.sliced_row_count
    }

    fn data_size(&mut self) -> ParquetResult<usize> {
        self.values.data_size()
    }

    #[inline(always)]
    fn next_tail(&mut self) -> ParquetResult<(&[u8], usize)> {
        self.values.next_tail()
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.values.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.values.resume(at)
    }
}

impl<'a> DeltaLengthArraySlicer<'a> {
    pub fn try_new(data: &'a [u8], sliced_row_count: usize) -> ParquetResult<Self> {
        let values = DeltaLengthValues::try_new(data, Tier::detect())?;
        Ok(Self { values, sliced_row_count })
    }
}

/// Streaming 32-value SIMD decoder for one `DELTA_BINARY_PACKED` non-negative length stream
/// (`prefix` or `suffix` of `DELTA_BYTE_ARRAY`), supporting O(1) pack-aligned window resume.
struct DeltaLenStream<'a> {
    packs: Option<DeltaPacks<'a, u32>>,
    tier: Tier,
    buf: [u32; PACK],
    index: usize,
    valid: usize,
    /// Real values remaining in `packs` behind the current `buf`.
    left: usize,
    /// Total values up to the end of the currently loaded pack (always `1 + 32*k` while `left > 0`).
    pack_end_values: usize,
}

impl<'a> DeltaLenStream<'a> {
    fn empty(tier: Tier) -> Self {
        Self {
            packs: None,
            tier,
            buf: [0; PACK],
            index: PACK,
            valid: PACK,
            left: 0,
            pack_end_values: 0,
        }
    }

    fn try_new(data: &'a [u8], tier: Tier) -> ParquetResult<Self> {
        let (miniblocks, first_len): (MiniblockIterator<u32>, _) =
            MiniblockIterator::try_new(data)?;
        let mut buf = [0u32; PACK];
        let (index, valid, left, pack_end_values) = if miniblocks.has_values {
            if first_len > i32::MAX as u32 {
                return Err(fmt_err!(Layout, "negative delta length"));
            }
            buf[PACK - 1] = first_len;
            (PACK - 1, PACK, miniblocks.value_count() - 1, 1)
        } else {
            (PACK, PACK, 0, 0)
        };
        Ok(Self {
            packs: Some(DeltaPacks::new(miniblocks)),
            tier,
            buf,
            index,
            valid,
            left,
            pack_end_values,
        })
    }

    fn end_offset(&self) -> ParquetResult<usize> {
        match self.packs.as_ref() {
            Some(packs) => packs.end_offset_validated(),
            None => Ok(0),
        }
    }

    /// Ensures at least one length is available in `self.buf[self.index..self.valid]`,
    /// returning the available slice length (`0` when exhausted).
    #[inline]
    fn ensure_pack(&mut self) -> ParquetResult<usize> {
        if self.index < self.valid {
            return Ok(self.valid - self.index);
        }
        if self.left == 0 {
            return Ok(0);
        }
        let Some(packs) = self.packs.as_mut() else {
            return Ok(0);
        };
        let prev_last = self.buf[PACK - 1];
        let (data, num_bits, min_delta, _) = packs.next_miniblock_chunk(1)?;
        // SAFETY: `self.buf` holds `PACK` `u32` elements (identical layout to `i32`).
        unsafe {
            decode_i32_chunk(
                self.tier,
                data,
                num_bits,
                min_delta as i32,
                prev_last as i32,
                1,
                self.buf.as_mut_ptr().cast::<i32>(),
            );
        }
        let count = self.left.min(PACK);
        let mut bits = 0u32;
        for &len in &self.buf[..count] {
            bits |= len;
        }
        if bits > i32::MAX as u32 {
            return Err(fmt_err!(Layout, "negative delta length"));
        }
        self.left -= count;
        self.index = 0;
        self.valid = count;
        self.pack_end_values += count;
        Ok(count)
    }

    #[inline(always)]
    fn next_len(&mut self, what: &'static str) -> ParquetResult<usize> {
        if self.index == self.valid && self.ensure_pack()? == 0 {
            return Err(fmt_err!(Layout, "not enough {what} values to iterate"));
        }
        let len = self.buf[self.index] as usize;
        self.index += 1;
        Ok(len)
    }

    fn save_position(&self) -> ValuePosition {
        if self.left == 0 {
            ValuePosition::default()
        } else {
            let offset = self.packs.as_ref().map_or(0, DeltaPacks::next_block_offset);
            ValuePosition {
                values: self.pack_end_values,
                offset,
                last: self.buf[PACK - 1] as i64,
                bytes: self.left,
            }
        }
    }

    fn resume_from(
        &mut self,
        pos: ValuePosition,
        saved_pack: [u32; PACK],
        pack_index: usize,
        pack_valid: usize,
    ) -> ParquetResult<()> {
        self.buf = saved_pack;
        self.index = pack_index;
        self.valid = pack_valid;
        if pos.values > 0 {
            let packs = self
                .packs
                .as_mut()
                .ok_or_else(|| fmt_err!(Layout, "cannot resume empty delta length stream"))?;
            packs.resume(pos.values, pos.offset)?;
            self.left = pos.bytes;
            self.pack_end_values = pos.values;
        } else {
            self.left = 0;
        }
        Ok(())
    }
}

/// Shared `DELTA_BYTE_ARRAY` length-stream pair with optional O(1) window resume.
struct DeltaByteStreams<'a> {
    prefix: DeltaLenStream<'a>,
    suffix: DeltaLenStream<'a>,
    data: &'a [u8],
    suffix_stream_offset: usize,
    data_offset: usize,
    is_data_located: bool,
    resume_cell: Option<&'a RefCell<Option<Box<DeltaBytesResume>>>>,
}

impl<'a> DeltaByteStreams<'a> {
    fn try_new(
        data: &'a [u8],
        resume_cell: Option<&'a RefCell<Option<Box<DeltaBytesResume>>>>,
        eager_validate: bool,
    ) -> ParquetResult<Self> {
        let tier = Tier::detect();
        if data.is_empty() {
            return Ok(Self {
                prefix: DeltaLenStream::empty(tier),
                suffix: DeltaLenStream::empty(tier),
                data,
                suffix_stream_offset: 0,
                data_offset: 0,
                is_data_located: true,
                resume_cell,
            });
        }
        let cached_suffix_offset = resume_cell
            .and_then(|cell| cell.borrow().as_ref().map(|r| r.suffix_stream_offset))
            .filter(|&off| off > 0 && off <= data.len());

        let prefix = DeltaLenStream::try_new(data, tier)?;
        let (suffix_stream_offset, suffix, data_offset, is_data_located) =
            if let Some(suffix_off) = cached_suffix_offset {
                let suffix = DeltaLenStream::try_new(&data[suffix_off..], tier)?;
                (suffix_off, suffix, 0, false)
            } else {
                let suffix_off = prefix.end_offset()?;
                let suffix_buf = data
                    .get(suffix_off..)
                    .ok_or_else(|| fmt_err!(Layout, "delta byte array suffix out of bounds"))?;
                if suffix_buf.is_empty() {
                    return Err(fmt_err!(Layout, "empty delta byte array suffix stream"));
                }
                let suffix = DeltaLenStream::try_new(suffix_buf, tier)?;
                let data_off = if eager_validate {
                    let suffix_len = suffix.end_offset()?;
                    suffix_off
                        .checked_add(suffix_len)
                        .ok_or_else(|| fmt_err!(Layout, "delta byte array data offset overflow"))?
                } else {
                    0
                };
                (suffix_off, suffix, data_off, eager_validate)
            };

        Ok(Self {
            prefix,
            suffix,
            data,
            suffix_stream_offset,
            data_offset,
            is_data_located,
            resume_cell,
        })
    }

    #[inline]
    fn ensure_data_located(&mut self) -> ParquetResult<()> {
        if !self.is_data_located {
            let suffix_len = self.suffix.end_offset()?;
            self.data_offset = self
                .suffix_stream_offset
                .checked_add(suffix_len)
                .ok_or_else(|| fmt_err!(Layout, "delta byte array data offset overflow"))?;
            self.is_data_located = true;
        }
        Ok(())
    }

    #[inline]
    fn ensure_pack_pair(&mut self) -> ParquetResult<usize> {
        self.ensure_data_located()?;
        let p = self.prefix.ensure_pack()?;
        let s = self.suffix.ensure_pack()?;
        if p == 0 {
            return Err(fmt_err!(Layout, "not enough prefix values to iterate"));
        }
        if s == 0 {
            return Err(fmt_err!(Layout, "not enough suffix values to iterate"));
        }
        Ok(p.min(s))
    }

    fn save_resume(
        &self,
        read: usize,
        last_bytes: Option<&[u8]>,
        last_len: usize,
        last_is_ascii: bool,
    ) -> ValuePosition {
        if read == 0
            || self.prefix.index != self.suffix.index
            || self.prefix.valid != self.suffix.valid
        {
            return ValuePosition::default();
        }
        let Some(cell) = self.resume_cell else {
            return ValuePosition::default();
        };
        let mut slot = cell.borrow_mut();
        let state = slot.get_or_insert_with(|| Box::new(DeltaBytesResume::default()));
        state.values = read;
        state.suffix_stream_offset = self.suffix_stream_offset;
        state.data_offset = self.data_offset;
        state.prefix_pos = self.prefix.save_position();
        state.suffix_pos = self.suffix.save_position();
        state.prefix_pack = self.prefix.buf;
        state.suffix_pack = self.suffix.buf;
        state.pack_index = self.prefix.index;
        state.pack_valid = self.prefix.valid;
        state.last_len = last_len;
        state.last_is_ascii = last_is_ascii;
        state.last_value.clear();
        if let Some(bytes) = last_bytes {
            if state.last_value.try_reserve(bytes.len()).is_err() {
                state.has_last_value = false;
                return ValuePosition::default();
            }
            state.last_value.extend_from_slice(bytes);
            state.has_last_value = true;
        } else {
            state.has_last_value = false;
        }
        ValuePosition { values: read, offset: 1, ..Default::default() }
    }

    /// Attempts O(1) restore from `resume_cell`. Returns `Ok(Some((last_len, last_is_ascii)))`
    /// after copying `last_value` into `out_last` when matched, or `Ok(None)` to fall back to `skip`.
    fn try_resume(
        &mut self,
        at: ValuePosition,
        out_last: Option<&mut Vec<u8>>,
    ) -> ParquetResult<Option<(usize, bool)>> {
        if at.values == 0 {
            return Ok(Some((0, true)));
        }
        if at.offset != 1 {
            return Ok(None);
        }
        let Some(cell) = self.resume_cell else {
            return Ok(None);
        };
        let borrowed = cell.borrow();
        let Some(saved) = borrowed.as_ref().filter(|s| s.values == at.values) else {
            return Ok(None);
        };
        if out_last.is_some() && !saved.has_last_value {
            return Ok(None);
        }
        if saved.data_offset > self.data.len() {
            return Err(fmt_err!(
                Layout,
                "delta byte array resume offset out of bounds"
            ));
        }
        self.prefix.resume_from(
            saved.prefix_pos,
            saved.prefix_pack,
            saved.pack_index,
            saved.pack_valid,
        )?;
        self.suffix.resume_from(
            saved.suffix_pos,
            saved.suffix_pack,
            saved.pack_index,
            saved.pack_valid,
        )?;
        self.data_offset = saved.data_offset;
        self.is_data_located = true;
        if let Some(dst) = out_last {
            dst.clear();
            try_extend_vec(dst, &saved.last_value)?;
        }
        Ok(Some((saved.last_len, saved.last_is_ascii)))
    }
}

#[inline]
fn try_extend_vec(dst: &mut Vec<u8>, src: &[u8]) -> ParquetResult<()> {
    dst.try_reserve(src.len()).map_err(|_| {
        ParquetError::with_descr(
            crate::parquet::error::ParquetErrorReason::OutOfMemory(None),
            format!(
                "failed to reserve {} bytes for delta byte array prefix state",
                src.len()
            ),
        )
    })?;
    dst.extend_from_slice(src);
    Ok(())
}

#[cold]
fn prefix_exceeds_last(prefix_len: usize, last_len: usize) -> ParquetError {
    fmt_err!(
        Layout,
        "delta byte array prefix length {} exceeds previous value length {}",
        prefix_len,
        last_len
    )
}

#[cold]
fn suffix_exceeds_buffer() -> ParquetError {
    fmt_err!(Layout, "suffix length exceeds values buffer")
}

#[cold]
fn delta_value_too_long(len: usize) -> ParquetError {
    fmt_err!(
        Layout,
        "varchar value length {} exceeds maximum {}",
        len,
        LENGTH_LIMIT_BYTES - 1
    )
}

pub struct DeltaBytesArraySlicer<'a> {
    streams: DeltaByteStreams<'a>,
    sliced_row_count: usize,
    last_value: Vec<u8>,
}

impl<'a> DataPageSlicer for DeltaBytesArraySlicer<'a> {
    fn next(&mut self) -> ParquetResult<&[u8]> {
        self.streams.ensure_data_located()?;
        let prefix_len = self.streams.prefix.next_len("prefix")?;
        let suffix_len = self.streams.suffix.next_len("suffix")?;
        if prefix_len > self.last_value.len() {
            return Err(prefix_exceeds_last(prefix_len, self.last_value.len()));
        }
        let end = self
            .streams
            .data_offset
            .checked_add(suffix_len)
            .ok_or_else(suffix_exceeds_buffer)?;
        let suffix = self
            .streams
            .data
            .get(self.streams.data_offset..end)
            .ok_or_else(suffix_exceeds_buffer)?;
        self.last_value.truncate(prefix_len);
        try_extend_vec(&mut self.last_value, suffix)?;
        self.streams.data_offset = end;
        Ok(self.last_value.as_slice())
    }

    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        let value = self.next()?;
        dest.extend_from_slice_safe(value)
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        for _ in 0..count {
            self.next_into(dest)?;
        }
        Ok(())
    }

    fn skip(&mut self, mut count: usize) -> ParquetResult<()> {
        while count > 0 {
            let avail = self.streams.ensure_pack_pair()?;
            let n = count.min(avail);
            let p_idx = self.streams.prefix.index;
            let s_idx = self.streams.suffix.index;
            let prefixes = &self.streams.prefix.buf[p_idx..p_idx + n];
            let suffixes = &self.streams.suffix.buf[s_idx..s_idx + n];
            let mut cur_len = self.last_value.len();
            let mut data_off = self.streams.data_offset;
            let mut reset_at: Option<(usize, usize)> = None;
            for i in 0..n {
                let p = prefixes[i] as usize;
                let s = suffixes[i] as usize;
                if p > cur_len {
                    return Err(prefix_exceeds_last(p, cur_len));
                }
                if p == 0 {
                    reset_at = Some((i, data_off));
                }
                data_off = data_off.checked_add(s).ok_or_else(suffix_exceeds_buffer)?;
                if data_off > self.streams.data.len() {
                    return Err(suffix_exceeds_buffer());
                }
                cur_len = p + s;
            }
            let (start_i, mut off) = match reset_at {
                Some((i, o)) => {
                    self.last_value.clear();
                    (i, o)
                }
                None => (0, self.streams.data_offset),
            };
            for i in start_i..n {
                let p = prefixes[i] as usize;
                let s = suffixes[i] as usize;
                self.last_value.truncate(p);
                try_extend_vec(&mut self.last_value, &self.streams.data[off..off + s])?;
                off += s;
            }
            self.streams.prefix.index += n;
            self.streams.suffix.index += n;
            self.streams.data_offset = data_off;
            count -= n;
        }
        Ok(())
    }

    fn count(&self) -> usize {
        self.sliced_row_count
    }

    fn data_size(&mut self) -> ParquetResult<usize> {
        let off = if self.streams.is_data_located {
            self.streams.data_offset
        } else {
            0
        };
        Ok(self.streams.data.len().saturating_sub(off))
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.streams
            .save_resume(read, Some(&self.last_value), self.last_value.len(), false)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if self
            .streams
            .try_resume(at, Some(&mut self.last_value))?
            .is_some()
        {
            return Ok(());
        }
        self.skip(at.values)
    }
}

impl<'a> DeltaBytesArraySlicer<'a> {
    #[cfg(test)]
    pub fn try_new(
        data: &'a [u8],
        _row_count: usize,
        sliced_row_count: usize,
    ) -> ParquetResult<Self> {
        Self::try_new_with_resume(data, sliced_row_count, None)
    }

    pub fn try_new_with_resume(
        data: &'a [u8],
        sliced_row_count: usize,
        resume_cell: Option<&'a RefCell<Option<Box<DeltaBytesResume>>>>,
    ) -> ParquetResult<Self> {
        let streams = DeltaByteStreams::try_new(data, resume_cell, true)?;
        Ok(Self { streams, sliced_row_count, last_value: Vec::new() })
    }
}

/// Where the previous reconstructed value of [`DeltaByteArrayVarcharSliceDecoder`] currently sits.
#[derive(Clone, Copy)]
enum PrevSource {
    /// Stored directly inside `bufs.data_vec[offset..offset + len]` (zero extra copy!).
    InDataVec {
        offset: usize,
        len: usize,
        is_ascii: bool,
    },
    /// Stored in `self.last_value` (used only immediately after a window resume or `skip`).
    Owned,
}

/// Zero-double-copy `DELTA_BYTE_ARRAY` decoder for `VarcharSlice`: decodes prefix/suffix lengths
/// in 32-value SIMD packs, builds each value directly inside `bufs.data_vec` from the previous
/// value in `data_vec`, scans only the newly appended suffix for ASCII when the prefix was ASCII,
/// and preserves exact resume state across decode windows via `DeltaBytesResume`.
pub struct DeltaByteArrayVarcharSliceDecoder<'a> {
    streams: DeltaByteStreams<'a>,
    bufs: &'a mut ColumnChunkBuffers,
    is_ascii: bool,
    tier: Tier,
    prev: PrevSource,
    last_value: Vec<u8>,
    last_is_ascii: bool,
}

impl<'a> DeltaByteArrayVarcharSliceDecoder<'a> {
    pub fn try_new(
        data: &'a [u8],
        bufs: &'a mut ColumnChunkBuffers,
        is_ascii: bool,
        resume_cell: Option<&'a RefCell<Option<Box<DeltaBytesResume>>>>,
    ) -> ParquetResult<Self> {
        let streams = DeltaByteStreams::try_new(data, resume_cell, true)?;
        Ok(Self {
            streams,
            bufs,
            is_ascii,
            tier: Tier::detect(),
            prev: PrevSource::Owned,
            last_value: Vec::new(),
            last_is_ascii: true,
        })
    }

    #[inline(always)]
    fn prev_len(&self) -> usize {
        match self.prev {
            PrevSource::InDataVec { len, .. } => len,
            PrevSource::Owned => self.last_value.len(),
        }
    }

    fn sync_prev_to_owned(&mut self) -> ParquetResult<()> {
        if let PrevSource::InDataVec { offset, len, is_ascii } = self.prev {
            self.last_value.clear();
            try_extend_vec(
                &mut self.last_value,
                &self.bufs.data_vec[offset..offset + len],
            )?;
            self.last_is_ascii = is_ascii;
            self.prev = PrevSource::Owned;
        }
        Ok(())
    }

    #[inline(always)]
    fn make_header(is_ascii: bool, len: usize) -> u64 {
        let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
        ((len as u64) << HEADER_FLAGS_WIDTH) | (flags as u64)
    }
}

impl Pushable for DeltaByteArrayVarcharSliceDecoder<'_> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        make_room(&mut self.bufs.aux_vec, count, size_of::<[u64; 2]>())
    }

    fn reserve_partial(
        &mut self,
        output_rows: usize,
        _value_rows: usize,
        _page_rows: usize,
    ) -> ParquetResult<()> {
        make_room(&mut self.bufs.aux_vec, output_rows, size_of::<[u64; 2]>())
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        self.push_slice(1)
    }

    fn push_slice(&mut self, mut count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        make_room(&mut self.bufs.aux_vec, count, size_of::<[u64; 2]>())?;
        while count > 0 {
            let avail = self.streams.ensure_pack_pair()?;
            let n = count.min(avail);
            let p_idx = self.streams.prefix.index;
            let s_idx = self.streams.suffix.index;
            let prefixes = &self.streams.prefix.buf[p_idx..p_idx + n];
            let suffixes = &self.streams.suffix.buf[s_idx..s_idx + n];

            // Pre-validate the whole pack and sum its exact output byte requirement so `data_vec`
            // reserves at most once per 32 values and never reallocates inside the hot write loop.
            let mut cur_len = self.prev_len();
            let mut data_off = self.streams.data_offset;
            let mut total_out_bytes = 0usize;
            for i in 0..n {
                let p = prefixes[i] as usize;
                let s = suffixes[i] as usize;
                if p > cur_len {
                    return Err(prefix_exceeds_last(p, cur_len));
                }
                let val_len = p
                    .checked_add(s)
                    .ok_or_else(|| delta_value_too_long(usize::MAX))?;
                if val_len >= LENGTH_LIMIT_BYTES {
                    return Err(delta_value_too_long(val_len));
                }
                data_off = data_off.checked_add(s).ok_or_else(suffix_exceeds_buffer)?;
                if data_off > self.streams.data.len() {
                    return Err(suffix_exceeds_buffer());
                }
                total_out_bytes = total_out_bytes
                    .checked_add(val_len)
                    .ok_or_else(|| fmt_err!(Layout, "delta byte array output size overflow"))?;
                cur_len = val_len;
            }

            if total_out_bytes > 0 {
                make_room(&mut self.bufs.data_vec, total_out_bytes, 1)?;
            }

            let mut out_pos = self.bufs.data_vec.len();
            let data_base = self.bufs.data_vec.as_mut_ptr();
            let aux_start = self.bufs.aux_vec.len();
            // SAFETY: `aux_vec` has room for at least `count >= n` `[u64; 2]` entries.
            let mut aux_ptr = unsafe {
                self.bufs
                    .aux_vec
                    .as_mut_ptr()
                    .add(aux_start)
                    .cast::<[u64; 2]>()
            };
            let values_base = self.streams.data.as_ptr();
            let mut src_off = self.streams.data_offset;
            let mut prev = self.prev;
            let col_ascii = self.is_ascii;
            let tier = self.tier;

            for i in 0..n {
                let p = prefixes[i] as usize;
                let s = suffixes[i] as usize;
                let total = p + s;
                if total == 0 {
                    let entry = [Self::make_header(true, 0), 0];
                    // SAFETY: `aux_ptr` is within reserved capacity.
                    unsafe {
                        aux_ptr.write_unaligned(entry);
                        aux_ptr = aux_ptr.add(1);
                    }
                    prev = PrevSource::InDataVec { offset: out_pos, len: 0, is_ascii: true };
                    continue;
                }
                let prev_ascii = match prev {
                    PrevSource::InDataVec { offset: prev_off, is_ascii, .. } => {
                        if p > 0 {
                            // SAFETY: `prev_off + p <= out_pos` and `out_pos + total <= data_vec.capacity()`.
                            unsafe {
                                ptr::copy_nonoverlapping(
                                    data_base.add(prev_off),
                                    data_base.add(out_pos),
                                    p,
                                );
                            }
                        }
                        is_ascii
                    }
                    PrevSource::Owned => {
                        if p > 0 {
                            // SAFETY: `p <= self.last_value.len()` and `out_pos + total <= data_vec.capacity()`.
                            unsafe {
                                ptr::copy_nonoverlapping(
                                    self.last_value.as_ptr(),
                                    data_base.add(out_pos),
                                    p,
                                );
                            }
                        }
                        self.last_is_ascii
                    }
                };
                if s > 0 {
                    // SAFETY: `src_off + s <= self.streams.data.len()` and `out_pos + total <= data_vec.capacity()`.
                    unsafe {
                        ptr::copy_nonoverlapping(
                            values_base.add(src_off),
                            data_base.add(out_pos + p),
                            s,
                        );
                    }
                }
                let val_is_ascii = if col_ascii {
                    true
                } else if p == 0 || prev_ascii {
                    // Prefix is empty or already verified ASCII, so only the new suffix needs scanning.
                    if s == 0 {
                        true
                    } else {
                        // SAFETY: `src_off + s <= self.streams.data.len()`.
                        let suffix =
                            unsafe { self.streams.data.get_unchecked(src_off..src_off + s) };
                        is_ascii_bytes_with_tier(suffix, tier)
                    }
                } else {
                    // SAFETY: `data_base.add(out_pos..out_pos + total)` was just initialized above.
                    let written =
                        unsafe { std::slice::from_raw_parts(data_base.add(out_pos), total) };
                    is_ascii_bytes_with_tier(written, tier)
                };
                let entry = [
                    Self::make_header(val_is_ascii, total) | SPILL_MARKER,
                    out_pos as u64,
                ];
                // SAFETY: `aux_ptr` is within reserved capacity.
                unsafe {
                    aux_ptr.write_unaligned(entry);
                    aux_ptr = aux_ptr.add(1);
                }
                prev = PrevSource::InDataVec {
                    offset: out_pos,
                    len: total,
                    is_ascii: val_is_ascii,
                };
                out_pos += total;
                src_off += s;
            }

            // SAFETY: all `total_out_bytes` and `n * 16` aux bytes were initialized above.
            unsafe {
                self.bufs.data_vec.set_len(out_pos);
                self.bufs
                    .aux_vec
                    .set_len(aux_start + n * size_of::<[u64; 2]>());
            }
            self.prev = prev;
            self.streams.prefix.index += n;
            self.streams.suffix.index += n;
            self.streams.data_offset = src_off;
            count -= n;
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        self.push_nulls(1)
    }

    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        make_room(&mut self.bufs.aux_vec, count, size_of::<[u64; 2]>())?;
        let start = self.bufs.aux_vec.len();
        // SAFETY: `make_room` reserved space for `count` `[u64; 2]` entries.
        unsafe {
            let mut dst = self.bufs.aux_vec.as_mut_ptr().add(start).cast::<[u64; 2]>();
            let null_entry = [SLICE_NULL_HEADER as u64, 0u64];
            for _ in 0..count {
                dst.write_unaligned(null_entry);
                dst = dst.add(1);
            }
            self.bufs
                .aux_vec
                .set_len(start + count * size_of::<[u64; 2]>());
        }
        Ok(())
    }

    fn skip(&mut self, mut count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        self.sync_prev_to_owned()?;
        while count > 0 {
            let avail = self.streams.ensure_pack_pair()?;
            let n = count.min(avail);
            let p_idx = self.streams.prefix.index;
            let s_idx = self.streams.suffix.index;
            let prefixes = &self.streams.prefix.buf[p_idx..p_idx + n];
            let suffixes = &self.streams.suffix.buf[s_idx..s_idx + n];
            let mut cur_len = self.last_value.len();
            let mut data_off = self.streams.data_offset;
            let mut reset_at: Option<(usize, usize)> = None;
            for i in 0..n {
                let p = prefixes[i] as usize;
                let s = suffixes[i] as usize;
                if p > cur_len {
                    return Err(prefix_exceeds_last(p, cur_len));
                }
                let val_len = p
                    .checked_add(s)
                    .ok_or_else(|| delta_value_too_long(usize::MAX))?;
                if val_len >= LENGTH_LIMIT_BYTES {
                    return Err(delta_value_too_long(val_len));
                }
                if p == 0 {
                    reset_at = Some((i, data_off));
                }
                data_off = data_off.checked_add(s).ok_or_else(suffix_exceeds_buffer)?;
                if data_off > self.streams.data.len() {
                    return Err(suffix_exceeds_buffer());
                }
                cur_len = val_len;
            }
            let (start_i, mut off) = match reset_at {
                Some((i, o)) => {
                    self.last_value.clear();
                    (i, o)
                }
                None => (0, self.streams.data_offset),
            };
            for i in start_i..n {
                let p = prefixes[i] as usize;
                let s = suffixes[i] as usize;
                self.last_value.truncate(p);
                try_extend_vec(&mut self.last_value, &self.streams.data[off..off + s])?;
                off += s;
            }
            self.streams.prefix.index += n;
            self.streams.suffix.index += n;
            self.streams.data_offset = data_off;
            count -= n;
        }
        self.last_is_ascii = self.is_ascii;
        Ok(())
    }

    fn position(&self, read: usize) -> ValuePosition {
        let (bytes, len, is_ascii) = match self.prev {
            PrevSource::InDataVec { offset, len, is_ascii } => {
                (&self.bufs.data_vec[offset..offset + len], len, is_ascii)
            }
            PrevSource::Owned => (
                self.last_value.as_slice(),
                self.last_value.len(),
                self.last_is_ascii,
            ),
        };
        self.streams.save_resume(read, Some(bytes), len, is_ascii)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if let Some((_, is_ascii)) = self.streams.try_resume(at, Some(&mut self.last_value))? {
            self.prev = PrevSource::Owned;
            self.last_is_ascii = is_ascii;
            return Ok(());
        }
        self.skip(at.values)
    }
}

/// Zero-copy aux-only `DELTA_BYTE_ARRAY` decoder for `VarcharSlice`: tracks only value lengths
/// without ever reconstructing string bytes, supporting O(1) window resume.
pub struct DeltaByteArrayAuxOnlyDecoder<'a> {
    streams: DeltaByteStreams<'a>,
    bufs: &'a mut ColumnChunkBuffers,
    is_ascii: bool,
    last_len: usize,
}

impl<'a> DeltaByteArrayAuxOnlyDecoder<'a> {
    pub fn try_new(
        data: &'a [u8],
        bufs: &'a mut ColumnChunkBuffers,
        is_ascii: bool,
        resume_cell: Option<&'a RefCell<Option<Box<DeltaBytesResume>>>>,
    ) -> ParquetResult<Self> {
        let streams = DeltaByteStreams::try_new(data, resume_cell, true)?;
        Ok(Self { streams, bufs, is_ascii, last_len: 0 })
    }
}

impl Pushable for DeltaByteArrayAuxOnlyDecoder<'_> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        make_room(&mut self.bufs.aux_vec, count, size_of::<[u64; 2]>())
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        self.push_slice(1)
    }

    fn push_slice(&mut self, mut count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        make_room(&mut self.bufs.aux_vec, count, size_of::<[u64; 2]>())?;
        while count > 0 {
            let avail = self.streams.ensure_pack_pair()?;
            let n = count.min(avail);
            let p_idx = self.streams.prefix.index;
            let s_idx = self.streams.suffix.index;
            let prefixes = &self.streams.prefix.buf[p_idx..p_idx + n];
            let suffixes = &self.streams.suffix.buf[s_idx..s_idx + n];
            let start = self.bufs.aux_vec.len();
            // SAFETY: `aux_vec` has room for at least `count >= n` `[u64; 2]` entries.
            let mut dst = unsafe { self.bufs.aux_vec.as_mut_ptr().add(start).cast::<[u64; 2]>() };
            let mut cur_len = self.last_len;
            let mut data_off = self.streams.data_offset;
            for i in 0..n {
                let p = prefixes[i] as usize;
                let s = suffixes[i] as usize;
                if p > cur_len {
                    return Err(prefix_exceeds_last(p, cur_len));
                }
                let val_len = p
                    .checked_add(s)
                    .ok_or_else(|| delta_value_too_long(usize::MAX))?;
                if val_len >= LENGTH_LIMIT_BYTES {
                    return Err(delta_value_too_long(val_len));
                }
                data_off = data_off.checked_add(s).ok_or_else(suffix_exceeds_buffer)?;
                if data_off > self.streams.data.len() {
                    return Err(suffix_exceeds_buffer());
                }
                let header = DeltaByteArrayVarcharSliceDecoder::make_header(
                    self.is_ascii || val_len == 0,
                    val_len,
                );
                // SAFETY: `dst` is within reserved capacity.
                unsafe {
                    dst.write_unaligned([header, 0]);
                    dst = dst.add(1);
                }
                cur_len = val_len;
            }
            // SAFETY: `n` entries were initialized above.
            unsafe {
                self.bufs.aux_vec.set_len(start + n * size_of::<[u64; 2]>());
            }
            self.last_len = cur_len;
            self.streams.prefix.index += n;
            self.streams.suffix.index += n;
            self.streams.data_offset = data_off;
            count -= n;
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        self.push_nulls(1)
    }

    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        make_room(&mut self.bufs.aux_vec, count, size_of::<[u64; 2]>())?;
        let start = self.bufs.aux_vec.len();
        // SAFETY: `make_room` reserved space for `count` `[u64; 2]` entries.
        unsafe {
            let mut dst = self.bufs.aux_vec.as_mut_ptr().add(start).cast::<[u64; 2]>();
            let null_entry = [SLICE_NULL_HEADER as u64, 0u64];
            for _ in 0..count {
                dst.write_unaligned(null_entry);
                dst = dst.add(1);
            }
            self.bufs
                .aux_vec
                .set_len(start + count * size_of::<[u64; 2]>());
        }
        Ok(())
    }

    fn skip(&mut self, mut count: usize) -> ParquetResult<()> {
        while count > 0 {
            let avail = self.streams.ensure_pack_pair()?;
            let n = count.min(avail);
            let p_idx = self.streams.prefix.index;
            let s_idx = self.streams.suffix.index;
            let prefixes = &self.streams.prefix.buf[p_idx..p_idx + n];
            let suffixes = &self.streams.suffix.buf[s_idx..s_idx + n];
            let mut cur_len = self.last_len;
            let mut data_off = self.streams.data_offset;
            for i in 0..n {
                let p = prefixes[i] as usize;
                let s = suffixes[i] as usize;
                if p > cur_len {
                    return Err(prefix_exceeds_last(p, cur_len));
                }
                let val_len = p
                    .checked_add(s)
                    .ok_or_else(|| delta_value_too_long(usize::MAX))?;
                if val_len >= LENGTH_LIMIT_BYTES {
                    return Err(delta_value_too_long(val_len));
                }
                data_off = data_off.checked_add(s).ok_or_else(suffix_exceeds_buffer)?;
                if data_off > self.streams.data.len() {
                    return Err(suffix_exceeds_buffer());
                }
                cur_len = val_len;
            }
            self.last_len = cur_len;
            self.streams.prefix.index += n;
            self.streams.suffix.index += n;
            self.streams.data_offset = data_off;
            count -= n;
        }
        Ok(())
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.streams
            .save_resume(read, None, self.last_len, self.is_ascii)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if let Some((last_len, _)) = self.streams.try_resume(at, None)? {
            self.last_len = last_len;
            return Ok(());
        }
        self.skip(at.values)
    }
}

pub struct PlainVarSlicer<'a> {
    data: &'a [u8],
    pos: usize,
    sliced_row_count: usize,
}

impl DataPageSlicer for PlainVarSlicer<'_> {
    #[inline(always)]
    fn next_tail(&mut self) -> ParquetResult<(&[u8], usize)> {
        if self.data.len() - self.pos < size_of::<u32>() {
            return Err(no_length_prefix());
        }
        let from = self.pos + size_of::<u32>();
        // SAFETY: the check above guarantees `self.pos + 4 <= self.data.len()`.
        let len = unsafe {
            self.data
                .as_ptr()
                .add(self.pos)
                .cast::<u32>()
                .read_unaligned()
        } as usize;
        // an oversized length (a corrupt/foreign page) must not index out of bounds or overflow
        if len > self.data.len() - from {
            return Err(value_past_the_page());
        }
        self.pos = from + len;
        // SAFETY: `from + len <= self.data.len()`, so `from <= self.data.len()` and `len <= tail.len()`.
        Ok((unsafe { self.data.get_unchecked(from..) }, len))
    }

    #[inline(always)]
    fn next(&mut self) -> ParquetResult<&[u8]> {
        let (tail, len) = self.next_tail()?;
        // SAFETY: `next_tail` guarantees `len <= tail.len()`.
        Ok(unsafe { tail.get_unchecked(..len) })
    }

    #[inline]
    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        dest.extend_from_slice(self.next()?)
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        for _ in 0..count {
            self.next_into(dest)?;
        }
        Ok(())
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        for _ in 0..count {
            if self.data.len() - self.pos < size_of::<u32>() {
                return Err(no_length_prefix());
            }
            let from = self.pos + size_of::<u32>();
            // SAFETY: the check above guarantees `self.pos + 4 <= self.data.len()`.
            let len = unsafe {
                self.data
                    .as_ptr()
                    .add(self.pos)
                    .cast::<u32>()
                    .read_unaligned()
            } as usize;
            if len > self.data.len() - from {
                return Err(value_past_the_page());
            }
            self.pos = from + len;
        }
        Ok(())
    }

    #[inline]
    fn count(&self) -> usize {
        self.sliced_row_count
    }

    #[inline]
    fn data_size(&mut self) -> ParquetResult<usize> {
        Ok(self.data.len().saturating_sub(self.pos))
    }

    fn position(&self, read: usize) -> ValuePosition {
        ValuePosition {
            values: read,
            offset: self.pos,
            ..Default::default()
        }
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if at.offset > self.data.len() {
            return Err(value_past_the_page());
        }
        self.pos = at.offset;
        Ok(())
    }
}

#[cold]
fn no_length_prefix() -> ParquetError {
    fmt_err!(Layout, "not enough data to read length prefix")
}

#[cold]
fn value_past_the_page() -> ParquetError {
    fmt_err!(Layout, "plain length exceeds values buffer")
}

impl<'a> PlainVarSlicer<'a> {
    pub fn new(data: &'a [u8], sliced_row_count: usize) -> Self {
        Self { data, pos: 0, sliced_row_count }
    }
}
