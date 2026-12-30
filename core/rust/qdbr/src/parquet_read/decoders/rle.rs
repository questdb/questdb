//! Small iterator primitives used by hybrid RLE dictionary decoding.
//!
//! `RleDictionaryDecoder` switches between these iterator shapes when it moves
//! across run boundaries in a hybrid-RLE stream.

#![allow(clippy::should_implement_trait)]

use crate::parquet::error::{fmt_err, ParquetError, ParquetResult};
use crate::parquet_read::column_sink::Pushable;
use crate::parquet_read::decoders::bit_unpack::PackedValues;
use crate::parquet_read::decoders::plain::BOOLEAN_BITMAP_LUT;
use crate::parquet_read::ColumnChunkBuffers;
use parquet2::encoding::hybrid_rle::{Decoder as HybridRunDecoder, HybridEncoded as HybridRun};
use std::ptr;

/// Custom repeat iterator that supports efficient skipping.
pub struct RepeatN {
    pub value: u32,
    pub remaining: usize,
}

#[allow(clippy::should_implement_trait)]
impl RepeatN {
    #[inline]
    pub fn new(value: u32, count: usize) -> Self {
        Self { value, remaining: count }
    }

    #[inline]
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<u32> {
        if self.remaining > 0 {
            self.remaining -= 1;
            Some(self.value)
        } else {
            None
        }
    }

    #[inline]
    pub fn skip(&mut self, n: usize) -> usize {
        let skipped = n.min(self.remaining);
        self.remaining -= skipped;
        skipped
    }
}

/// The current run of a hybrid RLE stream.
pub enum RleIterator<'a> {
    Packed(PackedValues<'a>),
    Rle(RepeatN),
}

#[allow(clippy::should_implement_trait)]
impl<'a> RleIterator<'a> {
    /// Takes the next run of `decoder`, which is `None` for a stream of a single run.
    pub fn next_run(decoder: &mut Option<HybridRunDecoder<'a>>) -> ParquetResult<Self> {
        let iter_err = || fmt_err!(Layout, "Unexpected end of rle iterator");
        let decoder = decoder.as_mut().ok_or_else(iter_err)?;
        match decoder.next().ok_or_else(iter_err)?? {
            HybridRun::Bitpacked(values) => {
                PackedValues::try_new(values, decoder.num_bits()).map(RleIterator::Packed)
            }
            HybridRun::Rle(pack, repeat) => {
                let mut bytes = [0u8; size_of::<u32>()];
                pack.iter().zip(bytes.iter_mut()).for_each(|(src, dst)| {
                    *dst = *src;
                });
                let value = u32::from_le_bytes(bytes);
                Ok(RleIterator::Rle(RepeatN::new(value, repeat)))
            }
        }
    }

    #[inline(always)]
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<u32> {
        match self {
            RleIterator::Packed(values) => values.next(),
            RleIterator::Rle(iter) => iter.next(),
        }
    }

    #[inline]
    pub fn skip(&mut self, n: usize) -> usize {
        match self {
            RleIterator::Packed(values) => values.skip(n),
            RleIterator::Rle(iter) => iter.skip(n),
        }
    }
}

// Active run state for the current hybrid-RLE chunk.
// We keep this explicit state to avoid calling a per-value decoder API.
enum RleBooleanRun<'a> {
    None,
    Bitpacked {
        data: &'a [u8],
        byte_offset: usize,
        bit_offset: u8,
        remaining: usize,
    },
    Rle {
        value: u8,
        remaining: usize,
    },
}

impl RleBooleanRun<'_> {
    #[inline]
    fn remaining(&self) -> usize {
        match self {
            RleBooleanRun::None => 0,
            RleBooleanRun::Bitpacked { remaining, .. } => *remaining,
            RleBooleanRun::Rle { remaining, .. } => *remaining,
        }
    }
}

/// Decoder for Parquet boolean values encoded with `RLE` (hybrid RLE/bit-packed, bit-width=1).
pub struct RleBooleanDecoder<'a> {
    decoder: HybridRunDecoder<'a>,
    run: RleBooleanRun<'a>,
    remaining_values: usize,
    buffers: &'a mut ColumnChunkBuffers,
    buffers_ptr: *mut u8,
    buffers_offset: usize,
    null_value: u8,
}

impl<'a> RleBooleanDecoder<'a> {
    pub fn try_new(
        values: &'a [u8],
        row_count: usize,
        buffers: &'a mut ColumnChunkBuffers,
        null_value: u8,
    ) -> ParquetResult<Self> {
        // Parquet boolean RLE payload is prefixed with a 4-byte LE length.
        if values.len() < 4 {
            return Err(fmt_err!(
                Layout,
                "boolean RLE buffer too short: {} bytes",
                values.len()
            ));
        }

        let _payload_len = u32::from_le_bytes(values[..4].try_into().unwrap()) as usize;
        // Decode by runs (bitpacked / repeated), then expand in bulk.
        let decoder = HybridRunDecoder::new(&values[4..], 1);

        let buffers_offset = buffers.data_vec.len();
        Ok(Self {
            decoder,
            run: RleBooleanRun::None,
            remaining_values: row_count,
            buffers_ptr: buffers.data_vec.as_mut_ptr(),
            buffers,
            buffers_offset,
            null_value,
        })
    }

    #[inline]
    fn load_next_run(&mut self) -> ParquetResult<()> {
        match self.decoder.next() {
            Some(Ok(HybridRun::Bitpacked(data))) => {
                // Each byte carries 8 booleans (LSB-first).
                self.run = RleBooleanRun::Bitpacked {
                    data,
                    byte_offset: 0,
                    bit_offset: 0,
                    remaining: data.len() * 8,
                };
                Ok(())
            }
            Some(Ok(HybridRun::Rle(data, run_len))) => {
                let value = data.first().copied().unwrap_or(0) & 1;
                self.run = RleBooleanRun::Rle { value, remaining: run_len };
                Ok(())
            }
            Some(Err(e)) => {
                self.run = RleBooleanRun::None;
                Err(ParquetError::from(e))
            }
            None => {
                self.run = RleBooleanRun::None;
                Err(fmt_err!(
                    Layout,
                    "boolean RLE stream ended before all values were decoded"
                ))
            }
        }
    }

    #[inline]
    fn ensure_run(&mut self) -> ParquetResult<()> {
        // Reuse current run while it has values; otherwise pull the next run.
        if self.run.remaining() == 0 {
            self.load_next_run()?;
        }
        Ok(())
    }

    #[inline]
    fn decode_bitpacked_into(
        data: &[u8],
        byte_offset: &mut usize,
        bit_offset: &mut u8,
        out: *mut u8,
        count: usize,
    ) {
        let mut written = 0usize;
        let mut remaining = count;

        // First align to byte boundary if we are in the middle of a source byte.
        if *bit_offset != 0 {
            let bits_in_first_byte = (8 - *bit_offset as usize).min(remaining);
            let byte = data[*byte_offset] >> *bit_offset;
            for i in 0..bits_in_first_byte {
                unsafe {
                    *out.add(written + i) = (byte >> i) & 1;
                }
            }
            written += bits_in_first_byte;
            remaining -= bits_in_first_byte;
            *bit_offset += bits_in_first_byte as u8;
            if *bit_offset == 8 {
                *bit_offset = 0;
                *byte_offset += 1;
            }
        }

        let full_bytes = remaining >> 3;
        if full_bytes > 0 {
            // Expand full source bytes via LUT: 1 byte -> 8 decoded values.
            let mut dst = unsafe { out.add(written) };
            for i in 0..full_bytes {
                unsafe {
                    ptr::copy_nonoverlapping(
                        BOOLEAN_BITMAP_LUT[data[*byte_offset + i] as usize].as_ptr(),
                        dst,
                        8,
                    );
                    dst = dst.add(8);
                }
            }
            *byte_offset += full_bytes;
            let copied = full_bytes << 3;
            written += copied;
            remaining -= copied;
        }

        if remaining > 0 {
            // Tail (1..7 bits) from the next byte.
            unsafe {
                ptr::copy_nonoverlapping(
                    BOOLEAN_BITMAP_LUT[data[*byte_offset] as usize].as_ptr(),
                    out.add(written),
                    remaining,
                );
            }
            *bit_offset = remaining as u8;
        }
    }

    #[inline]
    fn skip_bitpacked(byte_offset: &mut usize, bit_offset: &mut u8, count: usize) {
        // Advance bit cursor arithmetically instead of consuming values one by one.
        let total = *bit_offset as usize + count;
        *byte_offset += total >> 3;
        *bit_offset = (total & 7) as u8;
    }

    fn decode_values_into(&mut self, mut out: *mut u8, mut count: usize) -> ParquetResult<()> {
        while count > 0 {
            if self.remaining_values == 0 {
                return Err(fmt_err!(
                    Layout,
                    "boolean RLE stream ended before all values were decoded"
                ));
            }
            self.ensure_run()?;

            let run_available = self.run.remaining().min(self.remaining_values);
            if run_available == 0 {
                self.run = RleBooleanRun::None;
                continue;
            }
            let take = count.min(run_available);

            match &mut self.run {
                RleBooleanRun::Rle { value, remaining } => {
                    // Repeated run: fill output in one memset-style operation.
                    unsafe {
                        ptr::write_bytes(out, *value, take);
                    }
                    *remaining -= take;
                }
                RleBooleanRun::Bitpacked { data, byte_offset, bit_offset, remaining } => {
                    // Bitpacked run: expand packed bits into byte-per-bool output.
                    Self::decode_bitpacked_into(data, byte_offset, bit_offset, out, take);
                    *remaining -= take;
                }
                RleBooleanRun::None => unreachable!(),
            }

            self.remaining_values -= take;
            count -= take;
            out = unsafe { out.add(take) };
        }
        Ok(())
    }

    fn skip_values(&mut self, mut count: usize) -> ParquetResult<()> {
        while count > 0 {
            if self.remaining_values == 0 {
                return Err(fmt_err!(
                    Layout,
                    "boolean RLE stream ended before all values were skipped"
                ));
            }
            self.ensure_run()?;

            let run_available = self.run.remaining().min(self.remaining_values);
            if run_available == 0 {
                self.run = RleBooleanRun::None;
                continue;
            }
            let take = count.min(run_available);

            match &mut self.run {
                RleBooleanRun::Rle { remaining, .. } => {
                    // Repeated run skip is just counter arithmetic.
                    *remaining -= take;
                }
                RleBooleanRun::Bitpacked { byte_offset, bit_offset, remaining, .. } => {
                    // Bitpacked run skip advances bit/byte cursors.
                    Self::skip_bitpacked(byte_offset, bit_offset, take);
                    *remaining -= take;
                }
                RleBooleanRun::None => unreachable!(),
            }

            self.remaining_values -= take;
            count -= take;
        }
        Ok(())
    }
}

impl Pushable for RleBooleanDecoder<'_> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let needed = self.buffers_offset + count;
        if self.buffers.data_vec.len() < needed {
            let additional = needed - self.buffers.data_vec.len();
            self.buffers.data_vec.reserve(additional)?;
            unsafe {
                self.buffers.data_vec.set_len(needed);
            }
        }
        self.buffers_ptr = self.buffers.data_vec.as_mut_ptr();
        Ok(())
    }

    fn push(&mut self) -> ParquetResult<()> {
        self.push_slice(1)?;
        Ok(())
    }

    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        if count > 0 {
            let out = unsafe { self.buffers_ptr.add(self.buffers_offset) };
            self.decode_values_into(out, count)?;
            self.buffers_offset += count;
        }
        Ok(())
    }

    fn push_null(&mut self) -> ParquetResult<()> {
        unsafe {
            *self.buffers_ptr.add(self.buffers_offset) = self.null_value;
        }
        self.buffers_offset += 1;
        Ok(())
    }

    fn push_gap(&mut self, count: usize) -> ParquetResult<()> {
        self.buffers_offset += count;
        Ok(())
    }

    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        let out = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        if self.null_value == 0 {
            unsafe {
                std::ptr::write_bytes(out, 0, count);
            }
        } else {
            for i in 0..count {
                unsafe {
                    *out.add(i) = self.null_value;
                }
            }
        }
        self.buffers_offset += count;
        Ok(())
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        if count > 0 {
            self.skip_values(count)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::column_sink::Pushable;
    use crate::parquet_read::decoders::rle::RleBooleanDecoder;
    use crate::parquet_read::ColumnChunkBuffers;

    fn create_buffers(allocator: &crate::allocator::QdbAllocator) -> ColumnChunkBuffers {
        ColumnChunkBuffers::new(allocator.clone())
    }

    fn encode_rle_bools(values: &[bool]) -> Vec<u8> {
        let mut payload = Vec::new();
        parquet2::encoding::hybrid_rle::encode_bool(
            &mut payload,
            values.iter().copied(),
            values.len(),
        )
        .unwrap();

        let mut data = Vec::with_capacity(payload.len() + 4);
        data.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        data.extend_from_slice(&payload);
        data
    }

    #[test]
    fn test_rle_boolean_decoder_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);

        let values = [
            true, false, true, true, false, false, true, false, true, true,
        ];
        let encoded = encode_rle_bools(&values);
        let mut decoder =
            RleBooleanDecoder::try_new(&encoded, values.len(), &mut buffers, 0).unwrap();
        decoder.reserve(values.len()).unwrap();
        decoder.push_slice(values.len()).unwrap();

        let expected: Vec<u8> = values.iter().map(|&v| v as u8).collect();
        assert_eq!(&buffers.data_vec[..], expected.as_slice());
    }

    #[test]
    fn test_rle_boolean_decoder_gap_keeps_positions() {
        let tas = TestAllocatorState::new();
        let mut buffers = create_buffers(&tas.allocator());
        let encoded = encode_rle_bools(&[true, false, true]);
        let mut decoder = RleBooleanDecoder::try_new(&encoded, 3, &mut buffers, 9).unwrap();
        decoder.reserve(6).unwrap();
        decoder.push().unwrap();
        // The rows of a gap stay undefined.
        decoder.push_gap(3).unwrap();
        decoder.push_slice(2).unwrap();
        assert_eq!(buffers.data_vec.len(), 6);
        assert_eq!(buffers.data_vec[0], 1);
        assert_eq!(&buffers.data_vec[4..], [0, 1]);
    }

    #[test]
    fn test_rle_boolean_decoder_skip_and_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);

        let values = [true, false, true, true, false, true];
        let encoded = encode_rle_bools(&values);
        let mut decoder =
            RleBooleanDecoder::try_new(&encoded, values.len(), &mut buffers, 9).unwrap();
        decoder.reserve(6).unwrap();
        decoder.skip(1).unwrap();
        decoder.push_slice(3).unwrap();
        decoder.push_null().unwrap();
        decoder.push().unwrap();
        decoder.push_nulls(1).unwrap();

        assert_eq!(&buffers.data_vec[..], &[0, 1, 1, 9, 0, 9]);
    }

    #[test]
    fn test_rle_boolean_decoder_reports_layout_error() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);

        let values = [true, false, true];
        let encoded = encode_rle_bools(&values);
        let mut decoder = RleBooleanDecoder::try_new(&encoded, 3, &mut buffers, 0).unwrap();
        decoder.reserve(4).unwrap();
        decoder.push_slice(2).unwrap();
        decoder.push_slice(2).unwrap_err(); // only 1 value left

        assert_eq!(&buffers.data_vec[..3], &[1, 0, 1]);
    }

    #[test]
    fn test_rle_boolean_decoder_rejects_short_buffer() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);

        let err = RleBooleanDecoder::try_new(&[1, 2, 3], 3, &mut buffers, 0).err();
        assert!(err.is_some());
    }
}
