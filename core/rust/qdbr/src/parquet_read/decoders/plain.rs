//! Decoder for Parquet `PLAIN` encoded primitive values.
//!
//! The decoder reads unaligned primitive payloads directly from page memory and
//! writes converted values into `ColumnChunkBuffers`.

use num_traits::AsPrimitive;

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_sink::{Pushable, SparseRows, Values};
use crate::parquet_read::decode::make_room;
use crate::parquet_read::decoders::spread::{can_spread, spread};
use crate::parquet_read::decoders::{Converter, PrimitiveConverter};
use crate::parquet_read::ColumnChunkBuffers;
use std::any::TypeId;
use std::mem::size_of;
use std::ptr;

/// Lookup table: maps each source byte to 8 unpacked boolean bytes (LSB-first).
pub(crate) const BOOLEAN_BITMAP_LUT: [[u8; 8]; 256] = {
    let mut lut = [[0u8; 8]; 256];
    let mut i = 0u16;
    while i < 256 {
        let b = i as u8;
        lut[i as usize] = [
            b & 1,
            (b >> 1) & 1,
            (b >> 2) & 1,
            (b >> 3) & 1,
            (b >> 4) & 1,
            (b >> 5) & 1,
            (b >> 6) & 1,
            (b >> 7) & 1,
        ];
        i += 1;
    }
    lut
};

/// The numbers of values that are looked at together for whether they follow each other.
const NUMBERS: usize = 64;

/// A decoder for primitive types with plain encoding
/// T is the source type
/// U is the destination type
pub struct PlainPrimitiveDecoder<'a, T, U = T, V = PrimitiveConverter<T, U>>
where
    V: Converter<T, U>,
{
    values: *const T,
    values_len: usize,
    values_offset: usize,
    buffers: &'a mut ColumnChunkBuffers,
    buffers_ptr: *mut U,
    buffers_offset: usize,
    null_value: U,
    converter: V,
}

/// Decoder for Parquet `PLAIN` booleans (bit-packed LSB-first).
pub struct PlainBooleanDecoder<'a> {
    values: &'a [u8],
    bit_offset: usize,
    total_bits: usize,
    buffers: &'a mut ColumnChunkBuffers,
    buffers_ptr: *mut u8,
    buffers_offset: usize,
    null_value: u8,
}

impl<'a> PlainBooleanDecoder<'a> {
    pub fn new(values: &'a [u8], buffers: &'a mut ColumnChunkBuffers, null_value: u8) -> Self {
        let buffers_offset = buffers.data_vec.len();
        Self {
            values,
            bit_offset: 0,
            total_bits: values.len() * 8,
            buffers_ptr: buffers.data_vec.as_mut_ptr(),
            buffers,
            buffers_offset,
            null_value,
        }
    }

    #[inline]
    fn can_read_bits(&mut self, count: usize) -> ParquetResult<()> {
        let Some(next_bit_offset) = self.bit_offset.checked_add(count) else {
            return Err(fmt_err!(Layout, "plain boolean bit offset overflow"));
        };
        if next_bit_offset > self.total_bits {
            return Err(fmt_err!(Layout, "not enough plain boolean values"));
        }
        Ok(())
    }

    #[inline]
    fn read_bit(&self, bit_offset: usize) -> u8 {
        let byte = self.values[bit_offset >> 3];
        (byte >> (bit_offset & 7)) & 1
    }
}

impl<'a, T, U, V> PlainPrimitiveDecoder<'a, T, U, V>
where
    V: Converter<T, U>,
{
    pub fn try_new_with(
        values: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: U,
        converter: V,
    ) -> ParquetResult<Self> {
        let existing = buffers.data_vec.len();
        if !existing.is_multiple_of(std::mem::size_of::<U>()) {
            return Err(fmt_err!(
                Layout,
                "data_vec length {existing} is not aligned to element size {}",
                std::mem::size_of::<U>()
            ));
        }
        let buffers_offset = existing / std::mem::size_of::<U>();
        if !values.len().is_multiple_of(size_of::<T>()) {
            return Err(fmt_err!(
                Layout,
                "plain source buffer length {} is not a multiple of element size {}",
                values.len(),
                size_of::<T>()
            ));
        }
        Ok(Self {
            values: values.as_ptr().cast(),
            values_len: values.len() / size_of::<T>(),
            values_offset: 0,
            buffers_ptr: buffers.data_vec.as_mut_ptr().cast(),
            buffers,
            buffers_offset,
            null_value,
            converter,
        })
    }
}

impl<'a, T, U> PlainPrimitiveDecoder<'a, T, U, PrimitiveConverter<T, U>>
where
    U: 'static + Copy,
    T: AsPrimitive<U>,
{
    pub fn try_new(
        values: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: U,
    ) -> ParquetResult<Self> {
        Self::try_new_with(
            values,
            buffers,
            null_value,
            PrimitiveConverter::<T, U>::new(),
        )
    }
}

impl<'a, T, U, V> Pushable for PlainPrimitiveDecoder<'a, T, U, V>
where
    T: Copy + 'static,
    U: Copy + 'static,
    V: Converter<T, U>,
{
    const SPREADS: bool = can_spread::<U>();

    fn push(&mut self) -> ParquetResult<()> {
        if self.values_offset >= self.values_len {
            return Err(fmt_err!(
                Layout,
                "not enough plain values: offset {} >= length {}",
                self.values_offset,
                self.values_len
            ));
        }
        // SAFETY: destination pointer stays in-bounds because decode paths reserve output upfront.
        unsafe {
            *self.buffers_ptr.add(self.buffers_offset) = self
                .converter
                .convert(self.values.add(self.values_offset).read_unaligned());
            self.buffers_offset += 1;
            self.values_offset += 1;
        }
        Ok(())
    }

    fn push_null(&mut self) -> ParquetResult<()> {
        // SAFETY: destination pointer stays in-bounds because decode paths reserve output upfront.
        unsafe {
            *self.buffers_ptr.add(self.buffers_offset) = self.null_value;
            self.buffers_offset += 1;
        }
        Ok(())
    }

    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        // SAFETY: destination pointer stays in-bounds because decode paths reserve output upfront.
        let out = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        for i in 0..count {
            // SAFETY: `out` points to reserved output space and `i < count`.
            unsafe {
                *out.add(i) = self.null_value;
            }
        }
        self.buffers_offset += count;
        Ok(())
    }

    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        if self
            .values_offset
            .checked_add(count)
            .is_none_or(|end| end > self.values_len)
        {
            return Err(fmt_err!(
                Layout,
                "not enough plain values for slice: offset {} + count {} > length {}",
                self.values_offset,
                count,
                self.values_len
            ));
        }

        if size_of::<T>() == size_of::<U>() && TypeId::of::<T>() == TypeId::of::<U>() && V::IDENTITY
        {
            // Same type, same layout: bulk copy (also handles unaligned source)
            // SAFETY: destination bytes are in-bounds because decode paths reserve output upfront.
            // We rely on trusted parquet metadata/level streams to keep source in-bounds.
            unsafe {
                ptr::copy_nonoverlapping(
                    self.values.add(self.values_offset) as *const u8,
                    self.buffers_ptr.add(self.buffers_offset) as *mut u8,
                    count * size_of::<T>(),
                );
            }
        } else {
            // SAFETY: destination pointer stays in-bounds because decode paths reserve output upfront.
            let out = unsafe { self.buffers_ptr.add(self.buffers_offset) };
            for i in 0..count {
                // SAFETY: destination element `buffers_offset + i` is within reserved output.
                // We rely on trusted parquet metadata/level streams to keep source in-bounds.
                unsafe {
                    *out.add(i) = self
                        .converter
                        .convert(self.values.add(self.values_offset + i).read_unaligned());
                }
            }
        }
        self.buffers_offset += count;
        self.values_offset += count;
        Ok(())
    }

    fn push_values(&mut self, values: Values<'_>) -> ParquetResult<()> {
        let (numbers, next) = match values {
            Values::Next(count) => return self.push_slice(count),
            Values::Numbers { numbers, next } => (numbers, next),
        };
        let Some(&last) = numbers.last() else {
            return Ok(());
        };
        let first = self.values_offset;
        let end = first + (last - next) as usize + 1;
        if end > self.values_len {
            return Err(fmt_err!(
                Layout,
                "not enough plain values: {} of {} needed",
                end,
                self.values_len
            ));
        }
        for numbers in numbers.chunks(NUMBERS) {
            let start = first + (numbers[0] - next) as usize;
            if numbers[numbers.len() - 1] - numbers[0] == numbers.len() as i64 - 1 {
                self.values_offset = start;
                self.push_slice(numbers.len())?;
                continue;
            }
            // SAFETY: the numbers ascend, so the values lie before `end`, and `reserve()` made room
            // for the rows.
            unsafe {
                let values = self.values.wrapping_offset(first as isize - next as isize);
                let out = self.buffers_ptr.add(self.buffers_offset);
                for (i, &number) in numbers.iter().enumerate() {
                    let value = values.wrapping_offset(number as isize).read_unaligned();
                    *out.add(i) = self.converter.convert(value);
                }
            }
            self.buffers_offset += numbers.len();
        }
        self.values_offset = end;
        Ok(())
    }

    fn push_sparse(&mut self, rows: SparseRows<'_>, values: Values<'_>) -> ParquetResult<()> {
        // SAFETY: `reserve()` made room for the rows, and the pushes write the last of them.
        unsafe {
            let out = self.buffers_ptr.add(self.buffers_offset);
            self.buffers_offset += rows.len - rows.values;
            self.push_values(values)?;
            spread(out, &rows, self.null_value);
        }
        Ok(())
    }

    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let needed = self
            .buffers_offset
            .checked_add(count)
            .and_then(|n| n.checked_mul(std::mem::size_of::<U>()))
            .ok_or_else(|| fmt_err!(Layout, "plain primitive output buffer size overflow"))?;
        if self.buffers.data_vec.len() < needed {
            let additional = needed - self.buffers.data_vec.len();
            make_room(&mut self.buffers.data_vec, additional, 1)?;
            // SAFETY: `needed <= capacity` after reserve; we only expose initialized bytes
            // after writes in push/push_slice paths.
            unsafe {
                self.buffers.data_vec.set_len(needed);
            }
        }
        self.buffers_ptr = self.buffers.data_vec.as_mut_ptr().cast();
        Ok(())
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        let next = self.values_offset.checked_add(count).ok_or_else(|| {
            fmt_err!(
                Layout,
                "plain skip count {} overflows offset {}",
                count,
                self.values_offset
            )
        })?;
        if next > self.values_len {
            return Err(fmt_err!(
                Layout,
                "not enough plain values to skip: offset {} + count {} > length {}",
                self.values_offset,
                count,
                self.values_len
            ));
        }
        self.values_offset = next;
        Ok(())
    }
}

impl Pushable for PlainBooleanDecoder<'_> {
    fn push(&mut self) -> ParquetResult<()> {
        self.can_read_bits(1)?;

        unsafe {
            *self.buffers_ptr.add(self.buffers_offset) = self.read_bit(self.bit_offset);
        }
        self.buffers_offset += 1;
        self.bit_offset += 1;
        Ok(())
    }

    fn push_null(&mut self) -> ParquetResult<()> {
        unsafe {
            *self.buffers_ptr.add(self.buffers_offset) = self.null_value;
        }
        self.buffers_offset += 1;
        Ok(())
    }

    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }

        let out = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        if self.null_value == 0 {
            unsafe {
                ptr::write_bytes(out, 0, count);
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

    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        self.can_read_bits(count)?;

        let out = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        let mut written = 0usize;
        let mut remaining = count;

        let bit_idx = self.bit_offset & 7;
        if bit_idx != 0 {
            let bits_in_first_byte = (8 - bit_idx).min(remaining);
            let byte = self.values[self.bit_offset >> 3] >> bit_idx;
            for i in 0..bits_in_first_byte {
                unsafe {
                    *out.add(written + i) = (byte >> i) & 1;
                }
            }
            self.bit_offset += bits_in_first_byte;
            written += bits_in_first_byte;
            remaining -= bits_in_first_byte;
        }

        let start_byte = self.bit_offset >> 3;
        let full_bytes = remaining >> 3;
        for i in 0..full_bytes {
            unsafe {
                ptr::copy_nonoverlapping(
                    BOOLEAN_BITMAP_LUT[self.values[start_byte + i] as usize].as_ptr(),
                    out.add(written),
                    8,
                );
            }
            written += 8;
        }
        self.bit_offset += full_bytes << 3;
        remaining -= full_bytes << 3;

        if remaining > 0 {
            unsafe {
                ptr::copy_nonoverlapping(
                    BOOLEAN_BITMAP_LUT[self.values[self.bit_offset >> 3] as usize].as_ptr(),
                    out.add(written),
                    remaining,
                );
            }
            self.bit_offset += remaining;
            written += remaining;
        }

        self.buffers_offset += written;
        Ok(())
    }

    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let needed = self
            .buffers_offset
            .checked_add(count)
            .ok_or_else(|| fmt_err!(Layout, "plain boolean output buffer size overflow"))?;
        if self.buffers.data_vec.len() < needed {
            let additional = needed - self.buffers.data_vec.len();
            make_room(&mut self.buffers.data_vec, additional, 1)?;
            unsafe {
                self.buffers.data_vec.set_len(needed);
            }
        }
        self.buffers_ptr = self.buffers.data_vec.as_mut_ptr();
        Ok(())
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.can_read_bits(count)?;
        self.bit_offset += count;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::column_sink::{Pushable, Values};
    use crate::parquet_read::decoders::plain::{PlainBooleanDecoder, PlainPrimitiveDecoder};
    use crate::parquet_read::ColumnChunkBuffers;

    fn create_buffers(allocator: &crate::allocator::QdbAllocator) -> ColumnChunkBuffers {
        ColumnChunkBuffers::new(allocator.clone())
    }

    #[test]
    fn numbered_values_lie_within_the_page() {
        let values: Vec<u8> = (10i64..18).flat_map(i64::to_le_bytes).collect();
        let tas = TestAllocatorState::new();
        // some values after those that were read, up to the last one and behind it
        for (numbers, expected) in [
            (&[3i64, 5, 9][..], Ok(vec![11, 13, 17])),
            (&[3, 5, 10], Err("not enough plain values: 9 of 8 needed")),
            (&[8, 9, 10], Err("not enough plain values: 9 of 8 needed")),
        ] {
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            let mut decoder =
                PlainPrimitiveDecoder::<i64, i64>::try_new(&values, &mut bufs, i64::MIN).unwrap();
            decoder.reserve(numbers.len()).unwrap();
            let result = decoder.push_values(Values::Numbers { numbers, next: 2 });
            match expected {
                Ok(expected) => {
                    result.unwrap();
                    let (rows, _) = bufs.data_vec.as_chunks::<8>();
                    let rows: Vec<i64> = rows.iter().map(|row| i64::from_le_bytes(*row)).collect();
                    assert_eq!(expected, rows);
                }
                Err(message) => {
                    let error = result.unwrap_err().to_string();
                    assert!(error.contains(message), "{numbers:?}: {error}");
                }
            }
        }
    }

    #[test]
    fn test_plain_boolean_decoder_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);

        // Bits (LSB-first): [1,0,1,1,0,0,1,0,1,1]
        let values = [0x4D, 0x03];
        let mut decoder = PlainBooleanDecoder::new(&values, &mut buffers, 0);
        decoder.reserve(10).unwrap();
        decoder.push_slice(10).unwrap();

        assert_eq!(&buffers.data_vec[..], &[1, 0, 1, 1, 0, 0, 1, 0, 1, 1]);
    }

    #[test]
    fn test_plain_boolean_decoder_skip_and_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);

        // Bits (LSB-first): [0,1,1,0,1,0]
        let values = [0x16];
        let mut decoder = PlainBooleanDecoder::new(&values, &mut buffers, 0);
        decoder.reserve(6).unwrap();
        decoder.skip(1).unwrap();
        decoder.push_slice(3).unwrap();
        decoder.push_nulls(2).unwrap();
        decoder.push().unwrap();

        assert_eq!(&buffers.data_vec[..], &[1, 1, 0, 0, 0, 1]);
    }

    #[test]
    fn test_plain_boolean_decoder_reports_layout_error() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);

        let values = [0x05];
        let mut decoder = PlainBooleanDecoder::new(&values, &mut buffers, 0);
        decoder.reserve(9).unwrap();
        decoder.push_slice(4).unwrap();
        decoder.push_slice(4).unwrap();
        decoder.push_slice(1).unwrap_err(); // only 1 bit left

        assert_eq!(&buffers.data_vec[..2], &[1, 0]);
    }

    #[test]
    fn test_plain_primitive_rejects_unaligned_source_and_oob_skip() {
        let tas = TestAllocatorState::new();
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        // 5 bytes is not a multiple of size_of::<i64>() (8).
        assert!(
            PlainPrimitiveDecoder::<i64, i64>::try_new(&[0u8; 5], &mut bufs, i64::MIN).is_err()
        );

        let values = [0u8; 16]; // 2 i64 values
        let mut dec =
            PlainPrimitiveDecoder::<i64, i64>::try_new(&values, &mut bufs, i64::MIN).unwrap();
        assert!(dec.skip(3).is_err());
        assert!(dec.skip(usize::MAX).is_err());
        assert!(dec.reserve(usize::MAX).is_err());
    }
}
