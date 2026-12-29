//! Decoder for Parquet `RLE_DICTIONARY` encoded primitive values.
//!
//! The decoder consumes a hybrid-RLE index stream via [`SimdRleStream`], hoists
//! dictionary bounds validation per page or per 32/64-element SIMD pack, and
//! gathers values into `ColumnChunkBuffers` in 4x-unrolled batches.

#[cfg(test)]
use crate::kernel::simd::Tier;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_sink::{Pushable, SparseRows, Values};
use crate::parquet_read::decode::make_room;
use crate::parquet_read::decoders::dictionary::PrimitiveDictDecoder;
use crate::parquet_read::decoders::simd_unpack::{
    report_oob_u16, report_oob_u32, report_oob_u8, PackConsumer, RleBatchConsumer, SimdRleStream,
    NARROW_STEP, WIDE_STEP,
};
use crate::parquet_read::decoders::spread::{can_spread, spread};
use crate::parquet_read::page::ValuePosition;
use crate::parquet_read::ColumnChunkBuffers;

pub struct RleDictionaryDecoder<'a, U, T: PrimitiveDictDecoder<U>>
where
    U: Copy + 'static,
{
    dict: T,
    stream: SimdRleStream<'a>,
    buffers: &'a mut ColumnChunkBuffers,
    buffers_ptr: *mut U,
    buffers_offset: usize,
    null_value: U,
    _phantom: std::marker::PhantomData<U>,
}

struct PrimitiveGather<'a, U: Copy + 'static, T: PrimitiveDictDecoder<U>> {
    dict: &'a T,
    dict_len: u32,
    out_base: *mut U,
    offset: usize,
}

/// Writes the values of `dict` at `indexes` to `out`. `dict` is an argument of its own, so that the
/// compiler knows that the writes leave it alone, and loads the address of the values once.
///
/// # Safety
/// The dictionary has every index, and `out` has room for as many values.
#[inline(always)]
unsafe fn gather<U: Copy, T: PrimitiveDictDecoder<U>, I: Copy + Into<u32>>(
    dict: &T,
    indexes: &[I],
    out: *mut U,
) {
    let (chunks, rest) = indexes.as_chunks::<8>();
    let mut out = out;
    for chunk in chunks {
        for (i, &index) in chunk.iter().enumerate() {
            // SAFETY: forwarded to the caller.
            unsafe { *out.add(i) = dict.get_dict_value(index.into()) };
        }
        // SAFETY: as above.
        out = unsafe { out.add(8) };
    }
    for (i, &index) in rest.iter().enumerate() {
        // SAFETY: as above.
        unsafe { *out.add(i) = dict.get_dict_value(index.into()) };
    }
}

impl<U: Copy + 'static, T: PrimitiveDictDecoder<U>> PrimitiveGather<'_, U, T> {
    /// Appends the values at `indexes`, all of which the dictionary has.
    #[inline(always)]
    fn append<I: Copy + Into<u32>>(&mut self, indexes: &[I]) {
        // SAFETY: the caller checked the indexes, and `reserve()` made room for the values.
        unsafe { gather(self.dict, indexes, self.out_base.add(self.offset)) };
        self.offset += indexes.len();
    }
}

impl<U: Copy + 'static, T: PrimitiveDictDecoder<U>> PackConsumer for PrimitiveGather<'_, U, T> {
    #[inline(always)]
    fn consume_u8_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u8; NARROW_STEP],
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u8(indices, self.dict_len));
        }
        self.append(indices);
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn consume_u8_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u8; NARROW_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u8(&indices[..len], self.dict_len));
        }
        self.append(&indices[..len]);
        Ok(())
    }

    #[inline(always)]
    fn consume_bytes_unchecked(&mut self, bytes: &[u8]) {
        self.append(bytes);
    }

    #[inline(always)]
    fn consume_u16_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u16; WIDE_STEP],
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u16(indices, self.dict_len));
        }
        self.append(indices);
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn consume_u16_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u16; WIDE_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u16(&indices[..len], self.dict_len));
        }
        self.append(&indices[..len]);
        Ok(())
    }

    #[inline(always)]
    fn consume_u32_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u32; WIDE_STEP],
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u32(indices, self.dict_len));
        }
        self.append(indices);
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn consume_u32_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u32; WIDE_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u32(&indices[..len], self.dict_len));
        }
        self.append(&indices[..len]);
        Ok(())
    }
}

impl<U: Copy + 'static, T: PrimitiveDictDecoder<U>> RleBatchConsumer for PrimitiveGather<'_, U, T> {
    #[inline(always)]
    fn consume_rle(&mut self, value: u32, count: usize) -> ParquetResult<()> {
        if value >= self.dict_len {
            return Err(fmt_err!(
                Layout,
                "index {} is out of dict bounds {}",
                value,
                self.dict_len
            ));
        }
        let dict_val = self.dict.get_dict_value(value);
        // SAFETY: `self.out_base` has reserved room for `self.offset + count` elements.
        let out = unsafe { self.out_base.add(self.offset) };
        for i in 0..count {
            // SAFETY: `i < count` stays within reserved output memory.
            unsafe {
                *out.add(i) = dict_val;
            }
        }
        self.offset += count;
        Ok(())
    }

    #[inline(always)]
    fn consume_u8_slice(&mut self, indices: &[u8], check_bounds: bool) -> ParquetResult<()> {
        if check_bounds {
            if let Some(max_idx) = indices.iter().copied().max() {
                if (max_idx as u32) >= self.dict_len {
                    return Err(report_oob_u8(indices, self.dict_len));
                }
            }
        }
        self.append(indices);
        Ok(())
    }

    #[inline(always)]
    fn consume_u32_slice(&mut self, indices: &[u32], check_bounds: bool) -> ParquetResult<()> {
        if check_bounds {
            if let Some(max_idx) = indices.iter().copied().max() {
                if max_idx >= self.dict_len {
                    return Err(report_oob_u32(indices, self.dict_len));
                }
            }
        }
        self.append(indices);
        Ok(())
    }
}

impl<U, T: PrimitiveDictDecoder<U>> Pushable for RleDictionaryDecoder<'_, U, T>
where
    U: Copy + 'static,
{
    const SPREADS: bool = can_spread::<U>();

    fn push(&mut self) -> ParquetResult<()> {
        let idx = self.stream.next_index()?;
        if idx < self.dict.len() {
            // SAFETY: `reserve()` guaranteed space at `self.buffers_offset`.
            unsafe {
                *self.buffers_ptr.add(self.buffers_offset) = self.dict.get_dict_value(idx);
                self.buffers_offset += 1;
            }
            Ok(())
        } else {
            Err(fmt_err!(
                Layout,
                "index {} is out of dict bounds {} (row_offset={})",
                idx,
                self.dict.len(),
                self.buffers_offset
            ))
        }
    }

    fn push_null(&mut self) -> ParquetResult<()> {
        // SAFETY: `reserve()` guaranteed space at `self.buffers_offset`.
        unsafe {
            *self.buffers_ptr.add(self.buffers_offset) = self.null_value;
            self.buffers_offset += 1;
        }
        Ok(())
    }

    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        // SAFETY: `reserve()` guaranteed space for `count` elements from `self.buffers_offset`.
        let out = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        for i in 0..count {
            unsafe {
                *out.add(i) = self.null_value;
            }
        }
        self.buffers_offset += count;
        Ok(())
    }

    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        self.push_values(Values::Next(count))
    }

    fn push_values(&mut self, values: Values<'_>) -> ParquetResult<()> {
        let mut gather = PrimitiveGather {
            dict: &self.dict,
            dict_len: self.dict.len(),
            out_base: self.buffers_ptr,
            offset: self.buffers_offset,
        };
        let res = self.stream.consume(values, &mut gather);
        self.buffers_offset = gather.offset;
        res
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
        let total = self
            .buffers_offset
            .checked_add(count)
            .and_then(|n| n.checked_mul(std::mem::size_of::<U>()))
            .ok_or_else(|| fmt_err!(Layout, "requested reserve size exceeds usize limits"))?;
        if self.buffers.data_vec.len() < total {
            let additional = total - self.buffers.data_vec.len();
            make_room(&mut self.buffers.data_vec, additional, 1)?;
            // SAFETY: `total <= capacity` after `reserve()`.
            unsafe {
                self.buffers.data_vec.set_len(total);
            }
        }
        self.buffers_ptr = self.buffers.data_vec.as_mut_ptr().cast();
        Ok(())
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.stream.skip(count)
    }

    fn position(&self, _read: usize) -> ValuePosition {
        self.stream.position()
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.stream.resume(at)
    }
}

impl<'a, T: PrimitiveDictDecoder<U>, U> RleDictionaryDecoder<'a, U, T>
where
    U: Copy + 'static,
{
    pub fn try_new(
        buffer: &'a [u8],
        dict: T,
        row_count: usize,
        null_value: U,
        buffers: &'a mut ColumnChunkBuffers,
    ) -> ParquetResult<Self> {
        let (&num_bits, payload) = buffer.split_first().ok_or_else(|| {
            fmt_err!(
                Layout,
                "RLE dictionary page is missing the initial byte with bit width"
            )
        })?;
        let dict_len = dict.len();
        let stream = SimdRleStream::new(payload, num_bits as usize, row_count, dict_len);
        Ok(Self {
            dict,
            stream,
            _phantom: std::marker::PhantomData,
            buffers_ptr: buffers.data_vec.as_mut_ptr().cast(),
            buffers_offset: buffers.data_vec.len() / std::mem::size_of::<U>(),
            buffers,
            null_value,
        })
    }

    #[cfg(test)]
    fn try_new_with_tier(
        buffer: &'a [u8],
        dict: T,
        row_count: usize,
        null_value: U,
        buffers: &'a mut ColumnChunkBuffers,
        tier: Tier,
    ) -> ParquetResult<Self> {
        let (&num_bits, payload) = buffer.split_first().ok_or_else(|| {
            fmt_err!(
                Layout,
                "RLE dictionary page is missing the initial byte with bit width"
            )
        })?;
        let dict_len = dict.len();
        let stream =
            SimdRleStream::new_with_tier(payload, num_bits as usize, row_count, dict_len, tier);
        Ok(Self {
            dict,
            stream,
            _phantom: std::marker::PhantomData,
            buffers_ptr: buffers.data_vec.as_mut_ptr().cast(),
            buffers_offset: buffers.data_vec.len() / std::mem::size_of::<U>(),
            buffers,
            null_value,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::column_sink::{Pushable, Values};
    use crate::parquet_read::decoders::{
        rle_dictionary::PrimitiveDictDecoder, RleDictionaryDecoder,
    };
    use crate::parquet_read::ColumnChunkBuffers;

    fn encode_rle_data(values: &[u32], num_bits: u8) -> Vec<u8> {
        let mut buffer = vec![num_bits];
        parquet2::encoding::hybrid_rle::encode_u32(
            &mut buffer,
            values.iter().copied(),
            values.len(),
            num_bits as u32,
        )
        .unwrap();
        buffer
    }

    struct TestPrimitiveDictDecoder {
        values: Vec<i32>,
    }

    impl TestPrimitiveDictDecoder {
        fn new(values: Vec<i32>) -> Self {
            Self { values }
        }
    }

    impl PrimitiveDictDecoder<i32> for TestPrimitiveDictDecoder {
        #[inline]
        fn get_dict_value(&self, index: u32) -> i32 {
            self.values[index as usize]
        }

        #[inline]
        fn len(&self) -> u32 {
            self.values.len() as u32
        }
    }

    const I32_NULL: i32 = i32::MIN;

    fn create_test_buffers(allocator: &crate::allocator::QdbAllocator) -> ColumnChunkBuffers {
        ColumnChunkBuffers::new(allocator.clone())
    }

    fn read_i32_results(buffers: &ColumnChunkBuffers) -> Vec<i32> {
        buffers
            .data_vec
            .chunks(4)
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
            .collect()
    }

    fn read_i32_results_n(buffers: &ColumnChunkBuffers, count: usize) -> Vec<i32> {
        buffers.data_vec[..count * 4]
            .chunks(4)
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
            .collect()
    }

    // --- Basic push ---

    #[test]
    fn test_rle_dict_decoder_push_single_values() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![100, 200, 300]);
        let encoded = encode_rle_data(&[0, 1, 2, 1, 0], 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 5, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(5).unwrap();

        for _ in 0..5 {
            decoder.push().unwrap();
        }
        assert_eq!(read_i32_results(&buffers), vec![100, 200, 300, 200, 100]);
    }

    #[test]
    fn test_rle_dict_decoder_push_from_single_entry_dict() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![42]);
        // zero bit width: all indices are 0
        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 10, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(10).unwrap();

        for _ in 0..10 {
            decoder.push().unwrap();
        }
        assert_eq!(read_i32_results(&buffers), vec![42; 10]);
    }

    // --- push_slice ---

    #[test]
    fn test_rle_dict_decoder_push_slice_basic() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20, 30, 40, 50]);
        let values: Vec<u32> = vec![0, 1, 2, 3, 4, 4, 3, 2, 1, 0];
        let encoded = encode_rle_data(&values, 3);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 10, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(10).unwrap();
        decoder.push_slice(10).unwrap();

        assert_eq!(
            read_i32_results(&buffers),
            vec![10, 20, 30, 40, 50, 50, 40, 30, 20, 10]
        );
    }

    #[test]
    fn test_rle_dict_decoder_push_slice_repeated_values() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![111, 222]);
        // All same value → RLE encoding will likely use RLE runs
        let values: Vec<u32> = vec![0; 50];
        let encoded = encode_rle_data(&values, 1);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 50, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(50).unwrap();
        decoder.push_slice(50).unwrap();

        assert_eq!(read_i32_results(&buffers), vec![111; 50]);
    }

    #[test]
    fn test_rle_dict_decoder_push_slice_with_8bit_indices() {
        // 8 bits per index triggers the ByteIndices fast path in FastSlicerInner::decode
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict_values: Vec<i32> = (0..200).collect();
        let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
        let indices: Vec<u32> = (0..200).map(|i| i as u32).collect();
        let encoded = encode_rle_data(&indices, 8);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 200, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(200).unwrap();
        decoder.push_slice(200).unwrap();

        assert_eq!(read_i32_results(&buffers), dict_values);
    }

    #[test]
    fn test_rle_dict_decoder_push_slice_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![1, 2, 3]);
        let encoded = encode_rle_data(&[0, 1, 2], 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 3, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(0).unwrap();
        decoder.push_slice(0).unwrap();

        assert_eq!(read_i32_results(&buffers), Vec::<i32>::new());
    }

    #[test]
    fn test_rle_dict_decoder_push_slice_multiple_calls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20, 30, 40, 50]);
        let values: Vec<u32> = vec![0, 1, 2, 3, 4, 0, 1, 2, 3, 4];
        let encoded = encode_rle_data(&values, 3);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 10, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(10).unwrap();

        decoder.push_slice(3).unwrap();
        decoder.push_slice(4).unwrap();
        decoder.push_slice(3).unwrap();

        assert_eq!(
            read_i32_results(&buffers),
            vec![10, 20, 30, 40, 50, 10, 20, 30, 40, 50]
        );
    }

    // --- push_null / push_nulls ---

    #[test]
    fn test_rle_dict_decoder_push_null() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![100]);
        let encoded: Vec<u8> = vec![0]; // zero bit width

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 5, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(3).unwrap();

        decoder.push_null().unwrap();
        decoder.push_null().unwrap();
        decoder.push_null().unwrap();

        assert_eq!(read_i32_results(&buffers), vec![I32_NULL; 3]);
    }

    #[test]
    fn test_rle_dict_decoder_push_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![100]);
        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 5, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(7).unwrap();
        decoder.push_nulls(7).unwrap();

        assert_eq!(read_i32_results(&buffers), vec![I32_NULL; 7]);
    }

    #[test]
    fn test_rle_dict_decoder_push_nulls_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![100]);
        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 5, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(0).unwrap();
        decoder.push_nulls(0).unwrap();

        assert_eq!(read_i32_results(&buffers), Vec::<i32>::new());
    }

    // --- skip ---

    #[test]
    fn test_rle_dict_decoder_skip_then_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20, 30, 40, 50]);
        let values: Vec<u32> = vec![0, 1, 2, 3, 4];
        let encoded = encode_rle_data(&values, 3);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 5, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(3).unwrap();

        decoder.skip(2).unwrap();
        decoder.push_slice(3).unwrap();

        assert_eq!(read_i32_results(&buffers), vec![30, 40, 50]);
    }

    #[test]
    fn test_rle_dict_decoder_skip_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20, 30]);
        let values: Vec<u32> = vec![0, 1, 2];
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 3, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(1).unwrap();
        decoder.skip(0).unwrap();
        decoder.push().unwrap();

        assert_eq!(read_i32_results(&buffers), vec![10]);
    }

    #[test]
    fn test_rle_dict_decoder_skip_all() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20, 30]);
        let values: Vec<u32> = vec![0, 1, 2, 0, 1];
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 5, I32_NULL, &mut buffers).unwrap();
        decoder.skip(5).unwrap();

        assert_eq!(read_i32_results(&buffers), Vec::<i32>::new());
    }

    #[test]
    fn test_rle_dict_decoder_skip_large_across_runs() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dict_values: Vec<i32> = (0..16).collect();
        // Generate 200 values, skip to various positions
        let values: Vec<u32> = (0..200).map(|i| (i % 16) as u32).collect();
        let encoded = encode_rle_data(&values, 4);

        for skip in [0, 1, 31, 32, 33, 63, 64, 65, 99, 100, 150, 199] {
            let mut buffers = create_test_buffers(&allocator);
            let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
            let remaining = 200 - skip;
            let to_read = remaining.min(5);

            let mut decoder =
                RleDictionaryDecoder::try_new(&encoded, dict, 200, I32_NULL, &mut buffers).unwrap();
            decoder.reserve(to_read).unwrap();
            decoder.skip(skip).unwrap();
            decoder.push_slice(to_read).unwrap();

            let expected: Vec<i32> = (skip..skip + to_read).map(|i| (i % 16) as i32).collect();
            assert_eq!(read_i32_results(&buffers), expected, "skip={skip}");
        }
    }

    // --- Mixed operations ---

    #[test]
    fn test_rle_dict_decoder_mixed_push_null_skip() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20, 30, 40, 50, 60, 70, 80]);
        // positions:                                 0   1   2   3   4   5   6   7   8   9  10  11
        let values: Vec<u32> = vec![0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3, 4, 5, 6, 7];
        let encoded = encode_rle_data(&values, 3);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 16, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(10).unwrap();

        // push_slice(2): positions 0,1 → dict[0]=10, dict[1]=20
        decoder.push_slice(2).unwrap();
        // push_nulls(2): writes [NULL, NULL]
        decoder.push_nulls(2).unwrap();
        // skip(3): positions 2,3,4 → skipped
        decoder.skip(3).unwrap();
        // push(): position 5 → dict[5]=60
        decoder.push().unwrap();
        // push_null(): writes [NULL]
        decoder.push_null().unwrap();
        // push_slice(3): positions 6,7,8 → dict[6]=70, dict[7]=80, dict[0]=10
        decoder.push_slice(3).unwrap();
        // skip(2): positions 9,10 → skipped
        decoder.skip(2).unwrap();
        // push(): position 11 → dict[3]=40
        decoder.push().unwrap();

        assert_eq!(
            read_i32_results_n(&buffers, 10),
            vec![10, 20, I32_NULL, I32_NULL, 60, I32_NULL, 70, 80, 10, 40]
        );
    }

    #[test]
    fn test_rle_dict_decoder_interleaved_push_and_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![100, 200, 300, 400]);
        let values: Vec<u32> = vec![0, 1, 2, 3, 0, 1, 2, 3];
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 8, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(8).unwrap();

        decoder.push().unwrap(); // 100
        decoder.push_slice(2).unwrap(); // 200, 300
        decoder.push().unwrap(); // 400
        decoder.push().unwrap(); // 100
        decoder.push_slice(3).unwrap(); // 200, 300, 400

        assert_eq!(
            read_i32_results(&buffers),
            vec![100, 200, 300, 400, 100, 200, 300, 400]
        );
    }

    // --- Zero bit width ---

    #[test]
    fn test_rle_dict_decoder_zero_bit_width_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![999]);
        let encoded: Vec<u8> = vec![0]; // zero bit width

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 100, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(100).unwrap();
        decoder.push_slice(100).unwrap();

        assert_eq!(read_i32_results(&buffers), vec![999; 100]);
    }

    #[test]
    fn test_rle_dict_decoder_zero_bit_width_skip_then_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![42]);
        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 20, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(5).unwrap();
        decoder.skip(15).unwrap();
        decoder.push_slice(5).unwrap();

        assert_eq!(read_i32_results(&buffers), vec![42; 5]);
    }

    #[test]
    fn test_rle_dict_decoder_zero_bit_width_mixed() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![7]);
        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 20, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(8).unwrap();

        decoder.push().unwrap(); // 7
        decoder.skip(3).unwrap();
        decoder.push_null().unwrap(); // NULL
        decoder.push_slice(3).unwrap(); // 7, 7, 7
        decoder.skip(5).unwrap();
        decoder.push_nulls(2).unwrap(); // NULL, NULL
        decoder.push().unwrap(); // 7

        assert_eq!(
            read_i32_results(&buffers),
            vec![7, I32_NULL, 7, 7, 7, I32_NULL, I32_NULL, 7]
        );
    }

    // --- Out-of-bounds dictionary index ---

    #[test]
    fn numbered_indexes_lie_within_the_dictionary() {
        let tas = TestAllocatorState::new();
        for num_bits in [3, 8, 12, 16, 20] {
            // index 6 of value 40 is behind the dictionary
            let indexes: Vec<u32> = (0..64).map(|i| if i == 40 { 6 } else { i % 5 }).collect();
            let buffer = encode_rle_data(&indexes, num_bits);
            // few values of the pack, many of them, and both without value 40
            let many: Vec<i64> = (0..64).step_by(2).collect();
            let others: Vec<i64> = (1..64).step_by(2).collect();
            for (numbers, is_inside) in [
                (&[7, 40, 50][..], false),
                (&[7, 39, 41], true),
                (&many[..], false),
                (&others[..], true),
            ] {
                let mut bufs = ColumnChunkBuffers::new(tas.allocator());
                let dict = TestPrimitiveDictDecoder::new(vec![10, 11, 12, 13, 14]);
                let mut decoder =
                    RleDictionaryDecoder::try_new(&buffer, dict, 64, i32::MIN, &mut bufs).unwrap();
                decoder.reserve(numbers.len()).unwrap();
                let result = decoder.push_values(Values::Numbers { numbers, next: 0 });
                if is_inside {
                    result.unwrap();
                    let expected: Vec<i32> = numbers.iter().map(|&i| 10 + i as i32 % 5).collect();
                    let (rows, _) = bufs.data_vec.as_chunks::<4>();
                    let rows: Vec<i32> = rows.iter().map(|row| i32::from_le_bytes(*row)).collect();
                    assert_eq!(expected, rows, "{num_bits} bits");
                } else {
                    let error = result.unwrap_err().to_string();
                    assert!(
                        error.contains("index 6 is out of dict bounds 5"),
                        "{num_bits} bits: {error}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_rle_dict_decoder_oob_index_in_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20]); // len=2
                                                                // Index 5 is out of bounds
        let values: Vec<u32> = vec![0, 1, 5];
        let encoded = encode_rle_data(&values, 3);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 3, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(3).unwrap();

        decoder.push().unwrap(); // ok: 10
        decoder.push().unwrap(); // ok: 20
        assert!(decoder.push().is_err()); // oob index 5
    }

    #[test]
    fn test_rle_dict_decoder_oob_index_in_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20]); // len=2
        let values: Vec<u32> = vec![0, 1, 0, 3, 0]; // index 3 is oob
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 5, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(5).unwrap();
        assert!(decoder.push_slice(5).is_err()); // oob index 3
    }

    // --- Large data spanning multiple runs ---

    #[test]
    fn test_rle_dict_decoder_large_bitpacked() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        // 16 dictionary values, 1000 entries
        let dict_values: Vec<i32> = (0..16).map(|i| i * 100).collect();
        let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
        let values: Vec<u32> = (0..1000).map(|i| (i % 16) as u32).collect();
        let encoded = encode_rle_data(&values, 4);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 1000, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(1000).unwrap();
        decoder.push_slice(1000).unwrap();

        let expected: Vec<i32> = (0..1000).map(|i| (i % 16) * 100).collect();
        assert_eq!(read_i32_results(&buffers), expected);
    }

    #[test]
    fn test_rle_dict_decoder_large_with_incremental_reads() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict_values: Vec<i32> = (0..8).map(|i| i * 10).collect();
        let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
        let values: Vec<u32> = (0..500).map(|i| (i % 8) as u32).collect();
        let encoded = encode_rle_data(&values, 3);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 500, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(500).unwrap();

        // Read in small chunks to stress the cross-run boundary logic
        for _ in 0..50 {
            decoder.push_slice(10).unwrap();
        }

        let expected: Vec<i32> = (0..500).map(|i| (i % 8) * 10).collect();
        assert_eq!(read_i32_results(&buffers), expected);
    }

    #[test]
    fn test_rle_dict_decoder_large_push_one_by_one() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict_values: Vec<i32> = vec![1, 2, 3, 4];
        let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
        let values: Vec<u32> = (0..200).map(|i| (i % 4) as u32).collect();
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 200, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(200).unwrap();

        for _ in 0..200 {
            decoder.push().unwrap();
        }

        let expected: Vec<i32> = (0..200).map(|i| (i % 4) + 1).collect();
        assert_eq!(read_i32_results(&buffers), expected);
    }

    // --- push_slice crossing RLE/bitpacked run boundaries ---

    #[test]
    fn test_rle_dict_decoder_push_slice_crossing_run_boundaries() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        // Bitpacked runs are typically groups of 8 values.
        // We create 80 values (10 groups of 8) and read across boundaries.
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20, 30, 40]);
        let values: Vec<u32> = (0..80).map(|i| (i % 4) as u32).collect();
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 80, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(80).unwrap();

        // Read in chunk sizes that don't align with bitpacked groups of 8
        decoder.push_slice(3).unwrap();
        decoder.push_slice(7).unwrap();
        decoder.push_slice(13).unwrap();
        decoder.push_slice(25).unwrap();
        decoder.push_slice(32).unwrap();

        let expected: Vec<i32> = (0..80).map(|i| [10, 20, 30, 40][i % 4]).collect();
        assert_eq!(read_i32_results(&buffers), expected);
    }

    // --- Different null values ---

    #[test]
    fn test_rle_dict_decoder_custom_null_value() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![1, 2]);
        let values: Vec<u32> = vec![0, 1, 0, 1];
        let encoded = encode_rle_data(&values, 1);
        let custom_null: i32 = -1;

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 4, custom_null, &mut buffers).unwrap();
        decoder.reserve(6).unwrap();

        decoder.push().unwrap(); // 1
        decoder.push_null().unwrap(); // -1
        decoder.push().unwrap(); // 2
        decoder.push_nulls(2).unwrap(); // -1, -1
        decoder.push().unwrap(); // 1

        assert_eq!(read_i32_results(&buffers), vec![1, -1, 2, -1, -1, 1]);
    }

    // --- reserve growing the buffer ---

    #[test]
    fn test_rle_dict_decoder_reserve_grows_buffer() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20, 30]);
        let values: Vec<u32> = (0..100).map(|i| (i % 3) as u32).collect();
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 100, I32_NULL, &mut buffers).unwrap();

        // Reserve in stages to test buffer growth and pointer refresh
        decoder.reserve(10).unwrap();
        decoder.push_slice(10).unwrap();

        decoder.reserve(40).unwrap();
        decoder.push_slice(40).unwrap();

        decoder.reserve(50).unwrap();
        decoder.push_slice(50).unwrap();

        let expected: Vec<i32> = (0..100).map(|i| [10, 20, 30][i % 3]).collect();
        assert_eq!(read_i32_results_n(&buffers, 100), expected);
    }

    // --- Bit width variations ---

    #[test]
    fn test_rle_dict_decoder_1bit() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![0, 1]);
        let values: Vec<u32> = (0..64).map(|i| (i % 2) as u32).collect();
        let encoded = encode_rle_data(&values, 1);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 64, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(64).unwrap();
        decoder.push_slice(64).unwrap();

        let expected: Vec<i32> = (0..64).map(|i| i % 2).collect();
        assert_eq!(read_i32_results(&buffers), expected);
    }

    #[test]
    fn test_rle_dict_decoder_2bit() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![100, 200, 300, 400]);
        let values: Vec<u32> = (0..64).map(|i| (i % 4) as u32).collect();
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 64, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(64).unwrap();
        decoder.push_slice(64).unwrap();

        let expected: Vec<i32> = (0..64).map(|i| [100, 200, 300, 400][i % 4]).collect();
        assert_eq!(read_i32_results(&buffers), expected);
    }

    #[test]
    fn test_rle_dict_decoder_4bit() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict_values: Vec<i32> = (0..16).collect();
        let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
        let values: Vec<u32> = (0..128).map(|i| (i % 16) as u32).collect();
        let encoded = encode_rle_data(&values, 4);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 128, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(128).unwrap();
        decoder.push_slice(128).unwrap();

        let expected: Vec<i32> = (0..128).map(|i| i % 16).collect();
        assert_eq!(read_i32_results(&buffers), expected);
    }

    // --- Consistency: push vs push_slice produce same results ---

    #[test]
    fn test_rle_dict_decoder_push_vs_push_slice_consistency() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dict_values: Vec<i32> = (0..8).map(|i| (i + 1) * 10).collect();
        let values: Vec<u32> = (0..100).map(|i| (i % 8) as u32).collect();
        let encoded = encode_rle_data(&values, 3);

        // Method 1: push one-by-one
        let mut buffers1 = create_test_buffers(&allocator);
        {
            let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
            let mut decoder =
                RleDictionaryDecoder::try_new(&encoded, dict, 100, I32_NULL, &mut buffers1)
                    .unwrap();
            decoder.reserve(100).unwrap();
            for _ in 0..100 {
                decoder.push().unwrap();
            }
        }

        // Method 2: push_slice all at once
        let mut buffers2 = create_test_buffers(&allocator);
        {
            let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
            let mut decoder =
                RleDictionaryDecoder::try_new(&encoded, dict, 100, I32_NULL, &mut buffers2)
                    .unwrap();
            decoder.reserve(100).unwrap();
            decoder.push_slice(100).unwrap();
        }

        // Method 3: push_slice in small chunks
        let mut buffers3 = create_test_buffers(&allocator);
        {
            let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
            let mut decoder =
                RleDictionaryDecoder::try_new(&encoded, dict, 100, I32_NULL, &mut buffers3)
                    .unwrap();
            decoder.reserve(100).unwrap();
            for _ in 0..20 {
                decoder.push_slice(5).unwrap();
            }
        }

        let r1 = read_i32_results(&buffers1);
        let r2 = read_i32_results(&buffers2);
        let r3 = read_i32_results(&buffers3);
        assert_eq!(r1, r2, "push vs push_slice(all)");
        assert_eq!(r1, r3, "push vs push_slice(chunks)");
    }

    // --- Skip + push_slice consistency ---

    #[test]
    fn test_rle_dict_decoder_skip_push_consistency() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dict_values: Vec<i32> = (0..8).map(|i| (i + 1) * 10).collect();
        let values: Vec<u32> = (0..100).map(|i| (i % 8) as u32).collect();
        let encoded = encode_rle_data(&values, 3);

        // Reference: push all, then compare slices
        let mut ref_buffers = create_test_buffers(&allocator);
        {
            let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
            let mut decoder =
                RleDictionaryDecoder::try_new(&encoded, dict, 100, I32_NULL, &mut ref_buffers)
                    .unwrap();
            decoder.reserve(100).unwrap();
            decoder.push_slice(100).unwrap();
        }
        let reference = read_i32_results(&ref_buffers);

        // Test: skip N, then push remaining
        for skip in [0, 1, 7, 8, 9, 31, 32, 33, 50, 63, 64, 65, 99] {
            let mut buffers = create_test_buffers(&allocator);
            let remaining = 100 - skip;
            let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
            let mut decoder =
                RleDictionaryDecoder::try_new(&encoded, dict, 100, I32_NULL, &mut buffers).unwrap();
            decoder.reserve(remaining).unwrap();
            decoder.skip(skip).unwrap();
            decoder.push_slice(remaining).unwrap();
            assert_eq!(
                read_i32_results(&buffers),
                reference[skip..].to_vec(),
                "skip={skip}"
            );
        }
    }

    // --- i64 type test (to verify generic type parameter works) ---

    struct TestI64DictDecoder {
        values: Vec<i64>,
    }

    impl PrimitiveDictDecoder<i64> for TestI64DictDecoder {
        fn get_dict_value(&self, index: u32) -> i64 {
            self.values[index as usize]
        }
        fn len(&self) -> u32 {
            self.values.len() as u32
        }
    }

    #[test]
    fn test_rle_dict_decoder_i64_type() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestI64DictDecoder {
            values: vec![1_000_000_000_000, 2_000_000_000_000, 3_000_000_000_000],
        };
        let values: Vec<u32> = vec![0, 1, 2, 0, 1, 2];
        let encoded = encode_rle_data(&values, 2);
        let null_val: i64 = i64::MIN;

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 6, null_val, &mut buffers).unwrap();
        decoder.reserve(8).unwrap();

        decoder.push_slice(2).unwrap();
        decoder.push_null().unwrap();
        decoder.push_slice(2).unwrap();
        decoder.push_nulls(2).unwrap();
        decoder.push().unwrap();

        let results: Vec<i64> = buffers
            .data_vec
            .chunks(8)
            .map(|c| i64::from_le_bytes(c.try_into().unwrap()))
            .collect();
        // push_slice(2) → indices [0,1] → [1T, 2T]
        // push_null() → [MIN]
        // push_slice(2) → indices [2,0] → [3T, 1T]
        // push_nulls(2) → [MIN, MIN]
        // push() → index [1] → [2T]
        assert_eq!(
            results,
            vec![
                1_000_000_000_000,
                2_000_000_000_000,
                i64::MIN,
                3_000_000_000_000,
                1_000_000_000_000,
                i64::MIN,
                i64::MIN,
                2_000_000_000_000,
            ]
        );
    }

    #[test]
    fn test_rle_dict_decoder_error_propagation() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10]); // len=1
        let values: Vec<u32> = vec![0, 5, 0]; // index 5 is oob
        let encoded = encode_rle_data(&values, 3);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 3, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(3).unwrap();

        decoder.push().unwrap(); // ok
        assert!(decoder.push().is_err()); // sets error internall
    }

    // --- Alternating RLE runs: values that repeat to trigger RLE encoding ---

    #[test]
    fn test_rle_dict_decoder_alternating_rle_runs() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![100, 200, 300]);
        // Create data with long runs of the same value (will be RLE encoded)
        let mut values: Vec<u32> = Vec::new();
        values.extend(std::iter::repeat_n(0, 30));
        values.extend(std::iter::repeat_n(1, 30));
        values.extend(std::iter::repeat_n(2, 30));
        let encoded = encode_rle_data(&values, 2);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 90, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(90).unwrap();

        // Read across RLE run boundaries
        decoder.push_slice(25).unwrap(); // 25 × 100
        decoder.push_slice(20).unwrap(); // 5 × 100, 15 × 200
        decoder.push_slice(20).unwrap(); // 15 × 200, 5 × 300
        decoder.push_slice(25).unwrap(); // 25 × 300

        let mut expected = Vec::new();
        expected.extend(std::iter::repeat_n(100, 30));
        expected.extend(std::iter::repeat_n(200, 30));
        expected.extend(std::iter::repeat_n(300, 30));
        assert_eq!(read_i32_results(&buffers), expected);
    }

    // --- Edge case: exactly one value ---

    #[test]
    fn test_rle_dict_decoder_single_value() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![42, 99]);
        let values: Vec<u32> = vec![1];
        let encoded = encode_rle_data(&values, 1);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 1, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(1).unwrap();
        decoder.push().unwrap();

        assert_eq!(read_i32_results(&buffers), vec![99]);
    }

    #[test]
    fn test_rle_dict_decoder_single_value_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![42, 99]);
        let values: Vec<u32> = vec![1];
        let encoded = encode_rle_data(&values, 1);

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 1, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(1).unwrap();
        decoder.push_slice(1).unwrap();

        assert_eq!(read_i32_results(&buffers), vec![99]);
    }

    #[test]
    fn test_rle_dict_decoder_bitwidth_over_32_errors() {
        // A foreign RLE_DICTIONARY page whose index bit width (40) exceeds the
        // 32-bit u32 the indices unpack into. bitpacked::Decoder::<u32> only
        // generates unpack arms for 0..=32; a wider width would reach
        // unreachable!("invalid num_bits 40") and abort the JVM across JNI.
        // The decode must surface a clean error instead. Wire format:
        // [40 = bit width, 0x03 = bitpacked indicator (1 group of 8 indices),
        // then 40 data bytes = 8 * 40 bits].
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![100, 200, 300]);

        let mut encoded = vec![40u8, 0x03];
        encoded.extend(std::iter::repeat_n(0u8, 40));

        let mut decoder =
            RleDictionaryDecoder::try_new(&encoded, dict, 8, I32_NULL, &mut buffers).unwrap();
        decoder.reserve(8).unwrap();
        let err = decoder.push().unwrap_err();
        assert!(
            format!("{err}").contains("exceeds"),
            "expected a clean bit-width error, got: {err}"
        );
        // The rejected decode must free everything it allocated on the way to the
        // error: no leak across JNI on the abort-class path it replaces.
        drop(decoder);
        drop(buffers);
        assert_eq!(tas.rss_mem_used(), 0, "decode error path leaked memory");
    }

    fn all_supported_tiers() -> Vec<crate::kernel::simd::Tier> {
        crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| crate::kernel::simd::Tier::new(isa).ok())
            .collect()
    }

    /// Manually builds a hybrid-RLE buffer with a bitpacked run whose trailing unused
    /// slots (up to a multiple of 8) are poisoned with all-ones bits.
    fn encode_bitpacked_with_poison_tail(values: &[u32], num_bits: usize) -> Vec<u8> {
        let mut out = vec![num_bits as u8];
        if num_bits == 0 {
            return out;
        }
        let groups = values.len().div_ceil(8).max(1);
        let mut hdr = ((groups as u64) << 1) | 1;
        while hdr >= 0x80 {
            out.push((hdr as u8) | 0x80);
            hdr >>= 7;
        }
        out.push(hdr as u8);
        let start = out.len();
        out.resize(start + groups * num_bits, 0);
        let mask: u32 = if num_bits == 32 {
            u32::MAX
        } else {
            (1u32 << num_bits) - 1
        };
        for i in 0..groups * 8 {
            let v = values.get(i).copied().unwrap_or(mask);
            for b in 0..num_bits {
                if (v >> b) & 1 != 0 {
                    let bit = i * num_bits + b;
                    out[start + bit / 8] |= 1u8 << (bit % 8);
                }
            }
        }
        out
    }

    fn encode_rle_run_raw(value: u32, run_length: usize, num_bits: usize) -> Vec<u8> {
        let mut out = vec![num_bits as u8];
        let mut hdr = (run_length as u64) << 1;
        while hdr >= 0x80 {
            out.push((hdr as u8) | 0x80);
            hdr >>= 7;
        }
        out.push(hdr as u8);
        let rle_bytes = num_bits.div_ceil(8);
        out.extend_from_slice(&value.to_le_bytes()[..rle_bytes]);
        out
    }

    #[test]
    fn test_rle_dict_all_widths_counts_and_tiers() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();
        let counts = [0usize, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 504, 1024];

        for width in 0..=32usize {
            let dict_len = if width == 0 {
                1
            } else if width <= 8 {
                // Mix guaranteed and non-guaranteed dict lengths.
                if width % 2 == 0 {
                    1usize << width
                } else {
                    (1usize << width) - 1
                }
            } else if width == 16 {
                65_536
            } else {
                300
            };
            let dict_values: Vec<i32> = (0..dict_len)
                .map(|i| (i as i32).wrapping_mul(7) - 5)
                .collect();

            for &count in &counts {
                let mut state = 0x517C_C1B7_2722_0A95u64 ^ ((width as u64) << 12) ^ count as u64;
                let indices: Vec<u32> = (0..count)
                    .map(|_| {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1_442_695_040_888_963_407);
                        ((state >> 32) as usize % dict_len) as u32
                    })
                    .collect();
                let encoded = encode_bitpacked_with_poison_tail(&indices, width);
                let expected: Vec<i32> = indices
                    .iter()
                    .map(|&idx| dict_values[idx as usize])
                    .collect();

                for &tier in &tiers {
                    // Full push_slice
                    let mut buffers = create_test_buffers(&allocator);
                    let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
                    let mut dec = RleDictionaryDecoder::try_new_with_tier(
                        &encoded,
                        dict,
                        count,
                        I32_NULL,
                        &mut buffers,
                        tier,
                    )
                    .unwrap();
                    dec.reserve(count).unwrap();
                    dec.push_slice(count).unwrap();
                    assert_eq!(
                        read_i32_results(&buffers),
                        expected,
                        "push_slice mismatch tier={tier:?} width={width} count={count}"
                    );

                    // Skip + partial reads + push()
                    if count > 0 {
                        let skip = count / 3;
                        let rem = count - skip;
                        let mut buffers2 = create_test_buffers(&allocator);
                        let dict2 = TestPrimitiveDictDecoder::new(dict_values.clone());
                        let mut dec2 = RleDictionaryDecoder::try_new_with_tier(
                            &encoded,
                            dict2,
                            count,
                            I32_NULL,
                            &mut buffers2,
                            tier,
                        )
                        .unwrap();
                        dec2.reserve(rem).unwrap();
                        dec2.skip(skip).unwrap();
                        let mut left = rem;
                        if left > 0 {
                            dec2.push().unwrap();
                            left -= 1;
                        }
                        if left > 7 {
                            dec2.push_slice(7).unwrap();
                            left -= 7;
                        }
                        dec2.push_slice(left).unwrap();
                        assert_eq!(
                            read_i32_results(&buffers2),
                            expected[skip..],
                            "skip+mixed mismatch tier={tier:?} width={width} count={count} skip={skip}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_rle_dict_power_of_two_dict_len_boundaries() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();

        for (width, dict_lens) in [
            (4usize, &[15usize, 16, 17][..]),
            (8usize, &[255usize, 256, 257][..]),
            (16usize, &[65_535usize, 65_536, 65_537][..]),
        ] {
            for &dict_len in dict_lens {
                let dict_values: Vec<i32> = (0..dict_len).map(|i| i as i32 + 10).collect();
                let count = 135usize;
                let max_valid = dict_len.min(1usize << width);
                let indices: Vec<u32> = (0..count).map(|i| (i % max_valid) as u32).collect();
                let encoded = encode_bitpacked_with_poison_tail(&indices, width);
                let expected: Vec<i32> = indices
                    .iter()
                    .map(|&idx| dict_values[idx as usize])
                    .collect();

                for &tier in &tiers {
                    let mut buffers = create_test_buffers(&allocator);
                    let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
                    let mut dec = RleDictionaryDecoder::try_new_with_tier(
                        &encoded,
                        dict,
                        count,
                        I32_NULL,
                        &mut buffers,
                        tier,
                    )
                    .unwrap();
                    dec.reserve(count).unwrap();
                    dec.push_slice(count).unwrap();
                    assert_eq!(read_i32_results(&buffers), expected);
                }

                // If 2^width > dict_len, placing index == dict_len must error cleanly.
                if (1usize << width) > dict_len {
                    for &bad_pos in &[0usize, 31, 32, 63, 64, count - 1] {
                        let mut bad = indices.clone();
                        bad[bad_pos] = dict_len as u32;
                        let bad_enc = encode_bitpacked_with_poison_tail(&bad, width);
                        for &tier in &tiers {
                            let mut buffers = create_test_buffers(&allocator);
                            let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
                            let mut dec = RleDictionaryDecoder::try_new_with_tier(
                                &bad_enc,
                                dict,
                                count,
                                I32_NULL,
                                &mut buffers,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(count).unwrap();
                            let err = dec.push_slice(count).unwrap_err();
                            assert_eq!(
                                err.to_string(),
                                format!("index {dict_len} is out of dict bounds {dict_len}"),
                                "tier={tier:?} width={width} dict_len={dict_len} bad_pos={bad_pos}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_rle_dict_hostile_rle_run_when_bounds_guaranteed_still_validates() {
        // num_bits=4 with dict_len=16 satisfies 2^4 <= 16 (bounds guaranteed for bitpacked),
        // but an RLE run carries ceil8(4) = 1 full byte and can encode value 255 >= 16!
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dict_values: Vec<i32> = (0..16).collect();
        let encoded = encode_rle_run_raw(255, 10, 4);

        for tier in all_supported_tiers() {
            let mut buffers = create_test_buffers(&allocator);
            let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
            let mut dec = RleDictionaryDecoder::try_new_with_tier(
                &encoded,
                dict,
                10,
                I32_NULL,
                &mut buffers,
                tier,
            )
            .unwrap();
            dec.reserve(10).unwrap();
            let err = dec.push_slice(10).unwrap_err();
            assert_eq!(err.to_string(), "index 255 is out of dict bounds 16");
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_rle_dict_hostile_zero_length_runs_do_not_stack_overflow() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let dict = TestPrimitiveDictDecoder::new(vec![10, 20]);
        // 20,000 zero-length RLE runs (indicator = 0x00, value byte = 0x00) followed by a valid run.
        let mut encoded = vec![1u8];
        for _ in 0..20_000 {
            encoded.push(0x00);
            encoded.push(0x00);
        }
        // Final RLE run of 2 copies of index 1
        encoded.push(2 << 1);
        encoded.push(1);

        let mut dec =
            RleDictionaryDecoder::try_new(&encoded, dict, 2, I32_NULL, &mut buffers).unwrap();
        dec.reserve(2).unwrap();
        dec.push().unwrap();
        dec.push().unwrap();
        assert_eq!(read_i32_results(&buffers), vec![20, 20]);
    }

    #[test]
    fn test_rle_dict_wide_oob_errors_across_tiers() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();
        let dict_values: Vec<i32> = (0..10).map(|i| i * 100).collect();
        let dict_len = dict_values.len() as u32;
        let count = 70usize;

        for width in [9usize, 10, 15, 17, 25, 26, 32] {
            for &bad_pos in &[0usize, 31, 32, 63, count - 1] {
                let mut indices = vec![2u32; count];
                indices[bad_pos] = dict_len;
                let encoded = encode_bitpacked_with_poison_tail(&indices, width);

                for &tier in &tiers {
                    let mut buffers = create_test_buffers(&allocator);
                    let dict = TestPrimitiveDictDecoder::new(dict_values.clone());
                    let mut dec = RleDictionaryDecoder::try_new_with_tier(
                        &encoded,
                        dict,
                        count,
                        I32_NULL,
                        &mut buffers,
                        tier,
                    )
                    .unwrap();
                    dec.reserve(count).unwrap();
                    let err = dec.push_slice(count).unwrap_err();
                    assert_eq!(
                        err.to_string(),
                        format!("index {dict_len} is out of dict bounds {dict_len}"),
                        "tier={tier:?} width={width} bad_pos={bad_pos}"
                    );
                }
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_rle_dict_empty_dict_and_all_null_over_32_bitwidth() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();

        for &tier in &tiers {
            // Empty dictionary with num_bits = 0: push_nulls and push_slice(0) succeed; value read errors.
            {
                let mut buffers = create_test_buffers(&allocator);
                let dict = TestPrimitiveDictDecoder::new(Vec::new());
                let enc_zero = vec![0u8];
                let mut dec = RleDictionaryDecoder::try_new_with_tier(
                    &enc_zero,
                    dict,
                    5,
                    I32_NULL,
                    &mut buffers,
                    tier,
                )
                .unwrap();
                dec.reserve(5).unwrap();
                dec.push_slice(0).unwrap();
                dec.push_nulls(5).unwrap();
                let err = dec.push().unwrap_err();
                assert!(
                    err.to_string().contains("index 0 is out of dict bounds 0"),
                    "unexpected error: {err}"
                );
                assert_eq!(read_i32_results(&buffers), vec![I32_NULL; 5]);
            }

            // Empty dictionary with bitpacked runs (1-bit and 8-bit) and RLE run.
            for enc in [
                encode_bitpacked_with_poison_tail(&[0, 0, 0, 0], 1),
                encode_bitpacked_with_poison_tail(&[0, 0, 0, 0], 8),
                encode_rle_run_raw(0, 4, 1),
            ] {
                let mut buffers = create_test_buffers(&allocator);
                let dict = TestPrimitiveDictDecoder::new(Vec::new());
                let mut dec = RleDictionaryDecoder::try_new_with_tier(
                    &enc,
                    dict,
                    4,
                    I32_NULL,
                    &mut buffers,
                    tier,
                )
                .unwrap();
                dec.reserve(4).unwrap();
                let err = dec.push_slice(4).unwrap_err();
                assert_eq!(err.to_string(), "index 0 is out of dict bounds 0");
            }

            // All-null page with num_bits > 32: construction and push_nulls succeed; value read errors.
            {
                let mut buffers = create_test_buffers(&allocator);
                let dict = TestPrimitiveDictDecoder::new(Vec::new());
                let bad_width_page = vec![40u8, 0, 0, 0];
                let mut dec = RleDictionaryDecoder::try_new_with_tier(
                    &bad_width_page,
                    dict,
                    10,
                    I32_NULL,
                    &mut buffers,
                    tier,
                )
                .unwrap();
                dec.reserve(10).unwrap();
                dec.push_nulls(10).unwrap();
                let err = dec.push_slice(1).unwrap_err();
                assert!(
                    err.to_string().contains("exceeds"),
                    "unexpected error: {err}"
                );
                assert_eq!(read_i32_results(&buffers), vec![I32_NULL; 10]);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_rle_dict_reserve_overflow_and_oom_fault_injection() {
        use crate::parquet::error::ParquetErrorReason;

        let encoded = encode_bitpacked_with_poison_tail(&[0, 1, 0, 1], 1);
        {
            let tas = TestAllocatorState::new();
            let allocator = tas.allocator();
            let mut buffers = create_test_buffers(&allocator);
            let dict = TestPrimitiveDictDecoder::new(vec![10, 20]);
            let mut dec =
                RleDictionaryDecoder::try_new(&encoded, dict, 4, I32_NULL, &mut buffers).unwrap();
            let err = dec.reserve(usize::MAX).unwrap_err();
            assert!(err.to_string().contains("exceeds usize limits"));
        }

        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(64);
        let allocator = tas.allocator();
        {
            let mut buffers = create_test_buffers(&allocator);
            let dict = TestPrimitiveDictDecoder::new(vec![10, 20]);
            let mut dec =
                RleDictionaryDecoder::try_new(&encoded, dict, 1000, I32_NULL, &mut buffers)
                    .unwrap();
            let err = dec.reserve(1000).unwrap_err();
            assert!(
                matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)),
                "expected OutOfMemory, got: {err:?}"
            );
        }
        assert_eq!(tas.rss_mem_used(), 0, "OOM error path leaked memory");
    }
}
