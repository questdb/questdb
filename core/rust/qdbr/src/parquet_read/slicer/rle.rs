use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::decoders::{RepeatN, RleIterator, VarDictDecoder};
use crate::parquet_read::slicer::{ByteSink, DataPageSlicer};
use parquet2::encoding::bitpacked;
use parquet2::encoding::hybrid_rle::{Decoder, HybridEncoded};

struct SlicerInner<'a> {
    decoder: Option<Decoder<'a>>,
    data: RleIterator<'a>,
    sliced_row_count: usize,
}

impl<'a> SlicerInner<'a> {
    fn new(decoder: Option<Decoder<'a>>, iter: RleIterator<'a>, sliced_row_count: usize) -> Self {
        Self { decoder, data: iter, sliced_row_count }
    }

    fn decode(&mut self) -> ParquetResult<()> {
        let iter_err = || Err(fmt_err!(Layout, "Unexpected end of rle iterator"));

        let Some(ref mut decoder) = self.decoder else {
            return iter_err();
        };

        let num_bits = decoder.num_bits();
        if num_bits == 0 || num_bits > 32 {
            return Err(fmt_err!(
                Layout,
                "RLE dictionary bit width {num_bits} exceeds 32"
            ));
        }

        // Loop iteratively over any zero-length runs (valid in Parquet hybrid-RLE) so
        // callers never recurse or overflow the stack on adversarial run sequences.
        loop {
            let Some(run) = decoder.next() else {
                return iter_err();
            };

            match run? {
                HybridEncoded::Bitpacked(values) => {
                    let total_bits = values.len().checked_mul(8).ok_or_else(|| {
                        fmt_err!(
                            Layout,
                            "bitpacked run byte length {} overflows",
                            values.len()
                        )
                    })?;
                    let count = total_bits / num_bits;
                    if count == 0 {
                        continue;
                    }
                    let inner_decoder =
                        bitpacked::Decoder::<u32>::try_new(values, num_bits, count)?;
                    self.data = RleIterator::Bitpacked(inner_decoder);
                    return Ok(());
                }
                HybridEncoded::Rle(pack, repeat) => {
                    if repeat == 0 {
                        continue;
                    }
                    let mut bytes = [0u8; std::mem::size_of::<u32>()];
                    pack.iter().zip(bytes.iter_mut()).for_each(|(src, dst)| {
                        *dst = *src;
                    });
                    let value = u32::from_le_bytes(bytes);
                    let iterator = RepeatN::new(value, repeat);
                    self.data = RleIterator::Rle(iterator);
                    return Ok(());
                }
            }
        }
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        let mut remaining = count;
        while remaining > 0 {
            let skipped = self.data.skip(remaining);
            remaining -= skipped;

            if remaining > 0 {
                self.decode()?;
            }
        }
        Ok(())
    }

    fn count(&self) -> usize {
        self.sliced_row_count
    }
}

pub struct RleDictionarySlicer<'a, T: VarDictDecoder> {
    dict: T,
    inner: SlicerInner<'a>,
}

impl<T: VarDictDecoder> DataPageSlicer for RleDictionarySlicer<'_, T> {
    // TODO(amunra): Clean this up -- non-idiomatic Rust code -- Should this just be a
    //               fn next(&mut self) -> Option<Result<&[u8], ParquetReadError>> ?
    fn next(&mut self) -> ParquetResult<&[u8]> {
        let idx = loop {
            if let Some(idx) = self.inner.data.next() {
                break idx;
            }
            self.inner.decode()?;
        };
        if idx < self.dict.len() {
            Ok(self.dict.get_dict_value(idx))
        } else {
            Err(fmt_err!(
                Layout,
                "index {} is out of dict bounds {}",
                idx,
                self.dict.len()
            ))
        }
    }

    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        let idx = loop {
            if let Some(idx) = self.inner.data.next() {
                break idx;
            }
            self.inner.decode()?;
        };
        if idx < self.dict.len() {
            dest.extend_from_slice(self.dict.get_dict_value(idx))
        } else {
            Err(fmt_err!(
                Layout,
                "index {} is out of dict bounds {}",
                idx,
                self.dict.len()
            ))
        }
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        for _ in 0..count {
            self.next_into(dest)?;
        }
        Ok(())
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.inner.skip(count)?;
        Ok(())
    }

    fn count(&self) -> usize {
        self.inner.count()
    }

    fn data_size(&mut self) -> ParquetResult<usize> {
        Ok((self.inner.sliced_row_count as f32 * self.dict.avg_key_len()) as usize)
    }

    fn data_size_for(&mut self, value_rows: usize, _page_rows: usize) -> ParquetResult<usize> {
        Ok((value_rows as f32 * self.dict.avg_key_len()) as usize)
    }
}

impl<'a, T: VarDictDecoder> RleDictionarySlicer<'a, T> {
    pub fn try_new(
        mut buffer: &'a [u8],
        dict: T,
        row_count: usize,
        sliced_row_count: usize,
    ) -> ParquetResult<Self> {
        // A foreign or corrupt dictionary page can arrive with an empty values
        // buffer (no leading bit-width byte). Indexing buffer[0] would panic and
        // abort the JVM across the JNI boundary; surface a clean error instead.
        // Mirrors the guard in RleDictionaryDecoder::try_new.
        let num_bits = buffer.first().copied().ok_or_else(|| {
            fmt_err!(
                Layout,
                "RLE dictionary page is missing the initial byte with bit width"
            )
        })?;
        if num_bits > 0 {
            buffer = &buffer[1..];
            let decoder = Decoder::new(buffer, num_bits as usize);
            Ok(Self {
                dict,
                inner: SlicerInner::new(
                    Some(decoder),
                    RleIterator::Rle(RepeatN::new(0, 0)),
                    sliced_row_count,
                ),
            })
        } else {
            Ok(Self {
                dict,
                inner: SlicerInner::new(
                    None,
                    RleIterator::Rle(RepeatN::new(0, row_count)),
                    sliced_row_count,
                ),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_read::decoders::BaseVarDictDecoder;

    struct VecSink(Vec<u8>);

    impl ByteSink for VecSink {
        fn extend_from_slice(&mut self, data: &[u8]) -> ParquetResult<()> {
            self.0.extend_from_slice(data);
            Ok(())
        }

        fn extend_from_slice_safe(&mut self, data: &[u8]) -> ParquetResult<()> {
            self.0.extend_from_slice(data);
            Ok(())
        }
    }

    #[test]
    fn test_zero_length_rle_runs_error_without_stack_overflow() {
        // bit_width = 1, followed by thousands of zero-length RLE runs (indicator 0x00, value 0x00).
        let mut buf = Vec::with_capacity(1 + 20_000 * 2);
        buf.push(1u8);
        for _ in 0..20_000 {
            buf.push(0x00);
            buf.push(0x00);
        }
        let dict = BaseVarDictDecoder { dict_values: vec![b"a", b"b"], avg_key_len: 1.0 };
        let mut slicer = RleDictionarySlicer::try_new(&buf, dict, 1, 1).unwrap();
        assert!(slicer.next().is_err());

        let dict2 = BaseVarDictDecoder { dict_values: vec![b"a", b"b"], avg_key_len: 1.0 };
        let mut slicer2 = RleDictionarySlicer::try_new(&buf, dict2, 1, 1).unwrap();
        let mut sink = VecSink(Vec::new());
        assert!(slicer2.next_into(&mut sink).is_err());
    }

    #[test]
    fn test_zero_length_bitpacked_runs_error_without_stack_overflow() {
        // bit_width = 1, followed by thousands of zero-length bitpacked runs (indicator 0x01) + trailing byte.
        let mut buf = Vec::with_capacity(1 + 20_000 + 1);
        buf.push(1u8);
        buf.extend(std::iter::repeat_n(0x01u8, 20_000));
        buf.push(0x00);
        let dict = BaseVarDictDecoder { dict_values: vec![b"a", b"b"], avg_key_len: 1.0 };
        let mut slicer = RleDictionarySlicer::try_new(&buf, dict, 1, 1).unwrap();
        assert!(slicer.next().is_err());
    }

    #[test]
    fn test_invalid_bit_width_rejected() {
        let buf = [33u8, 0x02, 0x00];
        let dict = BaseVarDictDecoder { dict_values: vec![b"a"], avg_key_len: 1.0 };
        let mut slicer = RleDictionarySlicer::try_new(&buf, dict, 1, 1).unwrap();
        let err = slicer.next().unwrap_err();
        assert!(format!("{err}").contains("exceeds"), "got: {err}");
    }
}
