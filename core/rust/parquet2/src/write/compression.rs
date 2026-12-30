use crate::compression::CompressionOptions;
use crate::error::{Error, Result};
use crate::page::{CompressedDictPage, CompressedPage, DataPageHeader, DictPage};
use crate::FallibleStreamingIterator;
use crate::{
    compression,
    page::{CompressedDataPage, DataPage, Page},
};

/// Minimum uncompressed byte size of page 0 (when it is a non-dictionary data page)
/// required to short-circuit trial compression of the remaining pages in a column chunk
/// when `min_compression_ratio > 1.0`.
///
/// Below 32 KiB, small pages (or test pages with tiny `data_page_size`) can suffer from
/// framing overhead or local skew, so we fall back to checking the full chunk's aggregate
/// ratio instead of short-circuiting.
const SHORT_CIRCUIT_MIN_PAGE_BYTES: usize = 32 * 1024;

#[inline]
fn page_uncompressed_size(page: &Page) -> usize {
    match page {
        Page::Data(p) => p.buffer.len(),
        Page::Dict(p) => p.buffer.len(),
    }
}

/// Converts a [`Page`] into an uncompressed [`CompressedPage`] without copying its buffer.
/// For V2 data pages, sets `DataPageHeaderV2.is_compressed = Some(false)` to stay consistent
/// with `ColumnMetaData.codec = UNCOMPRESSED`.
#[inline]
fn into_uncompressed_page(page: Page) -> CompressedPage {
    match page {
        Page::Data(DataPage {
            buffer,
            mut header,
            descriptor,
            selected_rows,
        }) => {
            let uncompressed_page_size = buffer.len();
            if let DataPageHeader::V2(ref mut v2) = header {
                v2.is_compressed = Some(false);
            }
            CompressedPage::Data(CompressedDataPage::new_read(
                header,
                buffer,
                CompressionOptions::Uncompressed.into(),
                uncompressed_page_size,
                descriptor,
                selected_rows,
            ))
        }
        Page::Dict(DictPage {
            buffer,
            num_values,
            is_sorted,
        }) => {
            let uncompressed_page_size = buffer.len();
            CompressedPage::Dict(CompressedDictPage::new(
                buffer,
                CompressionOptions::Uncompressed.into(),
                uncompressed_page_size,
                num_values,
                is_sorted,
            ))
        }
    }
}

/// Compresses `page`'s payload into a newly allocated buffer without cloning `page` or its buffer.
fn compress_page_buffer(page: &Page, compression: CompressionOptions) -> Result<Vec<u8>> {
    debug_assert_ne!(compression, CompressionOptions::Uncompressed);
    let mut compressed_buffer = Vec::new();
    match page {
        Page::Data(p) => match &p.header {
            DataPageHeader::V1(_) => {
                compression::compress(compression, &p.buffer, &mut compressed_buffer)?;
            }
            DataPageHeader::V2(header) => {
                let levels_byte_length = (header.repetition_levels_byte_length
                    + header.definition_levels_byte_length)
                    as usize;
                compressed_buffer.extend_from_slice(&p.buffer[..levels_byte_length]);
                compression::compress(
                    compression,
                    &p.buffer[levels_byte_length..],
                    &mut compressed_buffer,
                )?;
            }
        },
        Page::Dict(p) => {
            compression::compress(compression, &p.buffer, &mut compressed_buffer)?;
        }
    }
    Ok(compressed_buffer)
}

/// Moves `page`'s metadata into a [`CompressedPage`] holding `compressed_buffer` and returns
/// `(raw_buffer, compressed_page)` without cloning any buffer or page metadata.
#[inline]
fn take_buffer_into_compressed_page(
    page: Page,
    compressed_buffer: Vec<u8>,
    compression: CompressionOptions,
) -> (Vec<u8>, CompressedPage) {
    match page {
        Page::Data(DataPage {
            buffer,
            header,
            descriptor,
            selected_rows,
        }) => {
            let uncompressed_len = buffer.len();
            let compressed = CompressedPage::Data(CompressedDataPage::new_read(
                header,
                compressed_buffer,
                compression.into(),
                uncompressed_len,
                descriptor,
                selected_rows,
            ));
            (buffer, compressed)
        }
        Page::Dict(DictPage {
            buffer,
            num_values,
            is_sorted,
        }) => {
            let uncompressed_len = buffer.len();
            let compressed = CompressedPage::Dict(CompressedDictPage::new(
                compressed_buffer,
                compression.into(),
                uncompressed_len,
                num_values,
                is_sorted,
            ));
            (buffer, compressed)
        }
    }
}

/// Replaces a trial [`CompressedPage`]'s compressed buffer with its original uncompressed
/// `raw_buffer` and marks it [`CompressionOptions::Uncompressed`] (including clearing V2
/// `is_compressed`).
#[inline]
fn restore_uncompressed_page(page: CompressedPage, raw_buffer: Vec<u8>) -> CompressedPage {
    match page {
        CompressedPage::Data(CompressedDataPage {
            mut header,
            descriptor,
            selected_rows,
            ..
        }) => {
            let uncompressed_len = raw_buffer.len();
            if let DataPageHeader::V2(ref mut v2) = header {
                v2.is_compressed = Some(false);
            }
            CompressedPage::Data(CompressedDataPage::new_read(
                header,
                raw_buffer,
                CompressionOptions::Uncompressed.into(),
                uncompressed_len,
                descriptor,
                selected_rows,
            ))
        }
        CompressedPage::Dict(CompressedDictPage {
            num_values,
            is_sorted,
            ..
        }) => {
            let uncompressed_len = raw_buffer.len();
            CompressedPage::Dict(CompressedDictPage::new(
                raw_buffer,
                CompressionOptions::Uncompressed.into(),
                uncompressed_len,
                num_values,
                is_sorted,
            ))
        }
    }
}

/// Compresses a [`DataPage`] into a [`CompressedDataPage`].
fn compress_data(
    page: DataPage,
    mut compressed_buffer: Vec<u8>,
    compression: CompressionOptions,
) -> Result<CompressedDataPage> {
    let DataPage {
        mut buffer,
        mut header,
        descriptor,
        selected_rows,
    } = page;
    let uncompressed_page_size = buffer.len();
    if compression != CompressionOptions::Uncompressed {
        match &header {
            DataPageHeader::V1(_) => {
                compression::compress(compression, &buffer, &mut compressed_buffer)?;
            }
            DataPageHeader::V2(header) => {
                let levels_byte_length = (header.repetition_levels_byte_length
                    + header.definition_levels_byte_length)
                    as usize;
                compressed_buffer.extend_from_slice(&buffer[..levels_byte_length]);
                compression::compress(
                    compression,
                    &buffer[levels_byte_length..],
                    &mut compressed_buffer,
                )?;
            }
        };
    } else {
        if let DataPageHeader::V2(ref mut v2) = header {
            v2.is_compressed = Some(false);
        }
        std::mem::swap(&mut buffer, &mut compressed_buffer);
    };
    Ok(CompressedDataPage::new_read(
        header,
        compressed_buffer,
        compression.into(),
        uncompressed_page_size,
        descriptor,
        selected_rows,
    ))
}

fn compress_dict(
    page: DictPage,
    mut compressed_buffer: Vec<u8>,
    compression: CompressionOptions,
) -> Result<CompressedDictPage> {
    let DictPage {
        mut buffer,
        num_values,
        is_sorted,
    } = page;
    let uncompressed_page_size = buffer.len();
    if compression != CompressionOptions::Uncompressed {
        compression::compress(compression, &buffer, &mut compressed_buffer)?;
    } else {
        std::mem::swap(&mut buffer, &mut compressed_buffer);
    }
    Ok(CompressedDictPage::new(
        compressed_buffer,
        compression.into(),
        uncompressed_page_size,
        num_values,
        is_sorted,
    ))
}

/// Compresses an [`EncodedPage`] into a [`CompressedPage`] using `compressed_buffer` as the
/// intermediary buffer.
///
/// `compressed_buffer` is taken by value because it becomes owned by [`CompressedPage`]
///
/// # Errors
/// Errors if the compressor fails
pub fn compress(
    page: Page,
    compressed_buffer: Vec<u8>,
    compression: CompressionOptions,
) -> Result<CompressedPage> {
    match page {
        Page::Data(page) => {
            compress_data(page, compressed_buffer, compression).map(CompressedPage::Data)
        }
        Page::Dict(page) => {
            compress_dict(page, compressed_buffer, compression).map(CompressedPage::Dict)
        }
    }
}

/// A [`FallibleStreamingIterator`] that compresses [`Page`]s and yields [`CompressedPage`]s.
///
/// When `min_compression_ratio > 0.0` (and `compression != Uncompressed`), the compressor
/// checks compressibility at the column-chunk level so every page in the column chunk uses
/// the exact same codec, as required by the Parquet specification:
///
/// - **High-entropy Page-0 short-circuit**: when `min_compression_ratio > 1.0` and the first
///   page of a non-dictionary column chunk is a full-sized data page (`>= 32 KiB` uncompressed)
///   whose compression ratio falls below `min_compression_ratio`, the compressor immediately
///   switches the entire column chunk to streaming `Uncompressed` mode without burning CPU
///   compressing the remaining pages.
/// - Otherwise, it measures the aggregate compression ratio across all pages of the column
///   chunk (without cloning uncompressed page buffers) and falls back to `Uncompressed` for
///   all pages if the aggregate ratio is below `min_compression_ratio`.
pub struct Compressor<
    E: std::error::Error + From<Error>,
    I: Iterator<Item = std::result::Result<Page, E>>,
> {
    /// Pages source — used directly in streaming mode (ratio check disabled or short-circuited).
    iter: I,
    compression: CompressionOptions,
    min_compression_ratio: f64,
    buffer: Vec<u8>,
    current: Option<CompressedPage>,
    /// Pre-collected pages when full-chunk ratio check ran.
    collected: Option<std::vec::IntoIter<CompressedPage>>,
    #[cfg(test)]
    compressed_page_count: usize,
}

impl<E: std::error::Error + From<Error>, I: Iterator<Item = std::result::Result<Page, E>>>
    Compressor<E, I>
{
    /// Creates a new [`Compressor`]
    pub fn new(
        iter: I,
        compression: CompressionOptions,
        buffer: Vec<u8>,
        min_compression_ratio: f64,
    ) -> Self {
        Self {
            iter,
            compression,
            min_compression_ratio,
            buffer,
            current: None,
            collected: None,
            #[cfg(test)]
            compressed_page_count: 0,
        }
    }

    /// Creates a new [`Compressor`] (same as `new`)
    pub fn new_from_vec(
        iter: I,
        compression: CompressionOptions,
        buffer: Vec<u8>,
        min_compression_ratio: f64,
    ) -> Self {
        Self::new(iter, compression, buffer, min_compression_ratio)
    }

    /// Deconstructs itself into its iterator and scratch buffer.
    pub fn into_inner(mut self) -> (I, Vec<u8>) {
        let mut buffer = if let Some(page) = self.current.as_mut() {
            std::mem::take(page.buffer())
        } else {
            std::mem::take(&mut self.buffer)
        };
        buffer.clear();
        (self.iter, buffer)
    }

    #[cfg(test)]
    pub(crate) fn compressed_page_count(&self) -> usize {
        self.compressed_page_count
    }

    /// Trial-compress page 0 first (short-circuiting high-entropy non-dictionary chunks
    /// directly to streaming `Uncompressed` mode), or otherwise measure the aggregate
    /// compression ratio across the entire column chunk so all pages share a single codec.
    fn collect_and_check_ratio(&mut self) -> std::result::Result<(), E> {
        let Some(first_result) = self.iter.next() else {
            self.collected = Some(Vec::new().into_iter());
            return Ok(());
        };
        let first_page = first_result?;
        let first_uncompressed = page_uncompressed_size(&first_page);
        let first_compressed =
            compress_page_buffer(&first_page, self.compression).map_err(E::from)?;
        #[cfg(test)]
        {
            self.compressed_page_count += 1;
        }
        let first_compressed_len = first_compressed.len();

        // High-entropy Page-0 short-circuit: on non-dictionary chunks with a full-sized
        // first data page (>= 32 KiB) and min_compression_ratio > 1.0, if page 0 fails
        // the threshold, switch the entire chunk to streaming Uncompressed immediately
        // without compressing pages 1..N.
        if self.min_compression_ratio > 1.0
            && matches!(first_page, Page::Data(_))
            && first_uncompressed >= SHORT_CIRCUIT_MIN_PAGE_BYTES
            && first_compressed_len > 0
            && (first_uncompressed as f64 / first_compressed_len as f64)
                < self.min_compression_ratio
        {
            drop(first_compressed);
            self.compression = CompressionOptions::Uncompressed;
            self.min_compression_ratio = 0.0;
            self.current = Some(into_uncompressed_page(first_page));
            return Ok(());
        }

        // Otherwise, measure the aggregate ratio across the entire column chunk.
        let (first_raw_buf, first_compressed_page) =
            take_buffer_into_compressed_page(first_page, first_compressed, self.compression);
        let mut total_uncompressed = first_uncompressed;
        let mut total_compressed = first_compressed_page.compressed_size();
        let mut raw_buffers = vec![first_raw_buf];
        let mut trial = vec![first_compressed_page];

        for result in self.iter.by_ref() {
            let page = result?;
            total_uncompressed += page_uncompressed_size(&page);
            let compressed_buf = compress_page_buffer(&page, self.compression).map_err(E::from)?;
            #[cfg(test)]
            {
                self.compressed_page_count += 1;
            }
            let (raw_buf, compressed_page) =
                take_buffer_into_compressed_page(page, compressed_buf, self.compression);
            total_compressed += compressed_page.compressed_size();
            raw_buffers.push(raw_buf);
            trial.push(compressed_page);
        }

        let ratio_failed = total_compressed > 0
            && (total_uncompressed as f64 / total_compressed as f64) < self.min_compression_ratio;

        let pages: Vec<CompressedPage> = if ratio_failed {
            trial
                .into_iter()
                .zip(raw_buffers)
                .map(|(page, raw_buf)| restore_uncompressed_page(page, raw_buf))
                .collect()
        } else {
            trial
        };

        self.collected = Some(pages.into_iter());
        Ok(())
    }
}

impl<E: std::error::Error + From<Error>, I: Iterator<Item = std::result::Result<Page, E>>>
    FallibleStreamingIterator for Compressor<E, I>
{
    type Item = CompressedPage;
    type Error = E;

    fn advance(&mut self) -> std::result::Result<(), Self::Error> {
        if self.min_compression_ratio > 0.0 && self.compression != CompressionOptions::Uncompressed
        {
            // Ratio check mode: evaluate on first advance (may short-circuit to streaming
            // Uncompressed on high-entropy page 0, or pre-collect the chunk).
            if self.collected.is_none() {
                self.collect_and_check_ratio()?;
                if self.collected.is_none() {
                    return Ok(());
                }
            }
            self.current = self.collected.as_mut().and_then(|iter| iter.next());
        } else {
            // Streaming mode: compress (or pass through uncompressed) one page at a time.
            let mut compressed_buffer = if let Some(page) = self.current.as_mut() {
                std::mem::take(page.buffer())
            } else {
                std::mem::take(&mut self.buffer)
            };
            compressed_buffer.clear();

            let next = self
                .iter
                .next()
                .map(|x| {
                    x.and_then(|page| {
                        #[cfg(test)]
                        if self.compression != CompressionOptions::Uncompressed {
                            self.compressed_page_count += 1;
                        }
                        Ok(compress(page, compressed_buffer, self.compression)?)
                    })
                })
                .transpose()?;
            self.current = next;
        }
        Ok(())
    }

    fn get(&self) -> Option<&Self::Item> {
        self.current.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::{Compression, ZstdLevel};
    use crate::encoding::Encoding;
    use crate::metadata::Descriptor;
    use crate::page::{DataPageHeaderV1, DataPageHeaderV2};
    use crate::schema::types::{PhysicalType, PrimitiveType};

    fn test_descriptor() -> Descriptor {
        Descriptor {
            primitive_type: PrimitiveType::from_physical("col".to_string(), PhysicalType::Int32),
            max_def_level: 0,
            max_rep_level: 0,
        }
    }

    fn high_entropy_bytes(seed: u64, len: usize) -> Vec<u8> {
        let mut s = seed;
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            out.extend_from_slice(&s.to_le_bytes());
        }
        out.truncate(len);
        out
    }

    fn make_v1_data_page(buffer: Vec<u8>) -> Page {
        let num_values = (buffer.len() / 4) as i32;
        Page::Data(DataPage::new(
            DataPageHeader::V1(DataPageHeaderV1 {
                num_values,
                encoding: Encoding::Plain.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            buffer,
            test_descriptor(),
            Some(num_values as usize),
        ))
    }

    fn make_v2_data_page(buffer: Vec<u8>) -> Page {
        let num_values = (buffer.len() / 4) as i32;
        Page::Data(DataPage::new(
            DataPageHeader::V2(DataPageHeaderV2 {
                num_values,
                num_nulls: 0,
                num_rows: num_values,
                encoding: Encoding::Plain.into(),
                definition_levels_byte_length: 0,
                repetition_levels_byte_length: 0,
                is_compressed: Some(true),
                statistics: None,
            }),
            buffer,
            test_descriptor(),
            Some(num_values as usize),
        ))
    }

    #[test]
    fn high_entropy_page0_short_circuits_remaining_pages_v1_and_v2() {
        let codecs = [
            CompressionOptions::Lz4Raw,
            CompressionOptions::Snappy,
            CompressionOptions::Zstd(Some(ZstdLevel::try_new(1).unwrap())),
        ];
        for codec in codecs {
            for is_v2 in [false, true] {
                let num_pages = 8usize;
                let page_bytes = 64 * 1024;
                let expected: Vec<Vec<u8>> = (0..num_pages)
                    .map(|i| high_entropy_bytes(0x9E37_79B9_7F4A_7C15u64 + i as u64, page_bytes))
                    .collect();
                let pages: Vec<Result<Page>> = expected
                    .iter()
                    .cloned()
                    .map(|buf| {
                        Ok(if is_v2 {
                            make_v2_data_page(buf)
                        } else {
                            make_v1_data_page(buf)
                        })
                    })
                    .collect();

                let mut compressor = Compressor::new(pages.into_iter(), codec, vec![], 1.2);
                let mut emitted = Vec::new();
                while let Some(page) = compressor.next().unwrap() {
                    assert_eq!(page.compression(), Compression::Uncompressed);
                    if let CompressedPage::Data(dp) = page {
                        if let DataPageHeader::V2(h) = dp.header() {
                            assert_eq!(
                                h.is_compressed,
                                Some(false),
                                "V2 fallback must clear is_compressed"
                            );
                        }
                        emitted.push(dp.buffer.clone());
                    } else {
                        panic!("expected data page");
                    }
                }

                // Deterministic performance invariant: only Page 0 was trial-compressed.
                assert_eq!(
                    compressor.compressed_page_count(),
                    1,
                    "expected Page-0 short-circuit for {codec:?} (v2={is_v2})"
                );
                assert_eq!(emitted, expected);
            }
        }
    }

    #[test]
    fn small_page0_does_not_short_circuit_compressible_chunk() {
        // Page 0 is 16 KiB (< 32 KiB threshold) of high-entropy data, followed by
        // 3 pages of 64 KiB all-zeros. Aggregate ratio is well above 1.2, so the
        // chunk must stay compressed and not short-circuit on small Page 0.
        let pages: Vec<Result<Page>> = vec![
            Ok(make_v1_data_page(high_entropy_bytes(42, 16 * 1024))),
            Ok(make_v1_data_page(vec![0u8; 64 * 1024])),
            Ok(make_v1_data_page(vec![0u8; 64 * 1024])),
            Ok(make_v1_data_page(vec![0u8; 64 * 1024])),
        ];

        let mut compressor =
            Compressor::new(pages.into_iter(), CompressionOptions::Lz4Raw, vec![], 1.2);
        let mut count = 0usize;
        while let Some(page) = compressor.next().unwrap() {
            assert_eq!(page.compression(), Compression::Lz4Raw);
            count += 1;
        }
        assert_eq!(count, 4);
        assert_eq!(compressor.compressed_page_count(), 4);
    }

    #[test]
    fn dict_page0_does_not_short_circuit_compressible_data_pages() {
        // DictPage (64 KiB high-entropy) + 3 highly compressible DataPages (64 KiB zeros each).
        // Aggregate ratio is ~3x (> 1.2), so DictPage must not short-circuit the chunk.
        let dict = Page::Dict(DictPage::new(
            high_entropy_bytes(99, 64 * 1024),
            16_384,
            false,
        ));
        let pages: Vec<Result<Page>> = vec![
            Ok(dict),
            Ok(make_v1_data_page(vec![0u8; 64 * 1024])),
            Ok(make_v1_data_page(vec![0u8; 64 * 1024])),
            Ok(make_v1_data_page(vec![0u8; 64 * 1024])),
        ];

        let mut compressor =
            Compressor::new(pages.into_iter(), CompressionOptions::Lz4Raw, vec![], 1.2);
        let mut count = 0usize;
        while let Some(page) = compressor.next().unwrap() {
            assert_eq!(page.compression(), Compression::Lz4Raw);
            count += 1;
        }
        assert_eq!(count, 4);
        assert_eq!(compressor.compressed_page_count(), 4);
    }

    #[test]
    fn uncompressed_codec_skips_ratio_buffering() {
        let pages: Vec<Result<Page>> = vec![
            Ok(make_v2_data_page(vec![1u8; 64 * 1024])),
            Ok(make_v2_data_page(vec![2u8; 64 * 1024])),
        ];
        let mut compressor = Compressor::new(
            pages.into_iter(),
            CompressionOptions::Uncompressed,
            vec![],
            1.2,
        );
        let mut count = 0usize;
        while let Some(page) = compressor.next().unwrap() {
            assert_eq!(page.compression(), Compression::Uncompressed);
            if let CompressedPage::Data(dp) = page {
                if let DataPageHeader::V2(h) = dp.header() {
                    assert_eq!(h.is_compressed, Some(false));
                }
            }
            count += 1;
        }
        assert_eq!(count, 2);
        assert_eq!(compressor.compressed_page_count(), 0);
    }

    #[test]
    fn v2_aggregate_ratio_fallback_clears_is_compressed() {
        // Case 1: Small V2 page 0 (16 KiB < 32 KiB short-circuit threshold) + second V2 page,
        // both high-entropy so the full-chunk aggregate ratio check runs and falls back via
        // restore_uncompressed_page.
        let p0 = high_entropy_bytes(11, 16 * 1024);
        let p1 = high_entropy_bytes(22, 16 * 1024);
        let expected_data = vec![p0.clone(), p1.clone()];
        let pages: Vec<Result<Page>> = vec![Ok(make_v2_data_page(p0)), Ok(make_v2_data_page(p1))];

        let mut compressor =
            Compressor::new(pages.into_iter(), CompressionOptions::Lz4Raw, vec![], 1.2);
        let mut emitted = Vec::new();
        while let Some(page) = compressor.next().unwrap() {
            assert_eq!(page.compression(), Compression::Uncompressed);
            if let CompressedPage::Data(dp) = page {
                match dp.header() {
                    DataPageHeader::V2(h) => assert_eq!(
                        h.is_compressed,
                        Some(false),
                        "aggregate V2 fallback must clear is_compressed"
                    ),
                    _ => panic!("expected V2 data page"),
                }
                emitted.push(dp.buffer.clone());
            } else {
                panic!("expected data page");
            }
        }
        assert_eq!(compressor.compressed_page_count(), 2);
        assert_eq!(emitted, expected_data);

        // Case 2: DictPage + V2 DataPage both high-entropy -> aggregate fallback restores
        // both Dict and V2 Data pages to Uncompressed with is_compressed = Some(false).
        let dict_buf = high_entropy_bytes(33, 64 * 1024);
        let data_buf = high_entropy_bytes(44, 64 * 1024);
        let dict_pages: Vec<Result<Page>> = vec![
            Ok(Page::Dict(DictPage::new(dict_buf.clone(), 16_384, false))),
            Ok(make_v2_data_page(data_buf.clone())),
        ];
        let mut dict_compressor = Compressor::new(
            dict_pages.into_iter(),
            CompressionOptions::Zstd(Some(ZstdLevel::try_new(1).unwrap())),
            vec![],
            1.2,
        );
        let mut saw_dict = false;
        let mut saw_v2_data = false;
        while let Some(page) = dict_compressor.next().unwrap() {
            assert_eq!(page.compression(), Compression::Uncompressed);
            match page {
                CompressedPage::Dict(dp) => {
                    assert_eq!(dp.buffer, dict_buf);
                    saw_dict = true;
                }
                CompressedPage::Data(dp) => {
                    match dp.header() {
                        DataPageHeader::V2(h) => assert_eq!(h.is_compressed, Some(false)),
                        _ => panic!("expected V2 data page"),
                    }
                    assert_eq!(dp.buffer, data_buf);
                    saw_v2_data = true;
                }
            }
        }
        assert!(saw_dict && saw_v2_data);
        assert_eq!(dict_compressor.compressed_page_count(), 2);
    }
}
