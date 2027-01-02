//! Functionality to compress and decompress data according to the parquet specification
pub use super::parquet_bridge::{
    BrotliLevel, Compression, CompressionOptions, GzipLevel, ZstdLevel,
};

use crate::error::{Error, Result};

fn inner_compress<G: Fn(usize) -> Result<usize>, F: Fn(&[u8], &mut [u8]) -> Result<usize>>(
    input: &[u8],
    output: &mut Vec<u8>,
    get_length: G,
    compress: F,
) -> Result<()> {
    let original_length = output.len();
    let max_required_length = get_length(input.len())?;

    output.resize(original_length + max_required_length, 0);
    let compressed_size = compress(input, &mut output[original_length..])?;

    output.truncate(original_length + compressed_size);
    Ok(())
}

/// Compresses data stored in slice `input_buf` and writes the compressed result
/// to `output_buf`.
/// Note that you'll need to call `clear()` before reusing the same `output_buf`
/// across different `compress` calls.
pub fn compress(
    compression: CompressionOptions,
    input_buf: &[u8],
    output_buf: &mut Vec<u8>,
) -> Result<()> {
    match compression {
        #[cfg(feature = "brotli")]
        CompressionOptions::Brotli(level) => {
            use std::io::Write;
            const BROTLI_DEFAULT_BUFFER_SIZE: usize = 4096;
            const BROTLI_DEFAULT_LG_WINDOW_SIZE: u32 = 22; // recommended between 20-22

            let q = level.unwrap_or_default();
            let mut encoder = brotli::CompressorWriter::new(
                output_buf,
                BROTLI_DEFAULT_BUFFER_SIZE,
                q.compression_level(),
                BROTLI_DEFAULT_LG_WINDOW_SIZE,
            );
            encoder.write_all(input_buf)?;
            encoder.flush().map_err(|e| e.into())
        }
        #[cfg(not(feature = "brotli"))]
        CompressionOptions::Brotli(_) => Err(Error::FeatureNotActive(
            crate::error::Feature::Brotli,
            "compress to brotli".to_string(),
        )),
        #[cfg(feature = "gzip")]
        CompressionOptions::Gzip(level) => {
            use std::io::Write;
            let level = level.unwrap_or_default();
            let mut encoder = flate2::write::GzEncoder::new(output_buf, level.into());
            encoder.write_all(input_buf)?;
            encoder.try_finish().map_err(|e| e.into())
        }
        #[cfg(not(feature = "gzip"))]
        CompressionOptions::Gzip(_) => Err(Error::FeatureNotActive(
            crate::error::Feature::Gzip,
            "compress to gzip".to_string(),
        )),
        #[cfg(feature = "snappy")]
        CompressionOptions::Snappy => inner_compress(
            input_buf,
            output_buf,
            |len| Ok(snap::raw::max_compress_len(len)),
            |input, output| Ok(snap::raw::Encoder::new().compress(input, output)?),
        ),
        #[cfg(not(feature = "snappy"))]
        CompressionOptions::Snappy => Err(Error::FeatureNotActive(
            crate::error::Feature::Snappy,
            "compress to snappy".to_string(),
        )),
        #[cfg(all(feature = "lz4_flex", not(feature = "lz4")))]
        CompressionOptions::Lz4Raw => inner_compress(
            input_buf,
            output_buf,
            |len| Ok(lz4_flex::block::get_maximum_output_size(len)),
            |input, output| {
                let compressed_size = lz4_flex::block::compress_into(input, output)?;
                Ok(compressed_size)
            },
        ),
        #[cfg(feature = "lz4")]
        CompressionOptions::Lz4Raw => inner_compress(
            input_buf,
            output_buf,
            |len| Ok(lz4::block::compress_bound(len)?),
            |input, output| {
                let compressed_size = lz4::block::compress_to_buffer(input, None, false, output)?;
                Ok(compressed_size)
            },
        ),
        #[cfg(all(not(feature = "lz4"), not(feature = "lz4_flex")))]
        CompressionOptions::Lz4Raw => Err(Error::FeatureNotActive(
            crate::error::Feature::Lz4,
            "compress to lz4".to_string(),
        )),
        #[cfg(feature = "zstd")]
        CompressionOptions::Zstd(level) => {
            let level = level.map(|v| v.compression_level()).unwrap_or_default();
            zstd_pages::compress(level, input_buf, output_buf)
        }
        #[cfg(not(feature = "zstd"))]
        CompressionOptions::Zstd(_) => Err(Error::FeatureNotActive(
            crate::error::Feature::Zstd,
            "compress to zstd".to_string(),
        )),
        CompressionOptions::Uncompressed => Err(Error::InvalidParameter(
            "Compressing uncompressed".to_string(),
        )),
        _ => Err(Error::FeatureNotSupported(format!(
            "Compression {:?} is not supported",
            compression,
        ))),
    }
}

/// Decompresses `input_buf` to fill `output_buf`, or fails: a page that has fewer bytes than
/// `output_buf`, or more, is an error for every codec.
pub fn decompress(compression: Compression, input_buf: &[u8], output_buf: &mut [u8]) -> Result<()> {
    // a page of nulls has no values, and some writers do not compress what is not there
    if input_buf.is_empty() && output_buf.is_empty() {
        return Ok(());
    }
    match compression {
        #[cfg(feature = "brotli")]
        Compression::Brotli => {
            const BROTLI_DEFAULT_BUFFER_SIZE: usize = 4096;
            read_page(
                "brotli",
                brotli::Decompressor::new(input_buf, BROTLI_DEFAULT_BUFFER_SIZE),
                output_buf,
            )
        }
        #[cfg(not(feature = "brotli"))]
        Compression::Brotli => Err(Error::FeatureNotActive(
            crate::error::Feature::Brotli,
            "decompress with brotli".to_string(),
        )),
        #[cfg(feature = "gzip")]
        Compression::Gzip => read_page("gzip", flate2::read::GzDecoder::new(input_buf), output_buf),
        #[cfg(not(feature = "gzip"))]
        Compression::Gzip => Err(Error::FeatureNotActive(
            crate::error::Feature::Gzip,
            "decompress with gzip".to_string(),
        )),
        #[cfg(feature = "snappy")]
        Compression::Snappy => {
            use snap::raw::{decompress_len, Decoder};

            // the decoder writes as many bytes as the page says it has, or fails
            check_size("snappy", decompress_len(input_buf)?, output_buf.len())?;
            Decoder::new()
                .decompress(input_buf, output_buf)
                .map_err(|e| e.into())
                .map(|_| ())
        }
        #[cfg(not(feature = "snappy"))]
        Compression::Snappy => Err(Error::FeatureNotActive(
            crate::error::Feature::Snappy,
            "decompress with snappy".to_string(),
        )),
        #[cfg(any(feature = "lz4", feature = "lz4_flex"))]
        Compression::Lz4Raw => lz4_pages::decompress(input_buf, output_buf),
        #[cfg(any(feature = "lz4", feature = "lz4_flex"))]
        Compression::Lz4 => lz4_pages::decompress_hadoop(input_buf, output_buf),
        #[cfg(not(any(feature = "lz4", feature = "lz4_flex")))]
        Compression::Lz4Raw | Compression::Lz4 => Err(Error::FeatureNotActive(
            crate::error::Feature::Lz4,
            "decompress with lz4".to_string(),
        )),
        #[cfg(feature = "zstd")]
        Compression::Zstd => zstd_pages::decompress(input_buf, output_buf, output_buf.len()),
        #[cfg(not(feature = "zstd"))]
        Compression::Zstd => Err(Error::FeatureNotActive(
            crate::error::Feature::Zstd,
            "decompress with zstd".to_string(),
        )),
        Compression::Uncompressed => Err(Error::InvalidParameter(
            "Compressing uncompressed".to_string(),
        )),
        _ => Err(Error::FeatureNotSupported(format!(
            "Compression {:?} is not supported",
            compression,
        ))),
    }
}

/// Makes `page` the `size` bytes of a page: `prefix`, which the page stores as it is, and after it
/// `input_buf` decompressed.
///
/// `page` needs the capacity for `size` bytes, and what it holds does not matter. It has a length
/// other than 0 only when a decoder has written all of its bytes; a malformed page leaves it empty.
pub fn decompress_page(
    compression: Compression,
    prefix: &[u8],
    input_buf: &[u8],
    size: usize,
    page: &mut Vec<u8>,
) -> Result<()> {
    #[cfg(feature = "zstd")]
    {
        decompress_page_with_zstd_dctx(compression, prefix, input_buf, size, page, None)
    }
    #[cfg(not(feature = "zstd"))]
    {
        decompress_page_inner(compression, prefix, input_buf, size, page)
    }
}

/// Like [`decompress_page`], using a caller-owned reusable ZSTD decompression context when
/// `compression == Compression::Zstd` and `zstd_dctx` is `Some`.
#[cfg(feature = "zstd")]
pub fn decompress_page_with_zstd_dctx(
    compression: Compression,
    prefix: &[u8],
    input_buf: &[u8],
    size: usize,
    page: &mut Vec<u8>,
    zstd_dctx: Option<&mut zstd::zstd_safe::DCtx<'static>>,
) -> Result<()> {
    let start = prefix.len();
    let result = if start > size || size > page.capacity() {
        Err(Error::oos(format!(
            "no room for a page of {size} bytes, {start} of them uncompressed"
        )))
    } else if compression == Compression::Zstd {
        page.clear();
        page.extend_from_slice(prefix);
        let mut end = std::io::Cursor::new(&mut *page);
        end.set_position(start as u64);
        match zstd_dctx {
            Some(dctx) => zstd_pages::decompress_with_dctx(dctx, input_buf, &mut end, size - start),
            None => zstd_pages::decompress(input_buf, &mut end, size - start),
        }
    } else {
        decompress_page_inner(compression, prefix, input_buf, size, page)
    };
    if result.is_err() {
        page.clear();
    }
    result
}

fn decompress_page_inner(
    compression: Compression,
    prefix: &[u8],
    input_buf: &[u8],
    size: usize,
    page: &mut Vec<u8>,
) -> Result<()> {
    let start = prefix.len();
    let result = if start > size || size > page.capacity() {
        Err(Error::oos(format!(
            "no room for a page of {size} bytes, {start} of them uncompressed"
        )))
    } else {
        // The non-ZSTD decoders in `parquet2` (`#![forbid(unsafe_code)]`) write into initialized
        // `&mut [u8]` slices. Write `prefix` before growing when cold to avoid zero-filling it,
        // and preserve warm bytes when `page.len() >= start` so resize only zeroes any delta.
        if page.len() < start {
            page.clear();
            page.extend_from_slice(prefix);
            page.resize(size, 0);
        } else {
            page[..start].copy_from_slice(prefix);
            page.resize(size, 0);
        }
        decompress(compression, input_buf, &mut page[start..])
    };
    if result.is_err() {
        page.clear();
    }
    result
}

/// Fails unless a page of `size` bytes has as many.
#[cfg(any(
    feature = "brotli",
    feature = "gzip",
    feature = "snappy",
    feature = "lz4",
    feature = "lz4_flex",
    feature = "zstd"
))]
fn check_size(codec: &str, page_size: usize, size: usize) -> Result<()> {
    if page_size == size {
        return Ok(());
    }
    Err(Error::oos(format!(
        "{codec}: the page has {page_size} bytes instead of {size}"
    )))
}

/// Fills `output` with all that `reader` has.
#[cfg(any(feature = "brotli", feature = "gzip"))]
fn read_page(codec: &str, mut reader: impl std::io::Read, output: &mut [u8]) -> Result<()> {
    let size = output.len();
    let mut read = 0;
    while read < size {
        match reader.read(&mut output[read..])? {
            0 => return check_size(codec, read, size),
            more => read += more,
        }
    }
    // the end of the data comes after its checksum, if it has one
    if reader.read(&mut [0])? != 0 {
        return Err(Error::oos(format!(
            "{codec}: the page has more than {size} bytes"
        )));
    }
    Ok(())
}

#[cfg(any(feature = "lz4", feature = "lz4_flex"))]
mod lz4_pages {
    use super::check_size;
    use crate::error::{Error, Result};

    /// Fills `output` with a block.
    pub(super) fn decompress(input: &[u8], output: &mut [u8]) -> Result<()> {
        check_size("lz4", block(input, output)?, output.len())
    }

    /// Fills `output` with the frames of the Hadoop Lz4Codec, or with a block that has none.
    pub(super) fn decompress_hadoop(input: &[u8], output: &mut [u8]) -> Result<()> {
        match hadoop_frames(input, output) {
            Some(written) => check_size("lz4", written, output.len()),
            None => decompress(input, output),
        }
    }

    /// Decompresses `input` as the Hadoop Lz4Codec writes it and returns how many bytes it has
    /// written to the start of `output`; `None` when it is something else.
    /// Translated from the apache arrow c++ function [TryDecompressHadoop](https://github.com/apache/arrow/blob/bf18e6e4b5bb6180706b1ba0d597a65a4ce5ca48/cpp/src/arrow/util/compression_lz4.cc#L474).
    fn hadoop_frames(mut input: &[u8], output: &mut [u8]) -> Option<usize> {
        // Parquet files written with the Hadoop Lz4Codec use their own framing.
        // The input buffer can contain an arbitrary number of "frames", each
        // with the following structure:
        // - bytes 0..3: big-endian uint32_t representing the frame decompressed size
        // - bytes 4..7: big-endian uint32_t representing the frame compressed size
        // - bytes 8...: frame compressed data
        //
        // The Hadoop Lz4Codec source code can be found here:
        // https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-nativetask/src/main/native/src/codec/Lz4Codec.cc
        let mut written = 0;
        while !input.is_empty() {
            let (decompressed_size, rest) = input.split_first_chunk()?;
            let (compressed_size, rest) = rest.split_first_chunk()?;
            let decompressed_size = u32::from_be_bytes(*decompressed_size) as usize;
            let compressed_size = u32::from_be_bytes(*compressed_size) as usize;
            let (compressed, rest) = rest.split_at_checked(compressed_size)?;
            let decompressed = output[written..].get_mut(..decompressed_size)?;
            if block(compressed, decompressed).ok()? != decompressed_size {
                return None;
            }
            written += decompressed_size;
            input = rest;
        }
        Some(written)
    }

    /// Decompresses a block and returns how many bytes it has written to the start of `output`.
    fn block(input: &[u8], output: &mut [u8]) -> Result<usize> {
        #[cfg(feature = "lz4")]
        let written =
            lz4::block::decompress_to_buffer(input, Some(output.len().try_into()?), output);
        #[cfg(not(feature = "lz4"))]
        let written = lz4_flex::block::decompress_into(input, output);
        written.map_err(|_| {
            Error::oos(format!(
                "lz4: the block is malformed or has more than {} bytes",
                output.len()
            ))
        })
    }
}

#[cfg(feature = "zstd")]
mod zstd_pages {
    use std::cell::RefCell;

    use zstd::zstd_safe::{compress_bound, get_error_name, CCtx, DCtx, WriteBuf};

    use super::check_size;
    use crate::error::{Error, Result};

    /// Maximum ZSTD compression level eligible for the thread-local `CCtx` cache.
    /// Level 0 means libzstd's default (level 3), which is <= 6. High levels (7..=22)
    /// grow a `ZSTD_CCtx`'s internal hash/chain tables to 16-128 MiB permanently per
    /// OS thread, so they allocate a short-lived `CCtx` and drop it immediately.
    const MAX_CACHED_COMPRESS_LEVEL: i32 = 6;

    /// Maximum uncompressed page size eligible for the thread-local `CCtx` cache (4 MiB).
    /// Larger buffers could expand the cached context's window/match-finder tables
    /// permanently per OS thread, so they use a short-lived `CCtx` instead.
    const MAX_CACHED_COMPRESS_INPUT_BYTES: usize = 4 * 1024 * 1024;

    thread_local! {
        /// The context of the pages this thread decompresses, about 100 KB that it keeps from page to
        /// page: a context of its own for each page costs as much as the decompression of a small one.
        static CONTEXT: RefCell<Option<DCtx<'static>>> = const { RefCell::new(None) };
        /// The context of the pages this thread compresses, reused across normal-sized pages
        /// at fast/medium levels (`level <= 6` and `input.len() <= 4 MiB`, staying ~512 KiB-2 MiB
        /// per thread) to avoid allocating and freeing a `ZSTD_CCtx` on every page.
        static COMPRESS_CONTEXT: RefCell<Option<CCtx<'static>>> = const { RefCell::new(None) };
        #[cfg(test)]
        pub(super) static CREATED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        #[cfg(test)]
        pub(super) static COMPRESS_CREATED: std::cell::Cell<usize> =
            const { std::cell::Cell::new(0) };
        #[cfg(test)]
        pub(super) static EPHEMERAL_COMPRESS_CREATED: std::cell::Cell<usize> =
            const { std::cell::Cell::new(0) };
    }

    /// Compresses `input` into `output` using the provided reusable compression context.
    ///
    /// Uses `ZSTD_compressCCtx` (via [`CCtx::compress`]), which passes `input.len()` as the
    /// pledged source size so libzstd writes `frameContentSize`, auto-clamps `windowLog` to
    /// fit the page, keeps content checksum disabled, and resets session state on return
    /// (including after errors).
    pub(super) fn compress_with_cctx<C: WriteBuf + ?Sized>(
        context: &mut CCtx<'static>,
        level: i32,
        input: &[u8],
        output: &mut C,
    ) -> Result<usize> {
        context
            .compress(output, input, level)
            .map_err(|code| Error::oos(format!("zstd: {}", get_error_name(code))))
    }

    /// Compresses `input` into `output` using the thread-local cached [`CCtx`], dropping the
    /// cached context on any compression error so a failed call never poisons subsequent pages.
    ///
    /// Synchronous, non-reentrant call: no `RefCell` borrow escapes this function, making it
    /// safe on QuestDB worker threads and JNI-pinned virtual/carrier threads alike.
    pub(super) fn compress_cached_into<C: WriteBuf + ?Sized>(
        level: i32,
        input: &[u8],
        output: &mut C,
    ) -> Result<usize> {
        COMPRESS_CONTEXT
            .try_with(|cell| {
                let mut slot = cell.borrow_mut();
                let context = match slot.as_mut() {
                    Some(context) => context,
                    None => slot.insert(create_cctx()?),
                };
                let res = compress_with_cctx(context, level, input, output);
                if res.is_err() {
                    // Drop the cached context on error so a failed call never poisons
                    // subsequent pages on this thread.
                    slot.take();
                }
                res
            })
            .map_err(|_| Error::oos("zstd: the thread is ending"))?
    }

    /// Appends a ZSTD-compressed frame of `input` directly onto `output`.
    ///
    /// Reuses the thread-local [`CCtx`] when `level <= 6` and `input.len() <= 4 MiB` so
    /// per-thread C-heap memory stays bounded (~512 KiB-2 MiB) across worker pools; high
    /// levels (`> 6`) or oversized buffers (`> 4 MiB`) use an ephemeral `CCtx` that is
    /// dropped on return to prevent permanent multi-gigabyte RSS bloat.
    pub(super) fn compress(level: i32, input: &[u8], output: &mut Vec<u8>) -> Result<()> {
        let start = output.len();
        output.try_reserve(compress_bound(input.len()))?;
        let mut cursor = std::io::Cursor::new(&mut *output);
        cursor.set_position(start as u64);

        if level <= MAX_CACHED_COMPRESS_LEVEL && input.len() <= MAX_CACHED_COMPRESS_INPUT_BYTES {
            compress_cached_into(level, input, &mut cursor)?;
        } else {
            let mut context = create_ephemeral_cctx()?;
            compress_with_cctx(&mut context, level, input, &mut cursor)?;
        }
        Ok(())
    }

    fn create_cctx() -> Result<CCtx<'static>> {
        #[cfg(test)]
        COMPRESS_CREATED.with(|created| created.set(created.get() + 1));
        CCtx::try_create().ok_or_else(|| Error::oos("zstd: cannot allocate a context"))
    }

    fn create_ephemeral_cctx() -> Result<CCtx<'static>> {
        #[cfg(test)]
        EPHEMERAL_COMPRESS_CREATED.with(|created| created.set(created.get() + 1));
        CCtx::try_create().ok_or_else(|| Error::oos("zstd: cannot allocate a context"))
    }

    /// Decompresses the frames of `input`, which have `size` bytes, straight into `output`,
    /// using the provided reusable decompression context.
    pub(super) fn decompress_with_dctx<C: WriteBuf + ?Sized>(
        context: &mut DCtx<'static>,
        input: &[u8],
        output: &mut C,
        size: usize,
    ) -> Result<()> {
        // a page of nulls may have no frame at all
        if input.is_empty() && size == 0 {
            return Ok(());
        }
        let written = context
            .decompress(output, input)
            .map_err(|code| Error::oos(format!("zstd: {}", get_error_name(code))))?;
        check_size("zstd", written, size)
    }

    /// Decompresses the frames of `input`, which have `size` bytes, straight into `output`.
    pub(super) fn decompress<C: WriteBuf + ?Sized>(
        input: &[u8],
        output: &mut C,
        size: usize,
    ) -> Result<()> {
        // a page of nulls may have no frame at all
        if input.is_empty() && size == 0 {
            return Ok(());
        }
        CONTEXT
            .try_with(|context| {
                let mut context = context.borrow_mut();
                let context = match context.as_mut() {
                    Some(context) => context,
                    None => context.insert(create()?),
                };
                decompress_with_dctx(context, input, output, size)
            })
            .map_err(|_| Error::oos("zstd: the thread is ending"))?
    }

    fn create() -> Result<DCtx<'static>> {
        #[cfg(test)]
        CREATED.with(|created| created.set(created.get() + 1));
        DCtx::try_create().ok_or_else(|| Error::oos("zstd: cannot allocate a context"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_roundtrip(c: CompressionOptions, data: &[u8]) {
        let offset = 2048;

        // Compress to a buffer that already has data is possible
        let mut compressed = vec![2; offset];
        compress(c, data, &mut compressed).expect("Error when compressing");

        // data is compressed...
        assert!(compressed.len() - offset < data.len());

        let mut decompressed = vec![0; data.len()];
        decompress(c.into(), &compressed[offset..], &mut decompressed)
            .expect("Error when decompressing");
        assert_eq!(data, decompressed.as_slice());
    }

    fn test_codec(c: CompressionOptions) {
        let sizes = vec![1000, 10000, 100000];
        for size in sizes {
            let data = (0..size).map(|x| (x % 255) as u8).collect::<Vec<_>>();
            test_roundtrip(c, &data);
        }
    }

    #[test]
    fn test_codec_snappy() {
        test_codec(CompressionOptions::Snappy);
    }

    #[test]
    fn test_codec_gzip_default() {
        test_codec(CompressionOptions::Gzip(None));
    }

    #[test]
    fn test_codec_gzip_low_compression() {
        test_codec(CompressionOptions::Gzip(Some(
            GzipLevel::try_new(1).unwrap(),
        )));
    }

    #[test]
    fn test_codec_gzip_high_compression() {
        test_codec(CompressionOptions::Gzip(Some(
            GzipLevel::try_new(10).unwrap(),
        )));
    }

    #[test]
    fn test_codec_brotli_default() {
        test_codec(CompressionOptions::Brotli(None));
    }

    #[test]
    fn test_codec_brotli_low_compression() {
        test_codec(CompressionOptions::Brotli(Some(
            BrotliLevel::try_new(1).unwrap(),
        )));
    }

    #[test]
    fn test_codec_brotli_high_compression() {
        test_codec(CompressionOptions::Brotli(Some(
            BrotliLevel::try_new(11).unwrap(),
        )));
    }

    #[test]
    fn test_codec_lz4_raw() {
        test_codec(CompressionOptions::Lz4Raw);
    }

    #[test]
    fn test_codec_zstd_default() {
        test_codec(CompressionOptions::Zstd(None));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_codec_zstd_low_compression() {
        test_codec(CompressionOptions::Zstd(Some(
            ZstdLevel::try_new(1).unwrap(),
        )));
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn test_codec_zstd_high_compression() {
        test_codec(CompressionOptions::Zstd(Some(
            ZstdLevel::try_new(21).unwrap(),
        )));
    }

    #[cfg(feature = "zstd")]
    fn zstd_page(data: &[u8]) -> Vec<u8> {
        let mut page = Vec::new();
        compress(CompressionOptions::Zstd(None), data, &mut page).unwrap();
        page
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn zstd_pages_of_a_thread_share_a_context() {
        // the thread of its own has decompressed nothing yet
        std::thread::spawn(|| {
            for size in [1usize, 1000, 300_000, 7] {
                let data = (0..size).map(|x| (x * x % 251) as u8).collect::<Vec<_>>();
                let mut output = vec![0; size];
                decompress(Compression::Zstd, &zstd_page(&data), &mut output).unwrap();
                assert_eq!(data, output);
            }
            assert_eq!(1, zstd_pages::CREATED.with(std::cell::Cell::get));
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn zstd_page_has_to_fill_its_buffer() {
        let data = (0..10_000).map(|x| (x % 255) as u8).collect::<Vec<_>>();
        let page = zstd_page(&data);
        let error = |page: &[u8], size: usize| {
            decompress(Compression::Zstd, page, &mut vec![0; size])
                .unwrap_err()
                .to_string()
        };
        assert!(error(&page, data.len() - 1).contains("Destination buffer is too small"));
        assert!(error(&page, data.len() + 1).contains("10000 bytes instead of 10001"));
        assert!(error(&page[..page.len() - 1], data.len()).contains("zstd: "));
        assert!(error(b"not a zstd frame", 16).contains("Unknown frame descriptor"));
        // a page that failed leaves the context fit for the next one
        let mut output = vec![0; data.len()];
        decompress(Compression::Zstd, &page, &mut output).unwrap();
        assert_eq!(data, output);
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn zstd_page_may_have_several_frames_or_none() {
        let page = [zstd_page(b"first "), zstd_page(b"second")].concat();
        let mut output = [0; 12];
        decompress(Compression::Zstd, &page, &mut output).unwrap();
        assert_eq!(b"first second", &output);
        decompress(Compression::Zstd, &[], &mut []).unwrap();
    }

    const CODECS: [Compression; 6] = [
        Compression::Snappy,
        Compression::Gzip,
        Compression::Brotli,
        Compression::Lz4Raw,
        Compression::Lz4,
        Compression::Zstd,
    ];

    fn bytes(size: usize) -> Vec<u8> {
        (0..size).map(|x| (x * x % 251) as u8).collect()
    }

    /// The page that `codec` makes of `data`; one of LZ4 has the frames of Hadoop.
    fn page(codec: Compression, data: &[u8]) -> Vec<u8> {
        let options = match codec {
            Compression::Snappy => CompressionOptions::Snappy,
            Compression::Gzip => CompressionOptions::Gzip(None),
            Compression::Brotli => CompressionOptions::Brotli(None),
            Compression::Lz4Raw => CompressionOptions::Lz4Raw,
            Compression::Lz4 => return hadoop_frame(data),
            Compression::Zstd => CompressionOptions::Zstd(None),
            _ => unreachable!(),
        };
        let mut page = Vec::new();
        compress(options, data, &mut page).unwrap();
        page
    }

    fn hadoop_frame(data: &[u8]) -> Vec<u8> {
        let block = page(Compression::Lz4Raw, data);
        let sizes = [data.len(), block.len()].map(|size| (size as u32).to_be_bytes());
        [&sizes.concat()[..], &block].concat()
    }

    /// Decompresses `page` to `size` bytes, which gives the same in memory that is initialized and
    /// in memory that is not.
    fn read(codec: Compression, page: &[u8], size: usize) -> std::result::Result<Vec<u8>, String> {
        let mut output = vec![0xAB; size];
        let result = decompress(codec, page, &mut output)
            .map(|_| output)
            .map_err(|error| error.to_string());
        for prefix in [&[][..], &[1, 2, 3]] {
            for held in [0, size / 2, 2 * size] {
                let size = prefix.len() + size;
                let mut output = Vec::with_capacity(size);
                output.resize(held.min(size), 0xAB);
                let again = decompress_page(codec, prefix, page, size, &mut output);
                match &result {
                    Ok(bytes) => {
                        again.unwrap();
                        assert_eq!([prefix, bytes].concat(), output, "{codec:?}");
                    }
                    Err(error) => {
                        assert_eq!(*error, again.unwrap_err().to_string(), "{codec:?}");
                        assert!(output.is_empty(), "{codec:?}");
                    }
                }
            }
        }
        result
    }

    #[test]
    fn a_page_needs_its_room() {
        for codec in CODECS {
            let page = page(codec, &bytes(100));
            for (prefix, size) in [(&[][..], 100), (&[0; 200][..], 100), (&[0; 5][..], 105)] {
                let mut output = vec![0xAB; 99];
                let error = decompress_page(codec, prefix, &page, size, &mut output).unwrap_err();
                assert_eq!(
                    format!(
                        "File out of specification: no room for a page of {size} bytes, {} of \
                         them uncompressed",
                        prefix.len()
                    ),
                    error.to_string()
                );
                assert!(output.is_empty());
            }
        }
    }

    #[test]
    fn a_page_may_have_more_room_than_it_needs() {
        let data = bytes(1_000);
        for codec in CODECS {
            let page = page(codec, &data);
            let mut output = Vec::with_capacity(5_000);
            decompress_page(codec, &[1, 2], &page, 1_002, &mut output).unwrap();
            assert_eq!([&[1, 2], &data[..]].concat(), output, "{codec:?}");
            for size in [1_001, 1_003] {
                decompress_page(codec, &[1, 2], &page, size, &mut output).unwrap_err();
                assert!(output.is_empty(), "{codec:?}");
            }
        }
    }

    #[test]
    fn a_page_fills_its_buffer_or_fails() {
        let data = bytes(10_000);
        for codec in CODECS {
            let page = page(codec, &data);
            assert_eq!(Ok(&data), read(codec, &page, 10_000).as_ref(), "{codec:?}");

            let name = match codec {
                Compression::Lz4Raw => "lz4".to_string(),
                codec => format!("{codec:?}").to_lowercase(),
            };
            let short = format!(
                "File out of specification: {name}: the page has 10000 bytes instead of 10001"
            );
            assert_eq!(Err(short), read(codec, &page, 10_001), "{codec:?}");

            let long = match codec {
                Compression::Snappy => "the page has 10000 bytes instead of 9999",
                Compression::Zstd => "Destination buffer is too small",
                Compression::Lz4Raw | Compression::Lz4 => {
                    "the block is malformed or has more than 9999 bytes"
                }
                _ => "the page has more than 9999 bytes",
            };
            let long = format!("File out of specification: {name}: {long}");
            assert_eq!(Err(long), read(codec, &page, 9_999), "{codec:?}");
        }
    }

    #[test]
    fn a_page_may_be_empty() {
        for codec in CODECS {
            // a page of nulls has no values, and some writers do not compress what is not there
            assert_eq!(Ok(vec![]), read(codec, &[], 0), "{codec:?}");
            if codec != Compression::Lz4 {
                let page = page(codec, &[]);
                assert_eq!(Ok(vec![]), read(codec, &page, 0), "{codec:?}");
            }
            let error = match codec {
                Compression::Snappy => "snappy: the page has 0 bytes instead of 5",
                Compression::Gzip => "underlying IO error: unexpected end of file",
                Compression::Brotli => "underlying IO error: Invalid Data",
                Compression::Zstd => "zstd: the page has 0 bytes instead of 5",
                Compression::Lz4 => "lz4: the page has 0 bytes instead of 5",
                _ => "lz4: the block is malformed or has more than 5 bytes",
            };
            let error = format!("File out of specification: {error}");
            assert_eq!(Err(error), read(codec, &[], 5), "{codec:?}");
        }
    }

    #[test]
    fn a_page_cut_off_is_an_error() {
        let data = bytes(10_000);
        for codec in CODECS {
            let page = page(codec, &data);
            for end in [1, 7, 8, 9, page.len() / 2, page.len() - 1] {
                let error = read(codec, &page[..end], 10_000).unwrap_err();
                assert!(
                    error.starts_with("File out of specification: "),
                    "{codec:?}, {end} of {} bytes: {error}",
                    page.len()
                );
            }
        }
    }

    #[test]
    fn an_lz4_page_may_have_several_hadoop_frames() {
        // the last frame is smaller than the one before, as large, and larger
        for sizes in [
            &[5_000, 300][..],
            &[300, 300],
            &[300, 5_000],
            &[5_000, 5_000, 1],
            &[1, 5_000, 300, 20, 7_000, 2],
        ] {
            let data = bytes(sizes.iter().sum());
            let (mut page, mut start) = (Vec::new(), 0);
            for size in sizes {
                page.extend(hadoop_frame(&data[start..start + size]));
                start += size;
            }
            let codec = Compression::Lz4;
            assert_eq!(Ok(&data), read(codec, &page, start).as_ref(), "{sizes:?}");
            let missing = format!(
                "File out of specification: lz4: the page has {start} bytes instead of {}",
                start + 1
            );
            assert_eq!(Err(missing), read(codec, &page, start + 1), "{sizes:?}");
            // within the last frame, within its sizes, and right before it
            let last = hadoop_frame(&data[start - sizes.last().unwrap()..]).len();
            for missing in [1, last - 3, last] {
                let error = match missing == last {
                    // all frames that are there are whole
                    true => format!(
                        "the page has {} bytes instead of {start}",
                        start - sizes.last().unwrap()
                    ),
                    false => format!("the block is malformed or has more than {start} bytes"),
                };
                assert_eq!(
                    Err(format!("File out of specification: lz4: {error}")),
                    read(codec, &page[..page.len() - missing], start),
                    "{sizes:?}, {missing} bytes cut off"
                );
            }
        }
    }

    #[test]
    fn an_lz4_page_may_be_a_raw_block() {
        let data = bytes(10_000);
        let page = page(Compression::Lz4Raw, &data);
        let read = |size| read(Compression::Lz4, &page, size);
        assert_eq!(Ok(&data), read(10_000).as_ref());
        assert_eq!(
            Err("File out of specification: lz4: the page has 10000 bytes instead of 10001".into()),
            read(10_001)
        );
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn zstd_cctx_is_reused_across_levels_and_writes_frame_content_size() {
        std::thread::spawn(|| {
            let levels = [
                None,
                Some(ZstdLevel::try_new(1).unwrap()),
                Some(ZstdLevel::try_new(3).unwrap()),
                Some(ZstdLevel::try_new(6).unwrap()),
            ];
            let sizes = [0usize, 1, 7, 10_000, 262_144, 512_000];
            for level in levels {
                for size in sizes {
                    let data = (0..size)
                        .map(|x| ((x * 31) % 251) as u8)
                        .collect::<Vec<_>>();
                    let mut compressed = Vec::new();
                    compress(CompressionOptions::Zstd(level), &data, &mut compressed).unwrap();

                    // ZSTD_compressCCtx pledges srcSize -> frameContentSize is written
                    // and checksum flag (FHD bit 2) stays disabled.
                    assert_eq!(
                        zstd::zstd_safe::get_frame_content_size(&compressed).unwrap(),
                        Some(size as u64),
                        "level={level:?}, size={size}"
                    );
                    assert!(compressed.len() >= 5);
                    let fhd = compressed[4];
                    assert_eq!(
                        fhd & 0x04,
                        0,
                        "content checksum must stay disabled (level={level:?}, size={size})"
                    );
                    // For pages <= window size (including 256 KiB), libzstd sets Single_Segment_Flag
                    // (FHD bit 5), omitting the window descriptor and clamping windowSize == srcSize.
                    if size <= 262_144 {
                        assert_ne!(
                            fhd & 0x20,
                            0,
                            "expected Single_Segment_Flag for {size}-byte page (level={level:?})"
                        );
                    }

                    let mut output = vec![0; size];
                    decompress(Compression::Zstd, &compressed, &mut output).unwrap();
                    assert_eq!(data, output);
                }
            }
            assert_eq!(1, zstd_pages::COMPRESS_CREATED.with(std::cell::Cell::get));
            assert_eq!(
                0,
                zstd_pages::EPHEMERAL_COMPRESS_CREATED.with(std::cell::Cell::get)
            );
            assert_eq!(1, zstd_pages::CREATED.with(std::cell::Cell::get));
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn zstd_high_level_and_oversized_inputs_use_ephemeral_cctx() {
        // Guard against permanent multi-GiB RSS bloat on OS worker pools:
        // level > 6 or input > 4 MiB must use a short-lived ephemeral CCtx
        // and leave the thread-local cache untouched.
        std::thread::spawn(|| {
            let small = bytes(16_384);
            for level in [7, 12, 19] {
                let mut compressed = Vec::new();
                compress(
                    CompressionOptions::Zstd(Some(ZstdLevel::try_new(level).unwrap())),
                    &small,
                    &mut compressed,
                )
                .unwrap();
                assert_eq!(
                    zstd::zstd_safe::get_frame_content_size(&compressed).unwrap(),
                    Some(small.len() as u64)
                );
                let mut out = vec![0; small.len()];
                decompress(Compression::Zstd, &compressed, &mut out).unwrap();
                assert_eq!(small, out);
            }
            assert_eq!(0, zstd_pages::COMPRESS_CREATED.with(std::cell::Cell::get));
            assert_eq!(
                3,
                zstd_pages::EPHEMERAL_COMPRESS_CREATED.with(std::cell::Cell::get)
            );

            // Oversized (> 4 MiB) at level 1 also uses an ephemeral CCtx.
            let oversized = vec![0x5Au8; 4 * 1024 * 1024 + 1];
            let mut compressed = Vec::new();
            compress(
                CompressionOptions::Zstd(Some(ZstdLevel::try_new(1).unwrap())),
                &oversized,
                &mut compressed,
            )
            .unwrap();
            assert_eq!(
                zstd::zstd_safe::get_frame_content_size(&compressed).unwrap(),
                Some(oversized.len() as u64)
            );
            let mut out = vec![0; oversized.len()];
            decompress(Compression::Zstd, &compressed, &mut out).unwrap();
            assert_eq!(oversized, out);
            assert_eq!(0, zstd_pages::COMPRESS_CREATED.with(std::cell::Cell::get));
            assert_eq!(
                4,
                zstd_pages::EPHEMERAL_COMPRESS_CREATED.with(std::cell::Cell::get)
            );

            // Subsequent normal call (level 1, <= 4 MiB) populates the thread-local cache once.
            let mut normal_out = Vec::new();
            compress(
                CompressionOptions::Zstd(Some(ZstdLevel::try_new(1).unwrap())),
                &small,
                &mut normal_out,
            )
            .unwrap();
            assert_eq!(1, zstd_pages::COMPRESS_CREATED.with(std::cell::Cell::get));
            assert_eq!(
                4,
                zstd_pages::EPHEMERAL_COMPRESS_CREATED.with(std::cell::Cell::get)
            );
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "zstd")]
    #[test]
    fn zstd_cctx_recovers_after_error_and_preserves_prefix() {
        std::thread::spawn(|| {
            let data = bytes(10_000);

            // Force a dstSize_tooSmall failure on the thread-local cached CCtx and verify
            // the "zstd: " error prefix and that the failed context is dropped/recreated.
            let mut tiny = [0u8; 1];
            let err = zstd_pages::compress_cached_into(1, &data, &mut tiny[..])
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("zstd: Destination buffer is too small"),
                "unexpected error: {err}"
            );
            assert_eq!(1, zstd_pages::COMPRESS_CREATED.with(std::cell::Cell::get));

            // Next call recreates a clean cached CCtx and preserves prefix bytes untouched.
            let prefix = [0xDE, 0xAD, 0xBE, 0xEF, 0x42];
            let mut prefixed = prefix.to_vec();
            compress(
                CompressionOptions::Zstd(Some(ZstdLevel::try_new(1).unwrap())),
                &data,
                &mut prefixed,
            )
            .unwrap();
            assert_eq!(&prefixed[..prefix.len()], &prefix);
            let mut decompressed = vec![0; data.len()];
            decompress(
                Compression::Zstd,
                &prefixed[prefix.len()..],
                &mut decompressed,
            )
            .unwrap();
            assert_eq!(data, decompressed);
            assert_eq!(2, zstd_pages::COMPRESS_CREATED.with(std::cell::Cell::get));

            // A third call reuses that recreated CCtx without creating another.
            let mut out2 = Vec::new();
            compress(
                CompressionOptions::Zstd(Some(ZstdLevel::try_new(3).unwrap())),
                &data,
                &mut out2,
            )
            .unwrap();
            let mut decompressed2 = vec![0; data.len()];
            decompress(Compression::Zstd, &out2, &mut decompressed2).unwrap();
            assert_eq!(data, decompressed2);
            assert_eq!(2, zstd_pages::COMPRESS_CREATED.with(std::cell::Cell::get));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn a_hadoop_frame_has_the_bytes_it_claims() {
        let data = bytes(1_000);
        let frame = hadoop_frame(&data);
        for claimed in [0, 999, 1_001, u32::MAX] {
            let mut page = frame.clone();
            page[..4].copy_from_slice(&claimed.to_be_bytes());
            assert_eq!(
                Err(
                    "File out of specification: lz4: the block is malformed or has more than \
                     1000 bytes"
                        .into()
                ),
                read(Compression::Lz4, &page, 1_000),
                "{claimed}"
            );
        }
    }
}
