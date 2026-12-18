//! Decompression of Parquet pages into buffers that are not zero-filled first.
//!
//! `parquet2::compression::decompress` needs an initialised output slice, so a caller that
//! decompresses into a new buffer has to zero-fill it, only for the codec to overwrite every
//! byte. For VARCHAR pages that the decoder keeps for the whole column chunk, this zero-fill
//! doubled the memory written per page. LZ4_RAW and ZSTD can write into uninitialised memory
//! instead.

use crate::parquet::error::{fmt_err, ParquetResult};
use parquet2::compression::{decompress, Compression};
use std::mem::MaybeUninit;

/// Reserves room for exactly `size` more bytes in `buffer` without initialising them.
pub(crate) fn reserve_decompress_buffer(buffer: &mut Vec<u8>, size: usize) -> ParquetResult<()> {
    buffer.try_reserve_exact(size).map_err(|_| {
        fmt_err!(
            OutOfMemory(None),
            "cannot allocate {} bytes for a decompressed page",
            size
        )
    })
}

/// Appends exactly `uncompressed_len` decompressed bytes of `input` to `output`, with the result
/// and error of `parquet2::compression::decompress` into a zero-filled slice.
///
/// For LZ4_RAW and ZSTD the codec writes straight into the spare capacity of `output`. Other
/// codecs, and input that the direct path does not decode to exactly `uncompressed_len` bytes,
/// fall back to `decompress` on a zero-filled tail.
///
/// Allocates exact spare capacity for `uncompressed_len` bytes when needed, returning
/// `OutOfMemory` on allocation failure. On error, `output` keeps its previous length.
pub(crate) fn decompress_append(
    compression: Compression,
    input: &[u8],
    output: &mut Vec<u8>,
    uncompressed_len: usize,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<()> {
    reserve_decompress_buffer(output, uncompressed_len)?;
    let start = output.len();
    let spare = &mut output.spare_capacity_mut()[..uncompressed_len];
    if decompress_into_uninit(compression, input, spare, zstd_dctx) {
        // SAFETY: `reserve_decompress_buffer` ensured at least `uncompressed_len` bytes of
        // spare capacity, and `decompress_into_uninit` initialised all of them.
        unsafe { output.set_len(start + uncompressed_len) };
        return Ok(());
    }
    output.resize(start + uncompressed_len, 0);
    if let Err(error) = decompress(compression, input, &mut output[start..]) {
        output.truncate(start);
        return Err(error.into());
    }
    Ok(())
}

/// Decompresses `input` into all of `output`, which may be uninitialised. Returns false, with
/// `output` in an unspecified state, for a codec it does not handle and for input that does
/// not fill `output` as `decompress` would.
fn decompress_into_uninit(
    compression: Compression,
    input: &[u8],
    output: &mut [MaybeUninit<u8>],
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> bool {
    match compression {
        Compression::Lz4Raw => lz4_raw_into_uninit(input, output),
        Compression::Zstd => zstd_into_uninit(input, output, zstd_dctx),
        _ => false,
    }
}

fn lz4_raw_into_uninit(input: &[u8], output: &mut [MaybeUninit<u8>]) -> bool {
    use lz4::liblz4::{LZ4_compressBound, LZ4_decompress_safe};

    // lz4::block::decompress_to_buffer, which `decompress` calls, rejects these sizes.
    let (Ok(input_len), Ok(output_len)) = (i32::try_from(input.len()), i32::try_from(output.len()))
    else {
        return false;
    };
    // SAFETY: LZ4_compressBound only computes a bound.
    if unsafe { LZ4_compressBound(output_len) } <= 0 {
        return false;
    }
    // SAFETY: LZ4_decompress_safe reads at most `input_len` bytes of `input` and writes at most
    // `output_len` bytes to `output`, which it never reads before writing.
    let written = unsafe {
        LZ4_decompress_safe(
            input.as_ptr().cast(),
            output.as_mut_ptr().cast(),
            input_len,
            output_len,
        )
    };
    let Ok(written) = usize::try_from(written) else {
        return false;
    };
    if written > output.len() {
        return false;
    }
    // `decompress` ignores a short block, so the bytes after it keep the zeros of its slice.
    output[written..].fill(MaybeUninit::new(0));
    true
}

fn zstd_into_uninit(
    input: &[u8],
    output: &mut [MaybeUninit<u8>],
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> bool {
    let expected = output.len();
    let context = match zstd_dctx {
        Some(context) => context,
        None => {
            let Some(created) = zstd::zstd_safe::DCtx::try_create() else {
                return false;
            };
            zstd_dctx.insert(created)
        }
    };
    let mut buffer = UninitBuf { buf: output, filled: 0 };
    // `decompress` reads a stream with read_exact: it fails on less output and ignores more.
    // The one-shot call fails on more, so both cases take the fallback.
    matches!(context.decompress(&mut buffer, input), Ok(n) if n == expected)
}

/// The spare capacity of a buffer, for zstd to decompress into.
struct UninitBuf<'a> {
    buf: &'a mut [MaybeUninit<u8>],
    filled: usize,
}

// SAFETY: as_mut_ptr() points at `capacity()` writable bytes, as_slice() covers only the
// `filled` bytes that zstd reported as written, and filled_until() records that count.
unsafe impl zstd::zstd_safe::WriteBuf for UninitBuf<'_> {
    fn as_slice(&self) -> &[u8] {
        // SAFETY: zstd initialised the first `filled` bytes.
        unsafe { std::slice::from_raw_parts(self.buf.as_ptr().cast(), self.filled) }
    }

    fn capacity(&self) -> usize {
        self.buf.len()
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.buf.as_mut_ptr().cast()
    }

    unsafe fn filled_until(&mut self, n: usize) {
        self.filled = n;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::error::ParquetErrorReason;
    use parquet2::compression::{compress, CompressionOptions};

    const CODECS: [CompressionOptions; 6] = [
        CompressionOptions::Lz4Raw,
        CompressionOptions::Zstd(None),
        CompressionOptions::Snappy,
        CompressionOptions::Gzip(None),
        CompressionOptions::Brotli(None),
        CompressionOptions::Lz4,
    ];

    fn compressed(c: CompressionOptions, data: &[u8]) -> Vec<u8> {
        // `compress` has no legacy LZ4 encoder; legacy LZ4 decompression accepts raw LZ4 blocks.
        let c = match c {
            CompressionOptions::Lz4 => CompressionOptions::Lz4Raw,
            c => c,
        };
        let mut out = vec![];
        compress(c, data, &mut out).unwrap();
        out
    }

    /// What `decompress` writes into a zero-filled slice of `len` bytes.
    fn reference(c: CompressionOptions, input: &[u8], len: usize) -> Result<Vec<u8>, String> {
        let mut out = vec![0; len];
        decompress(c.into(), input, &mut out)
            .map(|_| out)
            .map_err(|e| crate::parquet::error::ParquetError::from(e).to_string())
    }

    /// Appends after a prefix into capacity whose spare tail is poisoned with non-zero bytes.
    fn append(c: CompressionOptions, input: &[u8], len: usize) -> (Vec<u8>, ParquetResult<()>) {
        let mut zstd_dctx = None;
        append_with_dctx(c, input, len, &mut zstd_dctx)
    }

    fn append_with_dctx(
        c: CompressionOptions,
        input: &[u8],
        len: usize,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
    ) -> (Vec<u8>, ParquetResult<()>) {
        let prefix = [0xC5u8; 3];
        let mut out = vec![0xA5u8; prefix.len() + len];
        out[..prefix.len()].copy_from_slice(&prefix);
        out.truncate(prefix.len());
        let result = decompress_append(c.into(), input, &mut out, len, zstd_dctx);
        assert_eq!(
            &out[..prefix.len()],
            prefix.as_slice(),
            "{c:?}: prefix changed"
        );
        (out[prefix.len()..].to_vec(), result)
    }

    /// Checks that `decompress_append` returns what `decompress` returns for `len` bytes.
    fn assert_matches_decompress(c: CompressionOptions, input: &[u8], len: usize) {
        assert_matches_decompress_with_dctx(c, input, len, &mut None);
    }

    fn assert_matches_decompress_with_dctx(
        c: CompressionOptions,
        input: &[u8],
        len: usize,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
    ) {
        let (out, result) = append_with_dctx(c, input, len, zstd_dctx);
        match reference(c, input, len) {
            Ok(expected) => {
                result.unwrap_or_else(|e| panic!("{c:?}: {e}"));
                assert_eq!(out, expected, "{c:?} len {len}");
            }
            Err(expected) => {
                assert_eq!(result.unwrap_err().to_string(), expected, "{c:?} len {len}");
                assert!(
                    out.is_empty(),
                    "{c:?}: a failed append must not grow the output"
                );
            }
        }
    }

    #[test]
    fn decompress_append_round_trips_every_codec() {
        for c in CODECS {
            for size in [1, 1000, 100_000] {
                let data: Vec<u8> = (0..size).map(|x| (x * 7 % 251) as u8).collect();
                let (out, result) = append(c, &compressed(c, &data), size);
                result.unwrap();
                assert_eq!(out, data, "{c:?} size {size}");
            }
        }
    }

    #[test]
    fn decompress_append_zero_fills_after_a_short_page() {
        // The page claims more bytes than its data decompresses to.
        let data: Vec<u8> = (0..1000).map(|x| (x % 13) as u8).collect();
        for c in CODECS {
            assert_matches_decompress(c, &compressed(c, &data), 1500);
        }
        // LZ4_RAW decodes the block and leaves the rest zero, as decompress does.
        let (out, result) = append(
            CompressionOptions::Lz4Raw,
            &compressed(CompressionOptions::Lz4Raw, &data),
            1500,
        );
        result.unwrap();
        assert_eq!(&out[..1000], data.as_slice());
        assert!(out[1000..].iter().all(|&b| b == 0));
    }

    #[test]
    fn decompress_append_handles_a_long_page_as_decompress_does() {
        // The page claims fewer bytes than its data decompresses to.
        let data: Vec<u8> = (0..1000).map(|x| (x % 13) as u8).collect();
        for c in CODECS {
            assert_matches_decompress(c, &compressed(c, &data), 600);
        }
    }

    #[test]
    fn decompress_append_reports_corrupt_input_as_decompress_does() {
        let data: Vec<u8> = (0..1000).map(|x| (x % 13) as u8).collect();
        for c in CODECS {
            let mut input = compressed(c, &data);
            input.truncate(input.len() / 2);
            assert_matches_decompress(c, &input, 1000);
            assert_matches_decompress(c, &[0xFF; 64], 1000);
        }
    }

    #[test]
    fn decompress_append_handles_an_empty_page() {
        for c in CODECS {
            assert_matches_decompress(c, &compressed(c, &[]), 0);
            assert_matches_decompress(c, &[], 0);
            assert_matches_decompress(c, &[], 10);
            assert_matches_decompress(c, &[0xFF; 8], 0);
        }
    }

    #[test]
    fn lz4_raw_and_zstd_decompress_into_uninitialised_memory() {
        // The codecs this module exists for must not take the zero-filling fallback.
        let data: Vec<u8> = (0..10_000).map(|x| (x * 7 % 251) as u8).collect();
        for (c, is_direct) in [
            (CompressionOptions::Lz4Raw, true),
            (CompressionOptions::Zstd(None), true),
            (CompressionOptions::Snappy, false),
            (CompressionOptions::Gzip(None), false),
            (CompressionOptions::Brotli(None), false),
            (CompressionOptions::Lz4, false),
        ] {
            let input = compressed(c, &data);
            let mut out = vec![0xA5u8; data.len()];
            out.clear();
            let spare = &mut out.spare_capacity_mut()[..data.len()];
            let mut zstd_dctx = None;
            assert_eq!(
                decompress_into_uninit(c.into(), &input, spare, &mut zstd_dctx),
                is_direct,
                "{c:?}"
            );
            assert_eq!(
                zstd_dctx.is_some(),
                matches!(c, CompressionOptions::Zstd(_)),
                "{c:?}: only ZSTD should allocate a DCtx"
            );
            if is_direct {
                // SAFETY: the direct path initialised every byte.
                unsafe { out.set_len(data.len()) };
                assert_eq!(out, data, "{c:?}");
            }
        }
    }

    #[test]
    fn zstd_reuses_dctx_across_pages_and_after_corrupt_input() {
        let mut zstd_dctx = None;
        let zstd = CompressionOptions::Zstd(None);

        // Non-ZSTD codecs leave the ZSTD context unallocated.
        let lz4_data: Vec<u8> = (0..512).map(|x| (x % 19) as u8).collect();
        assert_matches_decompress_with_dctx(
            CompressionOptions::Lz4Raw,
            &compressed(CompressionOptions::Lz4Raw, &lz4_data),
            lz4_data.len(),
            &mut zstd_dctx,
        );
        assert!(zstd_dctx.is_none());

        let page1: Vec<u8> = (0..4096).map(|x| (x * 13 % 251) as u8).collect();
        let page2: Vec<u8> = (0..12_345).map(|x| (x * 29 % 241) as u8).collect();
        let page3: Vec<u8> = (0..8192).map(|x| (x * 7 % 239) as u8).collect();
        let c1 = compressed(zstd, &page1);
        let c2 = compressed(zstd, &page2);
        let c3 = compressed(zstd, &page3);

        for (input, page) in [(&c1, &page1), (&c2, &page2)] {
            let (out, result) = append_with_dctx(zstd, input, page.len(), &mut zstd_dctx);
            result.unwrap();
            assert_eq!(out, *page);
            assert!(zstd_dctx.is_some());
        }

        // Corrupt input, truncated frame, and wrong output sizes must not poison the DCtx.
        let truncated = &c2[..c2.len() / 2];
        for (input, len) in [
            (&[0xFFu8; 64][..], 1024),
            (truncated, page2.len()),
            (&c1[..], page1.len() + 64),
            (&c1[..], page1.len() / 2),
        ] {
            assert_matches_decompress_with_dctx(zstd, input, len, &mut zstd_dctx);
            assert!(zstd_dctx.is_some());
        }

        // The reused DCtx must still take the direct uninit path after errors.
        let mut out = vec![0xA5u8; page3.len()];
        out.clear();
        let spare = &mut out.spare_capacity_mut()[..page3.len()];
        assert!(decompress_into_uninit(
            Compression::Zstd,
            &c3,
            spare,
            &mut zstd_dctx,
        ));
        // SAFETY: decompress_into_uninit initialised every byte.
        unsafe { out.set_len(page3.len()) };
        assert_eq!(out, page3);

        assert_matches_decompress_with_dctx(zstd, &c3, page3.len(), &mut zstd_dctx);
    }

    #[test]
    fn decompress_append_grows_unreserved_buffer_and_rejects_oom() {
        let data = [1u8, 2, 3, 4];
        for c in CODECS {
            let input = compressed(c, &data);

            let mut empty = Vec::new();
            decompress_append(c.into(), &input, &mut empty, data.len(), &mut None).unwrap();
            assert_eq!(empty, data, "{c:?}: empty vec");

            let mut prefixed = vec![9u8; 2];
            prefixed.shrink_to_fit();
            decompress_append(c.into(), &input, &mut prefixed, data.len(), &mut None).unwrap();
            assert_eq!(prefixed, [9, 9, 1, 2, 3, 4], "{c:?}: prefixed vec");
        }

        let input = compressed(CompressionOptions::Lz4Raw, &data);
        let mut out = vec![9u8; 2];
        out.shrink_to_fit();
        let error = decompress_append(Compression::Lz4Raw, &input, &mut out, usize::MAX, &mut None)
            .unwrap_err();
        assert!(
            matches!(error.reason(), ParquetErrorReason::OutOfMemory(_)),
            "{error}"
        );
        assert_eq!(out, [9, 9]);
    }
}
