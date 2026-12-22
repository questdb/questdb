//! Decompression of Parquet pages into uninitialized buffer capacity.
//!
//! `parquet2::compression::decompress` requires an initialized output slice, so decompressing
//! into a new buffer zero-fills the page before the codec overwrites every byte, and it creates
//! a ZSTD stream decoder for every page. LZ4_RAW and ZSTD write straight into the spare capacity
//! of the buffer instead, and ZSTD decompresses each page in one shot with a reused context.

use crate::parquet::error::{fmt_err, ParquetResult};
use parquet2::compression::{decompress, Compression};
use std::io::Cursor;
use std::mem::MaybeUninit;

#[cfg(test)]
thread_local! {
    /// The ZSTD decompression contexts `zstd_append` created on this thread, for tests that
    /// check a decode context creates one and reuses it.
    pub(crate) static ZSTD_DCTX_CREATED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Reserves room for exactly `size` more bytes in `buffer` without initializing them.
pub(crate) fn reserve_decompress_buffer(buffer: &mut Vec<u8>, size: usize) -> ParquetResult<()> {
    buffer.try_reserve_exact(size).map_err(|_| {
        fmt_err!(
            OutOfMemory(None),
            "cannot allocate {} bytes for a decompressed page",
            size
        )
    })
}

/// Whether `decompress_append` writes pages of `compression` into the spare capacity of its
/// output, leaving no byte unwritten, rather than into a zero-filled tail.
pub(crate) fn writes_spare_capacity(compression: Compression) -> bool {
    matches!(compression, Compression::Lz4Raw | Compression::Zstd)
}

/// Decompresses the page `input` and appends its `uncompressed_len` bytes to `output`.
///
/// LZ4_RAW and ZSTD decompress straight into the spare capacity of `output`: LZ4_RAW leaves
/// zeros after a block shorter than the page, and ZSTD fails unless the page decompresses to
/// exactly `uncompressed_len` bytes. Other codecs decompress through
/// `parquet2::compression::decompress` into a zero-filled tail, with its results and errors.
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
    match compression {
        Compression::Lz4Raw => lz4_raw_append(input, output, uncompressed_len),
        Compression::Zstd => zstd_append(input, output, uncompressed_len, zstd_dctx),
        _ => {
            let start = output.len();
            output.resize(start + uncompressed_len, 0);
            if let Err(error) = decompress(compression, input, &mut output[start..]) {
                output.truncate(start);
                return Err(error.into());
            }
            Ok(())
        }
    }
}

/// Decompresses an LZ4_RAW block into the spare capacity of `output`, which holds at least
/// `uncompressed_len` bytes, and zero-fills the page after a shorter block.
fn lz4_raw_append(
    input: &[u8],
    output: &mut Vec<u8>,
    uncompressed_len: usize,
) -> ParquetResult<()> {
    use lz4::liblz4::LZ4_decompress_safe;

    let too_large = || fmt_err!(Layout, "LZ4_RAW page is larger than {} bytes", i32::MAX);
    let input_len = i32::try_from(input.len()).map_err(|_| too_large())?;
    let output_len = i32::try_from(uncompressed_len).map_err(|_| too_large())?;
    let start = output.len();
    let spare = &mut output.spare_capacity_mut()[..uncompressed_len];
    // SAFETY: LZ4_decompress_safe reads at most `input_len` bytes of `input` and writes at most
    // `output_len` bytes to `spare`, which it never reads before writing.
    let written = unsafe {
        LZ4_decompress_safe(
            input.as_ptr().cast(),
            spare.as_mut_ptr().cast(),
            input_len,
            output_len,
        )
    };
    // A negative count reports a corrupt block, or one that decompresses past `output_len`.
    let written = usize::try_from(written).map_err(|_| {
        fmt_err!(
            Layout,
            "could not decompress LZ4_RAW page: its data is corrupt or longer than {} bytes",
            uncompressed_len
        )
    })?;
    debug_assert!(written <= uncompressed_len);
    spare[written.min(uncompressed_len)..].fill(MaybeUninit::new(0));
    // SAFETY: the decoder initialized the first `written` bytes of `spare` and the fill the rest.
    unsafe { output.set_len(start + uncompressed_len) };
    Ok(())
}

/// Decompresses a ZSTD page into the spare capacity of `output` with the reusable context in
/// `zstd_dctx`, which it creates on first use. Fails unless the page decompresses to exactly
/// `uncompressed_len` bytes.
fn zstd_append(
    input: &[u8],
    output: &mut Vec<u8>,
    uncompressed_len: usize,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<()> {
    let context = match zstd_dctx {
        Some(context) => context,
        None => {
            let created = zstd::zstd_safe::DCtx::try_create().ok_or_else(|| {
                fmt_err!(
                    OutOfMemory(None),
                    "cannot allocate a ZSTD decompression context"
                )
            })?;
            #[cfg(test)]
            ZSTD_DCTX_CREATED.set(ZSTD_DCTX_CREATED.get() + 1);
            zstd_dctx.insert(created)
        }
    };
    let start = output.len();
    // The cursor makes zstd write after the bytes `output` already holds and extend its length.
    let mut cursor = Cursor::new(&mut *output);
    cursor.set_position(start as u64);
    let error = match context.decompress(&mut cursor, input) {
        Ok(n) if n == uncompressed_len => return Ok(()),
        Ok(n) => fmt_err!(
            Layout,
            "ZSTD page decompressed to {} bytes, but its header declares {}",
            n,
            uncompressed_len
        ),
        Err(code) => fmt_err!(
            Layout,
            "could not decompress ZSTD page: {}",
            zstd::zstd_safe::get_error_name(code)
        ),
    };
    output.truncate(start);
    Err(error)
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

    /// The codecs that decompress through `decompress` into a zero-filled tail.
    const ZERO_FILLED_CODECS: [CompressionOptions; 4] = [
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
    fn reference(c: CompressionOptions, input: &[u8], len: usize) -> Option<Vec<u8>> {
        let mut out = vec![0; len];
        decompress(c.into(), input, &mut out).ok().map(|_| out)
    }

    /// Appends after a prefix into capacity whose spare tail is poisoned with non-zero bytes.
    fn append(c: CompressionOptions, input: &[u8], len: usize) -> (Vec<u8>, ParquetResult<()>) {
        append_with_dctx(c, input, len, &mut None)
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

    /// Asserts that `decompress_append` fails with `message` and leaves the output as it was.
    fn assert_append_fails(c: CompressionOptions, input: &[u8], len: usize, message: &str) {
        let (out, result) = append(c, input, len);
        let Err(error) = result else {
            panic!("{c:?} len {len} must fail");
        };
        assert!(
            matches!(error.reason(), ParquetErrorReason::Layout),
            "{error:?}"
        );
        assert!(error.to_string().contains(message), "{c:?}: {error}");
        assert!(
            out.is_empty(),
            "{c:?}: a failed append must not grow the output"
        );
    }

    /// Checks that `decompress_append` succeeds or fails where `decompress` does, with the same
    /// bytes.
    fn assert_matches_decompress(c: CompressionOptions, input: &[u8], len: usize) {
        let (out, result) = append(c, input, len);
        match reference(c, input, len) {
            Some(expected) => {
                result.unwrap_or_else(|e| panic!("{c:?} len {len}: {e}"));
                assert_eq!(out, expected, "{c:?} len {len}");
            }
            None => {
                assert!(result.is_err(), "{c:?} len {len} must fail");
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
    fn decompress_append_handles_a_short_page() {
        // The page claims more bytes than its data decompresses to.
        let data: Vec<u8> = (0..1000).map(|x| (x % 13) as u8).collect();
        for c in ZERO_FILLED_CODECS {
            assert_matches_decompress(c, &compressed(c, &data), 1500);
        }
        // LZ4_RAW leaves zeros after the block, not the poisoned spare capacity.
        let (out, result) = append(
            CompressionOptions::Lz4Raw,
            &compressed(CompressionOptions::Lz4Raw, &data),
            1500,
        );
        result.unwrap();
        assert_eq!(&out[..1000], data.as_slice());
        assert!(out[1000..].iter().all(|&b| b == 0));
        let zstd = CompressionOptions::Zstd(None);
        assert_append_fails(
            zstd,
            &compressed(zstd, &data),
            1500,
            "ZSTD page decompressed to 1000 bytes, but its header declares 1500",
        );
    }

    #[test]
    fn decompress_append_handles_a_long_page() {
        // The page claims fewer bytes than its data decompresses to.
        let data: Vec<u8> = (0..1000).map(|x| (x % 13) as u8).collect();
        for c in ZERO_FILLED_CODECS {
            assert_matches_decompress(c, &compressed(c, &data), 600);
        }
        assert_append_fails(
            CompressionOptions::Lz4Raw,
            &compressed(CompressionOptions::Lz4Raw, &data),
            600,
            "could not decompress LZ4_RAW page: its data is corrupt or longer than 600 bytes",
        );
        // The output has room for the page alone, so zstd stops at its end.
        let zstd = CompressionOptions::Zstd(None);
        assert_append_fails(
            zstd,
            &compressed(zstd, &data),
            600,
            "could not decompress ZSTD page: Destination buffer is too small",
        );
    }

    #[test]
    fn zstd_rejects_a_long_page_that_fits_the_spare_capacity() {
        // A pooled buffer can hold more than the page, so zstd decodes all of it.
        let data: Vec<u8> = (0..1000).map(|x| (x % 13) as u8).collect();
        let mut out = Vec::with_capacity(4096);
        out.extend_from_slice(&[7, 7]);
        let error = decompress_append(
            Compression::Zstd,
            &compressed(CompressionOptions::Zstd(None), &data),
            &mut out,
            600,
            &mut None,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("ZSTD page decompressed to 1000 bytes, but its header declares 600"),
            "{error}"
        );
        assert_eq!(out, [7, 7]);
    }

    #[test]
    fn lz4_raw_rejects_a_page_past_the_block_size_limit() {
        // The size check runs before the capacity of the output is touched.
        let mut out = vec![7u8];
        let error = lz4_raw_append(&[0], &mut out, i32::MAX as usize + 1).unwrap_err();
        assert!(
            matches!(error.reason(), ParquetErrorReason::Layout),
            "{error:?}"
        );
        assert!(
            error
                .to_string()
                .contains("LZ4_RAW page is larger than 2147483647 bytes"),
            "{error}"
        );
        assert_eq!(out, [7]);
    }

    #[test]
    fn decompress_append_rejects_corrupt_input() {
        let data: Vec<u8> = (0..1000).map(|x| (x % 13) as u8).collect();
        let truncated = |c| {
            let mut input = compressed(c, &data);
            input.truncate(input.len() / 2);
            input
        };
        for c in ZERO_FILLED_CODECS {
            assert_matches_decompress(c, &truncated(c), 1000);
            assert_matches_decompress(c, &[0xFF; 64], 1000);
        }
        let lz4 = CompressionOptions::Lz4Raw;
        let lz4_message = "could not decompress LZ4_RAW page: its data is corrupt";
        assert_append_fails(lz4, &truncated(lz4), 1000, lz4_message);
        assert_append_fails(lz4, &[0xFF; 64], 1000, lz4_message);
        let zstd = CompressionOptions::Zstd(None);
        let zstd_message = "could not decompress ZSTD page: ";
        assert_append_fails(zstd, &truncated(zstd), 1000, zstd_message);
        assert_append_fails(zstd, &[0xFF; 64], 1000, zstd_message);
    }

    #[test]
    fn decompress_append_handles_an_empty_page() {
        let zstd = CompressionOptions::Zstd(None);
        for c in CODECS {
            assert_matches_decompress(c, &compressed(c, &[]), 0);
            assert_matches_decompress(c, &[], 0);
            assert_matches_decompress(c, &[], 10);
            if c != zstd {
                assert_matches_decompress(c, &[0xFF; 8], 0);
            }
        }
        // decompress reads no input for an empty page; the one-shot ZSTD decode reads all of it.
        assert_append_fails(zstd, &[0xFF; 8], 0, "could not decompress ZSTD page: ");
    }

    #[test]
    fn zstd_reuses_dctx_across_pages_and_after_corrupt_input() {
        let mut zstd_dctx = None;
        let zstd = CompressionOptions::Zstd(None);

        // Other codecs leave the ZSTD context unallocated.
        let data = [1u8, 2, 3, 4];
        for c in CODECS {
            if c != zstd {
                let (_, result) =
                    append_with_dctx(c, &compressed(c, &data), data.len(), &mut zstd_dctx);
                result.unwrap();
                assert!(zstd_dctx.is_none(), "{c:?}");
            }
        }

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

        // Corrupt input, a truncated frame and wrong page sizes fail but keep the context usable.
        for (input, len) in [
            (&[0xFFu8; 64][..], 1024),
            (&c2[..c2.len() / 2], page2.len()),
            (&c1[..], page1.len() + 64),
            (&c1[..], page1.len() / 2),
        ] {
            let (out, result) = append_with_dctx(zstd, input, len, &mut zstd_dctx);
            assert!(result.is_err(), "len {len}");
            assert!(out.is_empty(), "len {len}");
            assert!(zstd_dctx.is_some());
        }

        let (out, result) = append_with_dctx(zstd, &c3, page3.len(), &mut zstd_dctx);
        result.unwrap();
        assert_eq!(out, page3);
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
