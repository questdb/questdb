//! Reusable-context ZSTD page decompression into uninitialized buffer capacity.
//!
//! `parquet2::compression::decompress_page` creates a fresh ZSTD decoder for every page.
//! Reusing a `zstd_safe::DCtx` across the pages decoded through a `DecodeContext` avoids
//! re-initializing the ~96 KiB decompression context on every ZSTD page while still writing
//! straight into spare buffer capacity and rejecting any decompressed size mismatch.

use crate::parquet::error::{fmt_err, ParquetResult};
use std::io::Cursor;

#[cfg(test)]
thread_local! {
    /// The ZSTD decompression contexts `zstd_decompress_page` created on this thread, for tests
    /// that check a decode context creates one and reuses it.
    pub(crate) static ZSTD_DCTX_CREATED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Decompresses a ZSTD page into `buffer` (which already has capacity for at least `size` bytes),
/// placing `levels` ahead of the `size - levels.len()` decompressed bytes, using the reusable
/// context in `zstd_dctx` (created lazily on first use). Fails unless the page decompresses to
/// exactly `size - levels.len()` bytes, clearing `buffer` on error.
pub(crate) fn zstd_decompress_page(
    levels: &[u8],
    input: &[u8],
    size: usize,
    buffer: &mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<()> {
    debug_assert!(levels.len() <= size);
    debug_assert!(size <= buffer.capacity());
    let expected = size - levels.len();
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
    buffer.clear();
    buffer.extend_from_slice(levels);
    // The cursor makes zstd write into spare capacity after `levels` and extend `buffer.len()`.
    let mut cursor = Cursor::new(&mut *buffer);
    cursor.set_position(levels.len() as u64);
    let error = match context.decompress(&mut cursor, input) {
        Ok(n) if n == expected => return Ok(()),
        Ok(n) => fmt_err!(
            Layout,
            "zstd: the page has {} bytes instead of {}",
            n,
            expected
        ),
        Err(code) => fmt_err!(
            Layout,
            "could not decompress ZSTD page: {}",
            zstd::zstd_safe::get_error_name(code)
        ),
    };
    buffer.clear();
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::error::ParquetErrorReason;
    use parquet2::compression::{compress, CompressionOptions};

    fn compressed_zstd(data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        compress(CompressionOptions::Zstd(None), data, &mut out).unwrap();
        out
    }

    #[test]
    fn zstd_decompress_page_round_trips_and_reuses_dctx_after_errors() {
        ZSTD_DCTX_CREATED.set(0);
        let mut zstd_dctx = None;
        let prefix = [0xC5u8; 3];
        let page1: Vec<u8> = (0..4096).map(|x| (x * 13 % 251) as u8).collect();
        let page2: Vec<u8> = (0..12_345).map(|x| (x * 29 % 241) as u8).collect();
        let page3: Vec<u8> = (0..8192).map(|x| (x * 7 % 239) as u8).collect();
        let c1 = compressed_zstd(&page1);
        let c2 = compressed_zstd(&page2);
        let c3 = compressed_zstd(&page3);

        let mut buf = Vec::with_capacity(20_000);
        for (input, page) in [(&c1, &page1), (&c2, &page2)] {
            zstd_decompress_page(
                &prefix,
                input,
                prefix.len() + page.len(),
                &mut buf,
                &mut zstd_dctx,
            )
            .unwrap();
            assert_eq!(&buf[..prefix.len()], &prefix);
            assert_eq!(&buf[prefix.len()..], page.as_slice());
            assert!(zstd_dctx.is_some());
        }

        // Corrupt input, a truncated frame, and wrong page sizes fail, clear `buf`, and keep the
        // reusable context intact.
        for (input, expected_len) in [
            (&[0xFFu8; 64][..], 1024),
            (&c2[..c2.len() / 2], page2.len()),
            (&c1[..], page1.len() + 64),
            (&c1[..], page1.len() / 2),
        ] {
            let err = zstd_decompress_page(
                &prefix,
                input,
                prefix.len() + expected_len,
                &mut buf,
                &mut zstd_dctx,
            )
            .unwrap_err();
            assert!(
                matches!(err.reason(), ParquetErrorReason::Layout),
                "{err:?}"
            );
            assert!(buf.is_empty());
            assert!(zstd_dctx.is_some());
        }

        zstd_decompress_page(
            &prefix,
            &c3,
            prefix.len() + page3.len(),
            &mut buf,
            &mut zstd_dctx,
        )
        .unwrap();
        assert_eq!(&buf[..prefix.len()], &prefix);
        assert_eq!(&buf[prefix.len()..], page3.as_slice());
        assert_eq!(ZSTD_DCTX_CREATED.get(), 1);
    }

    #[test]
    fn zstd_rejects_a_long_page_that_fits_the_spare_capacity() {
        let data: Vec<u8> = (0..1000).map(|x| (x % 13) as u8).collect();
        let mut out = Vec::with_capacity(4096);
        let error =
            zstd_decompress_page(&[7, 7], &compressed_zstd(&data), 602, &mut out, &mut None)
                .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("zstd: the page has 1000 bytes instead of 600"),
            "{error}"
        );
        assert!(out.is_empty());
    }
}
