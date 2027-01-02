//! Reusable-context ZSTD and partial-prefix page decompression into uninitialized buffer capacity.
//!
//! `zstd_decompress_page` binds the reusable `zstd_safe::DCtx` (~96 KiB) lifetime to
//! `DecodeContext`, avoiding `parquet2`'s permanent per-thread TLS `DCtx` and `RefCell`
//! borrow while enabling per-context reuse tracking, writing straight into spare buffer
//! capacity, and rejecting any decompressed size mismatch.
//!
//! `lz4_decompress_partial` and `zstd_decompress_partial` stop decompression as soon as a
//! target byte prefix has been produced, allowing aux-only `DELTA_LENGTH_BYTE_ARRAY` scans
//! to skip decompressing 95-98% of UTF-8 string payload bytes.

use crate::kernel::simd::Tier;
use crate::parquet::error::{fmt_err, ParquetError, ParquetResult};
use crate::parquet_read::snappy_simd::{snappy_decompress_uninit, SnappyError};
use std::ffi::{c_char, c_int};
use std::sync::atomic::{AtomicU64, Ordering};

extern "C" {
    fn LZ4_decompress_safe_partial(
        src: *const c_char,
        dst: *mut c_char,
        compressed_size: c_int,
        target_output_size: c_int,
        dst_capacity: c_int,
    ) -> c_int;
}

static PARTIAL_DECOMPRESSED_BYTES: AtomicU64 = AtomicU64::new(0);
static PARTIAL_SKIPPED_BYTES: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    /// The ZSTD decompression contexts `zstd_decompress_page` created on this thread, for tests
    /// that check a decode context creates one and reuses it.
    pub(crate) static ZSTD_DCTX_CREATED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Thread-local partial decompression byte counters for deterministic unit tests.
    pub(crate) static THREAD_PARTIAL_DECOMPRESSED_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(crate) static THREAD_PARTIAL_SKIPPED_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub(crate) fn record_partial_decompress(decompressed_bytes: usize, skipped_bytes: usize) {
    PARTIAL_DECOMPRESSED_BYTES.fetch_add(decompressed_bytes as u64, Ordering::Relaxed);
    PARTIAL_SKIPPED_BYTES.fetch_add(skipped_bytes as u64, Ordering::Relaxed);
    #[cfg(test)]
    {
        THREAD_PARTIAL_DECOMPRESSED_BYTES
            .set(THREAD_PARTIAL_DECOMPRESSED_BYTES.get() + decompressed_bytes as u64);
        THREAD_PARTIAL_SKIPPED_BYTES.set(THREAD_PARTIAL_SKIPPED_BYTES.get() + skipped_bytes as u64);
    }
}

pub fn partial_decompressed_bytes() -> u64 {
    PARTIAL_DECOMPRESSED_BYTES.load(Ordering::Relaxed)
}

pub fn partial_skipped_bytes() -> u64 {
    PARTIAL_SKIPPED_BYTES.load(Ordering::Relaxed)
}

fn ensure_zstd_dctx<'a>(
    zstd_dctx: &'a mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<&'a mut zstd::zstd_safe::DCtx<'static>> {
    match zstd_dctx {
        Some(context) => Ok(context),
        None => {
            let created = zstd::zstd_safe::DCtx::try_create().ok_or_else(|| {
                fmt_err!(
                    OutOfMemory(None),
                    "cannot allocate a ZSTD decompression context"
                )
            })?;
            #[cfg(test)]
            ZSTD_DCTX_CREATED.set(ZSTD_DCTX_CREATED.get() + 1);
            Ok(zstd_dctx.insert(created))
        }
    }
}

/// Wrapper around `&mut Vec<u8>` capping the reported capacity for `zstd_safe::OutBuffer`
/// so `ZSTD_decompressStream` stops immediately once `cap` bytes are written into `vec`,
/// without reallocating or zeroing a reusable scratch buffer.
struct BoundedVec<'a> {
    vec: &'a mut Vec<u8>,
    cap: usize,
}

// SAFETY: `cap <= vec.capacity()`, `vec.as_mut_ptr()` points to `vec.capacity()` writable
// bytes, and `filled_until(n)` upholds `n <= cap <= vec.capacity()`.
unsafe impl zstd::zstd_safe::WriteBuf for BoundedVec<'_> {
    fn as_slice(&self) -> &[u8] {
        self.vec.as_slice()
    }

    fn capacity(&self) -> usize {
        self.cap
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.vec.as_mut_ptr()
    }

    unsafe fn filled_until(&mut self, n: usize) {
        debug_assert!(n <= self.cap && self.cap <= self.vec.capacity());
        // SAFETY: caller guarantees `0..n` bytes have been initialized by ZSTD.
        unsafe { self.vec.set_len(n) };
    }
}

fn reserve_buffer(buffer: &mut Vec<u8>, size: usize) -> ParquetResult<()> {
    if buffer.capacity() < size {
        buffer.clear();
        buffer.try_reserve(size).map_err(|_| {
            fmt_err!(
                OutOfMemory(None),
                "cannot allocate {} bytes for a decompressed page prefix",
                size
            )
        })?;
    }
    Ok(())
}

fn reserve_buffer_preserving(buffer: &mut Vec<u8>, size: usize) -> ParquetResult<()> {
    if buffer.capacity() < size {
        let additional = size.saturating_sub(buffer.len());
        buffer.try_reserve(additional).map_err(|_| {
            fmt_err!(
                OutOfMemory(None),
                "cannot allocate {} bytes for a decompressed page prefix",
                size
            )
        })?;
    }
    Ok(())
}

/// Decompresses a ZSTD page into `buffer` (which already has capacity for at least `size` bytes),
/// delegating to `parquet2::compression::decompress_page_with_zstd_dctx` with the reusable
/// context in `zstd_dctx` (created lazily on first use).
pub(crate) fn zstd_decompress_page(
    levels: &[u8],
    input: &[u8],
    size: usize,
    buffer: &mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<()> {
    debug_assert!(levels.len() <= size);
    debug_assert!(size <= buffer.capacity());
    let context = ensure_zstd_dctx(zstd_dctx)?;
    parquet2::compression::decompress_page_with_zstd_dctx(
        parquet2::compression::Compression::Zstd,
        levels,
        input,
        size,
        buffer,
        Some(context),
    )
    .map_err(|e| fmt_err!(Layout, "{e}"))?;
    Ok(())
}

/// Decompresses an `LZ4_RAW` page directly into spare capacity behind `levels`, either completely
/// (`is_partial == false`) or stopping after `target_values_len` bytes (`is_partial == true`).
fn lz4_decompress_into(
    levels: &[u8],
    values: &[u8],
    expected_size: usize,
    target_values_len: usize,
    is_partial: bool,
    buffer: &mut Vec<u8>,
) -> ParquetResult<usize> {
    let expected_values = expected_size.checked_sub(levels.len()).ok_or_else(|| {
        fmt_err!(
            Layout,
            "lz4: levels size {} exceeds expected page size {}",
            levels.len(),
            expected_size
        )
    })?;
    let target = if is_partial {
        target_values_len.min(expected_values)
    } else {
        expected_values
    };
    let total_len = levels
        .len()
        .checked_add(target)
        .ok_or_else(|| fmt_err!(Layout, "lz4: target size overflow"))?;
    reserve_buffer(buffer, total_len)?;
    buffer.clear();
    buffer.extend_from_slice(levels);
    if target == 0 {
        return Ok(levels.len());
    }
    let (Ok(values_size), Ok(target_i32)) = (i32::try_from(values.len()), i32::try_from(target))
    else {
        buffer.clear();
        return Err(fmt_err!(
            Layout,
            "lz4: a page of {} bytes is too large",
            expected_size
        ));
    };
    let output = &mut buffer.spare_capacity_mut()[..target];
    // SAFETY: both liblz4 routines read strictly within `values[..values_size]` and write at most
    // `target_i32` bytes into `output`, returning the byte count or `< 0` on error.
    let written = unsafe {
        if is_partial {
            LZ4_decompress_safe_partial(
                values.as_ptr().cast(),
                output.as_mut_ptr().cast(),
                values_size,
                target_i32,
                target_i32,
            )
        } else {
            lz4::liblz4::LZ4_decompress_safe(
                values.as_ptr().cast(),
                output.as_mut_ptr().cast(),
                values_size,
                target_i32,
            )
        }
    };
    if written < 0 {
        buffer.clear();
        return Err(fmt_err!(
            Layout,
            "lz4: the block is malformed or has more than {} bytes",
            target_i32
        ));
    }
    let written = written as usize;
    if (!is_partial && written != target) || (is_partial && written < target) {
        buffer.clear();
        return Err(fmt_err!(
            Layout,
            "lz4: the page has {} bytes instead of {}",
            written,
            expected_values
        ));
    }
    let new_len = levels.len() + written;
    // SAFETY: `levels` plus `written` bytes (<= `target` <= spare capacity) were initialized.
    unsafe { buffer.set_len(new_len) };
    Ok(new_len)
}

/// Decompresses a full `LZ4_RAW` page directly into spare capacity behind `levels`.
pub(crate) fn lz4_decompress_page(
    levels: &[u8],
    values: &[u8],
    size: usize,
    buffer: &mut Vec<u8>,
) -> ParquetResult<()> {
    let expected_values = size.checked_sub(levels.len()).ok_or_else(|| {
        fmt_err!(
            Layout,
            "lz4: levels size {} exceeds expected page size {}",
            levels.len(),
            size
        )
    })?;
    lz4_decompress_into(levels, values, size, expected_values, false, buffer)?;
    Ok(())
}

/// Partially decompresses the first `target_values_len` bytes of an `LZ4_RAW` page payload into
/// `buffer` after `levels`, using `LZ4_decompress_safe_partial`.
pub(crate) fn lz4_decompress_partial(
    levels: &[u8],
    values: &[u8],
    expected_size: usize,
    target_values_len: usize,
    buffer: &mut Vec<u8>,
) -> ParquetResult<usize> {
    lz4_decompress_into(
        levels,
        values,
        expected_size,
        target_values_len,
        true,
        buffer,
    )
}

#[cold]
#[inline(never)]
fn snappy_error_to_parquet(err: SnappyError) -> ParquetError {
    match err {
        SnappyError::EmptyInput => fmt_err!(Layout, "snappy: empty compressed block"),
        SnappyError::InvalidVarint => {
            fmt_err!(Layout, "snappy: invalid uncompressed length varint")
        }
        SnappyError::DeclaredLengthMismatch { declared, expected } => fmt_err!(
            Layout,
            "snappy: the page has {} bytes instead of {}",
            declared,
            expected
        ),
        SnappyError::Truncated => fmt_err!(Layout, "snappy: truncated compressed stream"),
        SnappyError::TrailingInput => {
            fmt_err!(Layout, "snappy: trailing bytes after decoded block")
        }
        SnappyError::InvalidOffset => fmt_err!(Layout, "snappy: invalid back-reference offset"),
        SnappyError::OutputOverflow => fmt_err!(Layout, "snappy: decoded output exceeds page size"),
    }
}

/// Decompresses a `SNAPPY` page directly into spare capacity behind `levels` using the SIMD
/// Snappy fast path, either completely (`is_partial == false`) or stopping after
/// `target_values_len` bytes (`is_partial == true`).
fn snappy_decompress_into(
    levels: &[u8],
    values: &[u8],
    expected_size: usize,
    target_values_len: usize,
    is_partial: bool,
    buffer: &mut Vec<u8>,
) -> ParquetResult<usize> {
    let expected_values = expected_size.checked_sub(levels.len()).ok_or_else(|| {
        fmt_err!(
            Layout,
            "snappy: levels size {} exceeds expected page size {}",
            levels.len(),
            expected_size
        )
    })?;
    let target = if is_partial {
        target_values_len.min(expected_values)
    } else {
        expected_values
    };
    let total_len = levels
        .len()
        .checked_add(target)
        .ok_or_else(|| fmt_err!(Layout, "snappy: target size overflow"))?;
    reserve_buffer(buffer, total_len)?;
    buffer.clear();
    buffer.extend_from_slice(levels);
    if target == 0 && values.is_empty() && expected_values == 0 {
        return Ok(levels.len());
    }
    let output = &mut buffer.spare_capacity_mut()[..target];
    // SAFETY: `output` points to `target` writable bytes in `buffer`'s spare capacity and does
    // not overlap `values`. `snappy_decompress_uninit` writes strictly within `output[..target]`.
    let written = unsafe {
        snappy_decompress_uninit(
            Tier::detect(),
            values,
            output.as_mut_ptr().cast(),
            expected_values,
            target,
            is_partial,
        )
    }
    .map_err(|err| {
        buffer.clear();
        snappy_error_to_parquet(err)
    })?;
    if written != target {
        buffer.clear();
        return Err(fmt_err!(
            Layout,
            "snappy: the page has {} bytes instead of {}",
            written,
            expected_values
        ));
    }
    let new_len = levels.len() + written;
    // SAFETY: `levels` plus `written == target` bytes were initialized by `snappy_decompress_uninit`.
    unsafe { buffer.set_len(new_len) };
    Ok(new_len)
}

/// Decompresses a full `SNAPPY` page directly into spare capacity behind `levels`.
pub(crate) fn snappy_decompress_page(
    levels: &[u8],
    values: &[u8],
    size: usize,
    buffer: &mut Vec<u8>,
) -> ParquetResult<()> {
    let expected_values = size.checked_sub(levels.len()).ok_or_else(|| {
        fmt_err!(
            Layout,
            "snappy: levels size {} exceeds expected page size {}",
            levels.len(),
            size
        )
    })?;
    snappy_decompress_into(levels, values, size, expected_values, false, buffer)?;
    Ok(())
}

/// Partially decompresses the first `target_values_len` bytes of a `SNAPPY` page payload into
/// `buffer` after `levels`.
pub(crate) fn snappy_decompress_partial(
    levels: &[u8],
    values: &[u8],
    expected_size: usize,
    target_values_len: usize,
    buffer: &mut Vec<u8>,
) -> ParquetResult<usize> {
    snappy_decompress_into(
        levels,
        values,
        expected_size,
        target_values_len,
        true,
        buffer,
    )
}

/// Incremental streaming partial decompressor for `ZSTD` pages.
///
/// Retains the active [`zstd::zstd_safe::DCtx`] session and input byte cursor across repeated
/// [`Self::decompress_to`] calls so `NeedAtLeast` growth (including escalation to the full page)
/// resumes in place without re-decompressing earlier bytes. The `Drop` guard unconditionally
/// resets the `DCtx` session so the context remains reusable on every normal or error exit path.
pub(crate) struct ZstdPartialStream<'a, 'd> {
    context: &'d mut zstd::zstd_safe::DCtx<'static>,
    input: &'a [u8],
    in_pos: usize,
    levels_len: usize,
    expected_values: usize,
    finished: bool,
}

impl<'a, 'd> ZstdPartialStream<'a, 'd> {
    pub(crate) fn new(
        levels: &[u8],
        input: &'a [u8],
        expected_size: usize,
        buffer: &mut Vec<u8>,
        zstd_dctx: &'d mut Option<zstd::zstd_safe::DCtx<'static>>,
    ) -> ParquetResult<Self> {
        let Some(expected_values) = expected_size.checked_sub(levels.len()) else {
            return Err(fmt_err!(
                Layout,
                "zstd partial: levels size {} exceeds expected page size {}",
                levels.len(),
                expected_size
            ));
        };
        reserve_buffer(buffer, levels.len())?;
        let context = ensure_zstd_dctx(zstd_dctx)?;
        let _ = context.reset(zstd::zstd_safe::ResetDirective::SessionOnly);
        buffer.clear();
        buffer.extend_from_slice(levels);
        Ok(Self {
            context,
            input,
            in_pos: 0,
            levels_len: levels.len(),
            expected_values,
            finished: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn input_consumed(&self) -> usize {
        self.in_pos
    }

    /// Extends `buffer` from its current length until it contains `levels_len + min(target_values_len, expected_values)`
    /// bytes (or errors on truncated, corrupt, or mismatched-size streams).
    pub(crate) fn decompress_to(
        &mut self,
        target_values_len: usize,
        buffer: &mut Vec<u8>,
    ) -> ParquetResult<usize> {
        let target = target_values_len.min(self.expected_values);
        let total_cap = self
            .levels_len
            .checked_add(target)
            .ok_or_else(|| fmt_err!(Layout, "zstd partial: target size overflow"))?;
        if buffer.len() >= total_cap {
            if target == self.expected_values && !self.finished {
                return self.verify_eof(buffer);
            }
            return Ok(buffer.len());
        }
        if self.finished {
            let produced = buffer.len().saturating_sub(self.levels_len);
            buffer.clear();
            return Err(fmt_err!(
                Layout,
                "zstd: the page has {} bytes instead of {}",
                produced,
                self.expected_values
            ));
        }
        reserve_buffer_preserving(buffer, total_cap)?;

        let result: ParquetResult<usize> = {
            let rem_input = &self.input[self.in_pos..];
            let mut in_buf = zstd::zstd_safe::InBuffer::around(rem_input);
            let cur_len = buffer.len();
            let mut bounded = BoundedVec { vec: buffer, cap: total_cap };
            let mut out_buf = zstd::zstd_safe::OutBuffer::around_pos(&mut bounded, cur_len);
            loop {
                let before_out = out_buf.pos();
                let before_in = in_buf.pos;
                match self.context.decompress_stream(&mut out_buf, &mut in_buf) {
                    Ok(hint) => {
                        if out_buf.pos() >= total_cap {
                            self.in_pos += in_buf.pos;
                            if hint == 0 && self.in_pos == self.input.len() {
                                self.finished = true;
                            }
                            break Ok(out_buf.pos());
                        }
                        if hint == 0 {
                            if in_buf.pos < rem_input.len()
                                && (in_buf.pos > before_in || out_buf.pos() > before_out)
                            {
                                continue;
                            }
                            self.in_pos += in_buf.pos;
                            self.finished = true;
                            let produced = out_buf.pos() - self.levels_len;
                            if produced < target {
                                break Err(fmt_err!(
                                    Layout,
                                    "zstd: the page has {} bytes instead of {}",
                                    produced,
                                    self.expected_values
                                ));
                            }
                            break Ok(out_buf.pos());
                        }
                        if out_buf.pos() == before_out && in_buf.pos == before_in {
                            self.in_pos += in_buf.pos;
                            break Err(fmt_err!(
                                Layout,
                                "could not decompress ZSTD page: truncated stream"
                            ));
                        }
                    }
                    Err(code) => {
                        self.in_pos += in_buf.pos;
                        break Err(fmt_err!(
                            Layout,
                            "could not decompress ZSTD page: {}",
                            zstd::zstd_safe::get_error_name(code)
                        ));
                    }
                }
            }
        };

        match result {
            Ok(total_len) => {
                if target == self.expected_values && !self.finished {
                    return self.verify_eof(buffer);
                }
                Ok(total_len)
            }
            Err(err) => {
                buffer.clear();
                Err(err)
            }
        }
    }

    /// When escalated to `expected_values`, drains any trailing ZSTD frame footer/checksum and
    /// verifies the stream emits no bytes beyond `expected_values`.
    fn verify_eof(&mut self, buffer: &mut Vec<u8>) -> ParquetResult<usize> {
        let mut probe = [0u8; 1];
        let rem_input = &self.input[self.in_pos..];
        let mut in_buf = zstd::zstd_safe::InBuffer::around(rem_input);
        loop {
            let before_in = in_buf.pos;
            let mut out_buf = zstd::zstd_safe::OutBuffer::around(&mut probe);
            match self.context.decompress_stream(&mut out_buf, &mut in_buf) {
                Ok(hint) => {
                    if out_buf.pos() > 0 {
                        self.in_pos += in_buf.pos;
                        buffer.clear();
                        return Err(fmt_err!(
                            Layout,
                            "zstd: the page has more than {} bytes",
                            self.expected_values
                        ));
                    }
                    if hint == 0 {
                        if in_buf.pos < rem_input.len() && in_buf.pos > before_in {
                            continue;
                        }
                        self.in_pos += in_buf.pos;
                        self.finished = true;
                        return Ok(buffer.len());
                    }
                    if in_buf.pos == before_in {
                        self.in_pos += in_buf.pos;
                        buffer.clear();
                        return Err(fmt_err!(
                            Layout,
                            "could not decompress ZSTD page: truncated stream"
                        ));
                    }
                }
                Err(code) => {
                    self.in_pos += in_buf.pos;
                    buffer.clear();
                    return Err(fmt_err!(
                        Layout,
                        "could not decompress ZSTD page: {}",
                        zstd::zstd_safe::get_error_name(code)
                    ));
                }
            }
        }
    }
}

impl Drop for ZstdPartialStream<'_, '_> {
    fn drop(&mut self) {
        let _ = self
            .context
            .reset(zstd::zstd_safe::ResetDirective::SessionOnly);
    }
}

/// Partially decompresses the first `target_values_len` bytes of a `ZSTD` page payload into
/// `buffer` after `levels`, using streaming `DCtx::decompress_stream` and resetting the session
/// cleanly so the context stays reusable for subsequent full or partial pages.
#[cfg(test)]
pub(crate) fn zstd_decompress_partial(
    levels: &[u8],
    input: &[u8],
    expected_size: usize,
    target_values_len: usize,
    buffer: &mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<usize> {
    let mut stream = ZstdPartialStream::new(levels, input, expected_size, buffer, zstd_dctx)?;
    stream.decompress_to(target_values_len, buffer)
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

    fn compressed_lz4_raw(data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        compress(CompressionOptions::Lz4Raw, data, &mut out).unwrap();
        out
    }

    #[test]
    fn lz4_and_zstd_partial_decompress_prefix_and_corrupt() {
        let levels = [0xA5u8, 0x5A, 0x3C, 0xC3];
        let payload: Vec<u8> = (0..1_048_576usize)
            .map(|i| ((i.wrapping_mul(31) ^ (i >> 7)) & 0xFF) as u8)
            .collect();
        let expected_size = levels.len() + payload.len();
        let lz4_comp = compressed_lz4_raw(&payload);
        let zstd_comp = compressed_zstd(&payload);

        let mut buf = Vec::new();
        let mut zstd_dctx = None;
        for target in [0usize, 1, 64, 4_096, 16_384, payload.len()] {
            let lz4_len =
                lz4_decompress_partial(&levels, &lz4_comp, expected_size, target, &mut buf)
                    .unwrap();
            assert_eq!(&buf[..levels.len()], &levels);
            assert!(lz4_len >= levels.len() + target);
            assert!(lz4_len <= expected_size);
            assert_eq!(
                &buf[levels.len()..lz4_len],
                &payload[..lz4_len - levels.len()]
            );
            if target < 32_768 {
                assert!(
                    lz4_len < expected_size / 8,
                    "LZ4 partial should stop early: target={target}, produced={lz4_len}"
                );
            }

            let zstd_len = zstd_decompress_partial(
                &levels,
                &zstd_comp,
                expected_size,
                target,
                &mut buf,
                &mut zstd_dctx,
            )
            .unwrap();
            assert_eq!(&buf[..levels.len()], &levels);
            assert_eq!(zstd_len, levels.len() + target);
            assert_eq!(&buf[levels.len()..zstd_len], &payload[..target]);
        }

        // Corrupt / truncated streams fail cleanly and leave dctx reusable.
        assert!(
            lz4_decompress_partial(&levels, &[0xFFu8; 32], expected_size, 4_096, &mut buf).is_err()
        );
        assert!(buf.is_empty());
        assert!(zstd_decompress_partial(
            &levels,
            &[0xFFu8; 32],
            expected_size,
            4_096,
            &mut buf,
            &mut zstd_dctx,
        )
        .is_err());
        assert!(buf.is_empty());
        assert!(zstd_decompress_partial(
            &levels,
            &zstd_comp[..zstd_comp.len().min(8)],
            expected_size,
            4_096,
            &mut buf,
            &mut zstd_dctx,
        )
        .is_err());
        assert!(buf.is_empty());
        // Reusable dctx still decodes cleanly after error.
        let zstd_after = zstd_decompress_partial(
            &levels,
            &zstd_comp,
            expected_size,
            4_096,
            &mut buf,
            &mut zstd_dctx,
        )
        .unwrap();
        assert_eq!(zstd_after, levels.len() + 4_096);
        assert_eq!(&buf[levels.len()..zstd_after], &payload[..4_096]);
    }

    #[test]
    fn zstd_partial_decompress_handles_skippable_and_concatenated_frames() {
        let levels = [0x11u8, 0x22, 0x33];
        let part1: Vec<u8> = (0..512usize)
            .map(|i| (i.wrapping_mul(7) & 0xFF) as u8)
            .collect();
        let part2: Vec<u8> = (0..2_048usize)
            .map(|i| (i.wrapping_mul(13) & 0xFF) as u8)
            .collect();
        let part3: Vec<u8> = (0..262_144usize)
            .map(|i| ((i.wrapping_mul(29) ^ (i >> 5)) & 0xFF) as u8)
            .collect();
        let mut full_payload = Vec::with_capacity(part1.len() + part2.len() + part3.len());
        full_payload.extend_from_slice(&part1);
        full_payload.extend_from_slice(&part2);
        full_payload.extend_from_slice(&part3);

        // Prepend a valid ZSTD skippable frame (magic 0x184D2A50, 16-byte user metadata)
        // followed by three concatenated standard ZSTD frames.
        let mut multi_frame = Vec::new();
        multi_frame.extend_from_slice(&0x184D_2A50u32.to_le_bytes());
        multi_frame.extend_from_slice(&16u32.to_le_bytes());
        multi_frame.extend_from_slice(&[0xABu8; 16]);
        multi_frame.extend_from_slice(&compressed_zstd(&part1));
        multi_frame.extend_from_slice(&compressed_zstd(&part2));
        multi_frame.extend_from_slice(&compressed_zstd(&part3));

        let expected_size = levels.len() + full_payload.len();
        let mut buf = Vec::new();
        let mut zstd_dctx = None;
        for target in [0usize, 1, 256, 512, 1_024, 2_560, 8_192, full_payload.len()] {
            let n = zstd_decompress_partial(
                &levels,
                &multi_frame,
                expected_size,
                target,
                &mut buf,
                &mut zstd_dctx,
            )
            .unwrap();
            assert_eq!(n, levels.len() + target);
            assert_eq!(&buf[..levels.len()], &levels);
            assert_eq!(&buf[levels.len()..n], &full_payload[..target]);
        }

        // Truncating the final frame mid-stream must fail cleanly when target crosses into it.
        let truncated = &multi_frame[..multi_frame.len() - 32];
        assert!(zstd_decompress_partial(
            &levels,
            truncated,
            expected_size,
            full_payload.len(),
            &mut buf,
            &mut zstd_dctx,
        )
        .is_err());
        assert!(buf.is_empty());

        // Concatenated frames whose total decoded size is smaller than target must fail cleanly.
        let mut short_concat = Vec::new();
        short_concat.extend_from_slice(&0x184D_2A50u32.to_le_bytes());
        short_concat.extend_from_slice(&4u32.to_le_bytes());
        short_concat.extend_from_slice(&[0xCDu8; 4]);
        short_concat.extend_from_slice(&compressed_zstd(&part1));
        assert!(zstd_decompress_partial(
            &levels,
            &short_concat,
            levels.len() + 4_096,
            4_096,
            &mut buf,
            &mut zstd_dctx,
        )
        .is_err());
        assert!(buf.is_empty());
    }

    fn compressed_snappy(data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        compress(CompressionOptions::Snappy, data, &mut out).unwrap();
        out
    }

    #[test]
    fn snappy_full_and_partial_decompress_prefix_and_corrupt() {
        let levels = [0xA5u8, 0x5A, 0x3C, 0xC3];
        let payload: Vec<u8> = (0..262_144usize)
            .map(|i| ((i.wrapping_mul(31) ^ (i >> 7)) & 0xFF) as u8)
            .collect();
        let expected_size = levels.len() + payload.len();
        let snappy_comp = compressed_snappy(&payload);

        let mut buf = Vec::new();
        for target in [0usize, 1, 64, 4_096, 16_384, payload.len()] {
            let n =
                snappy_decompress_partial(&levels, &snappy_comp, expected_size, target, &mut buf)
                    .unwrap();
            assert_eq!(n, levels.len() + target);
            assert_eq!(&buf[..levels.len()], &levels);
            assert_eq!(&buf[levels.len()..n], &payload[..target]);
        }

        // Full decompress matches payload verbatim.
        snappy_decompress_page(&levels, &snappy_comp, expected_size, &mut buf).unwrap();
        assert_eq!(&buf[..levels.len()], &levels);
        assert_eq!(&buf[levels.len()..], payload.as_slice());

        // Corrupt / lying size / truncated streams fail cleanly and clear buffer.
        let err =
            snappy_decompress_page(&levels, &snappy_comp, expected_size + 1, &mut buf).unwrap_err();
        assert!(
            err.to_string()
                .contains("snappy: the page has 262144 bytes instead of 262145"),
            "{err}"
        );
        assert!(buf.is_empty());

        assert!(
            snappy_decompress_partial(&levels, &[0xFFu8; 32], expected_size, 4_096, &mut buf)
                .is_err()
        );
        assert!(buf.is_empty());
        assert!(snappy_decompress_partial(
            &levels,
            &snappy_comp[..snappy_comp.len() / 2],
            expected_size,
            payload.len(),
            &mut buf,
        )
        .is_err());
        assert!(buf.is_empty());
    }

    #[test]
    fn zstd_partial_stream_incremental_resume_and_oversized_and_errors() {
        ZSTD_DCTX_CREATED.set(0);
        let levels = [0x11u8, 0x22, 0x33, 0x44];
        let payload: Vec<u8> = (0..524_288usize)
            .map(|i| ((i.wrapping_mul(37) ^ (i >> 5)) & 0xFF) as u8)
            .collect();
        let expected_size = levels.len() + payload.len();
        let comp = compressed_zstd(&payload);

        let mut buf = Vec::new();
        let mut zstd_dctx = None;

        // Multi-step incremental growth (simulating repeated NeedAtLeast + escalation to full page)
        // must resume from saved input cursor without restarting from byte 0.
        {
            let mut stream =
                ZstdPartialStream::new(&levels, &comp, expected_size, &mut buf, &mut zstd_dctx)
                    .unwrap();
            let mut prev_in = 0usize;
            for target in [64usize, 4_096, 32_768, 131_072, payload.len()] {
                let n = stream.decompress_to(target, &mut buf).unwrap();
                assert_eq!(n, levels.len() + target);
                assert_eq!(&buf[..levels.len()], &levels);
                assert_eq!(&buf[levels.len()..n], &payload[..target]);
                assert!(
                    stream.input_consumed() >= prev_in,
                    "input cursor must advance monotonically"
                );
                prev_in = stream.input_consumed();
            }
            assert_eq!(stream.input_consumed(), comp.len());
            // Re-requesting an already-decompressed prefix is a no-op.
            assert_eq!(
                stream.decompress_to(1_024, &mut buf).unwrap(),
                expected_size
            );
        }
        assert_eq!(ZSTD_DCTX_CREATED.get(), 1);

        // Escalating to an undersized expected_size must detect trailing payload bytes cleanly.
        {
            let mut stream = ZstdPartialStream::new(
                &levels,
                &comp,
                levels.len() + 65_536,
                &mut buf,
                &mut zstd_dctx,
            )
            .unwrap();
            assert_eq!(
                stream.decompress_to(4_096, &mut buf).unwrap(),
                levels.len() + 4_096
            );
            let err = stream.decompress_to(65_536, &mut buf).unwrap_err();
            assert!(
                err.to_string()
                    .contains("zstd: the page has more than 65536 bytes"),
                "{err}"
            );
            assert!(buf.is_empty());
        }

        // Multi-block payload (> 256 KiB of varied non-repeating data) so truncating at half
        // compressed length still decodes >= 4 KiB cleanly before hitting EOF mid-stream.
        let mut multi_payload = Vec::with_capacity(384 * 1024);
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        for _ in 0..(384 * 1024) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            multi_payload.push((state & 0x3F) as u8);
        }
        let multi_comp = compressed_zstd(&multi_payload);
        let multi_expected = levels.len() + multi_payload.len();

        // Truncated input mid-stream fails cleanly and Drop resets DCtx for the next full page.
        {
            let mut stream = ZstdPartialStream::new(
                &levels,
                &multi_comp[..multi_comp.len() / 2],
                multi_expected,
                &mut buf,
                &mut zstd_dctx,
            )
            .unwrap();
            assert!(stream.decompress_to(4_096, &mut buf).is_ok());
            assert!(stream.decompress_to(multi_payload.len(), &mut buf).is_err());
            assert!(buf.is_empty());
        }

        // Verify reused DCtx still decodes a fresh full page cleanly without recreating DCtx.
        zstd_decompress_page(&levels, &comp, expected_size, &mut buf, &mut zstd_dctx).unwrap();
        assert_eq!(&buf[..levels.len()], &levels);
        assert_eq!(&buf[levels.len()..], payload.as_slice());
        assert_eq!(ZSTD_DCTX_CREATED.get(), 1);
    }

    #[test]
    fn lz4_and_snappy_reject_levels_longer_than_expected_size() {
        let levels = [0xAAu8; 16];
        let mut buf = Vec::new();
        let err_lz4 = lz4_decompress_page(&levels, &[], 8, &mut buf).unwrap_err();
        assert!(matches!(err_lz4.reason(), ParquetErrorReason::Layout));
        let err_snappy = snappy_decompress_page(&levels, &[], 8, &mut buf).unwrap_err();
        assert!(matches!(err_snappy.reason(), ParquetErrorReason::Layout));
    }
}
