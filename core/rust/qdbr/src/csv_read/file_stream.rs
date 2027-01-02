/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! Bounded-memory streaming CSV file reader (`pread`) with single-pass speculative
//! multi-worker slice splitting and exact quote-parity verification.
//!
//! Each worker holds only a reusable window buffer (default `8 MiB`, growing only
//! if an individual CSV record exceeds `8 MiB`), eliminating both `mmap` SIGBUS
//! hazards (`P0-12`) and whole-file RAM buffering (`malloc(file_len)` OOM on files
//! larger than RAM) while reading the file in a single sequential pass.

use std::fs::File;
use std::path::Path;
#[cfg(windows)]
use std::sync::Mutex;

use crate::kernel::simd::Tier;

use super::simd_scan::scan_chunk_boundary;
use super::{CsvError, CsvResult};

/// Default per-worker `pread` window size (`8 MiB`; 16 workers = `128 MiB` total).
pub(crate) const DEFAULT_READ_WINDOW_BYTES: usize = 8 * 1024 * 1024;

/// Maximum growth cap for a single CSV line carrying across windows (`256 MiB`).
const MAX_SINGLE_ROW_BYTES: usize = 256 * 1024 * 1024;

/// Minimum CSV file length (`256 MiB`) before completed sequential worker chunks issue
/// `POSIX_FADV_DONTNEED` on Linux (only when RAM-first spill is active), preventing multi-GB
/// one-shot CSV imports from bloating cgroup v2 page cache while leaving smaller files warm.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) const PAGE_CACHE_EVICT_MIN_FILE_BYTES: u64 = 256 * 1024 * 1024;

/// Minimum completed bytes accumulated before issuing a page-aligned `POSIX_FADV_DONTNEED` batch.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const PAGE_CACHE_EVICT_BATCH_BYTES: u64 = 16 * 1024 * 1024;

/// Chunk size used when locating the first `\n` after a speculative worker split offset.
const SPECULATIVE_SCAN_CHUNK_BYTES: usize = 64 * 1024;

/// Thread-safe random-access read handle over either an OS file (`pread`) or an
/// in-memory slice (used for small `FilesFacade` fault-injection tests and unit tests).
pub(crate) enum CsvInputSource<'a> {
    Memory(&'a [u8]),
    File {
        len: u64,
        #[cfg(unix)]
        file: File,
        #[cfg(windows)]
        file: Mutex<File>,
    },
}

impl<'a> CsvInputSource<'a> {
    pub(crate) fn open_file(path: &Path, expected_len: u64) -> CsvResult<Self> {
        let file = File::open(path).map_err(|e| {
            CsvError::syntax(format!(
                "could not open CSV import file '{}': {e}",
                path.display()
            ))
        })?;
        Ok(CsvInputSource::File {
            len: expected_len,
            #[cfg(unix)]
            file,
            #[cfg(windows)]
            file: Mutex::new(file),
        })
    }

    #[inline]
    pub(crate) fn len(&self) -> u64 {
        match self {
            CsvInputSource::Memory(slice) => slice.len() as u64,
            CsvInputSource::File { len, .. } => *len,
        }
    }

    /// Reads exact `buf.len()` bytes starting at `offset`, failing with a structured
    /// truncation error if the file shrinks below `offset + buf.len()`.
    pub(crate) fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> CsvResult<()> {
        if buf.is_empty() {
            return Ok(());
        }
        match self {
            CsvInputSource::Memory(slice) => {
                let start = offset as usize;
                let end = start.saturating_add(buf.len());
                if end > slice.len() {
                    return Err(CsvError::syntax(format!(
                        "could not read import file (file may have been truncated concurrently) [offset={offset}]"
                    )));
                }
                buf.copy_from_slice(&slice[start..end]);
                Ok(())
            }
            CsvInputSource::File { file, .. } => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::FileExt;
                    let mut filled = 0usize;
                    while filled < buf.len() {
                        match file.read_at(&mut buf[filled..], offset + filled as u64) {
                            Ok(0) => {
                                return Err(CsvError::syntax(format!(
                                    "could not read import file (file may have been truncated or modified concurrently) [offset={}]",
                                    offset + filled as u64
                                )));
                            }
                            Ok(n) => filled += n,
                            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                            Err(e) => {
                                return Err(CsvError::syntax(format!(
                                    "could not read import file at offset {}: {e}",
                                    offset + filled as u64
                                )));
                            }
                        }
                    }
                    Ok(())
                }
                #[cfg(windows)]
                {
                    use std::io::{Read, Seek, SeekFrom};
                    let mut guard = file
                        .lock()
                        .map_err(|_| CsvError::syntax("CSV input file mutex poisoned"))?;
                    guard.seek(SeekFrom::Start(offset)).map_err(|e| {
                        CsvError::syntax(format!("could not seek import file to {offset}: {e}"))
                    })?;
                    guard.read_exact(buf).map_err(|e| {
                        CsvError::syntax(format!(
                            "could not read import file (file may have been truncated or modified concurrently) [offset={offset}]: {e}"
                        ))
                    })
                }
            }
        }
    }

    pub(crate) fn read_byte_at(&self, offset: u64) -> CsvResult<u8> {
        let mut b = [0u8; 1];
        self.read_exact_at(&mut b, offset)?;
        Ok(b[0])
    }

    /// Best-effort advisory hint to drop already-consumed clean pages strictly inside
    /// `[start, end)` from the Linux page cache (aligned inward to OS page boundaries so
    /// neighboring workers' boundary pages are never evicted). No-op on non-Linux or `Memory`.
    #[inline]
    pub(crate) fn advise_dontneed(&self, start: u64, end: u64) {
        #[cfg(target_os = "linux")]
        {
            if let CsvInputSource::File { file, .. } = self {
                use std::os::unix::io::AsRawFd;
                const PAGE_MASK: u64 = 4096 - 1;
                let aligned_start = (start.saturating_add(PAGE_MASK)) & !PAGE_MASK;
                let aligned_end = end & !PAGE_MASK;
                if aligned_end > aligned_start {
                    let len = aligned_end - aligned_start;
                    // SAFETY: `file.as_raw_fd()` is a live open FD; `posix_fadvise` is advisory.
                    unsafe {
                        let _ = libc::posix_fadvise(
                            file.as_raw_fd(),
                            aligned_start as libc::off_t,
                            len as libc::off_t,
                            libc::POSIX_FADV_DONTNEED,
                        );
                    }
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (start, end);
        }
    }
}

/// Scans forward from `raw_lo` to find the first `\n`, returning `Some(nl_pos + 1)`
/// as the speculative start of worker `w > 0`'s slice (assuming `in_quote == false` at `raw_lo`).
pub(crate) fn find_speculative_slice_start(
    source: &CsvInputSource<'_>,
    raw_lo: u64,
) -> CsvResult<Option<u64>> {
    let total_len = source.len();
    if raw_lo >= total_len {
        return Ok(None);
    }
    let mut scratch = vec![0u8; SPECULATIVE_SCAN_CHUNK_BYTES];
    let mut pos = raw_lo;
    while pos < total_len {
        let to_read = ((total_len - pos) as usize).min(scratch.len());
        source.read_exact_at(&mut scratch[..to_read], pos)?;
        if let Some(rel) = scratch[..to_read].iter().position(|&b| b == b'\n') {
            return Ok(Some(pos + rel as u64 + 1));
        }
        pos += to_read as u64;
    }
    Ok(None)
}

/// One complete-record window yielded by [`CsvSliceReader::next_window`].
pub(crate) struct CompleteWindow<'a> {
    pub bytes: &'a [u8],
    pub abs_base: u64,
    pub is_slice_end: bool,
    pub has_quotes: bool,
}

/// Streaming, bounded-memory reader for one worker's slice `[start_offset .. actual_end]`.
///
/// Validates RFC-4180 quote rules and quote-aware bare `\r` in L2-hot SIMD passes as
/// each window is read, records the exact quote parity at `raw_hi`, and yields slices
/// aligned to complete unquoted record endings (`\n` or slice EOF) so `parse_batch_copy`
/// needs zero changes.
pub(crate) struct CsvSliceReader<'a> {
    source: &'a CsvInputSource<'a>,
    delimiter: u8,
    tier: Tier,
    total_len: u64,
    raw_hi: u64,
    /// Absolute offset of the first byte currently stored in `buf[0]`.
    buf_abs_base: u64,
    /// Next unread file offset.
    file_pos: u64,
    /// Number of valid loaded bytes in `buf[..valid_len]`.
    valid_len: usize,
    /// Bytes inside `buf[..scanned_len]` already scanned by `scan_chunk_boundary`.
    scanned_len: usize,
    /// Bytes inside `buf[..emitted_len]` already returned by the previous `next_window` call.
    emitted_len: usize,
    /// Offset (relative to `buf[0]`) of the last unquoted `\n` within `buf[..scanned_len]`.
    last_unquoted_nl: Option<usize>,
    /// Quote parity at `buf_abs_base + scanned_len`.
    scanned_quote_parity: u8,
    /// Previous two bytes immediately before `buf_abs_base + scanned_len`.
    prev_byte: Option<u8>,
    prev_prev_byte: Option<u8>,
    /// Exact quote parity at `raw_hi` once scanning crosses `raw_hi`.
    quote_parity_at_raw_hi: Option<u8>,
    /// Exact ending byte offset of this slice (either `nl_pos + 1` at/after `raw_hi`, or `total_len`).
    actual_end: Option<u64>,
    had_quotes: bool,
    had_bare_cr_outside_quotes: bool,
    had_non_rfc_quote: bool,
    buf: Vec<u8>,
    window_cap: usize,
    is_finished: bool,
    evict_page_cache: bool,
    evict_cursor: u64,
}

impl<'a> CsvSliceReader<'a> {
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        source: &'a CsvInputSource<'a>,
        start_offset: u64,
        raw_hi: u64,
        data_start: u64,
        delimiter: u8,
        window_cap: usize,
        tier: Tier,
    ) -> CsvResult<Self> {
        Self::new_with_cache_eviction(
            source,
            start_offset,
            raw_hi,
            data_start,
            delimiter,
            window_cap,
            tier,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_cache_eviction(
        source: &'a CsvInputSource<'a>,
        start_offset: u64,
        raw_hi: u64,
        data_start: u64,
        delimiter: u8,
        window_cap: usize,
        tier: Tier,
        evict_page_cache: bool,
    ) -> CsvResult<Self> {
        let total_len = source.len();
        let clamped_start = start_offset.min(total_len);
        let clamped_hi = raw_hi.clamp(clamped_start, total_len);
        let remaining_bytes = (total_len - clamped_start).min(usize::MAX as u64) as usize;
        let cap = window_cap.min(remaining_bytes.max(4096)).max(4096);
        let prev_byte = if clamped_start > data_start {
            Some(source.read_byte_at(clamped_start - 1)?)
        } else {
            None
        };
        let prev_prev_byte = if clamped_start >= data_start.saturating_add(2) {
            Some(source.read_byte_at(clamped_start - 2)?)
        } else {
            None
        };
        Ok(Self {
            source,
            delimiter,
            tier,
            total_len,
            raw_hi: clamped_hi,
            buf_abs_base: clamped_start,
            file_pos: clamped_start,
            valid_len: 0,
            scanned_len: 0,
            emitted_len: 0,
            last_unquoted_nl: None,
            scanned_quote_parity: 0,
            prev_byte,
            prev_prev_byte,
            quote_parity_at_raw_hi: if clamped_start == clamped_hi {
                Some(0)
            } else {
                None
            },
            actual_end: if clamped_start >= total_len {
                Some(total_len)
            } else {
                None
            },
            had_quotes: false,
            had_bare_cr_outside_quotes: false,
            had_non_rfc_quote: false,
            buf: Vec::new(),
            window_cap: cap,
            is_finished: clamped_start >= total_len,
            evict_page_cache: evict_page_cache && total_len >= PAGE_CACHE_EVICT_MIN_FILE_BYTES,
            evict_cursor: clamped_start,
        })
    }

    #[inline]
    pub(crate) fn had_fallback_syntax(&self) -> bool {
        self.had_bare_cr_outside_quotes || self.had_non_rfc_quote
    }

    #[inline]
    pub(crate) fn actual_end(&self) -> u64 {
        self.actual_end.unwrap_or(self.total_len)
    }

    #[inline]
    pub(crate) fn confirmed_actual_end(&self) -> Option<u64> {
        self.actual_end
    }

    #[inline]
    pub(crate) fn end_quote_parity(&self) -> u8 {
        self.scanned_quote_parity
    }

    /// Scans `self.buf[from..to]` via SIMD `scan_chunk_boundary`, updating running quote
    /// parity, `prev_byte`/`prev_prev_byte`, and quote-aware bare-CR / non-RFC quote flags.
    /// Returns `(first_unquoted_nl_rel_to_from)`.
    fn scan_segment(&mut self, from: usize, to: usize, next_byte: Option<u8>) -> Option<usize> {
        if from >= to {
            return None;
        }
        let seg = &self.buf[from..to];
        let st = scan_chunk_boundary(
            seg,
            self.delimiter,
            self.prev_byte,
            self.prev_prev_byte,
            next_byte,
            self.tier,
        );
        self.had_quotes |= st.had_quotes;
        let (first_nl, last_nl) = if self.scanned_quote_parity == 0 {
            self.had_bare_cr_outside_quotes |= st.had_bare_cr_even;
            self.had_non_rfc_quote |= st.had_non_rfc_quote_even;
            (st.first_even_nl, st.last_even_nl)
        } else {
            self.had_bare_cr_outside_quotes |= st.had_bare_cr_odd;
            self.had_non_rfc_quote |= st.had_non_rfc_quote_odd;
            (st.first_odd_nl, st.last_odd_nl)
        };
        if let Some(rel_last) = last_nl {
            self.last_unquoted_nl = Some(from + rel_last);
        }
        self.scanned_quote_parity ^= st.quote_parity;
        let seg_len = to - from;
        if seg_len >= 2 {
            self.prev_prev_byte = Some(self.buf[to - 2]);
            self.prev_byte = Some(self.buf[to - 1]);
        } else {
            self.prev_prev_byte = self.prev_byte;
            self.prev_byte = Some(self.buf[to - 1]);
        }
        first_nl
    }

    /// Reads and validates the next complete-record window for this worker slice.
    /// Returns `Ok(None)` when the slice has reached `actual_end`.
    pub(crate) fn next_window(&mut self) -> CsvResult<Option<CompleteWindow<'_>>> {
        if self.is_finished {
            return Ok(None);
        }

        // Compact carry bytes from the previous emission to offset 0.
        if self.emitted_len > 0 {
            let rem = self.valid_len - self.emitted_len;
            if rem > 0 {
                self.buf.copy_within(self.emitted_len..self.valid_len, 0);
            }
            self.buf_abs_base += self.emitted_len as u64;
            self.valid_len = rem;
            self.scanned_len = self.scanned_len.saturating_sub(self.emitted_len);
            self.last_unquoted_nl = self
                .last_unquoted_nl
                .and_then(|pos| pos.checked_sub(self.emitted_len));
            self.emitted_len = 0;

            if self.evict_page_cache
                && self.buf_abs_base.saturating_sub(self.evict_cursor)
                    >= PAGE_CACHE_EVICT_BATCH_BYTES
            {
                let evict_end = self.buf_abs_base.min(self.raw_hi);
                if evict_end > self.evict_cursor {
                    self.source.advise_dontneed(self.evict_cursor, evict_end);
                    self.evict_cursor = evict_end;
                }
            }
        }

        loop {
            // Fill buffer if we haven't located `actual_end` yet and haven't hit EOF.
            if self.actual_end.is_none() && self.file_pos < self.total_len {
                if self.buf.is_empty() {
                    self.buf.resize(self.window_cap, 0);
                } else if self.valid_len + 1024 >= self.buf.len() {
                    let next_cap = self.buf.len().saturating_mul(2);
                    if next_cap > MAX_SINGLE_ROW_BYTES {
                        return Err(CsvError::fallback(
                            "CSV record exceeds single-row streaming window limit",
                        ));
                    }
                    self.buf.resize(next_cap, 0);
                }

                let avail_space = self.buf.len() - self.valid_len;
                let file_rem = (self.total_len - self.file_pos) as usize;
                let to_read = avail_space.min(file_rem);
                if to_read > 0 {
                    self.source.read_exact_at(
                        &mut self.buf[self.valid_len..self.valid_len + to_read],
                        self.file_pos,
                    )?;
                    self.valid_len += to_read;
                    self.file_pos += to_read as u64;
                }
            }

            // Leave 1 lookahead byte when not at file EOF so `\r\n` and closing `"` + delimiter
            // across 8 MiB `pread` boundaries always see the exact `next_byte`.
            let at_file_eof = self.file_pos >= self.total_len;
            let scannable_end = if at_file_eof {
                self.valid_len
            } else {
                self.valid_len.saturating_sub(1)
            };

            if self.actual_end.is_none() && scannable_end > self.scanned_len {
                let scan_from = self.scanned_len;
                let abs_from = self.buf_abs_base + scan_from as u64;
                let abs_to = self.buf_abs_base + scannable_end as u64;

                // Part 1: bytes strictly before `raw_hi` (if not crossed yet).
                let mut cursor = scan_from;
                if self.quote_parity_at_raw_hi.is_none() && abs_to >= self.raw_hi {
                    let rel_hi = (self.raw_hi - self.buf_abs_base) as usize;
                    if rel_hi > cursor {
                        let next_b = if rel_hi < self.valid_len {
                            Some(self.buf[rel_hi])
                        } else {
                            None
                        };
                        self.scan_segment(cursor, rel_hi, next_b);
                        cursor = rel_hi;
                    }
                    self.quote_parity_at_raw_hi = Some(self.scanned_quote_parity);
                    if self.raw_hi == self.total_len {
                        self.actual_end = Some(self.total_len);
                    }
                } else if self.quote_parity_at_raw_hi.is_none() {
                    let next_b = if scannable_end < self.valid_len {
                        Some(self.buf[scannable_end])
                    } else {
                        None
                    };
                    self.scan_segment(cursor, scannable_end, next_b);
                    cursor = scannable_end;
                }

                // Part 2: bytes at or after `raw_hi` — stop at the very first unquoted `\n`!
                if self.actual_end.is_none()
                    && self.quote_parity_at_raw_hi.is_some()
                    && scannable_end > cursor
                {
                    let saved_parity = self.scanned_quote_parity;
                    let saved_prev = self.prev_byte;
                    let saved_prev_prev = self.prev_prev_byte;
                    let saved_bare_cr = self.had_bare_cr_outside_quotes;
                    let saved_non_rfc = self.had_non_rfc_quote;
                    let saved_quotes = self.had_quotes;
                    let saved_last_nl = self.last_unquoted_nl;

                    let next_b = if scannable_end < self.valid_len {
                        Some(self.buf[scannable_end])
                    } else {
                        None
                    };
                    let first_nl_rel = self.scan_segment(cursor, scannable_end, next_b);
                    if let Some(nl_rel) = first_nl_rel {
                        let end_rel = cursor + nl_rel + 1;
                        // Re-scan ONLY `[cursor .. end_rel]` so bytes after `actual_end`
                        // belonging to the next worker never taint this worker's syntax flags!
                        self.scanned_quote_parity = saved_parity;
                        self.prev_byte = saved_prev;
                        self.prev_prev_byte = saved_prev_prev;
                        self.had_bare_cr_outside_quotes = saved_bare_cr;
                        self.had_non_rfc_quote = saved_non_rfc;
                        self.had_quotes = saved_quotes;
                        self.last_unquoted_nl = saved_last_nl;
                        let after_end_b = if end_rel < self.valid_len {
                            Some(self.buf[end_rel])
                        } else {
                            None
                        };
                        self.scan_segment(cursor, end_rel, after_end_b);
                        self.actual_end = Some(self.buf_abs_base + end_rel as u64);
                        cursor = end_rel;
                    } else {
                        cursor = scannable_end;
                    }
                } else if self.actual_end.is_none() && abs_from >= self.raw_hi && at_file_eof {
                    self.actual_end = Some(self.total_len);
                }

                self.scanned_len = cursor;
            }

            if self.actual_end.is_none() && at_file_eof {
                self.actual_end = Some(self.total_len);
                if self.quote_parity_at_raw_hi.is_none() {
                    self.quote_parity_at_raw_hi = Some(self.scanned_quote_parity);
                }
            }

            // If we hit a genuine RFC-4180 fallback trigger, stop immediately (early exit!).
            if self.had_fallback_syntax() {
                self.is_finished = true;
                return Ok(None);
            }

            // Check if we have reached `actual_end` within the current buffer.
            if let Some(end_abs) = self.actual_end {
                let emit_len = (end_abs - self.buf_abs_base) as usize;
                self.emitted_len = emit_len;
                self.is_finished = true;
                if emit_len == 0 {
                    return Ok(None);
                }
                return Ok(Some(CompleteWindow {
                    bytes: &self.buf[..emit_len],
                    abs_base: self.buf_abs_base,
                    is_slice_end: true,
                    has_quotes: self.had_quotes,
                }));
            }

            // Otherwise, emit up to the last unquoted `\n` tracked by `scan_chunk_boundary`
            // during Pass 1 (zero Pass 2 rescanning!) and carry the trailing partial line.
            if let Some(last_nl) = self.last_unquoted_nl {
                debug_assert!(last_nl < self.scanned_len);
                let emit_len = last_nl + 1;
                self.emitted_len = emit_len;
                return Ok(Some(CompleteWindow {
                    bytes: &self.buf[..emit_len],
                    abs_base: self.buf_abs_base,
                    is_slice_end: false,
                    has_quotes: self.had_quotes,
                }));
            }
            // No complete row fit in the current window yet — loop to grow/refill.
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn test_file_stream_speculative_slices_quoted_cr_and_multiline_resync() {
        let tier = Tier::detect();
        // Mix of ClickBench-style `"p\r"`, CRLF, escaped quotes `""`, and multiline quoted fields.
        let mut csv = Vec::new();
        for i in 0..400usize {
            if i % 37 == 0 {
                csv.extend_from_slice(
                    format!("{i},\"multi\nline\r\nwith\"\"quote\rand p\r\",end_{i}\r\n").as_bytes(),
                );
            } else {
                csv.extend_from_slice(format!("{i},0,5,\"p\r\",val_{i}\n").as_bytes());
            }
        }

        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        tmp.write_all(&csv).unwrap();
        tmp.flush().unwrap();

        let src = CsvInputSource::open_file(tmp.path(), csv.len() as u64).unwrap();
        let workers = 4usize;
        let slice_sz = (csv.len() as u64).div_ceil(workers as u64);

        // Speculative starts (matching parallel Phase 1).
        let mut spec_starts = vec![0u64; workers];
        let mut raw_his = vec![0u64; workers];
        for w in 0..workers {
            let lo = (w as u64) * slice_sz;
            let hi = ((w as u64 + 1) * slice_sz).min(csv.len() as u64);
            raw_his[w] = hi;
            if w > 0 {
                spec_starts[w] = find_speculative_slice_start(&src, lo)
                    .unwrap()
                    .unwrap_or(csv.len() as u64);
            }
        }

        // Run workers with a tiny 4 KiB window cap to force dozens of cross-window carries!
        let mut assembled = Vec::new();
        let mut actual_start = 0u64;
        for (w, &hi) in raw_his.iter().enumerate().take(workers) {
            let start = if w == 0 { 0 } else { actual_start };
            let raw_hi = hi.max(start);
            let mut rdr = CsvSliceReader::new(&src, start, raw_hi, 0, b',', 4096, tier).unwrap();
            let mut chunk_bytes = Vec::new();
            while let Some(win) = rdr.next_window().unwrap() {
                chunk_bytes.extend_from_slice(win.bytes);
            }
            assert!(
                !rdr.had_fallback_syntax(),
                "quoted bare CR must not trigger fallback syntax on worker {w}"
            );
            assert_eq!(rdr.end_quote_parity(), 0);
            actual_start = rdr.actual_end();
            assembled.extend_from_slice(&chunk_bytes);
        }
        assert_eq!(actual_start, csv.len() as u64);
        assert_eq!(assembled, csv);
    }

    #[test]
    fn test_file_stream_detects_unquoted_bare_cr_early_and_truncation_cleanly() {
        let tier = Tier::detect();

        // 1. Unquoted bare CR triggers immediate fallback on first window.
        let mut bad = b"1,abc\rdef\n".to_vec();
        bad.resize(64 * 1024, b'a');
        let src_mem = CsvInputSource::Memory(&bad);
        let mut rdr =
            CsvSliceReader::new(&src_mem, 0, bad.len() as u64, 0, b',', 4096, tier).unwrap();
        assert!(rdr.next_window().unwrap().is_none());
        assert!(rdr.had_fallback_syntax());

        // 2. External truncation before expected_len returns clean structured error (no SIGBUS).
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        tmp.write_all(&vec![b'x'; 16 * 1024]).unwrap();
        tmp.flush().unwrap();
        let src = CsvInputSource::open_file(tmp.path(), 16 * 1024).unwrap();
        // Truncate file on disk to 128 bytes!
        tmp.as_file().set_len(128).unwrap();
        let mut rdr = CsvSliceReader::new(&src, 0, 16 * 1024, 0, b',', 4096, tier).unwrap();
        let err = rdr.next_window().err().expect("must fail on truncation");
        assert!(
            err.message.contains("truncated"),
            "unexpected error: {}",
            err.message
        );
    }

    #[test]
    fn test_file_stream_clamps_start_offset_beyond_total_len_without_oob_read() {
        let tier = Tier::detect();
        let data = b"a,b\n1,2\n";
        let src = CsvInputSource::Memory(data);
        // `start_offset > total_len` must clamp cleanly without trying to read `start_offset - 1`.
        let mut rdr = CsvSliceReader::new(&src, 1000, 2000, 0, b',', 4096, tier).unwrap();
        assert!(rdr.next_window().unwrap().is_none());
        assert_eq!(rdr.actual_end(), data.len() as u64);
    }
}
