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

//! Columnar batch parser translating SIMD structural tokens directly into
//! QuestDB native batch buffers (`LAYOUT_FIXED`, `LAYOUT_VARCHAR_SLICE`,
//! `LAYOUT_STRING`).

use std::ptr;

use qdb_core::col_type::{ColumnType, ColumnTypeTag, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet_read::decoders::ascii::is_ascii_bytes_inline;

use super::parsers::{
    is_valid_designated_ts, parse_bool, parse_bool_copy, parse_char, parse_char_copy, parse_date,
    parse_date_copy, parse_f32_copy, parse_f64_copy, parse_i16, parse_i16_copy, parse_i32,
    parse_i32_copy, parse_i64, parse_i64_copy, parse_i8, parse_i8_copy, parse_ipv4,
    parse_ipv4_copy, parse_timestamp_ns, parse_timestamp_ns_copy, parse_timestamp_us,
    parse_timestamp_us_copy, parse_uuid, parse_uuid_copy, TS_FMT_ISO_FLEXIBLE,
};
use super::simd_scan::{scan_structural, ScanConfig, NL_BIT, POS_MASK};
use super::{CsvError, CsvResult, VARCHAR_LENGTH_LIMIT_BYTES};

/// L2-cache-friendly tile size for column-major sweeping within a batch.
const TILE_ROWS: usize = 256;

/// Default structural token staging capacity (fits in L2 cache).
const DEFAULT_TOKEN_CAP: usize = 16_384;

/// Maximum input slice window scanned relative to a single base offset (1 GiB),
/// keeping every 31-bit relative token offset strictly in bounds.
const MAX_WINDOW_BYTES: usize = 1 << 30;

/// VarcharSlice aux header flags matching `VarcharTypeDriver.java` and `parquet_read`.
const HEADER_FLAGS_WIDTH: u32 = 4;
const HEADER_FLAG_INLINED: u64 = 1;
const HEADER_FLAG_ASCII: u64 = 2;
const SLICE_NULL_HEADER: u64 = 4;

/// High bit in the upper 32-bit reserved word of a VarcharSlice aux entry
/// marking an offset into `unescape_arena` awaiting end-of-batch pointer fixup.
const SPILL_MARKER: u64 = 1 << 63;

/// Options controlling `COPY ... FROM` batch parsing semantics.
#[derive(Clone, Copy, Debug)]
pub struct CsvCopyOptions<'a> {
    /// When true (`ON ERROR SKIP_ROW`), rows failing to parse or failing
    /// designated timestamp bounds are skipped and counted instead of aborting.
    pub skip_bad_rows: bool,
    /// Projected column index (into `CsvBatchBuffers::specs`) of the designated
    /// timestamp column, or `None` for non-timestamped tables.
    pub designated_ts_proj_idx: Option<usize>,
    /// True when the designated timestamp column is `TIMESTAMP_NS`.
    pub designated_ts_is_nano: bool,
    /// Per-projected-column timestamp/date format mode (`TS_FMT_*`).
    pub col_ts_modes: &'a [u8],
    /// Starting 0-based data line number (for accurate `ABORT` error reporting).
    pub start_line_num: u64,
    /// True when the target table has columns omitted from the CSV header/projection;
    /// rows containing extra trailing fields (`col_count > num_file_cols`) trigger a
    /// clean fallback to legacy COPY so positional binding matches `ParallelCsvFileImporter`.
    pub has_omitted_cols: bool,
}

/// Summary of one [`CsvBatchBuffers::parse_batch_copy`] invocation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CopyBatchOutcome {
    /// Number of valid rows written into `CsvBatchBuffers` output columns.
    pub rows_valid: usize,
    /// Total data rows encountered in the CSV slice during this batch call.
    pub rows_seen: usize,
    /// Rows skipped due to designated timestamp parse failure, NULL, or out-of-bounds.
    pub ts_errors: usize,
    /// Rows skipped due to non-timestamp column parse failure or syntax error.
    pub col_errors: usize,
}

/// Structured failure returned by [`CsvBatchBuffers::parse_batch_copy`] in `ABORT` mode or on OOM.
#[derive(Clone, Debug)]
pub struct CopyBatchError {
    pub is_oom: bool,
    pub is_fallback: bool,
    pub is_ts_error: bool,
    pub is_ts_oob: bool,
    pub line_num: u64,
    pub byte_offset: usize,
    pub file_col_idx: usize,
    /// Next 0-based data line number right after the failing tile (used by `copy_ingest`
    /// to continue scanning remaining designated timestamps in `ABORT` mode).
    pub next_line_num: u64,
    pub message: String,
}

impl CopyBatchError {
    fn from_csv_err(err: CsvError, line_num: u64, byte_offset: usize, file_col_idx: usize) -> Self {
        Self {
            is_oom: err.is_oom,
            is_fallback: err.is_fallback,
            is_ts_error: false,
            is_ts_oob: false,
            line_num,
            byte_offset,
            file_col_idx,
            next_line_num: line_num,
            message: err.message,
        }
    }
}

impl From<CsvError> for CopyBatchError {
    fn from(err: CsvError) -> Self {
        Self::from_csv_err(err, 0, 0, 0)
    }
}

/// Projection descriptor for one output column of a CSV batch.
#[derive(Clone, Copy, Debug)]
pub struct CsvColumnSpec {
    pub file_col_idx: usize,
    pub col_type: ColumnType,
}

/// Native buffers for a single projected output column.
pub struct CsvColumnBuffer {
    pub data_vec: AcVec<u8>,
    pub aux_vec: AcVec<u8>,
}

impl CsvColumnBuffer {
    fn new(allocator: QdbAllocator) -> Self {
        Self {
            data_vec: AcVec::new_in(allocator.clone()),
            aux_vec: AcVec::new_in(allocator),
        }
    }

    fn clear(&mut self) {
        self.data_vec.clear();
        self.aux_vec.clear();
    }

    fn capacity_bytes(&self) -> usize {
        self.data_vec.capacity() + self.aux_vec.capacity()
    }
}

/// Result of framing one L2-hot tile of rows from the current window.
enum TileFrameOutcome {
    Ready { has_irregular_cols: bool },
    EofUnterminatedQuote,
}

/// Streaming SIMD structural scan cursor within one `<= 1 GiB` input window,
/// shared by both `parse_batch` (`read_csv`) and `parse_batch_copy` (`COPY`).
struct WindowScanner {
    scan_pos: usize,
    in_quote: bool,
    tok_len: usize,
    tok_cur: usize,
    row_start: usize,
    had_quotes: bool,
    is_ascii: bool,
    first_malformed_quote: Option<usize>,
}

impl WindowScanner {
    fn new() -> Self {
        Self {
            scan_pos: 0,
            in_quote: false,
            tok_len: 0,
            tok_cur: 0,
            row_start: 0,
            had_quotes: false,
            is_ascii: true,
            first_malformed_quote: None,
        }
    }

    fn refill_tokens(
        &mut self,
        tokens: &mut AcVec<u32>,
        window: &[u8],
        config: ScanConfig,
        want_tokens: usize,
        tier: Tier,
    ) -> CsvResult<()> {
        // Compact leftover partial-row tokens to the front of `tokens`.
        let leftover = self.tok_len - self.tok_cur;
        if leftover > 0 && self.tok_cur > 0 {
            // SAFETY: ranges lie inside `tokens`.
            unsafe {
                ptr::copy(
                    tokens.as_ptr().add(self.tok_cur),
                    tokens.as_mut_ptr(),
                    leftover,
                );
            }
        }
        self.tok_cur = 0;
        self.tok_len = leftover;

        // Ensure enough headroom in `tokens` beyond leftover tokens.
        if tokens.len() - self.tok_len < 64 {
            let grow = tokens.len().max(DEFAULT_TOKEN_CAP);
            let new_len = tokens.len().saturating_add(grow);
            tokens.resize(new_len, 0)?;
        }

        // Bound each SIMD scan to what the remaining batch rows need (+ headroom)
        // so narrow schemas do not scan and discard 8x excess tokens per batch.
        let avail = tokens.len() - self.tok_len;
        let cap = want_tokens.max(256).min(avail);
        let out = scan_structural(
            window,
            self.scan_pos,
            window.len(),
            config,
            self.in_quote,
            &mut tokens[self.tok_len..self.tok_len + cap],
            tier,
        );
        self.scan_pos += out.bytes_consumed;
        self.tok_len += out.tokens_written;
        self.in_quote = out.in_quote;
        self.had_quotes |= out.had_quotes;
        self.is_ascii &= out.is_all_ascii;
        if self.first_malformed_quote.is_none() {
            self.first_malformed_quote = out.malformed_quote_offset;
        }
        Ok(())
    }
}

/// Reusable per-batch columnar buffers and SIMD staging memory, tracked through
/// QuestDB's `QdbAllocator` / `MemoryTracker`.
pub struct CsvBatchBuffers {
    specs: Vec<CsvColumnSpec>,
    columns: Vec<CsvColumnBuffer>,
    /// Reusable SIMD structural token buffer (resized only once per wide schema).
    tokens: AcVec<u32>,
    /// Per-row start byte offset (relative to current input window) for a tile.
    row_starts: AcVec<u32>,
    /// Per-row start index inside `tokens` for a tile.
    row_tok_starts: AcVec<u32>,
    /// Per-row field count for `parse_batch_copy` irregular-row recovery.
    row_col_counts: AcVec<u32>,
    /// Reusable arena holding unescaped UTF-8 bytes for quoted VARCHAR fields
    /// that contained escaped `""` sequences.
    unescape_arena: AcVec<u8>,
    /// Scratch buffer for unescaping a single non-VARCHAR quoted field (rare).
    field_scratch: AcVec<u8>,
    /// Whether any VARCHAR column spilled escaped values into `unescape_arena`.
    has_spilled_varchar: bool,
    /// Reusable per-column length snapshots for `parse_batch_copy` tile/row rewind.
    saved_data_lens: Vec<usize>,
    saved_aux_lens: Vec<usize>,
    row_saved_data: Vec<usize>,
    row_saved_aux: Vec<usize>,
    /// Number of rows currently populated in `columns`.
    pub row_count: usize,
}

impl CsvBatchBuffers {
    pub fn new(allocator: QdbAllocator, projected: &[CsvColumnSpec]) -> CsvResult<Self> {
        for spec in projected {
            validate_supported_column_tag(spec.col_type.tag())?;
        }
        Self::new_unchecked(allocator, projected)
    }

    /// Creates batch buffers for `COPY ... FROM`, additionally permitting
    /// `ColumnTypeTag::Symbol` columns decoded as UTF-8 `LAYOUT_VARCHAR_SLICE` views.
    pub fn new_for_copy(allocator: QdbAllocator, projected: &[CsvColumnSpec]) -> CsvResult<Self> {
        for spec in projected {
            validate_supported_copy_column_tag(spec.col_type.tag())?;
        }
        Self::new_unchecked(allocator, projected)
    }

    fn new_unchecked(allocator: QdbAllocator, projected: &[CsvColumnSpec]) -> CsvResult<Self> {
        let mut columns = Vec::with_capacity(projected.len());
        for _ in projected {
            columns.push(CsvColumnBuffer::new(allocator.clone()));
        }
        let mut tokens = AcVec::new_in(allocator.clone());
        tokens.resize(DEFAULT_TOKEN_CAP + 64, 0)?;

        let mut row_starts = AcVec::new_in(allocator.clone());
        row_starts.reserve(TILE_ROWS)?;

        let mut row_tok_starts = AcVec::new_in(allocator.clone());
        row_tok_starts.reserve(TILE_ROWS)?;

        let mut row_col_counts = AcVec::new_in(allocator.clone());
        row_col_counts.reserve(TILE_ROWS)?;

        let unescape_arena = AcVec::new_in(allocator.clone());
        let field_scratch = AcVec::new_in(allocator);
        let n = projected.len();

        Ok(Self {
            specs: projected.to_vec(),
            columns,
            tokens,
            row_starts,
            row_tok_starts,
            row_col_counts,
            unescape_arena,
            field_scratch,
            has_spilled_varchar: false,
            saved_data_lens: vec![0; n],
            saved_aux_lens: vec![0; n],
            row_saved_data: vec![0; n],
            row_saved_aux: vec![0; n],
            row_count: 0,
        })
    }

    pub fn specs(&self) -> &[CsvColumnSpec] {
        &self.specs
    }

    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    pub fn column_data_ptr(&self, idx: usize) -> *const u8 {
        let v = &self.columns[idx].data_vec;
        if v.is_empty() {
            std::ptr::null()
        } else {
            v.as_ptr()
        }
    }

    pub fn column_data_len(&self, idx: usize) -> usize {
        self.columns[idx].data_vec.len()
    }

    pub fn column_aux_ptr(&self, idx: usize) -> *const u8 {
        let v = &self.columns[idx].aux_vec;
        if v.is_empty() {
            std::ptr::null()
        } else {
            v.as_ptr()
        }
    }

    pub fn column_aux_len(&self, idx: usize) -> usize {
        self.columns[idx].aux_vec.len()
    }

    #[cfg(test)]
    pub fn column_data_slice(&self, idx: usize) -> &[u8] {
        self.columns[idx].data_vec.as_slice()
    }

    pub fn column_aux_slice(&self, idx: usize) -> &[u8] {
        self.columns[idx].aux_vec.as_slice()
    }

    /// Total heap bytes currently reserved across all buffers of this batch.
    pub fn retained_capacity(&self) -> usize {
        let mut total = self.tokens.capacity() * size_of::<u32>()
            + self.row_starts.capacity() * size_of::<u32>()
            + self.row_tok_starts.capacity() * size_of::<u32>()
            + self.row_col_counts.capacity() * size_of::<u32>()
            + self.unescape_arena.capacity()
            + self.field_scratch.capacity();
        for col in &self.columns {
            total += col.capacity_bytes();
        }
        total
    }

    /// Resets output buffers for the next batch without freeing capacity.
    fn reset_for_batch(&mut self, max_rows: usize) -> CsvResult<()> {
        self.unescape_arena.clear();
        self.has_spilled_varchar = false;
        self.row_count = 0;

        for (col, spec) in self.columns.iter_mut().zip(self.specs.iter()) {
            col.clear();
            let tag = spec.col_type.tag();
            match tag {
                ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice | ColumnTypeTag::Symbol => {
                    col.aux_vec.reserve(max_rows * 16)?;
                }
                ColumnTypeTag::String => {
                    col.aux_vec.reserve((max_rows + 1) * 8)?;
                    col.aux_vec.extend_from_slice(&0u64.to_ne_bytes())?;
                    col.data_vec.reserve(max_rows * 8)?;
                }
                _ => {
                    let elem_size = tag.fixed_size().ok_or_else(|| {
                        CsvError::invalid_config(format!(
                            "unsupported CSV column type: {}",
                            tag.name()
                        ))
                    })?;
                    col.data_vec.reserve(max_rows * elem_size)?;
                }
            }
        }
        Ok(())
    }

    fn validate_and_prepare(&mut self, num_file_cols: usize, max_rows: usize) -> CsvResult<()> {
        if num_file_cols == 0 {
            return Err(CsvError::invalid_config(
                "CSV file column count must be > 0",
            ));
        }
        for spec in &self.specs {
            if spec.file_col_idx >= num_file_cols {
                return Err(CsvError::invalid_config(format!(
                    "projected CSV column index {} out of bounds for file with {num_file_cols} columns",
                    spec.file_col_idx
                )));
            }
        }
        // Ensure token buffer can hold at least a full row + 64 SIMD headroom slots.
        let min_tokens = (num_file_cols.saturating_mul(4)).max(DEFAULT_TOKEN_CAP) + 64;
        if self.tokens.len() < min_tokens {
            self.tokens.resize(min_tokens, 0)?;
        }
        self.reset_for_batch(max_rows)
    }

    /// Frames up to `row_limit` complete rows into `row_starts` / `row_tok_starts`
    /// (and `row_col_counts` when `IS_COPY` is true), refilling SIMD structural tokens
    /// as needed.
    #[allow(clippy::too_many_arguments)]
    fn frame_tile<const IS_COPY: bool>(
        &mut self,
        window: &[u8],
        window_base: usize,
        window_is_eof: bool,
        config: ScanConfig,
        num_file_cols: usize,
        row_limit: usize,
        rows_remaining: usize,
        has_omitted_cols: bool,
        tier: Tier,
        scanner: &mut WindowScanner,
    ) -> CsvResult<TileFrameOutcome> {
        let window_len = window.len();
        self.row_starts.clear();
        self.row_tok_starts.clear();
        if IS_COPY {
            self.row_col_counts.clear();
        }
        let mut has_irregular_cols = false;

        let mut scan_c = scanner.tok_cur;
        loop {
            while self.row_starts.len() < row_limit && scanner.tok_cur < scanner.tok_len {
                let row_tok_start = scanner.tok_cur;
                if scan_c < row_tok_start {
                    scan_c = row_tok_start;
                }
                if num_file_cols == 1 && scan_c == row_tok_start {
                    let t = self.tokens[scanner.tok_cur];
                    if (t & NL_BIT) != 0 {
                        let line_end = (t & POS_MASK) as usize;
                        if !IS_COPY {
                            if let Some(bad_off) = scanner.first_malformed_quote {
                                if bad_off <= line_end {
                                    return Err(quote_mode_error(
                                        config.has_quotes,
                                        window_base + bad_off,
                                    ));
                                }
                            }
                        } else if line_end == scanner.row_start
                            || (line_end == scanner.row_start + 1
                                && window[scanner.row_start] == b'\r')
                        {
                            // Blank line: skip matching AbstractTextLexer.onLineEnd.
                            scanner.row_start = line_end + 1;
                            scanner.tok_cur += 1;
                            scan_c = scanner.tok_cur;
                            continue;
                        }
                        self.row_starts.push(scanner.row_start as u32)?;
                        self.row_tok_starts.push(row_tok_start as u32)?;
                        if IS_COPY {
                            self.row_col_counts.push(1)?;
                        }
                        scanner.row_start = line_end + 1;
                        scanner.tok_cur += 1;
                        scan_c = scanner.tok_cur;
                        continue;
                    }
                }

                let mut c = scan_c;
                let mut found_nl = false;
                while c < scanner.tok_len {
                    let t = self.tokens[c];
                    if (t & NL_BIT) != 0 {
                        let line_end = (t & POS_MASK) as usize;
                        let col_count = (c - row_tok_start) + 1;
                        if IS_COPY {
                            if col_count == 1
                                && (line_end == scanner.row_start
                                    || (line_end == scanner.row_start + 1
                                        && window[scanner.row_start] == b'\r'))
                            {
                                // Blank line: skip matching AbstractTextLexer.onLineEnd.
                                scanner.row_start = line_end + 1;
                                scanner.tok_cur = c + 1;
                                scan_c = scanner.tok_cur;
                                found_nl = true;
                                break;
                            }
                            if col_count > num_file_cols && has_omitted_cols {
                                return Err(CsvError::fallback(
                                    "extra trailing CSV fields with omitted target columns",
                                ));
                            }
                            if col_count != num_file_cols {
                                has_irregular_cols = true;
                            }
                            self.row_col_counts.push(col_count as u32)?;
                        } else {
                            if let Some(bad_off) = scanner.first_malformed_quote {
                                if bad_off <= line_end {
                                    return Err(quote_mode_error(
                                        config.has_quotes,
                                        window_base + bad_off,
                                    ));
                                }
                            }
                            if col_count != num_file_cols {
                                return Err(CsvError::syntax(format!(
                                    "CSV row has {col_count} columns, expected {num_file_cols} [byteOffset={}]",
                                    window_base + scanner.row_start
                                )));
                            }
                        }
                        self.row_starts.push(scanner.row_start as u32)?;
                        self.row_tok_starts.push(row_tok_start as u32)?;
                        scanner.row_start = line_end + 1;
                        scanner.tok_cur = c + 1;
                        scan_c = scanner.tok_cur;
                        found_nl = true;
                        break;
                    }
                    c += 1;
                }
                if !found_nl {
                    scan_c = c;
                    let seen = scanner.tok_len - row_tok_start;
                    if !IS_COPY {
                        if let Some(bad_off) = scanner.first_malformed_quote {
                            if bad_off >= scanner.row_start && self.row_starts.is_empty() {
                                return Err(quote_mode_error(
                                    config.has_quotes,
                                    window_base + bad_off,
                                ));
                            }
                        }
                        if seen >= num_file_cols {
                            return Err(CsvError::syntax(format!(
                                "CSV row has more than {num_file_cols} columns [byteOffset={}]",
                                window_base + scanner.row_start
                            )));
                        }
                    } else {
                        if seen >= num_file_cols && has_omitted_cols {
                            return Err(CsvError::fallback(
                                "extra trailing CSV fields with omitted target columns",
                            ));
                        }
                        if seen >= num_file_cols.max(super::sniffer::MAX_SNIFF_COLUMNS) {
                            return Err(CsvError::fallback(
                                "CSV row exceeds maximum inline column count",
                            ));
                        }
                    }
                    break;
                }
            }

            if self.row_starts.len() >= row_limit {
                return Ok(TileFrameOutcome::Ready { has_irregular_cols });
            }

            if scanner.scan_pos < window_len {
                // Flush already-framed rows BEFORE compacting `self.tokens`, so
                // `self.row_tok_starts` indexes remain valid during column sweeping.
                if !self.row_starts.is_empty() {
                    return Ok(TileFrameOutcome::Ready { has_irregular_cols });
                }
                let shifted = scanner.tok_cur;
                let want_tokens = rows_remaining
                    .saturating_mul(num_file_cols)
                    .saturating_add(64)
                    .max(scanner.tok_len - scanner.tok_cur);
                scanner.refill_tokens(&mut self.tokens, window, config, want_tokens, tier)?;
                scan_c = scan_c.saturating_sub(shifted);
                continue;
            }

            // Reached end of window (`scanner.scan_pos == window_len`).
            if !self.row_starts.is_empty() {
                return Ok(TileFrameOutcome::Ready { has_irregular_cols });
            }

            if !IS_COPY {
                if let Some(bad_off) = scanner.first_malformed_quote {
                    if bad_off >= scanner.row_start {
                        return Err(quote_mode_error(config.has_quotes, window_base + bad_off));
                    }
                }
            }

            if window_is_eof {
                if config.has_quotes && scanner.in_quote {
                    return Ok(TileFrameOutcome::EofUnterminatedQuote);
                }
                if scanner.row_start < window_len {
                    let row_tok_start = scanner.tok_cur;
                    let col_count = (scanner.tok_len - row_tok_start) + 1;
                    if IS_COPY {
                        if col_count == 1
                            && scanner.row_start + 1 == window_len
                            && window[scanner.row_start] == b'\r'
                        {
                            scanner.row_start = window_len;
                            scanner.tok_cur = scanner.tok_len;
                            return Ok(TileFrameOutcome::Ready { has_irregular_cols });
                        }
                        if col_count > num_file_cols && has_omitted_cols {
                            return Err(CsvError::fallback(
                                "extra trailing CSV fields with omitted target columns",
                            ));
                        }
                        if col_count != num_file_cols {
                            has_irregular_cols = true;
                        }
                        self.row_col_counts.push(col_count as u32)?;
                    } else if col_count != num_file_cols {
                        return Err(CsvError::syntax(format!(
                            "CSV row at EOF has {col_count} columns, expected {num_file_cols} [byteOffset={}]",
                            window_base + scanner.row_start
                        )));
                    }
                    // Final line without trailing `\n`: synthesize an implicit NL token at `window_len`.
                    if scanner.tok_len >= self.tokens.len() {
                        self.tokens.push(0)?;
                    }
                    self.tokens[scanner.tok_len] = (window_len as u32) | NL_BIT;
                    scanner.tok_len += 1;
                    self.row_starts.push(scanner.row_start as u32)?;
                    self.row_tok_starts.push(row_tok_start as u32)?;
                    scanner.row_start = window_len;
                    scanner.tok_cur = scanner.tok_len;
                }
            }
            return Ok(TileFrameOutcome::Ready { has_irregular_cols });
        }
    }

    fn finish_window(
        &mut self,
        cursor: &mut usize,
        window_base: usize,
        row_start: usize,
        row_count: usize,
    ) {
        // Convert any spilled VARCHAR/SYMBOL arena offsets to stable absolute pointers now that
        // `self.unescape_arena` will no longer reallocate for this batch.
        if self.has_spilled_varchar {
            let arena_base = self.unescape_arena.as_ptr() as u64;
            for (col, spec) in self.columns.iter_mut().zip(self.specs.iter()) {
                if matches!(
                    spec.col_type.tag(),
                    ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice | ColumnTypeTag::Symbol
                ) {
                    fixup_spilled_varchar_slices(&mut col.aux_vec, arena_base);
                }
            }
        }
        *cursor = window_base + row_start;
        self.row_count = row_count;
    }

    /// Parses up to `max_rows` complete rows from `input[*cursor..end]` into
    /// this batch's columnar buffers, advancing `*cursor` past the last parsed
    /// row.
    ///
    /// When `is_eof` is true, a trailing line without `\n` is treated as a
    /// complete final row; otherwise parsing stops at the last complete `\n`
    /// within `end`.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn parse_batch(
        &mut self,
        input: &[u8],
        cursor: &mut usize,
        end: usize,
        is_eof: bool,
        delimiter: u8,
        has_quotes: bool,
        num_file_cols: usize,
        max_rows: usize,
        tier: Tier,
    ) -> CsvResult<usize> {
        self.parse_batch_with_quote_check(
            input,
            cursor,
            end,
            is_eof,
            delimiter,
            has_quotes,
            false,
            num_file_cols,
            max_rows,
            tier,
        )
    }

    /// Like [`Self::parse_batch`], with explicit control over whether unquoted mode
    /// (`!has_quotes`) flags unexpected RFC-4180 quoted fields (pass
    /// [`SniffedSchema::detect_unexpected_quotes`](super::sniffer::SniffedSchema::detect_unexpected_quotes)).
    #[allow(clippy::too_many_arguments)]
    pub fn parse_batch_with_quote_check(
        &mut self,
        input: &[u8],
        cursor: &mut usize,
        end: usize,
        is_eof: bool,
        delimiter: u8,
        has_quotes: bool,
        detect_unexpected_quotes: bool,
        num_file_cols: usize,
        max_rows: usize,
        tier: Tier,
    ) -> CsvResult<usize> {
        self.parse_batch_with_window_limit_and_quote_check(
            input,
            cursor,
            end,
            is_eof,
            delimiter,
            has_quotes,
            detect_unexpected_quotes,
            num_file_cols,
            max_rows,
            tier,
            MAX_WINDOW_BYTES,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn parse_batch_with_window_limit(
        &mut self,
        input: &[u8],
        cursor: &mut usize,
        end: usize,
        is_eof: bool,
        delimiter: u8,
        has_quotes: bool,
        num_file_cols: usize,
        max_rows: usize,
        tier: Tier,
        max_window_bytes: usize,
    ) -> CsvResult<usize> {
        self.parse_batch_with_window_limit_and_quote_check(
            input,
            cursor,
            end,
            is_eof,
            delimiter,
            has_quotes,
            false,
            num_file_cols,
            max_rows,
            tier,
            max_window_bytes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn parse_batch_with_window_limit_and_quote_check(
        &mut self,
        input: &[u8],
        cursor: &mut usize,
        end: usize,
        is_eof: bool,
        delimiter: u8,
        has_quotes: bool,
        detect_unexpected_quotes: bool,
        num_file_cols: usize,
        max_rows: usize,
        tier: Tier,
        max_window_bytes: usize,
    ) -> CsvResult<usize> {
        let end = end.min(input.len());
        if num_file_cols == 0 {
            return Err(CsvError::invalid_config(
                "CSV file column count must be > 0",
            ));
        }
        if *cursor >= end || max_rows == 0 {
            self.validate_and_prepare(num_file_cols, 0)?;
            return Ok(0);
        }
        self.validate_and_prepare(num_file_cols, max_rows)?;

        let window_base = *cursor;
        let window_end =
            end.min(window_base.saturating_add(max_window_bytes.min(MAX_WINDOW_BYTES)));
        let window_is_eof = is_eof && window_end == end;
        let config = ScanConfig {
            delimiter,
            has_quotes,
            detect_unexpected_quotes: !has_quotes && detect_unexpected_quotes,
            is_window_eof: window_is_eof,
        };
        let window = &input[window_base..window_end];
        let window_len = window.len();

        let mut scanner = WindowScanner::new();
        let mut total_rows = 0usize;

        while total_rows < max_rows {
            let rows_remaining = max_rows - total_rows;
            let tile_want = rows_remaining.min(TILE_ROWS);
            match self.frame_tile::<false>(
                window,
                window_base,
                window_is_eof,
                config,
                num_file_cols,
                tile_want,
                rows_remaining,
                false,
                tier,
                &mut scanner,
            )? {
                TileFrameOutcome::EofUnterminatedQuote => {
                    return Err(CsvError::syntax(format!(
                        "unterminated quoted field at EOF [byteOffset={}]",
                        window_base + scanner.row_start
                    )));
                }
                TileFrameOutcome::Ready { .. } => {}
            }

            let tile_n = self.row_starts.len();
            if tile_n == 0 {
                break;
            }

            // Sweep ONLY projected columns in column-major order across this L2-hot tile.
            for proj_idx in 0..self.specs.len() {
                let spec = self.specs[proj_idx];
                self.parse_column_tile::<false>(
                    window,
                    proj_idx,
                    spec,
                    TS_FMT_ISO_FLEXIBLE,
                    num_file_cols,
                    tile_n,
                    scanner.had_quotes,
                    scanner.is_ascii,
                    tier,
                )?;
            }

            total_rows += tile_n;

            if scanner.row_start >= window_len && scanner.scan_pos >= window_len {
                break;
            }
            if !window_is_eof
                && scanner.scan_pos >= window_len
                && scanner.tok_cur >= scanner.tok_len
            {
                // Stop before an incomplete trailing line in a non-EOF chunk.
                break;
            }
        }

        if total_rows == 0 && scanner.row_start == 0 && window_end < end {
            return Err(CsvError::syntax(format!(
                "CSV record exceeds maximum supported length of {max_window_bytes} bytes [byteOffset={window_base}]"
            )));
        }

        self.finish_window(cursor, window_base, scanner.row_start, total_rows);
        Ok(total_rows)
    }

    /// Parses up to `max_rows` valid rows from `input[*cursor..end]` using
    /// QuestDB `COPY` semantics (`ON ERROR ABORT` or `ON ERROR SKIP_ROW`,
    /// `SYMBOL` decoding, empty quoted strings as NULL, strict timestamp format
    /// modes, and designated timestamp bounds validation).
    ///
    /// On clean tiles (no parse/bounds errors), this executes the exact same
    /// tight column-major SIMD loops as [`Self::parse_batch`] with zero extra
    /// per-row overhead. Only tiles containing a failing row take the cold
    /// row-by-row recovery path.
    #[allow(clippy::too_many_arguments)]
    pub fn parse_batch_copy(
        &mut self,
        input: &[u8],
        cursor: &mut usize,
        end: usize,
        is_eof: bool,
        delimiter: u8,
        has_quotes: bool,
        num_file_cols: usize,
        max_rows: usize,
        opts: CsvCopyOptions<'_>,
        tier: Tier,
    ) -> Result<CopyBatchOutcome, CopyBatchError> {
        let end = end.min(input.len());
        if *cursor >= end || max_rows == 0 {
            self.validate_and_prepare(num_file_cols, 0)?;
            return Ok(CopyBatchOutcome::default());
        }
        self.validate_and_prepare(num_file_cols, max_rows)?;

        let window_base = *cursor;
        let window_end = end.min(window_base.saturating_add(MAX_WINDOW_BYTES));
        let window_is_eof = is_eof && window_end == end;
        let config = ScanConfig {
            delimiter,
            has_quotes,
            detect_unexpected_quotes: false,
            is_window_eof: window_is_eof,
        };
        let mut outcome = CopyBatchOutcome::default();
        let max_seen_rows = max_rows.saturating_mul(16).max(4096);
        let window = &input[window_base..window_end];
        let window_len = window.len();
        let num_proj = self.specs.len();

        let mut scanner = WindowScanner::new();
        let mut cur_line = opts.start_line_num;

        while outcome.rows_valid < max_rows && outcome.rows_seen < max_seen_rows {
            let rows_remaining =
                (max_rows - outcome.rows_valid).min(max_seen_rows - outcome.rows_seen);
            let tile_want = rows_remaining.min(TILE_ROWS);
            let tile_start_line = cur_line;

            let tile_has_irregular_cols = match self.frame_tile::<true>(
                window,
                window_base,
                window_is_eof,
                config,
                num_file_cols,
                tile_want,
                rows_remaining,
                opts.has_omitted_cols,
                tier,
                &mut scanner,
            )? {
                TileFrameOutcome::EofUnterminatedQuote => {
                    let abs_off = window_base + scanner.row_start;
                    if !opts.skip_bad_rows {
                        return Err(CopyBatchError {
                            is_oom: false,
                            is_fallback: false,
                            is_ts_error: false,
                            is_ts_oob: false,
                            line_num: cur_line,
                            byte_offset: abs_off,
                            file_col_idx: 0,
                            next_line_num: cur_line,
                            message: format!(
                                "unterminated quoted field at EOF [byteOffset={abs_off}]"
                            ),
                        });
                    }
                    outcome.col_errors += 1;
                    outcome.rows_seen += 1;
                    scanner.row_start = window_len;
                    scanner.tok_cur = scanner.tok_len;
                    break;
                }
                TileFrameOutcome::Ready { has_irregular_cols } => has_irregular_cols,
            };

            let tile_n = self.row_starts.len();
            if tile_n == 0 {
                if scanner.scan_pos >= window_len {
                    break;
                }
                continue;
            }

            // Snapshot column buffer lengths so a bad row can rewind cleanly.
            for c in 0..num_proj {
                self.saved_data_lens[c] = self.columns[c].data_vec.len();
                self.saved_aux_lens[c] = self.columns[c].aux_vec.len();
            }
            let saved_arena_len = self.unescape_arena.len();
            let saved_spilled = self.has_spilled_varchar;

            // Fast path: parse entire tile column-major with zero error-tracking overhead
            // whenever all rows in the tile have exact expected column count.
            let mut tile_failed = tile_has_irregular_cols;
            if !tile_failed {
                if let Some(ts_proj) = opts.designated_ts_proj_idx {
                    let spec = self.specs[ts_proj];
                    let ts_mode = opts
                        .col_ts_modes
                        .get(ts_proj)
                        .copied()
                        .unwrap_or(TS_FMT_ISO_FLEXIBLE);
                    match self.parse_column_tile::<true>(
                        window,
                        ts_proj,
                        spec,
                        ts_mode,
                        num_file_cols,
                        tile_n,
                        scanner.had_quotes,
                        scanner.is_ascii,
                        tier,
                    ) {
                        Ok(()) => {
                            let ts_col = &self.columns[ts_proj].data_vec;
                            let start_byte = self.saved_data_lens[ts_proj];
                            let ptr = ts_col.as_ptr();
                            for r in 0..tile_n {
                                // SAFETY: `start_byte + (r + 1) * 8 <= ts_col.len()`.
                                let ts = unsafe {
                                    ptr.add(start_byte + r * 8).cast::<i64>().read_unaligned()
                                };
                                if !is_valid_designated_ts(ts, opts.designated_ts_is_nano) {
                                    tile_failed = true;
                                    break;
                                }
                            }
                        }
                        Err(e) if e.is_oom || e.is_fallback => return Err(e.into()),
                        Err(_) => {
                            tile_failed = true;
                        }
                    }
                }
            }

            if !tile_failed {
                for proj_idx in 0..num_proj {
                    if opts.designated_ts_proj_idx == Some(proj_idx) {
                        continue;
                    }
                    let spec = self.specs[proj_idx];
                    let ts_mode = opts
                        .col_ts_modes
                        .get(proj_idx)
                        .copied()
                        .unwrap_or(TS_FMT_ISO_FLEXIBLE);
                    match self.parse_column_tile::<true>(
                        window,
                        proj_idx,
                        spec,
                        ts_mode,
                        num_file_cols,
                        tile_n,
                        scanner.had_quotes,
                        scanner.is_ascii,
                        tier,
                    ) {
                        Ok(()) => {}
                        Err(e) if e.is_oom || e.is_fallback => return Err(e.into()),
                        Err(_) => {
                            tile_failed = true;
                            break;
                        }
                    }
                }
            }

            if !tile_failed {
                outcome.rows_valid += tile_n;
                outcome.rows_seen += tile_n;
                cur_line += tile_n as u64;
            } else {
                for c in 0..num_proj {
                    self.columns[c].data_vec.truncate(self.saved_data_lens[c]);
                    self.columns[c].aux_vec.truncate(self.saved_aux_lens[c]);
                }
                self.unescape_arena.truncate(saved_arena_len);
                self.has_spilled_varchar = saved_spilled;

                if let Err(mut err) = self.recover_tile_copy(
                    window,
                    window_base,
                    tile_n,
                    scanner.had_quotes,
                    scanner.is_ascii,
                    opts,
                    tile_start_line,
                    &mut outcome,
                ) {
                    if !err.is_oom && !err.is_fallback && !err.is_ts_error {
                        *cursor = window_base + scanner.row_start;
                        err.next_line_num = tile_start_line + tile_n as u64;
                    }
                    return Err(err);
                }
                cur_line += tile_n as u64;
            }

            if scanner.row_start >= window_len && scanner.scan_pos >= window_len {
                break;
            }
            if !window_is_eof
                && scanner.scan_pos >= window_len
                && scanner.tok_cur >= scanner.tok_len
            {
                break;
            }
        }

        if outcome.rows_valid == 0
            && outcome.rows_seen == 0
            && scanner.row_start == 0
            && window_end < end
        {
            return Err(CopyBatchError::from_csv_err(
                CsvError::syntax(format!(
                    "CSV record exceeds maximum supported length of {MAX_WINDOW_BYTES} bytes [byteOffset={window_base}]"
                )),
                cur_line,
                window_base,
                0,
            ));
        }

        self.finish_window(cursor, window_base, scanner.row_start, outcome.rows_valid);
        Ok(outcome)
    }

    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn recover_tile_copy(
        &mut self,
        window: &[u8],
        window_base: usize,
        tile_n: usize,
        had_quotes: bool,
        block_is_ascii: bool,
        opts: CsvCopyOptions<'_>,
        tile_start_line: u64,
        outcome: &mut CopyBatchOutcome,
    ) -> Result<(), CopyBatchError> {
        let num_proj = self.specs.len();

        // In ABORT mode, validate designated timestamps across the tile first so timestamp
        // parse/bounds errors report PHASE_INDEXING before non-timestamp column errors,
        // matching legacy ParallelCsvFileImporter phase ordering.
        if !opts.skip_bad_rows {
            if let Some(ts_proj) = opts.designated_ts_proj_idx {
                let ts_spec = self.specs[ts_proj];
                let ts_mode = opts
                    .col_ts_modes
                    .get(ts_proj)
                    .copied()
                    .unwrap_or(TS_FMT_ISO_FLEXIBLE);
                for r in 0..tile_n {
                    let row_start_rel = self.row_starts[r];
                    let row_cols = self.row_col_counts[r] as usize;
                    let raw: &[u8] = if ts_spec.file_col_idx >= row_cols {
                        &[]
                    } else {
                        let is_last = ts_spec.file_col_idx + 1 == row_cols;
                        let (s, e) = field_bounds(
                            window,
                            self.tokens.as_slice(),
                            row_start_rel,
                            self.row_tok_starts[r],
                            ts_spec.file_col_idx,
                            is_last,
                        );
                        &window[s..e]
                    };
                    let field = if had_quotes {
                        match unquote_into_scratch(raw, &mut self.field_scratch) {
                            Ok(f) => f,
                            Err(err) => {
                                return Err(CopyBatchError {
                                    is_oom: err.is_oom,
                                    is_fallback: err.is_fallback,
                                    is_ts_error: true,
                                    is_ts_oob: false,
                                    line_num: tile_start_line + r as u64,
                                    byte_offset: window_base + row_start_rel as usize,
                                    file_col_idx: ts_spec.file_col_idx,
                                    next_line_num: tile_start_line + tile_n as u64,
                                    message: err.message,
                                });
                            }
                        }
                    } else {
                        raw
                    };
                    let parsed = if opts.designated_ts_is_nano {
                        parse_timestamp_ns_copy(field, ts_mode)
                    } else {
                        parse_timestamp_us_copy(field, ts_mode)
                    };
                    match parsed {
                        Ok(ts) if ts == i64::MIN => {
                            return Err(CopyBatchError {
                                is_oom: false,
                                is_fallback: false,
                                is_ts_error: true,
                                is_ts_oob: false,
                                line_num: tile_start_line + r as u64,
                                byte_offset: window_base + row_start_rel as usize,
                                file_col_idx: ts_spec.file_col_idx,
                                next_line_num: tile_start_line + tile_n as u64,
                                message: "null designated timestamp".to_string(),
                            });
                        }
                        Ok(ts) if !is_valid_designated_ts(ts, opts.designated_ts_is_nano) => {
                            return Err(CopyBatchError {
                                is_oom: false,
                                is_fallback: false,
                                is_ts_error: true,
                                is_ts_oob: true,
                                line_num: tile_start_line + r as u64,
                                byte_offset: window_base + row_start_rel as usize,
                                file_col_idx: ts_spec.file_col_idx,
                                next_line_num: tile_start_line + tile_n as u64,
                                message: "designated timestamp out of bounds".to_string(),
                            });
                        }
                        Ok(_) => {}
                        Err(err) => {
                            return Err(CopyBatchError {
                                is_oom: err.is_oom,
                                is_fallback: err.is_fallback,
                                is_ts_error: true,
                                is_ts_oob: false,
                                line_num: tile_start_line + r as u64,
                                byte_offset: window_base + row_start_rel as usize,
                                file_col_idx: ts_spec.file_col_idx,
                                next_line_num: tile_start_line + tile_n as u64,
                                message: err.message,
                            });
                        }
                    }
                }
            }
        }

        // Row-by-row recovery for SKIP_ROW, irregular column counts, or locating the exact
        // non-timestamp failure in ABORT.
        for r in 0..tile_n {
            for c in 0..num_proj {
                self.row_saved_data[c] = self.columns[c].data_vec.len();
                self.row_saved_aux[c] = self.columns[c].aux_vec.len();
            }
            let row_saved_arena = self.unescape_arena.len();
            let row_saved_spilled = self.has_spilled_varchar;
            let row_start_rel = self.row_starts[r];
            let row_tok_start = self.row_tok_starts[r];
            let row_cols = self.row_col_counts[r] as usize;

            // Validate designated timestamp first in SKIP_ROW mode.
            if let Some(ts_proj) = opts.designated_ts_proj_idx {
                let ts_spec = self.specs[ts_proj];
                let ts_mode = opts
                    .col_ts_modes
                    .get(ts_proj)
                    .copied()
                    .unwrap_or(TS_FMT_ISO_FLEXIBLE);
                let res = self.parse_single_cell_copy(
                    window,
                    ts_proj,
                    ts_spec,
                    ts_mode,
                    row_cols,
                    row_start_rel,
                    row_tok_start,
                    had_quotes,
                    block_is_ascii,
                );
                let ts_ok = match res {
                    Ok(()) => {
                        let start_byte = self.row_saved_data[ts_proj];
                        let ts = unsafe {
                            self.columns[ts_proj]
                                .data_vec
                                .as_ptr()
                                .add(start_byte)
                                .cast::<i64>()
                                .read_unaligned()
                        };
                        is_valid_designated_ts(ts, opts.designated_ts_is_nano)
                    }
                    Err(e) if e.is_oom || e.is_fallback => return Err(e.into()),
                    Err(_) => false,
                };
                if !ts_ok {
                    self.columns[ts_proj]
                        .data_vec
                        .truncate(self.row_saved_data[ts_proj]);
                    self.columns[ts_proj]
                        .aux_vec
                        .truncate(self.row_saved_aux[ts_proj]);
                    outcome.ts_errors += 1;
                    outcome.rows_seen += 1;
                    continue;
                }
            }

            let mut row_failed = false;
            for proj_idx in 0..num_proj {
                if opts.designated_ts_proj_idx == Some(proj_idx) {
                    continue;
                }
                let spec = self.specs[proj_idx];
                let ts_mode = opts
                    .col_ts_modes
                    .get(proj_idx)
                    .copied()
                    .unwrap_or(TS_FMT_ISO_FLEXIBLE);
                match self.parse_single_cell_copy(
                    window,
                    proj_idx,
                    spec,
                    ts_mode,
                    row_cols,
                    row_start_rel,
                    row_tok_start,
                    had_quotes,
                    block_is_ascii,
                ) {
                    Ok(()) => {}
                    Err(err) => {
                        if err.is_oom || err.is_fallback || !opts.skip_bad_rows {
                            return Err(CopyBatchError {
                                is_oom: err.is_oom,
                                is_fallback: err.is_fallback,
                                is_ts_error: false,
                                is_ts_oob: false,
                                line_num: tile_start_line + r as u64,
                                byte_offset: window_base + row_start_rel as usize,
                                file_col_idx: spec.file_col_idx,
                                next_line_num: tile_start_line + tile_n as u64,
                                message: err.message,
                            });
                        }
                        row_failed = true;
                        break;
                    }
                }
            }

            if row_failed {
                for c in 0..num_proj {
                    self.columns[c].data_vec.truncate(self.row_saved_data[c]);
                    self.columns[c].aux_vec.truncate(self.row_saved_aux[c]);
                }
                self.unescape_arena.truncate(row_saved_arena);
                self.has_spilled_varchar = row_saved_spilled;
                outcome.col_errors += 1;
                outcome.rows_seen += 1;
            } else {
                outcome.rows_valid += 1;
                outcome.rows_seen += 1;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn parse_single_cell_copy(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        spec: CsvColumnSpec,
        ts_mode: u8,
        row_cols: usize,
        row_start_rel: u32,
        row_tok_start: u32,
        had_quotes: bool,
        block_is_ascii: bool,
    ) -> CsvResult<()> {
        let file_col = spec.file_col_idx;
        let raw: &[u8] = if file_col >= row_cols {
            &[]
        } else {
            let is_last_col = file_col + 1 == row_cols;
            let (s, e) = field_bounds(
                window,
                self.tokens.as_slice(),
                row_start_rel,
                row_tok_start,
                file_col,
                is_last_col,
            );
            // SAFETY: `s <= e <= window.len()`.
            unsafe { window.get_unchecked(s..e) }
        };
        let tag = spec.col_type.tag();
        let is_ts_ns = spec.col_type.has_flag(QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG);

        match tag {
            ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice => {
                self.append_varchar_cell_copy(proj_idx, raw, had_quotes, block_is_ascii, false)
            }
            ColumnTypeTag::Symbol => {
                self.append_varchar_cell_copy(proj_idx, raw, had_quotes, block_is_ascii, true)
            }
            ColumnTypeTag::String => {
                self.append_string_cell_copy(proj_idx, raw, had_quotes, block_is_ascii)
            }
            _ => {
                let field = if had_quotes {
                    unquote_into_scratch(raw, &mut self.field_scratch)?
                } else {
                    raw
                };
                let col = &mut self.columns[proj_idx];
                match tag {
                    ColumnTypeTag::Long => {
                        let v = parse_i64_copy(field)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Int => {
                        let v = parse_i32_copy(field)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Short => {
                        let v = parse_i16_copy(field)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Byte => {
                        let v = parse_i8_copy(field)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Double => {
                        let v = parse_f64_copy(field)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Float => {
                        let v = parse_f32_copy(field)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Boolean => {
                        let v = parse_bool_copy(field)?;
                        col.data_vec.extend_from_slice(&[v])?;
                    }
                    ColumnTypeTag::Date => {
                        let v = parse_date_copy(field, ts_mode)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Timestamp => {
                        let v = if is_ts_ns {
                            parse_timestamp_ns_copy(field, ts_mode)?
                        } else {
                            parse_timestamp_us_copy(field, ts_mode)?
                        };
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Uuid => {
                        let v = parse_uuid_copy(field)?;
                        col.data_vec.extend_from_slice(&v[0].to_ne_bytes())?;
                        col.data_vec.extend_from_slice(&v[1].to_ne_bytes())?;
                    }
                    ColumnTypeTag::IPv4 => {
                        let v = parse_ipv4_copy(field)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    ColumnTypeTag::Char => {
                        let v = parse_char_copy(field)?;
                        col.data_vec.extend_from_slice(&v.to_ne_bytes())?;
                    }
                    _ => {
                        return Err(CsvError::invalid_config(format!(
                            "unsupported CSV column type: {}",
                            tag.name()
                        )));
                    }
                }
                Ok(())
            }
        }
    }

    fn append_varchar_cell_copy(
        &mut self,
        proj_idx: usize,
        raw: &[u8],
        had_quotes: bool,
        block_is_ascii: bool,
        validate_utf8: bool,
    ) -> CsvResult<()> {
        let entry = encode_varchar_quoted_cell(
            raw,
            had_quotes,
            block_is_ascii,
            true,
            validate_utf8,
            &mut self.unescape_arena,
            &mut self.has_spilled_varchar,
        )?;
        let col = &mut self.columns[proj_idx];
        let old_len = col.aux_vec.len();
        col.aux_vec.reserve(16)?;
        // SAFETY: reserved 16 bytes.
        unsafe {
            col.aux_vec
                .as_mut_ptr()
                .add(old_len)
                .cast::<[u64; 2]>()
                .write_unaligned(entry);
            col.aux_vec.set_len(old_len + 16);
        }
        Ok(())
    }

    fn append_string_cell_copy(
        &mut self,
        proj_idx: usize,
        raw: &[u8],
        had_quotes: bool,
        block_is_ascii: bool,
    ) -> CsvResult<()> {
        write_string_cell(
            &mut self.columns[proj_idx],
            raw,
            had_quotes,
            block_is_ascii,
            true,
            &mut self.field_scratch,
            Tier::detect(),
        )
    }

    /// Parses one projected column across all `tile_n` rows of the current tile
    /// in either `read_csv` (`IS_COPY = false`) or `COPY` (`IS_COPY = true`) mode.
    #[allow(clippy::too_many_arguments)]
    fn parse_column_tile<const IS_COPY: bool>(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        spec: CsvColumnSpec,
        ts_mode: u8,
        num_file_cols: usize,
        tile_n: usize,
        had_quotes: bool,
        block_is_ascii: bool,
        tier: Tier,
    ) -> CsvResult<()> {
        let file_col = spec.file_col_idx;
        let is_last_col = file_col + 1 == num_file_cols;
        let tag = spec.col_type.tag();
        let is_ts_ns = spec.col_type.has_flag(QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG);

        match tag {
            ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice => self.parse_varchar_tile_impl(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                block_is_ascii,
                IS_COPY,
                false,
            ),
            ColumnTypeTag::Symbol if IS_COPY => self.parse_varchar_tile_impl(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                block_is_ascii,
                true,
                true,
            ),
            ColumnTypeTag::String => self.parse_string_tile_impl(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                block_is_ascii,
                IS_COPY,
                tier,
            ),
            ColumnTypeTag::Long => self.parse_fixed_tile::<i64, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                if IS_COPY { parse_i64_copy } else { parse_i64 },
            ),
            ColumnTypeTag::Int => self.parse_fixed_tile::<i32, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                if IS_COPY { parse_i32_copy } else { parse_i32 },
            ),
            ColumnTypeTag::Short => self.parse_fixed_tile::<i16, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                if IS_COPY { parse_i16_copy } else { parse_i16 },
            ),
            ColumnTypeTag::Byte => self.parse_fixed_tile::<i8, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                if IS_COPY { parse_i8_copy } else { parse_i8 },
            ),
            ColumnTypeTag::Double => self.parse_fixed_tile::<f64, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_f64_copy,
            ),
            ColumnTypeTag::Float => self.parse_fixed_tile::<f32, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_f32_copy,
            ),
            ColumnTypeTag::Boolean => self.parse_fixed_tile::<u8, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                if IS_COPY { parse_bool_copy } else { parse_bool },
            ),
            ColumnTypeTag::Date => {
                if IS_COPY {
                    self.parse_fixed_tile::<i64, _>(
                        window,
                        proj_idx,
                        file_col,
                        is_last_col,
                        tile_n,
                        had_quotes,
                        |s| parse_date_copy(s, ts_mode),
                    )
                } else {
                    self.parse_fixed_tile::<i64, _>(
                        window,
                        proj_idx,
                        file_col,
                        is_last_col,
                        tile_n,
                        had_quotes,
                        parse_date,
                    )
                }
            }
            ColumnTypeTag::Timestamp => match (IS_COPY, is_ts_ns) {
                (true, true) => self.parse_fixed_tile::<i64, _>(
                    window,
                    proj_idx,
                    file_col,
                    is_last_col,
                    tile_n,
                    had_quotes,
                    |s| parse_timestamp_ns_copy(s, ts_mode),
                ),
                (true, false) => self.parse_fixed_tile::<i64, _>(
                    window,
                    proj_idx,
                    file_col,
                    is_last_col,
                    tile_n,
                    had_quotes,
                    |s| parse_timestamp_us_copy(s, ts_mode),
                ),
                (false, true) => self.parse_fixed_tile::<i64, _>(
                    window,
                    proj_idx,
                    file_col,
                    is_last_col,
                    tile_n,
                    had_quotes,
                    parse_timestamp_ns,
                ),
                (false, false) => self.parse_fixed_tile::<i64, _>(
                    window,
                    proj_idx,
                    file_col,
                    is_last_col,
                    tile_n,
                    had_quotes,
                    parse_timestamp_us,
                ),
            },
            ColumnTypeTag::Uuid => self.parse_fixed_tile::<[i64; 2], _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                if IS_COPY { parse_uuid_copy } else { parse_uuid },
            ),
            ColumnTypeTag::IPv4 => self.parse_fixed_tile::<i32, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                if IS_COPY { parse_ipv4_copy } else { parse_ipv4 },
            ),
            ColumnTypeTag::Char => self.parse_fixed_tile::<u16, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                if IS_COPY { parse_char_copy } else { parse_char },
            ),
            _ => Err(CsvError::invalid_config(format!(
                "unsupported CSV column type: {}",
                tag.name()
            ))),
        }
    }

    /// Monomorphic tight loop writing fixed-size values directly into `data_vec`.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn parse_fixed_tile<T: Copy, F>(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        file_col: usize,
        is_last_col: bool,
        tile_n: usize,
        had_quotes: bool,
        parse_fn: F,
    ) -> CsvResult<()>
    where
        F: Fn(&[u8]) -> CsvResult<T>,
    {
        let elem_size = size_of::<T>();
        let col = &mut self.columns[proj_idx];
        let old_len = col.data_vec.len();
        let add_bytes = tile_n * elem_size;
        col.data_vec.reserve(add_bytes)?;
        // SAFETY: `reserve(add_bytes)` guaranteed space for `tile_n` writes of `T`.
        let out_ptr = unsafe { col.data_vec.as_mut_ptr().add(old_len) as *mut T };
        let tokens = self.tokens.as_slice();
        let row_starts = self.row_starts.as_slice();
        let row_toks = self.row_tok_starts.as_slice();

        if !had_quotes {
            for r in 0..tile_n {
                // SAFETY: `r < tile_n == row_starts.len() == row_toks.len()`.
                let (s, e) = field_bounds(
                    window,
                    tokens,
                    unsafe { *row_starts.get_unchecked(r) },
                    unsafe { *row_toks.get_unchecked(r) },
                    file_col,
                    is_last_col,
                );
                // SAFETY: `s <= e <= window.len()`.
                let raw = unsafe { window.get_unchecked(s..e) };
                let val = parse_fn(raw)?;
                // SAFETY: `r < tile_n` and buffer has capacity for `tile_n` elements.
                unsafe { out_ptr.add(r).write_unaligned(val) };
            }
        } else {
            let scratch = &mut self.field_scratch;
            for r in 0..tile_n {
                let (s, e) = field_bounds(
                    window,
                    tokens,
                    // SAFETY: `r < tile_n`.
                    unsafe { *row_starts.get_unchecked(r) },
                    unsafe { *row_toks.get_unchecked(r) },
                    file_col,
                    is_last_col,
                );
                // SAFETY: `s <= e <= window.len()`.
                let raw = unsafe { window.get_unchecked(s..e) };
                let field = unquote_into_scratch(raw, scratch)?;
                let val = parse_fn(field)?;
                // SAFETY: `r < tile_n`.
                unsafe { out_ptr.add(r).write_unaligned(val) };
            }
        }

        // SAFETY: all `tile_n` elements were written.
        unsafe { col.data_vec.set_len(old_len + add_bytes) };
        Ok(())
    }

    /// Parses a `VARCHAR` or `SYMBOL` column into zero-copy `LAYOUT_VARCHAR_SLICE` entries.
    #[allow(clippy::too_many_arguments)]
    fn parse_varchar_tile_impl(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        file_col: usize,
        is_last_col: bool,
        tile_n: usize,
        had_quotes: bool,
        block_is_ascii: bool,
        empty_quoted_as_null: bool,
        validate_utf8: bool,
    ) -> CsvResult<()> {
        let col = &mut self.columns[proj_idx];
        let old_len = col.aux_vec.len();
        let add_bytes = tile_n * 16;
        col.aux_vec.reserve(add_bytes)?;
        // SAFETY: `reserve(add_bytes)` ensures room for `tile_n` 16-byte `[u64; 2]` entries.
        let out_ptr = unsafe { col.aux_vec.as_mut_ptr().add(old_len) as *mut [u64; 2] };
        let tokens = self.tokens.as_slice();
        let row_starts = self.row_starts.as_slice();
        let row_toks = self.row_tok_starts.as_slice();
        let win_ptr = window.as_ptr();

        if !had_quotes {
            if block_is_ascii {
                // Ultra-fast zero-copy, zero-re-read ASCII path!
                for r in 0..tile_n {
                    let (s, e) = field_bounds(
                        window,
                        tokens,
                        // SAFETY: `r < tile_n`.
                        unsafe { *row_starts.get_unchecked(r) },
                        unsafe { *row_toks.get_unchecked(r) },
                        file_col,
                        is_last_col,
                    );
                    let len = e - s;
                    let entry = if len == 0 {
                        [SLICE_NULL_HEADER, 0]
                    } else {
                        if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                            return Err(varchar_too_long(len));
                        }
                        let header = ((len as u64) << HEADER_FLAGS_WIDTH)
                            | HEADER_FLAG_INLINED
                            | HEADER_FLAG_ASCII;
                        // SAFETY: `s <= window.len()`.
                        let ptr = unsafe { win_ptr.add(s) } as u64;
                        [header, ptr]
                    };
                    // SAFETY: `r < tile_n`.
                    unsafe { out_ptr.add(r).write_unaligned(entry) };
                }
            } else {
                for r in 0..tile_n {
                    let (s, e) = field_bounds(
                        window,
                        tokens,
                        // SAFETY: `r < tile_n`.
                        unsafe { *row_starts.get_unchecked(r) },
                        unsafe { *row_toks.get_unchecked(r) },
                        file_col,
                        is_last_col,
                    );
                    let len = e - s;
                    let entry = if len == 0 {
                        [SLICE_NULL_HEADER, 0]
                    } else {
                        if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                            return Err(varchar_too_long(len));
                        }
                        // SAFETY: `s <= e <= window.len()`.
                        let slice = unsafe { window.get_unchecked(s..e) };
                        let is_ascii = is_ascii_bytes_inline(slice);
                        if validate_utf8 && !is_ascii && std::str::from_utf8(slice).is_err() {
                            return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
                        }
                        let flags =
                            HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
                        let header = ((len as u64) << HEADER_FLAGS_WIDTH) | flags;
                        [header, slice.as_ptr() as u64]
                    };
                    // SAFETY: `r < tile_n`.
                    unsafe { out_ptr.add(r).write_unaligned(entry) };
                }
            }
        } else {
            let arena = &mut self.unescape_arena;
            let mut spilled = self.has_spilled_varchar;
            for r in 0..tile_n {
                let (s, e) = field_bounds(
                    window,
                    tokens,
                    // SAFETY: `r < tile_n`.
                    unsafe { *row_starts.get_unchecked(r) },
                    unsafe { *row_toks.get_unchecked(r) },
                    file_col,
                    is_last_col,
                );
                // SAFETY: `s <= e <= window.len()`.
                let raw = unsafe { window.get_unchecked(s..e) };
                let entry = encode_varchar_quoted_cell(
                    raw,
                    true,
                    block_is_ascii,
                    empty_quoted_as_null,
                    validate_utf8,
                    arena,
                    &mut spilled,
                )?;
                // SAFETY: `r < tile_n`.
                unsafe { out_ptr.add(r).write_unaligned(entry) };
            }
            self.has_spilled_varchar = spilled;
        }

        // SAFETY: all `tile_n` 16-byte entries were written.
        unsafe { col.aux_vec.set_len(old_len + add_bytes) };
        Ok(())
    }

    /// Parses a `STRING` column into QuestDB UTF-16 (`LAYOUT_STRING`) buffers.
    #[allow(clippy::too_many_arguments)]
    fn parse_string_tile_impl(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        file_col: usize,
        is_last_col: bool,
        tile_n: usize,
        had_quotes: bool,
        block_is_ascii: bool,
        empty_quoted_as_null: bool,
        tier: Tier,
    ) -> CsvResult<()> {
        let col = &mut self.columns[proj_idx];
        let tokens = self.tokens.as_slice();
        let row_starts = self.row_starts.as_slice();
        let row_toks = self.row_tok_starts.as_slice();
        let scratch = &mut self.field_scratch;

        col.aux_vec.reserve(tile_n * 8)?;

        for r in 0..tile_n {
            let (s, e) = field_bounds(
                window,
                tokens,
                // SAFETY: `r < tile_n`.
                unsafe { *row_starts.get_unchecked(r) },
                unsafe { *row_toks.get_unchecked(r) },
                file_col,
                is_last_col,
            );
            // SAFETY: `s <= e <= window.len()`.
            let raw = unsafe { window.get_unchecked(s..e) };
            write_string_cell(
                col,
                raw,
                had_quotes,
                block_is_ascii,
                empty_quoted_as_null,
                scratch,
                tier,
            )?;
        }
        Ok(())
    }
}

#[inline(always)]
fn encode_varchar_quoted_cell(
    raw: &[u8],
    had_quotes: bool,
    block_is_ascii: bool,
    empty_quoted_as_null: bool,
    validate_utf8: bool,
    arena: &mut AcVec<u8>,
    spilled: &mut bool,
) -> CsvResult<[u64; 2]> {
    if raw.is_empty() {
        return Ok([SLICE_NULL_HEADER, 0]);
    }
    if had_quotes && raw[0] == b'"' {
        if raw.len() < 2 || raw[raw.len() - 1] != b'"' {
            return Err(CsvError::syntax(
                "malformed quoted field: missing closing quote or trailing characters",
            ));
        }
        let inner = &raw[1..raw.len() - 1];
        if inner.is_empty() {
            return Ok(if empty_quoted_as_null {
                [SLICE_NULL_HEADER, 0]
            } else {
                [HEADER_FLAG_INLINED | HEADER_FLAG_ASCII, 0]
            });
        }
        if !inner.contains(&b'"') {
            let len = inner.len();
            if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                return Err(varchar_too_long(len));
            }
            let is_ascii = block_is_ascii || is_ascii_bytes_inline(inner);
            if validate_utf8 && !is_ascii && std::str::from_utf8(inner).is_err() {
                return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
            }
            let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
            return Ok([
                ((len as u64) << HEADER_FLAGS_WIDTH) | flags,
                inner.as_ptr() as u64,
            ]);
        }
        let arena_off = arena.len();
        unescape_quotes_into(inner, arena)?;
        let len = arena.len() - arena_off;
        if len >= VARCHAR_LENGTH_LIMIT_BYTES {
            return Err(varchar_too_long(len));
        }
        let unescaped = &arena[arena_off..];
        let is_ascii = block_is_ascii || is_ascii_bytes_inline(unescaped);
        if validate_utf8 && !is_ascii && std::str::from_utf8(unescaped).is_err() {
            return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
        }
        let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
        *spilled = true;
        return Ok([
            (((len as u64) << HEADER_FLAGS_WIDTH) | flags) | SPILL_MARKER,
            arena_off as u64,
        ]);
    }
    let len = raw.len();
    if len >= VARCHAR_LENGTH_LIMIT_BYTES {
        return Err(varchar_too_long(len));
    }
    let is_ascii = block_is_ascii || is_ascii_bytes_inline(raw);
    if validate_utf8 && !is_ascii && std::str::from_utf8(raw).is_err() {
        return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
    }
    let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
    Ok([
        ((len as u64) << HEADER_FLAGS_WIDTH) | flags,
        raw.as_ptr() as u64,
    ])
}

struct WidenAsciiUtf8ToUtf16Task<'a> {
    src: &'a [u8],
    dst: *mut u16,
    check_ascii: bool,
}

impl SimdTask for WidenAsciiUtf8ToUtf16Task<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        use std::simd::cmp::SimdPartialOrd;
        use std::simd::num::SimdUint;
        use std::simd::{i8x32, u16x32, u8x32};

        let from = self.src.as_ptr();
        let len = self.src.len();
        let dst = self.dst;
        debug_assert!(len >= 32);
        // SAFETY: caller reserved `len` writable `u16` elements at `dst` disjoint from `src`,
        // and overlapping tail loads stay strictly within `0..len`.
        unsafe {
            let mut bits = u8x32::splat(0);
            let mut at = 0usize;
            while at + 32 <= len {
                let block = from.add(at).cast::<u8x32>().read_unaligned();
                dst.add(at).cast::<u16x32>().write_unaligned(block.cast());
                if self.check_ascii {
                    bits |= block;
                }
                at += 32;
            }
            if at < len {
                let last = from.add(len - 32).cast::<u8x32>().read_unaligned();
                dst.add(len - 32)
                    .cast::<u16x32>()
                    .write_unaligned(last.cast());
                if self.check_ascii {
                    bits |= last;
                }
            }
            !self.check_ascii || !bits.cast::<i8>().simd_lt(i8x32::splat(0)).any()
        }
    }
}

/// Widens ASCII bytes in `src` into UTF-16LE code units at `dst`, returning `true` if all bytes
/// were ASCII (or `assume_ascii` is true). When returning `false`, written units are unspecified.
///
/// # Safety
/// `dst` must be writable for `src.len()` `u16` elements and disjoint from `src`.
#[inline(always)]
unsafe fn widen_ascii_utf8_to_utf16(
    src: &[u8],
    dst: *mut u16,
    assume_ascii: bool,
    tier: Tier,
) -> bool {
    let len = src.len();
    if len < 32 {
        let mut or = 0u8;
        if len >= 16 {
            // SAFETY: `16 <= len < 32`, `dst` has room for `len` `u16`s, and overlapping
            // tail writes stay strictly within `0..len`.
            unsafe {
                let b0 = src.as_ptr().cast::<[u8; 16]>().read_unaligned();
                let mut w0 = [0u16; 16];
                for (slot, &b) in w0.iter_mut().zip(&b0) {
                    if !assume_ascii {
                        or |= b;
                    }
                    *slot = b as u16;
                }
                dst.cast::<[u16; 16]>().write_unaligned(w0);

                let tail = len - 16;
                let b1 = src.as_ptr().add(tail).cast::<[u8; 16]>().read_unaligned();
                let mut w1 = [0u16; 16];
                for (slot, &b) in w1.iter_mut().zip(&b1) {
                    if !assume_ascii {
                        or |= b;
                    }
                    *slot = b as u16;
                }
                dst.add(tail).cast::<[u16; 16]>().write_unaligned(w1);
            }
            return assume_ascii || (or & 0x80) == 0;
        }
        for (i, &b) in src.iter().enumerate() {
            if !assume_ascii {
                or |= b;
            }
            // SAFETY: `i < len` and `dst` has room for `len` `u16`s.
            unsafe { dst.add(i).write_unaligned(b as u16) };
        }
        return assume_ascii || (or & 0x80) == 0;
    }
    dispatch(
        tier,
        WidenAsciiUtf8ToUtf16Task { src, dst, check_ascii: !assume_ascii },
    )
}

#[inline(always)]
fn write_string_cell(
    col: &mut CsvColumnBuffer,
    raw: &[u8],
    had_quotes: bool,
    block_is_ascii: bool,
    empty_quoted_as_null: bool,
    scratch: &mut AcVec<u8>,
    tier: Tier,
) -> CsvResult<()> {
    if raw.is_empty() {
        col.data_vec.extend_from_slice(&(-1i32).to_ne_bytes())?;
        col.aux_vec
            .extend_from_slice(&(col.data_vec.len() as u64).to_ne_bytes())?;
        return Ok(());
    }
    let slice = if !had_quotes {
        raw
    } else {
        unquote_into_scratch(raw, scratch)?
    };
    let byte_len = slice.len();
    if byte_len == 0 {
        let len_hdr: i32 = if empty_quoted_as_null { -1 } else { 0 };
        col.data_vec.extend_from_slice(&len_hdr.to_ne_bytes())?;
        col.aux_vec
            .extend_from_slice(&(col.data_vec.len() as u64).to_ne_bytes())?;
        return Ok(());
    }
    let max_out = 4usize
        .checked_add(
            byte_len
                .checked_mul(2)
                .ok_or_else(|| CsvError::parse("STRING field exceeds addressable size"))?,
        )
        .ok_or_else(|| CsvError::parse("STRING field exceeds addressable size"))?;
    let old_data = col.data_vec.len();
    col.data_vec.reserve(max_out)?;
    // SAFETY: `reserve(max_out)` ensures room for 4 + 2 * byte_len bytes.
    let ascii_widened = unsafe {
        let dst = col.data_vec.as_mut_ptr().add(old_data);
        let u16_dst = dst.add(4).cast::<u16>();
        widen_ascii_utf8_to_utf16(slice, u16_dst, block_is_ascii, tier)
    };
    if ascii_widened {
        if byte_len > i32::MAX as usize {
            return Err(CsvError::parse("STRING field exceeds i32::MAX units"));
        }
        // SAFETY: `reserve(max_out)` ensured room for 4 + 2 * byte_len bytes and
        // `widen_ascii_utf8_to_utf16` initialized all `byte_len` `u16` units.
        unsafe {
            let dst = col.data_vec.as_mut_ptr().add(old_data);
            dst.cast::<i32>().write_unaligned(byte_len as i32);
            col.data_vec.set_len(old_data + 4 + byte_len * 2);
        }
    } else {
        let text = std::str::from_utf8(slice)
            .map_err(|err| CsvError::parse(format!("invalid UTF-8 in STRING field: {err}")))?;
        let mut units = 0usize;
        // SAFETY: `reserve(max_out)` guarantees UTF-16 length <= `byte_len`.
        unsafe {
            let dst = col.data_vec.as_mut_ptr().add(old_data);
            let u16_dst = dst.add(4).cast::<u16>();
            for u in text.encode_utf16() {
                u16_dst.add(units).write_unaligned(u);
                units += 1;
            }
            if units > i32::MAX as usize {
                return Err(CsvError::parse("STRING field exceeds i32::MAX units"));
            }
            dst.cast::<i32>().write_unaligned(units as i32);
            col.data_vec.set_len(old_data + 4 + units * 2);
        }
    }
    col.aux_vec
        .extend_from_slice(&(col.data_vec.len() as u64).to_ne_bytes())?;
    Ok(())
}

#[cold]
#[inline(never)]
fn quote_mode_error(has_quotes: bool, byte_offset: usize) -> CsvError {
    if has_quotes {
        CsvError::syntax(format!(
            "malformed quoted field: unexpected double quote [byteOffset={byte_offset}]"
        ))
    } else {
        CsvError::syntax(format!(
            "unexpected quoted field in unquoted CSV input [byteOffset={byte_offset}]"
        ))
    }
}

/// Computes `(start, end)` byte offsets for column `file_col` of a framed row,
/// trimming a trailing `\r` on the final column for CRLF line endings.
#[inline(always)]
fn field_bounds(
    window: &[u8],
    tokens: &[u32],
    row_start: u32,
    row_tok_start: u32,
    file_col: usize,
    is_last_col: bool,
) -> (usize, usize) {
    let tok_idx = row_tok_start as usize + file_col;
    // SAFETY: row framing verified every row has `num_file_cols` tokens in `tokens`.
    let start = if file_col == 0 {
        row_start as usize
    } else {
        ((unsafe { *tokens.get_unchecked(tok_idx - 1) } & POS_MASK) as usize) + 1
    };
    let mut end = (unsafe { *tokens.get_unchecked(tok_idx) } & POS_MASK) as usize;
    if is_last_col && end > start && end < window.len() {
        // Trim `\r` only when followed by `\n` (CRLF). When the final row at EOF has no
        // trailing `\n`, the implicit NL token sits at `end == window.len()`, so a trailing
        // bare `\r` is part of the field value and must be preserved.
        // SAFETY: `end - 1 < end < window.len()`.
        if unsafe { *window.get_unchecked(end - 1) } == b'\r' {
            end -= 1;
        }
    }
    (start, end)
}

/// Strips outer RFC-4180 quotes and unescapes `""` into `scratch` only when needed.
#[inline(always)]
fn unquote_into_scratch<'a>(raw: &'a [u8], scratch: &'a mut AcVec<u8>) -> CsvResult<&'a [u8]> {
    if raw.is_empty() || raw[0] != b'"' {
        return Ok(raw);
    }
    if raw.len() < 2 || raw[raw.len() - 1] != b'"' {
        return Err(CsvError::syntax(
            "malformed quoted field: missing closing quote or trailing characters",
        ));
    }
    let inner = &raw[1..raw.len() - 1];
    if !inner.contains(&b'"') {
        return Ok(inner);
    }
    scratch.clear();
    unescape_quotes_into(inner, scratch)?;
    Ok(scratch.as_slice())
}

/// Unescapes doubled `""` quotes inside a quoted field body into `dst`,
/// rejecting stray unpaired quotes.
fn unescape_quotes_into(inner: &[u8], dst: &mut AcVec<u8>) -> CsvResult<()> {
    dst.reserve(inner.len())?;
    let mut i = 0usize;
    let len = inner.len();
    while i < len {
        let b = inner[i];
        if b == b'"' {
            if i + 1 >= len || inner[i + 1] != b'"' {
                return Err(CsvError::syntax(
                    "malformed quoted field: unescaped double quote inside quoted value",
                ));
            }
            dst.push(b'"')?;
            i += 2;
        } else {
            dst.push(b)?;
            i += 1;
        }
    }
    Ok(())
}

/// Converts spilled VarcharSlice arena offsets into stable absolute pointers.
fn fixup_spilled_varchar_slices(aux_vec: &mut AcVec<u8>, arena_base: u64) {
    for entry in aux_vec.as_chunks_mut::<16>().0 {
        let header = u64::from_le_bytes(entry[0..8].try_into().unwrap());
        if (header & SPILL_MARKER) != 0 {
            let offset = u64::from_le_bytes(entry[8..16].try_into().unwrap());
            entry[0..8].copy_from_slice(&(header & !SPILL_MARKER).to_le_bytes());
            entry[8..16].copy_from_slice(&(arena_base + offset).to_le_bytes());
        }
    }
}

fn validate_supported_copy_column_tag(tag: ColumnTypeTag) -> CsvResult<()> {
    if tag == ColumnTypeTag::Symbol {
        return Ok(());
    }
    validate_supported_column_tag(tag)
}

fn validate_supported_column_tag(tag: ColumnTypeTag) -> CsvResult<()> {
    match tag {
        ColumnTypeTag::Boolean
        | ColumnTypeTag::Byte
        | ColumnTypeTag::Short
        | ColumnTypeTag::Char
        | ColumnTypeTag::Int
        | ColumnTypeTag::Long
        | ColumnTypeTag::Float
        | ColumnTypeTag::Double
        | ColumnTypeTag::Date
        | ColumnTypeTag::Timestamp
        | ColumnTypeTag::Varchar
        | ColumnTypeTag::VarcharSlice
        | ColumnTypeTag::String
        | ColumnTypeTag::Uuid
        | ColumnTypeTag::IPv4 => Ok(()),
        _ => Err(CsvError::invalid_config(format!(
            "unsupported CSV column type: {}",
            tag.name()
        ))),
    }
}

#[cold]
#[inline(never)]
fn varchar_too_long(size: usize) -> CsvError {
    CsvError::parse(format!(
        "VARCHAR field length {size} exceeds limit {}",
        VARCHAR_LENGTH_LIMIT_BYTES - 1
    ))
}
