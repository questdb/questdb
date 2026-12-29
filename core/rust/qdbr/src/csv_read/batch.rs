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
use crate::kernel::simd::Tier;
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

    /// Parses up to `max_rows` complete rows from `input[*cursor..end]` into
    /// this batch's columnar buffers, advancing `*cursor` past the last parsed
    /// row.
    ///
    /// When `is_eof` is true, a trailing line without `\n` is treated as a
    /// complete final row; otherwise parsing stops at the last complete `\n`
    /// within `end`.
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
        self.parse_batch_with_window_limit(
            input,
            cursor,
            end,
            is_eof,
            delimiter,
            has_quotes,
            num_file_cols,
            max_rows,
            tier,
            MAX_WINDOW_BYTES,
        )
    }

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
        let end = end.min(input.len());
        if *cursor >= end || max_rows == 0 {
            self.row_count = 0;
            return Ok(0);
        }

        // Ensure token buffer can hold at least a full row + 64 SIMD headroom slots.
        let min_tokens = (num_file_cols.saturating_mul(4)).max(DEFAULT_TOKEN_CAP) + 64;
        if self.tokens.len() < min_tokens {
            self.tokens.resize(min_tokens, 0)?;
        }

        self.reset_for_batch(max_rows)?;

        let config = ScanConfig { delimiter, has_quotes };
        let mut total_rows = 0usize;

        // Bound each window to <= max_window_bytes (1 GiB) so relative u32 offsets never overflow.
        let window_base = *cursor;
        let window_end =
            end.min(window_base.saturating_add(max_window_bytes.min(MAX_WINDOW_BYTES)));
        let window_is_eof = is_eof && window_end == end;
        let window = &input[window_base..window_end];
        let window_len = window.len();

        let mut scan_pos = 0usize;
        let mut in_quote = false;
        let mut tok_len = 0usize;
        let mut tok_cur = 0usize;
        let mut row_start = 0usize;
        let mut window_had_quotes = false;
        let mut window_is_ascii = true;

        while total_rows < max_rows {
            let tile_want = (max_rows - total_rows).min(TILE_ROWS);
            self.row_starts.clear();
            self.row_tok_starts.clear();

            // Fill a tile of complete rows, scanning additional 64B SIMD blocks as needed.
            loop {
                // Frame as many complete rows as available in `tokens[tok_cur..tok_len]`.
                while self.row_starts.len() < tile_want && tok_cur < tok_len {
                    let row_tok_start = tok_cur;
                    // Fast path: check if the expected newline token sits at `row_tok_start + num_file_cols - 1`.
                    if num_file_cols == 1 {
                        let t = self.tokens[tok_cur];
                        if (t & NL_BIT) != 0 {
                            self.row_starts.push(row_start as u32)?;
                            self.row_tok_starts.push(row_tok_start as u32)?;
                            row_start = ((t & POS_MASK) as usize) + 1;
                            tok_cur += 1;
                            continue;
                        }
                    }

                    // Scan tokens of this row until NL_BIT or end of buffered tokens.
                    let mut c = tok_cur;
                    let mut found_nl = false;
                    while c < tok_len {
                        let t = self.tokens[c];
                        if (t & NL_BIT) != 0 {
                            let col_count = (c - row_tok_start) + 1;
                            if col_count != num_file_cols {
                                return Err(CsvError::syntax(format!(
                                    "CSV row has {col_count} columns, expected {num_file_cols} [byteOffset={}]",
                                    window_base + row_start
                                )));
                            }
                            self.row_starts.push(row_start as u32)?;
                            self.row_tok_starts.push(row_tok_start as u32)?;
                            row_start = ((t & POS_MASK) as usize) + 1;
                            tok_cur = c + 1;
                            found_nl = true;
                            break;
                        }
                        c += 1;
                    }
                    if !found_nl {
                        let seen = tok_len - row_tok_start;
                        if seen >= num_file_cols {
                            return Err(CsvError::syntax(format!(
                                "CSV row has more than {num_file_cols} columns [byteOffset={}]",
                                window_base + row_start
                            )));
                        }
                        break;
                    }
                }

                if self.row_starts.len() >= tile_want {
                    break;
                }

                // Need more structural tokens from SIMD scanner.
                if scan_pos < window_len {
                    // Flush already-framed rows BEFORE compacting `self.tokens`, so
                    // `self.row_tok_starts` indexes remain valid during column sweeping.
                    if !self.row_starts.is_empty() {
                        break;
                    }

                    // Compact leftover partial-row tokens to the front of `self.tokens`.
                    let leftover = tok_len - tok_cur;
                    if leftover > 0 && tok_cur > 0 {
                        // SAFETY: ranges lie inside `self.tokens`.
                        unsafe {
                            ptr::copy(
                                self.tokens.as_ptr().add(tok_cur),
                                self.tokens.as_mut_ptr(),
                                leftover,
                            );
                        }
                    }
                    tok_cur = 0;
                    tok_len = leftover;

                    // Ensure enough headroom in `self.tokens` beyond leftover tokens.
                    if self.tokens.len() - tok_len < 64 {
                        let new_len = self.tokens.len() + DEFAULT_TOKEN_CAP;
                        self.tokens.resize(new_len, 0)?;
                    }

                    let out = scan_structural(
                        window,
                        scan_pos,
                        window_len,
                        config,
                        in_quote,
                        &mut self.tokens[tok_len..],
                        tier,
                    );
                    scan_pos += out.bytes_consumed;
                    tok_len += out.tokens_written;
                    in_quote = out.in_quote;
                    window_had_quotes |= out.had_quotes;
                    window_is_ascii &= out.is_all_ascii;
                    continue;
                }

                // Reached end of window (`scan_pos == window_len`).
                if !self.row_starts.is_empty() {
                    // Flush already-framed rows before handling EOF tail.
                    break;
                }

                if window_is_eof {
                    if in_quote {
                        return Err(CsvError::syntax(format!(
                            "unterminated quoted field at EOF [byteOffset={}]",
                            window_base + row_start
                        )));
                    }
                    if row_start < window_len {
                        // Final line without trailing `\n`: synthesize an implicit NL token at `window_len`.
                        let row_tok_start = tok_cur;
                        let col_count = (tok_len - row_tok_start) + 1;
                        if col_count != num_file_cols {
                            return Err(CsvError::syntax(format!(
                                "CSV row at EOF has {col_count} columns, expected {num_file_cols} [byteOffset={}]",
                                window_base + row_start
                            )));
                        }
                        if tok_len >= self.tokens.len() {
                            self.tokens.push(0)?;
                        }
                        self.tokens[tok_len] = (window_len as u32) | NL_BIT;
                        tok_len += 1;
                        self.row_starts.push(row_start as u32)?;
                        self.row_tok_starts.push(row_tok_start as u32)?;
                        row_start = window_len;
                        tok_cur = tok_len;
                    }
                }
                break;
            }

            let tile_n = self.row_starts.len();
            if tile_n == 0 {
                break;
            }

            // Sweep ONLY projected columns in column-major order across this L2-hot tile!
            for proj_idx in 0..self.specs.len() {
                let spec = self.specs[proj_idx];
                self.parse_column_tile(
                    window,
                    proj_idx,
                    spec,
                    num_file_cols,
                    tile_n,
                    window_had_quotes,
                    window_is_ascii,
                )?;
            }

            total_rows += tile_n;

            if row_start >= window_len && scan_pos >= window_len {
                break;
            }
            if !window_is_eof && scan_pos >= window_len && tok_cur >= tok_len {
                // Stop before an incomplete trailing line in a non-EOF chunk.
                break;
            }
        }

        if total_rows == 0 && row_start == 0 && window_end < end {
            return Err(CsvError::syntax(format!(
                "CSV record exceeds maximum supported length of {max_window_bytes} bytes [byteOffset={window_base}]"
            )));
        }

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
        self.row_count = total_rows;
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
        if num_file_cols == 0 {
            return Err(CsvError::invalid_config("CSV file column count must be > 0").into());
        }
        for spec in &self.specs {
            if spec.file_col_idx >= num_file_cols {
                return Err(CsvError::invalid_config(format!(
                    "projected CSV column index {} out of bounds for file with {num_file_cols} columns",
                    spec.file_col_idx
                ))
                .into());
            }
        }
        let end = end.min(input.len());
        if *cursor >= end || max_rows == 0 {
            self.row_count = 0;
            return Ok(CopyBatchOutcome::default());
        }

        let min_tokens = (num_file_cols.saturating_mul(4)).max(DEFAULT_TOKEN_CAP) + 64;
        if self.tokens.len() < min_tokens {
            self.tokens.resize(min_tokens, 0).map_err(CsvError::from)?;
        }

        self.reset_for_batch(max_rows)?;

        let config = ScanConfig { delimiter, has_quotes };
        let mut outcome = CopyBatchOutcome::default();
        let max_seen_rows = max_rows.saturating_mul(16).max(4096);

        let window_base = *cursor;
        let window_end = end.min(window_base.saturating_add(MAX_WINDOW_BYTES));
        let window_is_eof = is_eof && window_end == end;
        let window = &input[window_base..window_end];
        let window_len = window.len();

        let num_proj = self.specs.len();

        let mut scan_pos = 0usize;
        let mut in_quote = false;
        let mut tok_len = 0usize;
        let mut tok_cur = 0usize;
        let mut row_start = 0usize;
        let mut window_had_quotes = false;
        let mut window_is_ascii = true;
        let mut cur_line = opts.start_line_num;

        while outcome.rows_valid < max_rows && outcome.rows_seen < max_seen_rows {
            let tile_want = (max_rows - outcome.rows_valid).min(TILE_ROWS);
            self.row_starts.clear();
            self.row_tok_starts.clear();
            self.row_col_counts.clear();
            let mut tile_has_irregular_cols = false;
            let tile_start_line = cur_line;

            loop {
                while self.row_starts.len() < tile_want
                    && outcome.rows_seen + self.row_starts.len() < max_seen_rows
                    && tok_cur < tok_len
                {
                    let row_tok_start = tok_cur;
                    if num_file_cols == 1 {
                        let t = self.tokens[tok_cur];
                        if (t & NL_BIT) != 0 {
                            let line_end = (t & POS_MASK) as usize;
                            if line_end == row_start
                                || (line_end == row_start + 1 && window[row_start] == b'\r')
                            {
                                // Blank line: skip matching AbstractTextLexer.onLineEnd.
                                row_start = line_end + 1;
                                tok_cur += 1;
                                continue;
                            }
                            self.row_starts
                                .push(row_start as u32)
                                .map_err(CsvError::from)?;
                            self.row_tok_starts
                                .push(row_tok_start as u32)
                                .map_err(CsvError::from)?;
                            self.row_col_counts.push(1).map_err(CsvError::from)?;
                            row_start = line_end + 1;
                            tok_cur += 1;
                            continue;
                        }
                    }

                    let mut c = tok_cur;
                    let mut found_nl = false;
                    while c < tok_len {
                        let t = self.tokens[c];
                        if (t & NL_BIT) != 0 {
                            let line_end = (t & POS_MASK) as usize;
                            let col_count = (c - row_tok_start) + 1;
                            if col_count == 1
                                && (line_end == row_start
                                    || (line_end == row_start + 1 && window[row_start] == b'\r'))
                            {
                                // Blank line: skip matching AbstractTextLexer.onLineEnd.
                                row_start = line_end + 1;
                                tok_cur = c + 1;
                                found_nl = true;
                                break;
                            }
                            if col_count > num_file_cols && opts.has_omitted_cols {
                                return Err(CsvError::fallback(
                                    "extra trailing CSV fields with omitted target columns",
                                )
                                .into());
                            }
                            if col_count != num_file_cols {
                                tile_has_irregular_cols = true;
                            }
                            self.row_starts
                                .push(row_start as u32)
                                .map_err(CsvError::from)?;
                            self.row_tok_starts
                                .push(row_tok_start as u32)
                                .map_err(CsvError::from)?;
                            self.row_col_counts
                                .push(col_count as u32)
                                .map_err(CsvError::from)?;
                            row_start = line_end + 1;
                            tok_cur = c + 1;
                            found_nl = true;
                            break;
                        }
                        c += 1;
                    }
                    if !found_nl {
                        break;
                    }
                }

                if self.row_starts.len() >= tile_want
                    || outcome.rows_seen + self.row_starts.len() >= max_seen_rows
                {
                    break;
                }

                if scan_pos < window_len {
                    if !self.row_starts.is_empty() {
                        break;
                    }
                    let leftover = tok_len - tok_cur;
                    if leftover > 0 && tok_cur > 0 {
                        // SAFETY: ranges lie inside `self.tokens`.
                        unsafe {
                            ptr::copy(
                                self.tokens.as_ptr().add(tok_cur),
                                self.tokens.as_mut_ptr(),
                                leftover,
                            );
                        }
                    }
                    tok_cur = 0;
                    tok_len = leftover;

                    if self.tokens.len() - tok_len < 64 {
                        let new_len = self.tokens.len() + DEFAULT_TOKEN_CAP;
                        self.tokens.resize(new_len, 0).map_err(CsvError::from)?;
                    }

                    let out = scan_structural(
                        window,
                        scan_pos,
                        window_len,
                        config,
                        in_quote,
                        &mut self.tokens[tok_len..],
                        tier,
                    );
                    scan_pos += out.bytes_consumed;
                    tok_len += out.tokens_written;
                    in_quote = out.in_quote;
                    window_had_quotes |= out.had_quotes;
                    window_is_ascii &= out.is_all_ascii;
                    continue;
                }

                if !self.row_starts.is_empty() {
                    break;
                }

                if window_is_eof {
                    if in_quote {
                        let abs_off = window_base + row_start;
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
                        cur_line += 1;
                        row_start = window_len;
                        tok_cur = tok_len;
                        break;
                    }
                    if row_start < window_len {
                        let row_tok_start = tok_cur;
                        let col_count = (tok_len - row_tok_start) + 1;
                        if col_count == 1
                            && row_start + 1 == window_len
                            && window[row_start] == b'\r'
                        {
                            row_start = window_len;
                            tok_cur = tok_len;
                            break;
                        }
                        if col_count > num_file_cols && opts.has_omitted_cols {
                            return Err(CsvError::fallback(
                                "extra trailing CSV fields with omitted target columns",
                            )
                            .into());
                        }
                        if col_count != num_file_cols {
                            tile_has_irregular_cols = true;
                        }
                        if tok_len >= self.tokens.len() {
                            self.tokens.push(0).map_err(CsvError::from)?;
                        }
                        self.tokens[tok_len] = (window_len as u32) | NL_BIT;
                        tok_len += 1;
                        self.row_starts
                            .push(row_start as u32)
                            .map_err(CsvError::from)?;
                        self.row_tok_starts
                            .push(row_tok_start as u32)
                            .map_err(CsvError::from)?;
                        self.row_col_counts
                            .push(col_count as u32)
                            .map_err(CsvError::from)?;
                        row_start = window_len;
                        tok_cur = tok_len;
                    }
                }
                break;
            }

            let tile_n = self.row_starts.len();
            if tile_n == 0 {
                if scan_pos >= window_len {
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
                    match self.parse_column_tile_copy(
                        window,
                        ts_proj,
                        spec,
                        ts_mode,
                        num_file_cols,
                        tile_n,
                        window_had_quotes,
                        window_is_ascii,
                    ) {
                        Ok(()) => {
                            // Validate all tile_n designated timestamps are within QuestDB bounds.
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
                    match self.parse_column_tile_copy(
                        window,
                        proj_idx,
                        spec,
                        ts_mode,
                        num_file_cols,
                        tile_n,
                        window_had_quotes,
                        window_is_ascii,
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
                // Rewind the tile and run the cold row-by-row error recovery path.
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
                    window_had_quotes,
                    window_is_ascii,
                    opts,
                    tile_start_line,
                    &mut outcome,
                ) {
                    if !err.is_oom && !err.is_fallback && !err.is_ts_error {
                        // Advance cursor past this tile (whose designated timestamps were all
                        // validated) so parallel COPY can continue checking remaining timestamps.
                        *cursor = window_base + row_start;
                        err.next_line_num = tile_start_line + tile_n as u64;
                    }
                    return Err(err);
                }
                cur_line += tile_n as u64;
            }

            if row_start >= window_len && scan_pos >= window_len {
                break;
            }
            if !window_is_eof && scan_pos >= window_len {
                break;
            }
        }

        if outcome.rows_valid == 0 && outcome.rows_seen == 0 && row_start == 0 && window_end < end {
            return Err(CopyBatchError::from_csv_err(
                CsvError::syntax(format!(
                    "CSV record exceeds maximum supported length of {MAX_WINDOW_BYTES} bytes [byteOffset={window_base}]"
                )),
                cur_line,
                window_base,
                0,
            ));
        }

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
        self.row_count = outcome.rows_valid;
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
        let col = &mut self.columns[proj_idx];
        let entry: [u64; 2] = if raw.is_empty() {
            [SLICE_NULL_HEADER, 0]
        } else if had_quotes && raw[0] == b'"' {
            if raw.len() < 2 || raw[raw.len() - 1] != b'"' {
                return Err(CsvError::syntax(
                    "malformed quoted field: missing closing quote or trailing characters",
                ));
            }
            let inner = &raw[1..raw.len() - 1];
            if inner.is_empty() {
                // COPY treats quoted empty "" as NULL (matching AbstractTextLexer + dus.size() == 0).
                [SLICE_NULL_HEADER, 0]
            } else if !inner.contains(&b'"') {
                let len = inner.len();
                if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                    return Err(varchar_too_long(len));
                }
                let is_ascii = block_is_ascii || is_ascii_bytes_inline(inner);
                if validate_utf8 && !is_ascii && std::str::from_utf8(inner).is_err() {
                    return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
                }
                let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
                [
                    ((len as u64) << HEADER_FLAGS_WIDTH) | flags,
                    inner.as_ptr() as u64,
                ]
            } else {
                let arena_off = self.unescape_arena.len();
                unescape_quotes_into(inner, &mut self.unescape_arena)?;
                let len = self.unescape_arena.len() - arena_off;
                if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                    return Err(varchar_too_long(len));
                }
                let unescaped = &self.unescape_arena[arena_off..];
                let is_ascii = block_is_ascii || is_ascii_bytes_inline(unescaped);
                if validate_utf8 && !is_ascii && std::str::from_utf8(unescaped).is_err() {
                    return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
                }
                let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
                self.has_spilled_varchar = true;
                [
                    (((len as u64) << HEADER_FLAGS_WIDTH) | flags) | SPILL_MARKER,
                    arena_off as u64,
                ]
            }
        } else {
            let len = raw.len();
            if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                return Err(varchar_too_long(len));
            }
            let is_ascii = block_is_ascii || is_ascii_bytes_inline(raw);
            if validate_utf8 && !is_ascii && std::str::from_utf8(raw).is_err() {
                return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
            }
            let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
            [
                ((len as u64) << HEADER_FLAGS_WIDTH) | flags,
                raw.as_ptr() as u64,
            ]
        };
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
        let col = &mut self.columns[proj_idx];
        if raw.is_empty() {
            col.data_vec.extend_from_slice(&(-1i32).to_ne_bytes())?;
            col.aux_vec
                .extend_from_slice(&(col.data_vec.len() as u64).to_ne_bytes())?;
            return Ok(());
        }
        let slice = if !had_quotes {
            raw
        } else {
            unquote_into_scratch(raw, &mut self.field_scratch)?
        };
        let byte_len = slice.len();
        if byte_len == 0 {
            // COPY treats quoted empty "" as STRING NULL (-1i32).
            col.data_vec.extend_from_slice(&(-1i32).to_ne_bytes())?;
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
        if block_is_ascii || is_ascii_bytes_inline(slice) {
            if byte_len > i32::MAX as usize {
                return Err(CsvError::parse("STRING field exceeds i32::MAX units"));
            }
            // SAFETY: reserved `max_out`.
            unsafe {
                let dst = col.data_vec.as_mut_ptr().add(old_data);
                dst.cast::<i32>().write_unaligned(byte_len as i32);
                let u16_dst = dst.add(4).cast::<u16>();
                for (i, &b) in slice.iter().enumerate() {
                    u16_dst.add(i).write_unaligned(b as u16);
                }
                col.data_vec.set_len(old_data + 4 + byte_len * 2);
            }
        } else {
            let text = std::str::from_utf8(slice)
                .map_err(|err| CsvError::parse(format!("invalid UTF-8 in STRING field: {err}")))?;
            let mut units = 0usize;
            // SAFETY: UTF-16 code units <= UTF-8 byte length.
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

    #[allow(clippy::too_many_arguments)]
    fn parse_column_tile_copy(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        spec: CsvColumnSpec,
        ts_mode: u8,
        num_file_cols: usize,
        tile_n: usize,
        had_quotes: bool,
        block_is_ascii: bool,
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
                true,
                false,
            ),
            ColumnTypeTag::Symbol => self.parse_varchar_tile_impl(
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
                true,
            ),
            ColumnTypeTag::Long => self.parse_fixed_tile::<i64, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_i64_copy,
            ),
            ColumnTypeTag::Int => self.parse_fixed_tile::<i32, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_i32_copy,
            ),
            ColumnTypeTag::Short => self.parse_fixed_tile::<i16, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_i16_copy,
            ),
            ColumnTypeTag::Byte => self.parse_fixed_tile::<i8, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_i8_copy,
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
                parse_bool_copy,
            ),
            ColumnTypeTag::Date => self.parse_fixed_tile::<i64, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                |s| parse_date_copy(s, ts_mode),
            ),
            ColumnTypeTag::Timestamp => {
                if is_ts_ns {
                    self.parse_fixed_tile::<i64, _>(
                        window,
                        proj_idx,
                        file_col,
                        is_last_col,
                        tile_n,
                        had_quotes,
                        |s| parse_timestamp_ns_copy(s, ts_mode),
                    )
                } else {
                    self.parse_fixed_tile::<i64, _>(
                        window,
                        proj_idx,
                        file_col,
                        is_last_col,
                        tile_n,
                        had_quotes,
                        |s| parse_timestamp_us_copy(s, ts_mode),
                    )
                }
            }
            ColumnTypeTag::Uuid => self.parse_fixed_tile::<[i64; 2], _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_uuid_copy,
            ),
            ColumnTypeTag::IPv4 => self.parse_fixed_tile::<i32, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_ipv4_copy,
            ),
            ColumnTypeTag::Char => self.parse_fixed_tile::<u16, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_char_copy,
            ),
            _ => Err(CsvError::invalid_config(format!(
                "unsupported CSV column type: {}",
                tag.name()
            ))),
        }
    }

    /// Parses one projected column across all `tile_n` rows of the current tile.
    #[allow(clippy::too_many_arguments)]
    fn parse_column_tile(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        spec: CsvColumnSpec,
        num_file_cols: usize,
        tile_n: usize,
        had_quotes: bool,
        block_is_ascii: bool,
    ) -> CsvResult<()> {
        let file_col = spec.file_col_idx;
        let is_last_col = file_col + 1 == num_file_cols;
        let tag = spec.col_type.tag();
        let is_ts_ns = spec.col_type.has_flag(QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG);

        match tag {
            ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice => self.parse_varchar_tile(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                block_is_ascii,
            ),
            ColumnTypeTag::String => self.parse_string_tile(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                block_is_ascii,
            ),
            ColumnTypeTag::Long => self.parse_fixed_tile::<i64, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_i64,
            ),
            ColumnTypeTag::Int => self.parse_fixed_tile::<i32, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_i32,
            ),
            ColumnTypeTag::Short => self.parse_fixed_tile::<i16, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_i16,
            ),
            ColumnTypeTag::Byte => self.parse_fixed_tile::<i8, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_i8,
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
                parse_bool,
            ),
            ColumnTypeTag::Date => self.parse_fixed_tile::<i64, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_date,
            ),
            ColumnTypeTag::Timestamp => {
                if is_ts_ns {
                    self.parse_fixed_tile::<i64, _>(
                        window,
                        proj_idx,
                        file_col,
                        is_last_col,
                        tile_n,
                        had_quotes,
                        parse_timestamp_ns,
                    )
                } else {
                    self.parse_fixed_tile::<i64, _>(
                        window,
                        proj_idx,
                        file_col,
                        is_last_col,
                        tile_n,
                        had_quotes,
                        parse_timestamp_us,
                    )
                }
            }
            ColumnTypeTag::Uuid => self.parse_fixed_tile::<[i64; 2], _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_uuid,
            ),
            ColumnTypeTag::IPv4 => self.parse_fixed_tile::<i32, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_ipv4,
            ),
            ColumnTypeTag::Char => self.parse_fixed_tile::<u16, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_char,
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

    /// Parses a `VARCHAR` column into zero-copy `LAYOUT_VARCHAR_SLICE` entries.
    #[allow(clippy::too_many_arguments)]
    fn parse_varchar_tile(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        file_col: usize,
        is_last_col: bool,
        tile_n: usize,
        had_quotes: bool,
        block_is_ascii: bool,
    ) -> CsvResult<()> {
        self.parse_varchar_tile_impl(
            window,
            proj_idx,
            file_col,
            is_last_col,
            tile_n,
            had_quotes,
            block_is_ascii,
            false,
            false,
        )
    }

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
                let entry = if raw.is_empty() {
                    [SLICE_NULL_HEADER, 0]
                } else if raw[0] == b'"' {
                    if raw.len() < 2 || raw[raw.len() - 1] != b'"' {
                        return Err(CsvError::syntax(
                            "malformed quoted field: missing closing quote or trailing characters",
                        ));
                    }
                    let inner = &raw[1..raw.len() - 1];
                    if inner.is_empty() {
                        if empty_quoted_as_null {
                            [SLICE_NULL_HEADER, 0]
                        } else {
                            // Quoted empty string `""` is empty non-null VARCHAR (len=0, ASCII=true).
                            [HEADER_FLAG_INLINED | HEADER_FLAG_ASCII, 0]
                        }
                    } else if !inner.contains(&b'"') {
                        // Quoted without escaped inner quotes: still ZERO-COPY!
                        let len = inner.len();
                        if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                            return Err(varchar_too_long(len));
                        }
                        let is_ascii = block_is_ascii || is_ascii_bytes_inline(inner);
                        if validate_utf8 && !is_ascii && std::str::from_utf8(inner).is_err() {
                            return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
                        }
                        let flags =
                            HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
                        [
                            ((len as u64) << HEADER_FLAGS_WIDTH) | flags,
                            inner.as_ptr() as u64,
                        ]
                    } else {
                        // Unescape `""` -> `"` into reusable `unescape_arena`.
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
                        let flags =
                            HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
                        spilled = true;
                        [
                            (((len as u64) << HEADER_FLAGS_WIDTH) | flags) | SPILL_MARKER,
                            arena_off as u64,
                        ]
                    }
                } else {
                    let len = raw.len();
                    if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                        return Err(varchar_too_long(len));
                    }
                    let is_ascii = block_is_ascii || is_ascii_bytes_inline(raw);
                    if validate_utf8 && !is_ascii && std::str::from_utf8(raw).is_err() {
                        return Err(CsvError::parse("invalid UTF-8 in SYMBOL field"));
                    }
                    let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
                    [
                        ((len as u64) << HEADER_FLAGS_WIDTH) | flags,
                        raw.as_ptr() as u64,
                    ]
                };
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
    fn parse_string_tile(
        &mut self,
        window: &[u8],
        proj_idx: usize,
        file_col: usize,
        is_last_col: bool,
        tile_n: usize,
        had_quotes: bool,
        block_is_ascii: bool,
    ) -> CsvResult<()> {
        self.parse_string_tile_impl(
            window,
            proj_idx,
            file_col,
            is_last_col,
            tile_n,
            had_quotes,
            block_is_ascii,
            false,
        )
    }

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

            if raw.is_empty() {
                // Unquoted empty -> STRING NULL (-1i32).
                col.data_vec.extend_from_slice(&(-1i32).to_ne_bytes())?;
                col.aux_vec
                    .extend_from_slice(&(col.data_vec.len() as u64).to_ne_bytes())?;
                continue;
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
                continue;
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

            if block_is_ascii || is_ascii_bytes_inline(slice) {
                if byte_len > i32::MAX as usize {
                    return Err(CsvError::parse("STRING field exceeds i32::MAX units"));
                }
                // SAFETY: `reserve(max_out)` ensures room for 4 + 2 * byte_len bytes.
                unsafe {
                    let dst = col.data_vec.as_mut_ptr().add(old_data);
                    dst.cast::<i32>().write_unaligned(byte_len as i32);
                    let u16_dst = dst.add(4).cast::<u16>();
                    for (i, &b) in slice.iter().enumerate() {
                        u16_dst.add(i).write_unaligned(b as u16);
                    }
                    col.data_vec.set_len(old_data + 4 + byte_len * 2);
                }
            } else {
                let text = std::str::from_utf8(slice).map_err(|err| {
                    CsvError::parse(format!("invalid UTF-8 in STRING field: {err}"))
                })?;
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
        }
        Ok(())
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
    if is_last_col && end > start {
        // SAFETY: `end - 1 < window.len()`.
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
