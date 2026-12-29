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
    parse_bool, parse_char, parse_date, parse_f32, parse_f64, parse_i16, parse_i32, parse_i64,
    parse_i8, parse_ipv4, parse_timestamp_ns, parse_timestamp_us, parse_uuid,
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
    /// Reusable arena holding unescaped UTF-8 bytes for quoted VARCHAR fields
    /// that contained escaped `""` sequences.
    unescape_arena: AcVec<u8>,
    /// Scratch buffer for unescaping a single non-VARCHAR quoted field (rare).
    field_scratch: AcVec<u8>,
    /// Whether any VARCHAR column spilled escaped values into `unescape_arena`.
    has_spilled_varchar: bool,
    /// Number of rows currently populated in `columns`.
    pub row_count: usize,
}

impl CsvBatchBuffers {
    pub fn new(allocator: QdbAllocator, projected: &[CsvColumnSpec]) -> CsvResult<Self> {
        for spec in projected {
            validate_supported_column_tag(spec.col_type.tag())?;
        }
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

        let unescape_arena = AcVec::new_in(allocator.clone());
        let field_scratch = AcVec::new_in(allocator);

        Ok(Self {
            specs: projected.to_vec(),
            columns,
            tokens,
            row_starts,
            row_tok_starts,
            unescape_arena,
            field_scratch,
            has_spilled_varchar: false,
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

    #[cfg(test)]
    pub fn column_aux_slice(&self, idx: usize) -> &[u8] {
        self.columns[idx].aux_vec.as_slice()
    }

    /// Total heap bytes currently reserved across all buffers of this batch.
    pub fn retained_capacity(&self) -> usize {
        let mut total = self.tokens.capacity() * size_of::<u32>()
            + self.row_starts.capacity() * size_of::<u32>()
            + self.row_tok_starts.capacity() * size_of::<u32>()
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
                ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice => {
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

        // Convert any spilled VARCHAR arena offsets to stable absolute pointers now that
        // `self.unescape_arena` will no longer reallocate for this batch.
        if self.has_spilled_varchar {
            let arena_base = self.unescape_arena.as_ptr() as u64;
            for (col, spec) in self.columns.iter_mut().zip(self.specs.iter()) {
                if matches!(
                    spec.col_type.tag(),
                    ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice
                ) {
                    fixup_spilled_varchar_slices(&mut col.aux_vec, arena_base);
                }
            }
        }

        *cursor = window_base + row_start;
        self.row_count = total_rows;
        Ok(total_rows)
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
                parse_f64,
            ),
            ColumnTypeTag::Float => self.parse_fixed_tile::<f32, _>(
                window,
                proj_idx,
                file_col,
                is_last_col,
                tile_n,
                had_quotes,
                parse_f32,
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
                        // Quoted empty string `""` is empty non-null VARCHAR (len=0, ASCII=true).
                        [HEADER_FLAG_INLINED | HEADER_FLAG_ASCII, 0]
                    } else if !inner.contains(&b'"') {
                        // Quoted without escaped inner quotes: still ZERO-COPY!
                        let len = inner.len();
                        if len >= VARCHAR_LENGTH_LIMIT_BYTES {
                            return Err(varchar_too_long(len));
                        }
                        let is_ascii = block_is_ascii || is_ascii_bytes_inline(inner);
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
                // Quoted empty `""` -> empty STRING (0i32).
                col.data_vec.extend_from_slice(&0i32.to_ne_bytes())?;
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
