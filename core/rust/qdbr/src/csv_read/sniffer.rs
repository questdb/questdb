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

//! Fast first-sample schema sniffer for CSV/TSV files.
//!
//! Detects delimiter (`,`, `\t`, `;`, `|`), header row presence, column names,
//! and column types (`BOOLEAN`, `LONG`, `DOUBLE`, `DATE`, `TIMESTAMP`, `UUID`,
//! `IPv4`, `VARCHAR`) from up to the first 256 KiB of input.

use qdb_core::col_type::{ColumnType, ColumnTypeTag};

use super::parsers::{
    is_null_keyword, parse_date, parse_f64_copy, parse_i64, parse_ipv4_dotted, parse_timestamp_us,
    parse_uuid,
};
use super::{CsvError, CsvResult};

/// Default sample window for schema sniffing (256 KiB).
pub const DEFAULT_SNIFF_BYTES: usize = 256 * 1024;
const MAX_SAMPLE_ROWS: usize = 256;
pub(super) const MAX_SNIFF_COLUMNS: usize = 65_536;
const CANDIDATE_DELIMITERS: [u8; 4] = *b",\t;|";

/// Explicit overrides passed by the user to `read_csv(...)`.
#[derive(Clone, Copy, Debug, Default)]
pub struct SniffOptions {
    pub delimiter: Option<u8>,
    pub has_header: Option<bool>,
}

/// Detected schema and format metadata returned by [`sniff_sample`].
#[derive(Clone, Debug)]
pub struct SniffedSchema {
    pub delimiter: u8,
    pub has_header: bool,
    pub has_quotes: bool,
    /// True when the sample contained literal unquoted `"` bytes (e.g. `12" monitor` in a TSV),
    /// meaning unquoted mode was deliberately chosen rather than defaulted on a quote-free sample.
    pub saw_unquoted_quote: bool,
    pub data_start_offset: usize,
    pub estimated_row_bytes: usize,
    pub column_names: Vec<String>,
    pub column_types: Vec<ColumnType>,
}

impl SniffedSchema {
    /// True when unquoted mode (`!has_quotes`) was chosen only because the sniff sample contained
    /// no quote bytes at all, so later genuine RFC-4180 quoted fields should trigger an error
    /// instead of silently corrupting parsing. Returns `false` when unquoted mode was deliberately
    /// chosen for literal-quote data (`saw_unquoted_quote == true`).
    #[inline]
    pub fn detect_unexpected_quotes(&self) -> bool {
        !self.has_quotes && (!self.saw_unquoted_quote || self.delimiter != b'\t')
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InferredKind {
    Empty,
    Boolean,
    Long,
    Double,
    Date,
    Timestamp,
    Uuid,
    IPv4,
    Varchar,
}

impl InferredKind {
    fn to_column_type(self) -> ColumnType {
        match self {
            InferredKind::Boolean => ColumnType::new(ColumnTypeTag::Boolean, 0),
            InferredKind::Long => ColumnType::new(ColumnTypeTag::Long, 0),
            InferredKind::Double => ColumnType::new(ColumnTypeTag::Double, 0),
            InferredKind::Date => ColumnType::new(ColumnTypeTag::Date, 0),
            InferredKind::Timestamp => ColumnType::new(ColumnTypeTag::Timestamp, 0),
            InferredKind::Uuid => ColumnType::new(ColumnTypeTag::Uuid, 0),
            InferredKind::IPv4 => ColumnType::new(ColumnTypeTag::IPv4, 0),
            InferredKind::Empty | InferredKind::Varchar => {
                ColumnType::new(ColumnTypeTag::Varchar, 0)
            }
        }
    }

    fn is_typed(self) -> bool {
        !matches!(self, InferredKind::Empty | InferredKind::Varchar)
    }
}

/// Classifies a single unescaped field value.
fn classify_value(raw: &[u8], was_quoted: bool) -> InferredKind {
    if raw.is_empty() {
        return if was_quoted {
            InferredKind::Varchar
        } else {
            InferredKind::Empty
        };
    }
    if !was_quoted && is_null_keyword(raw) {
        return InferredKind::Empty;
    }
    // Boolean keywords only ('true'/'false') during sniffing so 0/1 columns infer as LONG.
    if is_bool_keyword(raw) {
        return InferredKind::Boolean;
    }
    if parse_i64(raw).is_ok() {
        return InferredKind::Long;
    }
    // Exclude non-finite words ("inf", "infinity", "nan"), Java float suffixes ("10d"/"5f"),
    // hex floats ("0x1p3"), and surrounding whitespace from numeric sniffing while matching
    // parse_f64_copy's exact overflow/underflow rules so sniffed DOUBLE columns always parse.
    if raw.last().is_some_and(|&b| b.is_ascii_digit() || b == b'.')
        && matches!(raw[0], b'0'..=b'9' | b'+' | b'-' | b'.')
        && !raw.contains(&b'x')
        && !raw.contains(&b'X')
        && parse_f64_copy(raw).is_ok_and(|v| v.is_finite())
    {
        return InferredKind::Double;
    }
    if raw.len() == 10 && raw[4] == b'-' && parse_date(raw).is_ok() {
        return InferredKind::Date;
    }
    if raw.len() >= 19 && raw[4] == b'-' && parse_timestamp_us(raw).is_ok() {
        return InferredKind::Timestamp;
    }
    if raw.len() == 36 && raw[8] == b'-' && parse_uuid(raw).is_ok() {
        return InferredKind::Uuid;
    }
    if parse_ipv4_dotted(raw).is_some() {
        return InferredKind::IPv4;
    }
    InferredKind::Varchar
}

fn is_bool_keyword(s: &[u8]) -> bool {
    match s.len() {
        4 => s.eq_ignore_ascii_case(b"true"),
        5 => s.eq_ignore_ascii_case(b"false"),
        _ => false,
    }
}

/// Widens two inferred types in the CSV inference lattice.
fn widen_kind(a: InferredKind, b: InferredKind) -> InferredKind {
    use InferredKind::*;
    if a == b {
        return a;
    }
    if a == Empty {
        return b;
    }
    if b == Empty {
        return a;
    }
    match (a, b) {
        (Long, Double) | (Double, Long) => Double,
        (Date, Timestamp) | (Timestamp, Date) => Timestamp,
        _ => Varchar,
    }
}

struct SampleField {
    bytes: Vec<u8>,
    was_quoted: bool,
}

struct SampleRow {
    fields: Vec<SampleField>,
    end_offset: usize,
}

/// Result of parsing sample rows for sniffing.
struct SampleParseResult {
    rows: Vec<SampleRow>,
    saw_quoted_field: bool,
    saw_structural_quoted_field: bool,
    saw_unquoted_quote: bool,
    end_offset: usize,
}

/// Parses up to `max_rows` complete RFC-4180 rows from `sample[start..]`.
/// Stops cleanly if the final row in a truncated sample is incomplete.
fn parse_sample_rows(
    sample: &[u8],
    start: usize,
    delimiter: u8,
    max_rows: usize,
    is_full_file: bool,
) -> CsvResult<SampleParseResult> {
    let mut rows = Vec::new();
    let mut pos = start;
    let len = sample.len();
    let mut saw_quoted_field = false;
    let mut saw_structural_quoted_field = false;
    let mut saw_unquoted_quote = false;

    while pos < len && rows.len() < max_rows {
        let mut fields = Vec::new();
        let mut row_complete = false;
        loop {
            if fields.len() >= MAX_SNIFF_COLUMNS {
                return Err(CsvError::syntax(format!(
                    "CSV row exceeds maximum supported column count ({MAX_SNIFF_COLUMNS})"
                )));
            }
            if pos < len && sample[pos] == b'"' {
                let field_start = pos;
                pos += 1;
                let mut val = Vec::new();
                let mut closed = false;
                let mut field_has_structural = false;
                while pos < len {
                    let b = sample[pos];
                    pos += 1;
                    if b == b'"' {
                        if pos < len && sample[pos] == b'"' {
                            val.push(b'"');
                            pos += 1;
                        } else {
                            closed = true;
                            break;
                        }
                    } else {
                        if b == delimiter || b == b'\n' {
                            field_has_structural = true;
                        }
                        val.push(b);
                    }
                }
                let valid_after_close = closed
                    && ((pos < len && sample[pos] == delimiter)
                        || (pos < len && sample[pos] == b'\n')
                        || (pos + 1 < len && sample[pos] == b'\r' && sample[pos + 1] == b'\n')
                        || (pos == len && is_full_file));
                if valid_after_close {
                    saw_quoted_field = true;
                    saw_structural_quoted_field |= field_has_structural;
                    fields.push(SampleField { bytes: val, was_quoted: true });
                    // Advance past delimiter or line ending.
                    if pos < len && sample[pos] == delimiter {
                        pos += 1;
                        continue;
                    }
                    if pos < len && sample[pos] == b'\r' {
                        pos += 1;
                    }
                    if pos < len && sample[pos] == b'\n' {
                        pos += 1;
                        row_complete = true;
                    } else if pos == len && is_full_file {
                        row_complete = true;
                    }
                    break;
                }
                if closed
                    && !is_full_file
                    && (pos == len || (pos + 1 == len && sample[pos] == b'\r'))
                {
                    // Sample boundary landed right after a closing `"` or between `"\r` and `\n`.
                    return Ok(SampleParseResult {
                        rows,
                        saw_quoted_field,
                        saw_structural_quoted_field,
                        saw_unquoted_quote,
                        end_offset: pos,
                    });
                }
                if !closed {
                    // For TSV that has not yet seen valid RFC-4180 quotes, an unclosed leading `"`
                    // spanning a newline (or reaching full-file EOF) is treated as literal text.
                    let tsv_literal = delimiter == b'\t'
                        && !saw_quoted_field
                        && (is_full_file || sample[field_start..].contains(&b'\n'));
                    if !tsv_literal {
                        // Truncated quoted field at end of non-full sample window.
                        return Ok(SampleParseResult {
                            rows,
                            saw_quoted_field,
                            saw_structural_quoted_field,
                            saw_unquoted_quote,
                            end_offset: pos,
                        });
                    }
                }
                // Closing `"` was followed by non-delimiter/non-EOL bytes (e.g. `"Breaking News" at 10`)
                // or TSV had a literal unclosed leading `"`: rewind and parse as an unquoted literal field.
                pos = field_start;
                saw_unquoted_quote = true;
            }
            let field_start = pos;
            while pos < len {
                let b = sample[pos];
                if b == delimiter || b == b'\n' {
                    break;
                }
                if b == b'"' {
                    saw_unquoted_quote = true;
                }
                pos += 1;
            }
            let mut field_end = pos;
            if pos < len
                && sample[pos] == b'\n'
                && field_end > field_start
                && sample[field_end - 1] == b'\r'
            {
                field_end -= 1;
            }
            fields.push(SampleField {
                bytes: sample[field_start..field_end].to_vec(),
                was_quoted: false,
            });
            if pos < len && sample[pos] == delimiter {
                pos += 1;
                continue;
            }
            if pos < len && sample[pos] == b'\n' {
                pos += 1;
                row_complete = true;
            } else if pos == len && is_full_file {
                row_complete = true;
            }
            break;
        }
        if !row_complete {
            break;
        }
        rows.push(SampleRow { fields, end_offset: pos });
    }
    Ok(SampleParseResult {
        rows,
        saw_quoted_field,
        saw_structural_quoted_field,
        saw_unquoted_quote,
        end_offset: pos,
    })
}

/// Zero-allocation quote scan over the remainder of the sample buffer past `MAX_SAMPLE_ROWS`
/// so files whose first quoted field appears after row 256 (within the 256 KiB sniff buffer)
/// are detected accurately.
fn scan_sample_quotes(
    rest: &[u8],
    delimiter: u8,
    is_full_file: bool,
    saw_quoted_field: &mut bool,
    saw_structural_quoted_field: &mut bool,
    saw_unquoted_quote: &mut bool,
) {
    let is_decided = |quoted: bool, structural: bool| {
        if delimiter == b'\t' {
            structural
        } else {
            quoted
        }
    };
    if rest.is_empty() || is_decided(*saw_quoted_field, *saw_structural_quoted_field) {
        return;
    }
    if memchr::memchr(b'"', rest).is_none() {
        return;
    }
    let len = rest.len();
    let mut pos = 0usize;
    while pos < len && !is_decided(*saw_quoted_field, *saw_structural_quoted_field) {
        if rest[pos] == b'"' {
            let field_start = pos;
            pos += 1;
            let mut closed = false;
            let mut field_has_structural = false;
            while pos < len {
                let b = rest[pos];
                pos += 1;
                if b == b'"' {
                    if pos < len && rest[pos] == b'"' {
                        pos += 1;
                    } else {
                        closed = true;
                        break;
                    }
                } else if b == delimiter || b == b'\n' {
                    field_has_structural = true;
                }
            }
            let valid_after_close = closed
                && ((pos < len && rest[pos] == delimiter)
                    || (pos < len && rest[pos] == b'\n')
                    || (pos + 1 < len && rest[pos] == b'\r' && rest[pos + 1] == b'\n')
                    || (pos == len && is_full_file));
            if valid_after_close {
                *saw_quoted_field = true;
                *saw_structural_quoted_field |= field_has_structural;
                if pos < len && rest[pos] == delimiter {
                    pos += 1;
                } else {
                    if pos < len && rest[pos] == b'\r' {
                        pos += 1;
                    }
                    if pos < len && rest[pos] == b'\n' {
                        pos += 1;
                    }
                }
                continue;
            }
            if closed && !is_full_file && (pos == len || (pos + 1 == len && rest[pos] == b'\r')) {
                return;
            }
            if !closed {
                let tsv_literal = delimiter == b'\t'
                    && !*saw_quoted_field
                    && (is_full_file || rest[field_start..].contains(&b'\n'));
                if !tsv_literal {
                    return;
                }
            }
            pos = field_start;
            *saw_unquoted_quote = true;
        }
        while pos < len {
            let b = rest[pos];
            if b == delimiter || b == b'\n' {
                pos += 1;
                break;
            }
            if b == b'"' {
                *saw_unquoted_quote = true;
            }
            pos += 1;
        }
    }
}

/// Picks the best delimiter among `,`, `\t`, `;`, `|` based on consistent
/// column count >= 2 across sample rows.
fn detect_delimiter(sample: &[u8], start: usize, is_full_file: bool) -> u8 {
    let mut best_delim = b',';
    let mut best_score: (usize, usize, usize) = (0, 0, 0);

    for (priority, &cand) in CANDIDATE_DELIMITERS.iter().enumerate() {
        let Ok(parsed) = parse_sample_rows(sample, start, cand, 64, is_full_file) else {
            continue;
        };
        let rows = parsed.rows;
        if rows.is_empty() {
            continue;
        }
        let expected_cols = rows[0].fields.len();
        if expected_cols < 2 {
            continue;
        }
        let consistent = rows
            .iter()
            .filter(|r| r.fields.len() == expected_cols)
            .count();
        // Prefer: all rows consistent (or highest fraction), then higher column count, then priority.
        let all_match = usize::from(consistent == rows.len());
        let score = (
            all_match,
            consistent * 1024 + expected_cols,
            CANDIDATE_DELIMITERS.len() - priority,
        );
        if score > best_score {
            best_score = score;
            best_delim = cand;
        }
    }
    best_delim
}

fn looks_like_header_name(bytes: &[u8]) -> bool {
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    let Ok(s) = std::str::from_utf8(bytes) else {
        return false;
    };
    let s = s.trim();
    if s.is_empty() {
        return false;
    }
    // Reject values that parse cleanly as numbers, dates, timestamps, booleans, UUIDs, or IPv4s.
    if classify_value(s.as_bytes(), false).is_typed() {
        return false;
    }
    // Must start with a letter or underscore and contain no control characters.
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_alphanumeric() || c == '_' || c == ' ' || c == '-' || c == '.')
}

/// Sniffs delimiter, header presence, column names, and column types from
/// `sample` (the beginning of a CSV file).
pub fn sniff_sample(sample: &[u8], options: SniffOptions) -> CsvResult<SniffedSchema> {
    sniff_sample_with_eof(sample, options, true)
}

/// Sniffs schema from `sample`, where `is_full_file` indicates whether `sample`
/// contains the entire file (so the last line without `\n` is complete).
pub fn sniff_sample_with_eof(
    sample: &[u8],
    options: SniffOptions,
    is_full_file: bool,
) -> CsvResult<SniffedSchema> {
    // Skip optional UTF-8 BOM.
    let bom_offset =
        if sample.len() >= 3 && sample[0] == 0xEF && sample[1] == 0xBB && sample[2] == 0xBF {
            3
        } else {
            0
        };

    if bom_offset >= sample.len() {
        return Err(CsvError::syntax("CSV file is empty"));
    }

    let delimiter = match options.delimiter {
        Some(d) => {
            if d == b'\n' || d == b'\r' || d == b'"' {
                return Err(CsvError::invalid_config(
                    "CSV delimiter cannot be newline, carriage return, or double quote",
                ));
            }
            d
        }
        None => detect_delimiter(sample, bom_offset, is_full_file),
    };

    let SampleParseResult {
        rows,
        mut saw_quoted_field,
        mut saw_structural_quoted_field,
        mut saw_unquoted_quote,
        end_offset,
    } = parse_sample_rows(sample, bom_offset, delimiter, MAX_SAMPLE_ROWS, is_full_file)?;
    if end_offset < sample.len() {
        scan_sample_quotes(
            &sample[end_offset..],
            delimiter,
            is_full_file,
            &mut saw_quoted_field,
            &mut saw_structural_quoted_field,
            &mut saw_unquoted_quote,
        );
    }
    if rows.is_empty() {
        return Err(CsvError::syntax(
            "could not parse any complete row from CSV sample",
        ));
    }

    let col_count = rows[0].fields.len();
    if col_count == 0 {
        return Err(CsvError::syntax("CSV file has zero columns"));
    }

    // Infer types across all rows vs rows[1..].
    let mut all_types = vec![InferredKind::Empty; col_count];
    let mut tail_types = vec![InferredKind::Empty; col_count];

    for (r_idx, row) in rows.iter().enumerate() {
        if row.fields.len() != col_count {
            continue;
        }
        for (c, field) in row.fields.iter().enumerate() {
            let kind = classify_value(&field.bytes, field.was_quoted);
            all_types[c] = widen_kind(all_types[c], kind);
            if r_idx > 0 {
                tail_types[c] = widen_kind(tail_types[c], kind);
            }
        }
    }

    let has_header = match options.has_header {
        Some(explicit) => explicit,
        None => {
            if rows.len() == 1 {
                // Single-line file: treat as header-only if every column looks like a unique identifier.
                let all_ident = rows[0]
                    .fields
                    .iter()
                    .all(|f| looks_like_header_name(&f.bytes));
                let mut seen = std::collections::HashSet::new();
                let all_unique = rows[0]
                    .fields
                    .iter()
                    .all(|f| seen.insert(String::from_utf8_lossy(&f.bytes).to_ascii_lowercase()));
                all_ident && all_unique
            } else {
                // If skipping row 0 yields a strictly more specific (typed) column, row 0 is a header.
                let row0_blocks_type =
                    (0..col_count).any(|c| !all_types[c].is_typed() && tail_types[c].is_typed());
                if row0_blocks_type {
                    true
                } else {
                    // All-string table: check if row 0 has unique valid header names while row 1 does not look identical.
                    let all_ident = rows[0]
                        .fields
                        .iter()
                        .all(|f| looks_like_header_name(&f.bytes));
                    let mut seen = std::collections::HashSet::new();
                    let all_unique = rows[0].fields.iter().all(|f| {
                        seen.insert(String::from_utf8_lossy(&f.bytes).to_ascii_lowercase())
                    });
                    // Only infer header on all-string tables if every header is a clean identifier without spaces.
                    let clean_ident = all_ident
                        && all_unique
                        && rows[0].fields.iter().all(|f| {
                            std::str::from_utf8(&f.bytes).is_ok_and(|s| {
                                !s.is_empty()
                                    && s.len() <= 64
                                    && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                                    && (s.as_bytes()[0].is_ascii_alphabetic()
                                        || s.as_bytes()[0] == b'_')
                            })
                        });
                    clean_ident && !all_types.iter().any(|k| k.is_typed())
                }
            }
        }
    };

    let data_start_offset = if has_header {
        rows[0].end_offset
    } else {
        bom_offset
    };

    let final_kinds = if has_header { &tail_types } else { &all_types };
    let column_types: Vec<ColumnType> = final_kinds.iter().map(|k| k.to_column_type()).collect();

    let mut column_names = Vec::with_capacity(col_count);
    for (c, header_field) in rows[0].fields.iter().enumerate().take(col_count) {
        let name = if has_header {
            let raw = String::from_utf8_lossy(&header_field.bytes)
                .trim()
                .to_string();
            if raw.is_empty() {
                format!("f{c}")
            } else {
                raw
            }
        } else {
            format!("f{c}")
        };
        column_names.push(name);
    }

    let data_rows = if has_header {
        rows.len().saturating_sub(1)
    } else {
        rows.len()
    };
    let sample_data_bytes = rows
        .last()
        .map_or(0, |r| r.end_offset.saturating_sub(data_start_offset));
    let estimated_row_bytes = sample_data_bytes
        .checked_div(data_rows)
        .map_or(64, |v| v.max(16));

    // Reconcile quote mode with the SIMD scanner:
    // - TSV enables RFC-4180 quotes when properly quoted fields exist without literal unquoted
    //   `"` bytes, or when a properly quoted field embeds a delimiter or newline (preventing
    //   silent record splitting when mixed with a stray quote).
    // - Non-TSV disables quotes only when literal unquoted `"` bytes exist with no quoted fields.
    let has_quotes = if delimiter == b'\t' {
        (saw_quoted_field && !saw_unquoted_quote) || saw_structural_quoted_field
    } else {
        !saw_unquoted_quote || saw_quoted_field
    };

    Ok(SniffedSchema {
        delimiter,
        has_header,
        has_quotes,
        saw_unquoted_quote,
        data_start_offset,
        estimated_row_bytes,
        column_names,
        column_types,
    })
}
