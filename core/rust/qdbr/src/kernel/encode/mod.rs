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

//! Single-pass, resumable batch protocol encoders for PGWire (text & binary),
//! CSV export, and HTTP JSON.
//!
//! Designed so both consumer-side delivery (`PGPipelineEntry`,
//! `JsonQueryProcessorState`, `ExportQueryProcessor`) and driver-side parallel
//! morsel encoding call [`encode_batch_indexed`].

mod csv;
mod datetime;
mod escape;
#[cfg(feature = "jni-exports")]
pub mod ffi;
mod json;
mod pg;
#[cfg(test)]
mod tests;
mod values;

use crate::kernel::encode::values::{
    is_supported_column, prepare_column, BufWriter, PreparedColumn,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

/// Flag bit for `EncodeOptions` in JSON format: quote LONG values as strings (`quoteLargeNum=true`).
pub const FLAG_QUOTE_LARGE_NUM: i32 = 1;
/// Flag bit for `EncodeOptions` in JSON format: emit a leading comma before row 0.
pub const FLAG_HAS_PRECEDING_ROW: i32 = 2;

/// Flag bit in [`EncodeColSpec::flags`] for PGWire: encode this column in binary format.
pub const COL_FLAG_PG_BINARY: i32 = 1;

/// Wire protocol target format.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Format {
    /// PostgreSQL Wire Protocol `DataRow` (per-column text or binary via `COL_FLAG_PG_BINARY`).
    Pg,
    /// HTTP CSV export (`\r\n` terminated rows with configurable single-byte delimiter).
    Csv,
    /// HTTP JSON `dataset` array rows (`[col0,col1,...]`).
    Json,
}

impl Format {
    pub fn from_code(code: i32) -> KernelResult<Self> {
        match code {
            0 => Ok(Format::Pg),
            1 => Ok(Format::Csv),
            2 => Ok(Format::Json),
            other => Err(KernelError::invalid(format!(
                "unknown encode format code [format={other}]"
            ))),
        }
    }
}

/// Encoding options shared across calls.
#[derive(Copy, Clone, Debug)]
pub struct EncodeOptions {
    pub format: Format,
    pub is_quote_large_num: bool,
    pub has_preceding_row: bool,
    pub csv_delimiter: u8,
}

/// Per-output-column specification mapping an output position to an input [`ColumnDesc`].
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct EncodeColSpec {
    pub col_index: i32,
    pub flags: i32,
}

/// Status returned by [`encode_batch_indexed`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum EncodeStatus {
    /// All requested `max_rows` were encoded.
    Ok,
    /// Output buffer filled before finishing; `rows_written` complete rows were emitted.
    BufferFull,
    /// Unsupported column type/layout, row error, or oversized PG row; caller must use row path.
    Fallback,
}

/// Result of one [`encode_batch_indexed`] call.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct EncodeOutcome {
    pub rows_written: usize,
    pub bytes_written: usize,
    pub status: EncodeStatus,
}

/// Encodes up to `max_rows` starting at `start_row` into `out`.
///
/// Stops cleanly on a complete row boundary when `out` fills (`EncodeStatus::BufferFull`),
/// or returns `EncodeStatus::Fallback` with `rows_written == 0` when any column has row
/// errors or an unsupported type/layout so the caller falls back to the row path without
/// losing or duplicating any data.
///
/// # Safety
/// Every [`ColumnDesc`] referenced by `specs` must hold valid pointers and sizes for the
/// duration of the call, including symbol dictionaries and `VARCHAR_SLICE` targets.
#[cfg(test)]
pub unsafe fn encode_batch(
    columns: &[ColumnDesc],
    specs: &[EncodeColSpec],
    options: EncodeOptions,
    start_row: usize,
    max_rows: usize,
    out: &mut [u8],
) -> KernelResult<EncodeOutcome> {
    // SAFETY: forwarded to caller.
    unsafe { encode_batch_indexed(columns, specs, options, start_row, max_rows, out, None) }
}

/// Encodes up to `max_rows` starting at `start_row` into `out`, optionally recording each
/// completed row's cumulative end byte offset (`base + bytes_written`) into `row_ends`.
///
/// # Safety
/// Every [`ColumnDesc`] referenced by `specs` must hold valid pointers and sizes for the
/// duration of the call, including symbol dictionaries and `VARCHAR_SLICE` targets.
pub unsafe fn encode_batch_indexed(
    columns: &[ColumnDesc],
    specs: &[EncodeColSpec],
    options: EncodeOptions,
    start_row: usize,
    max_rows: usize,
    out: &mut [u8],
    row_ends: Option<(&mut [u32], u32)>,
) -> KernelResult<EncodeOutcome> {
    let (row_ends_ptr, row_ends_base) = match row_ends {
        Some((ends, base)) => {
            if ends.len() < max_rows {
                return Err(KernelError::invalid(format!(
                    "row_ends buffer too small [len={}, max_rows={max_rows}]",
                    ends.len()
                )));
            }
            let max_end = (base as u64)
                .checked_add(out.len() as u64)
                .filter(|&end| end <= i32::MAX as u64);
            if max_end.is_none() {
                return Err(KernelError::invalid(format!(
                    "encoded block offset overflows i32 [base={base}, out_cap={}]",
                    out.len()
                )));
            }
            (ends.as_mut_ptr(), base)
        }
        None => (std::ptr::null_mut(), 0),
    };

    if max_rows == 0 {
        return Ok(EncodeOutcome {
            rows_written: 0,
            bytes_written: 0,
            status: EncodeStatus::Ok,
        });
    }
    start_row
        .checked_add(max_rows)
        .ok_or_else(|| KernelError::invalid("encode row range overflows usize"))?;

    let is_pg = options.format == Format::Pg;
    let spec_count = specs.len();
    if is_pg && spec_count > i16::MAX as usize {
        return Ok(EncodeOutcome {
            rows_written: 0,
            bytes_written: 0,
            status: EncodeStatus::Fallback,
        });
    }

    // Validate support across all output columns before allocating or writing anything.
    for spec in specs {
        let idx = usize::try_from(spec.col_index)
            .ok()
            .filter(|&i| i < columns.len())
            .ok_or_else(|| {
                KernelError::invalid(format!(
                    "encode column index out of bounds [index={}, columns={}]",
                    spec.col_index,
                    columns.len()
                ))
            })?;
        if !is_supported_column(&columns[idx], is_pg) {
            return Ok(EncodeOutcome {
                rows_written: 0,
                bytes_written: 0,
                status: EncodeStatus::Fallback,
            });
        }
    }

    // Prepare columns on the stack for <= 32 output columns (zero heap allocation on hot path),
    // falling back to a Vec only for wider schemas.
    const STACK_COLS: usize = 32;
    let mut sym_cache_count = 0usize;
    // SAFETY: `out` is a valid mutable byte slice; `row_ends_ptr` and `row_ends_base` were validated above.
    let mut writer =
        unsafe { BufWriter::new(out.as_mut_ptr(), out.len(), row_ends_ptr, row_ends_base) };
    let tier = Tier::detect();

    if spec_count <= STACK_COLS {
        let mut stack_cols: [std::mem::MaybeUninit<PreparedColumn>; STACK_COLS] =
            [const { std::mem::MaybeUninit::uninit() }; STACK_COLS];
        let mut init_len = 0usize;
        for spec in specs {
            let desc = &columns[spec.col_index as usize];
            let is_binary = is_pg && (spec.flags & COL_FLAG_PG_BINARY) != 0;
            // SAFETY: forwarded to caller. `PreparedColumn` has no `Drop` glue.
            let col = unsafe {
                prepare_column(desc, is_binary, start_row, max_rows, &mut sym_cache_count)?
            };
            stack_cols[init_len].write(col);
            init_len += 1;
        }
        // SAFETY: `stack_cols[..init_len]` are all initialized.
        let cols_slice = unsafe {
            std::slice::from_raw_parts_mut(stack_cols.as_mut_ptr() as *mut PreparedColumn, init_len)
        };
        return dispatch(
            tier,
            EncodeTask {
                cols: cols_slice,
                options,
                start_row,
                max_rows,
                out: &mut writer,
            },
        );
    }

    let mut prepared_vec: Vec<PreparedColumn> = Vec::new();
    prepared_vec
        .try_reserve_exact(spec_count)
        .map_err(|_| KernelError::out_of_memory())?;
    for spec in specs {
        let desc = &columns[spec.col_index as usize];
        let is_binary = is_pg && (spec.flags & COL_FLAG_PG_BINARY) != 0;
        // SAFETY: forwarded to caller.
        let col =
            unsafe { prepare_column(desc, is_binary, start_row, max_rows, &mut sym_cache_count)? };
        prepared_vec.push(col);
    }

    dispatch(
        tier,
        EncodeTask {
            cols: &mut prepared_vec,
            options,
            start_row,
            max_rows,
            out: &mut writer,
        },
    )
}

struct EncodeTask<'a> {
    cols: &'a mut [PreparedColumn],
    options: EncodeOptions,
    start_row: usize,
    max_rows: usize,
    out: &'a mut BufWriter,
}

impl SimdTask for EncodeTask<'_> {
    type Output = KernelResult<EncodeOutcome>;

    #[inline(always)]
    fn run<I: Isa>(self, simd: I) -> KernelResult<EncodeOutcome> {
        match self.options.format {
            // SAFETY: caller of `encode_batch` guarantees live batch buffers.
            Format::Pg => unsafe {
                pg::encode(simd, self.cols, self.start_row, self.max_rows, self.out)
            },
            Format::Csv => unsafe {
                csv::encode(
                    simd,
                    self.cols,
                    self.options.csv_delimiter,
                    self.start_row,
                    self.max_rows,
                    self.out,
                )
            },
            Format::Json => unsafe {
                json::encode(
                    simd,
                    self.cols,
                    self.options.is_quote_large_num,
                    self.options.has_preceding_row,
                    self.start_row,
                    self.max_rows,
                    self.out,
                )
            },
        }
    }
}
