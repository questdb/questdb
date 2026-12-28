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

//! FFM entry point for batch protocol encoding (`NativeEncode.java`).

use crate::kernel::boundary::{
    assert_layout, live_mut, non_negative, read, slice_at, slice_at_mut,
};
use crate::kernel::encode::{
    encode_batch_indexed, EncodeColSpec, EncodeOptions, EncodeStatus, Format,
    FLAG_HAS_PRECEDING_ROW, FLAG_QUOTE_LARGE_NUM,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;

/// Result descriptor written by [`qdb_encode_batch`], as Java reads it.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct EncodeResultDesc {
    pub rows_written: i32,
    pub status: i32,
    pub bytes_written: i64,
}

// NativeEncode.java reads and writes these exact offsets.
assert_layout!(EncodeColSpec, 8, col_index = 0, flags = 4);

assert_layout!(
    EncodeResultDesc,
    16,
    rows_written = 0,
    status = 4,
    bytes_written = 8
);

/// Encodes up to `max_rows` starting at `start_row` from `columns` described by `col_specs`
/// into `[out_buf, out_buf + out_cap)`.
///
/// Writes `rows_written`, `status` (`0 = OK`, `1 = BUFFER_FULL`, `2 = FALLBACK`), and
/// `bytes_written` into `out_result`. Returns `0` on success or [`FAILED`] on invalid input.
///
/// # Safety
/// All pointers must reference valid memory for their stated counts and sizes for the
/// duration of the call.
#[no_mangle]
pub unsafe extern "C" fn qdb_encode_batch(
    columns: *const ColumnDesc,
    column_count: i32,
    col_specs: *const EncodeColSpec,
    spec_count: i32,
    format: i32,
    flags: i32,
    start_row: i32,
    max_rows: i32,
    out_buf: *mut u8,
    out_cap: i64,
    out_result: *mut EncodeResultDesc,
) -> i64 {
    read("native encode", || {
        // SAFETY: validated inside `encode_ffi`.
        unsafe {
            encode_ffi(
                columns,
                column_count,
                col_specs,
                spec_count,
                format,
                flags,
                start_row,
                max_rows,
                out_buf,
                out_cap,
                std::ptr::null_mut(),
                0,
                false,
                out_result,
            )
        }
    })
}

/// Encodes up to `max_rows` starting at `start_row` into `[out_buf, out_buf + out_cap)` and
/// records each completed row's cumulative byte end offset (`row_ends_base + pos`) into
/// `out_row_ends[0..rows_written)`.
///
/// # Safety
/// All pointers must reference valid memory for their stated counts and sizes for the
/// duration of the call.
#[no_mangle]
pub unsafe extern "C" fn qdb_encode_batch_indexed(
    columns: *const ColumnDesc,
    column_count: i32,
    col_specs: *const EncodeColSpec,
    spec_count: i32,
    format: i32,
    flags: i32,
    start_row: i32,
    max_rows: i32,
    out_buf: *mut u8,
    out_cap: i64,
    out_row_ends: *mut u32,
    row_ends_base: i32,
    out_result: *mut EncodeResultDesc,
) -> i64 {
    read("native encode indexed", || {
        // SAFETY: validated inside `encode_ffi`.
        unsafe {
            encode_ffi(
                columns,
                column_count,
                col_specs,
                spec_count,
                format,
                flags,
                start_row,
                max_rows,
                out_buf,
                out_cap,
                out_row_ends,
                row_ends_base,
                true,
                out_result,
            )
        }
    })
}

#[allow(clippy::too_many_arguments)]
unsafe fn encode_ffi(
    columns: *const ColumnDesc,
    column_count: i32,
    col_specs: *const EncodeColSpec,
    spec_count: i32,
    format: i32,
    flags: i32,
    start_row: i32,
    max_rows: i32,
    out_buf: *mut u8,
    out_cap: i64,
    out_row_ends: *mut u32,
    row_ends_base: i32,
    is_indexed: bool,
    out_result: *mut EncodeResultDesc,
) -> KernelResult<()> {
    let col_count = usize::try_from(non_negative(column_count as i64, "column_count")?)
        .map_err(|_| KernelError::invalid("column_count overflows usize"))?;
    let spec_count = usize::try_from(non_negative(spec_count as i64, "spec_count")?)
        .map_err(|_| KernelError::invalid("spec_count overflows usize"))?;
    let start_row = usize::try_from(non_negative(start_row as i64, "start_row")?)
        .map_err(|_| KernelError::invalid("start_row overflows usize"))?;
    let max_rows = usize::try_from(non_negative(max_rows as i64, "max_rows")?)
        .map_err(|_| KernelError::invalid("max_rows overflows usize"))?;
    let out_cap = usize::try_from(non_negative(out_cap, "out_cap")?)
        .map_err(|_| KernelError::invalid("out_cap overflows usize"))?;
    let base = u32::try_from(non_negative(row_ends_base as i64, "row_ends_base")?)
        .map_err(|_| KernelError::invalid("row_ends_base overflows u32"))?;

    let fmt = Format::from_code(format)?;
    let delimiter = ((flags >> 8) & 0xFF) as u8;
    let options = EncodeOptions {
        format: fmt,
        is_quote_large_num: (flags & FLAG_QUOTE_LARGE_NUM) != 0,
        has_preceding_row: (flags & FLAG_HAS_PRECEDING_ROW) != 0,
        csv_delimiter: if delimiter == 0 { b',' } else { delimiter },
    };

    // SAFETY: caller vouches for live descriptors and output buffers; bounds checked here.
    let cols = unsafe { slice_at(columns, col_count, "columns") }?;
    let specs = unsafe { slice_at(col_specs, spec_count, "col_specs") }?;
    let out = unsafe { slice_at_mut(out_buf, out_cap, "out_buf") }?;
    let row_ends = if is_indexed {
        Some((
            unsafe { slice_at_mut(out_row_ends, max_rows, "out_row_ends") }?,
            base,
        ))
    } else {
        None
    };
    let result = unsafe { live_mut(out_result, "out_result") }?;

    let outcome =
        unsafe { encode_batch_indexed(cols, specs, options, start_row, max_rows, out, row_ends)? };
    result.rows_written = outcome.rows_written as i32;
    result.status = match outcome.status {
        EncodeStatus::Ok => 0,
        EncodeStatus::BufferFull => 1,
        EncodeStatus::Fallback => 2,
    };
    result.bytes_written = outcome.bytes_written as i64;
    Ok(())
}
