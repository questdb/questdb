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

//! JNI bridge for `io.questdb.griffin.engine.table.csv.CsvNativeDecoder`.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::slice;

use jni::objects::JClass;
use jni::sys::{jboolean, jbyte, jint, jlong, JNI_FALSE, JNI_TRUE};
use jni::JNIEnv;
use qdb_core::cairo::CairoException;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};

use crate::allocator::QdbAllocator;
use crate::kernel::simd::Tier;
use crate::parquet_write::direct_sink::{
    cancel_flag_from_addr, ColBufDesc, PartitionMergePlan, SpillRunSet,
    SpilledNativePartitionMerger,
};

use super::batch::{CsvBatchBuffers, CsvColumnSpec, CsvCopyOptions};
use super::copy_ingest::{
    CopyColSpec, CopyIngestPlan, CopyIngestSession, CopyIngestStats, CopyIngestSymbolRemap,
    COPY_ERR_COL_SYNTAX, COPY_ERR_FALLBACK, COPY_ERR_NONE, COPY_ERR_OOM, COPY_ERR_TS_OOB,
    COPY_ERR_TS_PARSE,
};
use super::file_stream::CsvInputSource;
use super::simd_scan::{
    find_first_unquoted_nl, find_last_unquoted_nl, scan_chunk_boundary, scan_quote_parity,
};
use super::sniffer::{sniff_sample_with_eof, SniffOptions};
use super::{CsvError, CsvResult};

fn throw_csv_err<T: Default>(env: &mut JNIEnv, err: CsvError) -> T {
    CairoException::new(err.message)
        .out_of_memory(err.is_oom)
        .throw(env)
}

/// Sniffs schema from `buf_addr[..buf_len]` and writes serialized metadata into
/// a heap-allocated `SniffResultBuf` (returned as a raw pointer; freed via
/// `destroySniffResult`).
pub struct SniffResultBuf {
    bytes: Vec<u8>,
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_sniffSample(
    mut env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
    explicit_delim: jint,
    explicit_header: jint,
    is_full_file: jboolean,
) -> *mut SniffResultBuf {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(
        || -> Result<*mut SniffResultBuf, CsvError> {
            if buf_len < 0 || (buf_len > 0 && buf_addr.is_null()) {
                return Err(CsvError::invalid_config(
                    "invalid sample buffer passed to CSV sniffer",
                ));
            }
            let sample = if buf_len == 0 {
                &[][..]
            } else {
                // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
                unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) }
            };

            let options = SniffOptions {
                delimiter: if (0..=127).contains(&explicit_delim) {
                    Some(explicit_delim as u8)
                } else {
                    None
                },
                has_header: match explicit_header {
                    0 => Some(false),
                    1 => Some(true),
                    _ => None,
                },
            };

            let sniffed = sniff_sample_with_eof(sample, options, is_full_file != 0)?;

            // Binary wire format for Java:
            // [u8 delimiter, u8 has_header, u8 has_quotes, u8 saw_unquoted_quote,
            //  u32 col_count, u64 data_start_offset, u64 estimated_row_bytes,
            //  for each col: (i32 col_type, u32 name_len, [u8; name_len])]
            let mut out = Vec::with_capacity(24 + sniffed.column_names.len() * 24);
            out.push(sniffed.delimiter);
            out.push(u8::from(sniffed.has_header));
            out.push(u8::from(sniffed.has_quotes));
            out.push(u8::from(sniffed.saw_unquoted_quote));
            out.extend_from_slice(&(sniffed.column_names.len() as u32).to_le_bytes());
            out.extend_from_slice(&(sniffed.data_start_offset as u64).to_le_bytes());
            out.extend_from_slice(&(sniffed.estimated_row_bytes as u64).to_le_bytes());
            for (name, col_type) in sniffed.column_names.iter().zip(sniffed.column_types.iter()) {
                out.extend_from_slice(&col_type.code().to_le_bytes());
                let name_bytes = name.as_bytes();
                out.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(name_bytes);
            }

            Ok(Box::into_raw(Box::new(SniffResultBuf { bytes: out })))
        },
    )) {
        Ok(Ok(ptr)) => ptr,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => CairoException::new("panic in CsvNativeDecoder.sniffSample").throw(env),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_sniffResultPtr(
    _env: JNIEnv,
    _class: JClass,
    handle: *const SniffResultBuf,
) -> jlong {
    // SAFETY: valid handle returned by `sniffSample`.
    unsafe { handle.as_ref() }.map_or(0, |b| b.bytes.as_ptr() as jlong)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_sniffResultLen(
    _env: JNIEnv,
    _class: JClass,
    handle: *const SniffResultBuf,
) -> jlong {
    // SAFETY: valid handle returned by `sniffSample`.
    unsafe { handle.as_ref() }.map_or(0, |b| b.bytes.len() as jlong)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_destroySniffResult(
    _env: JNIEnv,
    _class: JClass,
    handle: *mut SniffResultBuf,
) {
    if !handle.is_null() {
        // SAFETY: handle was allocated by `Box::into_raw` in `sniffSample`.
        unsafe {
            drop(Box::from_raw(handle));
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_scanQuoteParity(
    mut env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
) -> jint {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> jint {
        if buf_len <= 0 || buf_addr.is_null() {
            return 0;
        }
        // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
        let bytes = unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) };
        scan_quote_parity(bytes, Tier::detect()) as jint
    })) {
        Ok(res) => res,
        Err(_) => CairoException::new("panic in CsvNativeDecoder.scanQuoteParity").throw(env),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_findFirstUnquotedNewline(
    mut env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
    start_in_quote: jboolean,
    has_quotes: jboolean,
) -> jlong {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> jlong {
        if buf_len <= 0 || buf_addr.is_null() {
            return -1;
        }
        // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
        let bytes = unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) };
        find_first_unquoted_nl(bytes, start_in_quote != 0, has_quotes != 0, Tier::detect())
            .map_or(-1, |off| off as jlong)
    })) {
        Ok(res) => res,
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.findFirstUnquotedNewline").throw(env)
        }
    }
}

/// Scans `buf_addr[..buf_len]` once and returns:
/// - If an unquoted `\n` was found at `off`: `(off << 1) | (end_in_quote ? 1 : 0)` (>= 0)
/// - If no unquoted `\n` was found: `-1` when `end_in_quote == false`, `-2` when `end_in_quote == true`
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_findLastUnquotedNewline(
    mut env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
    start_in_quote: jboolean,
    has_quotes: jboolean,
) -> jlong {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> jlong {
        if buf_len <= 0 || buf_addr.is_null() {
            return if start_in_quote != 0 { -2 } else { -1 };
        }
        // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
        let bytes = unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) };
        let (last_nl, end_in_quote) =
            find_last_unquoted_nl(bytes, start_in_quote != 0, has_quotes != 0, Tier::detect());
        match last_nl {
            Some(off) => ((off as jlong) << 1) | jlong::from(end_in_quote),
            None => {
                if end_in_quote {
                    -2
                } else {
                    -1
                }
            }
        }
    })) {
        Ok(res) => res,
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.findLastUnquotedNewline").throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_createBatchBuffers(
    mut env: JNIEnv,
    _class: JClass,
    allocator_ptr: *const QdbAllocator,
    proj_file_cols_addr: *const jint,
    proj_col_types_addr: *const jint,
    num_proj_cols: jint,
) -> *mut CsvBatchBuffers {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(
        || -> Result<*mut CsvBatchBuffers, CsvError> {
            if allocator_ptr.is_null() || num_proj_cols < 0 {
                return Err(CsvError::invalid_config(
                    "invalid arguments to createBatchBuffers",
                ));
            }
            // SAFETY: caller passes a valid `*const QdbAllocator`.
            let allocator = unsafe { &*allocator_ptr }.clone();
            let specs = read_specs(proj_file_cols_addr, proj_col_types_addr, num_proj_cols)?;
            let bufs = CsvBatchBuffers::new(allocator, &specs)?;
            Ok(Box::into_raw(Box::new(bufs)))
        },
    )) {
        Ok(Ok(ptr)) => ptr,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => CairoException::new("panic in CsvNativeDecoder.createBatchBuffers").throw(env),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_createCopyBatchBuffers(
    mut env: JNIEnv,
    _class: JClass,
    allocator_ptr: *const QdbAllocator,
    proj_file_cols_addr: *const jint,
    proj_col_types_addr: *const jint,
    num_proj_cols: jint,
) -> *mut CsvBatchBuffers {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(
        || -> Result<*mut CsvBatchBuffers, CsvError> {
            if allocator_ptr.is_null() || num_proj_cols < 0 {
                return Err(CsvError::invalid_config(
                    "invalid arguments to createCopyBatchBuffers",
                ));
            }
            // SAFETY: caller passes a valid `*const QdbAllocator`.
            let allocator = unsafe { &*allocator_ptr }.clone();
            let specs = read_specs(proj_file_cols_addr, proj_col_types_addr, num_proj_cols)?;
            let bufs = CsvBatchBuffers::new_for_copy(allocator, &specs)?;
            Ok(Box::into_raw(Box::new(bufs)))
        },
    )) {
        Ok(Ok(ptr)) => ptr,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.createCopyBatchBuffers").throw(env)
        }
    }
}

/// Scans `buf_addr[..buf_len]` once in SIMD to verify serial COPY eligibility.
/// Returns `-1` when bare `\r`, mid-field/non-RFC quotes, or an unclosed quote at EOF
/// require falling back to legacy `TextLoader`; `0` when eligible with no quotes;
/// `1` when eligible with RFC-4180 quotes.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_scanCopyPreflight(
    mut env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
    delimiter: jbyte,
) -> jint {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<jint, CsvError> {
        if buf_len < 0 || (buf_len > 0 && buf_addr.is_null()) {
            return Err(CsvError::invalid_config(
                "invalid buffer passed to CsvNativeDecoder.scanCopyPreflight",
            ));
        }
        if buf_len == 0 {
            return Ok(0);
        }
        // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
        let bytes = unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) };
        let st = scan_chunk_boundary(bytes, delimiter as u8, None, None, None, Tier::detect());
        if st.had_bare_cr_even || st.had_non_rfc_quote_even || st.quote_parity != 0 {
            Ok(-1)
        } else if st.had_quotes {
            Ok(1)
        } else {
            Ok(0)
        }
    })) {
        Ok(Ok(res)) => res,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => CairoException::new("panic in CsvNativeDecoder.scanCopyPreflight").throw(env),
    }
}

/// Scans `buf_addr[..buf_len]` in one SIMD pass to detect non-RFC-4180 quotes
/// (an opening `"` in the middle of an unquoted field or non-delimiter text
/// after a closing `"`) when a carried record crosses a chunk boundary inside quotes.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_hasMalformedQuote(
    mut env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
    delimiter: jbyte,
    prev_byte: jint,
    is_start_in_quote: jboolean,
) -> jboolean {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<jboolean, CsvError> {
        if buf_len < 0 || (buf_len > 0 && buf_addr.is_null()) {
            return Err(CsvError::invalid_config(
                "invalid buffer passed to CsvNativeDecoder.hasMalformedQuote",
            ));
        }
        if buf_len == 0 {
            return Ok(JNI_FALSE);
        }
        // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
        let bytes = unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) };
        let prev = if prev_byte >= 0 {
            Some(prev_byte as u8)
        } else {
            None
        };
        let st = scan_chunk_boundary(bytes, delimiter as u8, prev, None, None, Tier::detect());
        let is_bad = if is_start_in_quote != 0 {
            st.had_non_rfc_quote_odd
        } else {
            st.had_non_rfc_quote_even
        };
        Ok(if is_bad { JNI_TRUE } else { JNI_FALSE })
    })) {
        Ok(Ok(res)) => res,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => CairoException::new("panic in CsvNativeDecoder.hasMalformedQuote").throw(env),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_destroyBatchBuffers(
    _env: JNIEnv,
    _class: JClass,
    buffers_ptr: *mut CsvBatchBuffers,
) {
    if !buffers_ptr.is_null() {
        // SAFETY: allocated by `Box::into_raw` in `createBatchBuffers`.
        unsafe {
            drop(Box::from_raw(buffers_ptr));
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_retainedCapacity(
    _env: JNIEnv,
    _class: JClass,
    buffers_ptr: *const CsvBatchBuffers,
) -> jlong {
    // SAFETY: valid pointer returned by `createBatchBuffers`.
    unsafe { buffers_ptr.as_ref() }.map_or(0, |b| b.retained_capacity() as jlong)
}

/// Parses up to `max_rows` rows from `input_addr[cursor_offset..end_offset]`
/// directly into `buffers_ptr` and writes the output layout descriptor into
/// `out_desc_addr`:
/// - `out_desc[0]`: `next_cursor_offset`
/// - `out_desc[1]`: `rows_parsed`
/// - For each projected column `i` in `0..num_proj_cols`:
///   - `out_desc[2 + 4*i + 0]`: `data_ptr`
///   - `out_desc[2 + 4*i + 1]`: `data_len`
///   - `out_desc[2 + 4*i + 2]`: `aux_ptr`
///   - `out_desc[2 + 4*i + 3]`: `aux_len`
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_parseBatch(
    mut env: JNIEnv,
    _class: JClass,
    buffers_ptr: *mut CsvBatchBuffers,
    input_addr: *const u8,
    cursor_offset: jlong,
    end_offset: jlong,
    is_eof: jboolean,
    delimiter: jbyte,
    has_quotes: jboolean,
    detect_unexpected_quotes: jboolean,
    num_file_cols: jint,
    max_rows: jint,
    out_desc_addr: *mut jlong,
) -> jint {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<jint, CsvError> {
        if buffers_ptr.is_null()
            || out_desc_addr.is_null()
            || cursor_offset < 0
            || end_offset < cursor_offset
            || num_file_cols <= 0
            || max_rows < 0
        {
            return Err(CsvError::invalid_config(
                "invalid arguments to CsvNativeDecoder.parseBatch",
            ));
        }
        if end_offset > 0 && input_addr.is_null() {
            return Err(CsvError::invalid_config(
                "null input address in CsvNativeDecoder.parseBatch",
            ));
        }

        // SAFETY: caller guarantees `buffers_ptr` is uniquely owned by this driver for this call.
        let buffers = unsafe { &mut *buffers_ptr };
        let num_proj_cols = buffers.column_count();
        let input = if end_offset == 0 {
            &[][..]
        } else {
            // SAFETY: caller guarantees `input_addr` is readable up to `end_offset`.
            unsafe { slice::from_raw_parts(input_addr, end_offset as usize) }
        };

        let mut cursor = cursor_offset as usize;
        let rows = buffers.parse_batch_with_quote_check(
            input,
            &mut cursor,
            end_offset as usize,
            is_eof != 0,
            delimiter as u8,
            has_quotes != 0,
            detect_unexpected_quotes != 0,
            num_file_cols as usize,
            max_rows as usize,
            Tier::detect(),
        )?;

        let desc_len = 2 + 4 * num_proj_cols;
        // SAFETY: caller guarantees `out_desc_addr` holds at least `2 + 4 * num_proj_cols` longs.
        let desc = unsafe { slice::from_raw_parts_mut(out_desc_addr, desc_len) };
        desc[0] = cursor as jlong;
        desc[1] = rows as jlong;
        for i in 0..num_proj_cols {
            let base = 2 + 4 * i;
            desc[base] = buffers.column_data_ptr(i) as jlong;
            desc[base + 1] = buffers.column_data_len(i) as jlong;
            desc[base + 2] = buffers.column_aux_ptr(i) as jlong;
            desc[base + 3] = buffers.column_aux_len(i) as jlong;
        }

        Ok(rows as jint)
    })) {
        Ok(Ok(rows)) => rows,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => CairoException::new("panic in CsvNativeDecoder.parseBatch").throw(env),
    }
}

fn read_specs(
    proj_file_cols_addr: *const jint,
    proj_col_types_addr: *const jint,
    num_proj_cols: jint,
) -> Result<Vec<CsvColumnSpec>, CsvError> {
    let n = num_proj_cols as usize;
    if n == 0 {
        return Ok(Vec::new());
    }
    if proj_file_cols_addr.is_null() || proj_col_types_addr.is_null() {
        return Err(CsvError::invalid_config(
            "projected column arrays cannot be null when num_proj_cols > 0",
        ));
    }
    // SAFETY: caller guarantees both arrays hold at least `n` ints.
    let file_cols = unsafe { slice::from_raw_parts(proj_file_cols_addr, n) };
    let col_types = unsafe { slice::from_raw_parts(proj_col_types_addr, n) };
    let mut specs = Vec::with_capacity(n);
    for i in 0..n {
        if file_cols[i] < 0 {
            return Err(CsvError::invalid_config("negative file column index"));
        }
        let col_type: ColumnType = col_types[i].try_into().map_err(|_| {
            CsvError::invalid_config(format!("invalid column type {}", col_types[i]))
        })?;
        specs.push(CsvColumnSpec { file_col_idx: file_cols[i] as usize, col_type });
    }
    Ok(specs)
}

/// Parses up to `max_rows` rows using QuestDB `COPY` semantics (`SerialCsvFileImporter` /
/// `PARTITION BY NONE`) and writes `[next_cursor, rows_valid, rows_seen, ts_errors,
/// col_errors, error_kind, error_line_num, error_byte_offset, error_file_col_idx, 0,
/// (data_ptr, data_len, aux_ptr, aux_len)*]` into `out_desc_addr`.
/// Returns `rows_valid` on success or `-1` on structured `ABORT` / fallback error (with error
/// metadata written to `out_desc[5..9]`). Throws `CairoException` on OOM or invalid arguments.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_parseBatchCopy(
    mut env: JNIEnv,
    _class: JClass,
    buffers_ptr: *mut CsvBatchBuffers,
    input_addr: *const u8,
    cursor_offset: jlong,
    end_offset: jlong,
    is_eof: jboolean,
    delimiter: jbyte,
    has_quotes: jboolean,
    num_file_cols: jint,
    max_rows: jint,
    col_ts_modes_addr: *const u8,
    skip_bad_rows: jboolean,
    designated_ts_proj_idx: jint,
    designated_ts_is_nano: jboolean,
    start_line_num: jlong,
    has_omitted_cols: jboolean,
    out_desc_addr: *mut jlong,
) -> jint {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<jint, CsvError> {
        if buffers_ptr.is_null()
            || out_desc_addr.is_null()
            || cursor_offset < 0
            || end_offset < cursor_offset
            || num_file_cols <= 0
            || max_rows < 0
        {
            return Err(CsvError::invalid_config(
                "invalid arguments to CsvNativeDecoder.parseBatchCopy",
            ));
        }
        if end_offset > 0 && input_addr.is_null() {
            return Err(CsvError::invalid_config(
                "null input address in CsvNativeDecoder.parseBatchCopy",
            ));
        }

        // SAFETY: caller guarantees `buffers_ptr` is uniquely owned for this call.
        let buffers = unsafe { &mut *buffers_ptr };
        let num_proj_cols = buffers.column_count();
        let input = if end_offset == 0 {
            &[][..]
        } else {
            // SAFETY: caller guarantees `input_addr` is readable up to `end_offset`.
            unsafe { slice::from_raw_parts(input_addr, end_offset as usize) }
        };
        let col_ts_modes: &[u8] = if num_proj_cols == 0 || col_ts_modes_addr.is_null() {
            &[]
        } else {
            // SAFETY: caller guarantees `col_ts_modes_addr` holds `num_proj_cols` bytes.
            unsafe { slice::from_raw_parts(col_ts_modes_addr, num_proj_cols) }
        };

        let designated_ts_proj =
            if designated_ts_proj_idx >= 0 && (designated_ts_proj_idx as usize) < num_proj_cols {
                Some(designated_ts_proj_idx as usize)
            } else {
                None
            };

        let desc_len = 10 + 4 * num_proj_cols;
        // SAFETY: caller guarantees `out_desc_addr` holds at least `10 + 4 * num_proj_cols` longs.
        let desc = unsafe { slice::from_raw_parts_mut(out_desc_addr, desc_len) };

        let mut cursor = cursor_offset as usize;
        let opts = CsvCopyOptions {
            skip_bad_rows: skip_bad_rows != 0,
            designated_ts_proj_idx: designated_ts_proj,
            designated_ts_is_nano: designated_ts_is_nano != 0,
            col_ts_modes,
            start_line_num: start_line_num.max(0) as u64,
            has_omitted_cols: has_omitted_cols != 0,
        };

        match buffers.parse_batch_copy(
            input,
            &mut cursor,
            end_offset as usize,
            is_eof != 0,
            delimiter as u8,
            has_quotes != 0,
            num_file_cols as usize,
            max_rows as usize,
            opts,
            Tier::detect(),
        ) {
            Ok(outcome) => {
                desc[0] = cursor as jlong;
                desc[1] = outcome.rows_valid as jlong;
                desc[2] = outcome.rows_seen as jlong;
                desc[3] = outcome.ts_errors as jlong;
                desc[4] = outcome.col_errors as jlong;
                desc[5] = COPY_ERR_NONE;
                desc[6] = 0;
                desc[7] = 0;
                desc[8] = 0;
                desc[9] = 0;
                for i in 0..num_proj_cols {
                    let base = 10 + 4 * i;
                    desc[base] = buffers.column_data_ptr(i) as jlong;
                    desc[base + 1] = buffers.column_data_len(i) as jlong;
                    desc[base + 2] = buffers.column_aux_ptr(i) as jlong;
                    desc[base + 3] = buffers.column_aux_len(i) as jlong;
                }
                Ok(outcome.rows_valid as jint)
            }
            Err(err) => {
                if err.is_oom {
                    return Err(CsvError {
                        is_oom: true,
                        is_fallback: false,
                        message: err.message,
                    });
                }
                desc[0] = cursor as jlong;
                desc[1] = 0;
                desc[2] = 0;
                desc[3] = 0;
                desc[4] = 0;
                desc[5] = if err.is_fallback {
                    COPY_ERR_FALLBACK
                } else if err.is_ts_error {
                    if err.is_ts_oob {
                        COPY_ERR_TS_OOB
                    } else {
                        COPY_ERR_TS_PARSE
                    }
                } else {
                    COPY_ERR_COL_SYNTAX
                };
                desc[6] = err.line_num as jlong;
                desc[7] = err.byte_offset as jlong;
                desc[8] = err.file_col_idx as jlong;
                desc[9] = 0;
                Ok(-1)
            }
        }
    })) {
        Ok(Ok(rows)) => rows,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => CairoException::new("panic in CsvNativeDecoder.parseBatchCopy").throw(env),
    }
}

/// Helper to parse Java's `CopyIngestSymbolRemap` array into `Vec<Option<&[i32]>>`.
unsafe fn parse_copy_symbol_remaps<'a>(
    sym_remaps_ptr: *const CopyIngestSymbolRemap,
    sym_remap_count: jint,
    target_col_count: jint,
) -> CsvResult<Vec<Option<&'a [i32]>>> {
    if sym_remap_count < 0 || target_col_count <= 0 {
        return Err(CsvError::invalid_config("invalid symbol remap arguments"));
    }
    if sym_remap_count > 0 && sym_remaps_ptr.is_null() {
        return Err(CsvError::invalid_config("null symbol remaps pointer"));
    }
    let col_cnt = target_col_count as usize;
    let mut unified_to_global: Vec<Option<&'a [i32]>> = vec![None; col_cnt];
    if sym_remap_count > 0 {
        let remaps = unsafe { slice::from_raw_parts(sym_remaps_ptr, sym_remap_count as usize) };
        for r in remaps {
            if r.target_col_idx < 0 || (r.target_col_idx as usize) >= col_cnt {
                return Err(CsvError::invalid_config(
                    "symbol remap column index out of bounds",
                ));
            }
            let ci = r.target_col_idx as usize;
            if r.remap_len > 0 && r.remap_ptr == 0 {
                return Err(CsvError::invalid_config(
                    "null symbol remap pointer with non-zero length",
                ));
            }
            if r.remap_len > 0 {
                let s = unsafe {
                    slice::from_raw_parts(r.remap_ptr as *const i32, r.remap_len as usize)
                };
                unified_to_global[ci] = Some(s);
            } else {
                unified_to_global[ci] = Some(&[]);
            }
        }
    }
    Ok(unified_to_global)
}

/// Plans speculative byte boundaries across `1..=worker_count` CSV slices without spawning
/// threads (ZERO Rayon). Java drives [`copyIngestParseSlice`] in parallel across
/// `0..copyIngestPlanGetSliceCount(planPtr)` on `CopyImportParallelRunner`, then calls
/// [`copyIngestReconcileSlices`] (or [`copyIngestPlanDestroy`] on error/cancel).
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestPlanCreate(
    mut env: JNIEnv,
    _class: JClass,
    allocator_ptr: *const QdbAllocator,
    table_name_ptr: *const u8,
    table_name_len: jint,
    col_count: jint,
    col_names_ptr: *const u8,
    col_names_len: jint,
    col_meta_ptr: *const i64,
    ts_col_idx: jint,
    partition_by: jint,
    is_nano_ts: jboolean,
    input_addr: *const u8,
    input_len: jlong,
    file_path_ptr: *const u8,
    file_path_len: jint,
    data_start: jlong,
    start_line_num: jlong,
    delimiter: jbyte,
    num_file_cols: jint,
    skip_bad_rows: jboolean,
    worker_count: jint,
    spill_dir_ptr: *const u8,
    spill_dir_len: jint,
    spill_budget_bytes: jlong,
    ram_spill_budget_bytes: jlong,
) -> *mut CopyIngestPlan {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(
        || -> Result<*mut CopyIngestPlan, CsvError> {
            if allocator_ptr.is_null()
                || col_count <= 0
                || col_meta_ptr.is_null()
                || table_name_ptr.is_null()
                || table_name_len <= 0
                || col_names_ptr.is_null()
                || col_names_len < 0
                || ts_col_idx < 0
                || ts_col_idx >= col_count
                || input_len < 0
                || data_start < 0
                || data_start > input_len
                || num_file_cols <= 0
                || file_path_len < 0
                || spill_dir_len < 0
                || spill_budget_bytes < 0
                || ram_spill_budget_bytes < 0
            {
                return Err(CsvError::invalid_config(
                    "invalid arguments to CsvNativeDecoder.copyIngestPlanCreate",
                ));
            }

            let input_file_path = if input_len > 0 && input_addr.is_null() {
                if file_path_ptr.is_null() || file_path_len <= 0 {
                    return Err(CsvError::invalid_config(
                    "null input address and empty file path in CsvNativeDecoder.copyIngestPlanCreate",
                ));
                }
                // SAFETY: caller guarantees valid UTF-8 path bytes for this JNI call.
                let path_str = unsafe {
                    std::str::from_utf8(slice::from_raw_parts(
                        file_path_ptr,
                        file_path_len as usize,
                    ))
                }
                .map_err(|e| {
                    CsvError::invalid_config(format!("invalid CSV file path UTF-8: {e}"))
                })?;
                Some(PathBuf::from(path_str))
            } else {
                None
            };

            if spill_dir_len > 0 && spill_dir_ptr.is_null() {
                return Err(CsvError::invalid_config(
                    "null spill_dir_ptr with non-zero spill_dir_len in CsvNativeDecoder.copyIngestPlanCreate",
                ));
            }
            let spill_dir = if spill_dir_len > 0 && spill_budget_bytes > 0 {
                // SAFETY: caller guarantees valid UTF-8 path bytes for this JNI call.
                let dir_str = unsafe {
                    std::str::from_utf8(slice::from_raw_parts(
                        spill_dir_ptr,
                        spill_dir_len as usize,
                    ))
                }
                .map_err(|e| CsvError::invalid_config(format!("invalid spill dir UTF-8: {e}")))?;
                Some(PathBuf::from(dir_str))
            } else {
                None
            };

            // SAFETY: caller guarantees valid pointers for the duration of this JNI call.
            let allocator = unsafe { &*allocator_ptr }.clone();
            let table_name = unsafe {
                std::str::from_utf8(slice::from_raw_parts(
                    table_name_ptr,
                    table_name_len as usize,
                ))
            }
            .map_err(|e| CsvError::invalid_config(format!("invalid table name UTF-8: {e}")))?
            .to_string();

            let col_names_bytes =
                unsafe { slice::from_raw_parts(col_names_ptr, col_names_len as usize) };
            let col_meta = unsafe { slice::from_raw_parts(col_meta_ptr, (col_count as usize) * 5) };
            let mut specs = Vec::with_capacity(col_count as usize);
            let mut name_pos = 0usize;
            for i in 0..col_count as usize {
                let raw_name_len = col_meta[i * 5];
                if raw_name_len < 0 {
                    return Err(CsvError::invalid_config("negative column name length"));
                }
                let name_len = raw_name_len as usize;
                let col_id = col_meta[i * 5 + 1] as i32;
                let col_type_code = col_meta[i * 5 + 2] as i32;
                let enc_and_flags = col_meta[i * 5 + 3] as u64;
                let file_col_and_mode = col_meta[i * 5 + 4] as u64;

                let parquet_encoding_config = enc_and_flags as i32;
                let is_bloom_filter = ((enc_and_flags >> 32) & 1) != 0;
                let raw_file_col = (file_col_and_mode & 0xFFFF_FFFF) as i32;
                if raw_file_col >= num_file_cols {
                    return Err(CsvError::invalid_config(format!(
                        "file column index {raw_file_col} out of bounds {num_file_cols}"
                    )));
                }
                let file_col_idx = if raw_file_col >= 0 {
                    Some(raw_file_col as usize)
                } else {
                    None
                };
                let ts_format_mode = ((file_col_and_mode >> 32) & 0xFF) as u8;

                let Some(name_end) = name_pos.checked_add(name_len) else {
                    return Err(CsvError::invalid_config("column name length overflow"));
                };
                if name_end > col_names_bytes.len() {
                    return Err(CsvError::invalid_config("column name slice out of bounds"));
                }
                let name = std::str::from_utf8(&col_names_bytes[name_pos..name_end])
                    .map_err(|e| {
                        CsvError::invalid_config(format!("invalid column name UTF-8: {e}"))
                    })?
                    .to_string();
                name_pos = name_end;

                let col_type: ColumnType = (col_type_code
                    & crate::parquet_write::schema::COLUMN_TYPE_ID_MASK)
                    .try_into()
                    .map_err(|_| {
                        CsvError::invalid_config(format!("invalid column type {col_type_code}"))
                    })?;
                specs.push(CopyColSpec {
                    name,
                    col_id,
                    col_type,
                    file_col_idx,
                    ts_format_mode,
                    parquet_encoding_config,
                    is_bloom_filter,
                    is_designated_timestamp: i == ts_col_idx as usize,
                });
            }

            if specs[ts_col_idx as usize].col_type.tag() != ColumnTypeTag::Timestamp {
                return Err(CsvError::invalid_config(
                    "designated timestamp column must have TIMESTAMP type",
                ));
            }

            let source = if let Some(ref path) = input_file_path {
                match CsvInputSource::open_file(path, input_len as u64) {
                    Ok(src) => src,
                    Err(_) => {
                        return Ok(Box::into_raw(Box::new(CopyIngestPlan::with_io_error(
                            allocator,
                            specs.len(),
                        ))));
                    }
                }
            } else if input_len == 0 {
                CsvInputSource::Memory(&[])
            } else {
                // SAFETY: Java keeps `input_addr` alive until `copyIngestReconcileSlices` or
                // `copyIngestPlanDestroy` returns.
                let slice = unsafe { slice::from_raw_parts(input_addr, input_len as usize) };
                CsvInputSource::Memory(slice)
            };

            let plan = CopyIngestPlan::create(
                allocator,
                table_name,
                specs,
                ts_col_idx as usize,
                partition_by,
                is_nano_ts != 0,
                source,
                data_start as u64,
                start_line_num.max(0) as u64,
                delimiter as u8,
                num_file_cols as usize,
                skip_bad_rows != 0,
                worker_count.max(1) as usize,
                spill_dir,
                spill_budget_bytes as usize,
                ram_spill_budget_bytes as usize,
            );
            Ok(Box::into_raw(Box::new(plan)))
        },
    )) {
        Ok(Ok(ptr)) => ptr,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => CairoException::new("panic in CsvNativeDecoder.copyIngestPlanCreate").throw(env),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestPlanGetSliceCount(
    _env: JNIEnv,
    _class: JClass,
    plan_ptr: *const CopyIngestPlan,
) -> jint {
    catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: valid handle returned by `copyIngestPlanCreate`.
        unsafe { plan_ptr.as_ref() }.map_or(0, |p| p.slice_count() as jint)
    }))
    .unwrap_or(0)
}

/// Pure single-threaded SIMD CSV slice parse kernel for `slice_idx`.
/// Safe to invoke concurrently across Java `CopyImportParallelRunner` threads for distinct `slice_idx`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestParseSlice(
    mut env: JNIEnv,
    _class: JClass,
    plan_ptr: *const CopyIngestPlan,
    slice_idx: jint,
    cancel_flag_addr: jlong,
) {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<(), CsvError> {
        if plan_ptr.is_null() || slice_idx < 0 {
            return Err(CsvError::invalid_config(
                "invalid arguments to CsvNativeDecoder.copyIngestParseSlice",
            ));
        }
        // SAFETY: `plan_ptr` is immutable during Phase 1 fan-out; `slice_idx` is unique per thread.
        let plan = unsafe { &*plan_ptr };
        let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
        plan.parse_slice(slice_idx as usize, cancel_flag)
    })) {
        Ok(Ok(())) => {}
        Ok(Err(err)) => throw_csv_err::<()>(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestParseSlice").throw::<()>(env);
        }
    }
}

/// Runs Phase 2 boundary reconciliation & symbol dictionary unification, consuming `plan_ptr`
/// unconditionally, writing `CopyIngestStats` into `out_stats_addr`, and returning the
/// `*mut CopyIngestSession` handle (or null on structured error; throws `CairoException` on OOM).
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestReconcileSlices(
    mut env: JNIEnv,
    _class: JClass,
    plan_ptr: *mut CopyIngestPlan,
    out_stats_addr: *mut CopyIngestStats,
    cancel_flag_addr: jlong,
) -> *mut CopyIngestSession {
    let env = &mut env;
    if plan_ptr.is_null() || out_stats_addr.is_null() {
        if !plan_ptr.is_null() {
            let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
                drop(Box::from_raw(plan_ptr));
            }));
        }
        return CairoException::new("invalid arguments in copyIngestReconcileSlices").throw(env);
    }
    match catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: takes exclusive ownership of `plan_ptr`; always freed.
        let plan = unsafe { Box::from_raw(plan_ptr) };
        let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
        plan.reconcile(cancel_flag)
    })) {
        Ok(Ok(session)) => {
            // SAFETY: `out_stats_addr` is non-null and writable.
            unsafe {
                out_stats_addr.write_unaligned(session.stats());
            }
            Box::into_raw(Box::new(session))
        }
        Ok(Err(err_stats)) => {
            // SAFETY: `out_stats_addr` is non-null and writable.
            unsafe {
                out_stats_addr.write_unaligned(err_stats);
            }
            if err_stats.error_kind == COPY_ERR_OOM {
                return throw_csv_err(env, CsvError::out_of_memory());
            }
            std::ptr::null_mut()
        }
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestReconcileSlices").throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestPlanDestroy(
    _env: JNIEnv,
    _class: JClass,
    plan_ptr: *mut CopyIngestPlan,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !plan_ptr.is_null() {
            // SAFETY: allocated by `Box::into_raw` in `copyIngestPlanCreate`.
            unsafe {
                drop(Box::from_raw(plan_ptr));
            }
        }
    }));
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestGetSymbolsPtr(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
) -> jlong {
    catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: valid handle returned by `copyIngestReconcileSlices`.
        unsafe { session_ptr.as_ref() }.map_or(0, |s| s.unified_symbols_wire().as_ptr() as jlong)
    }))
    .unwrap_or(0)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestGetSymbolsLen(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
) -> jlong {
    catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: valid handle returned by `copyIngestReconcileSlices`.
        unsafe { session_ptr.as_ref() }.map_or(0, |s| s.unified_symbols_wire().len() as jlong)
    }))
    .unwrap_or(0)
}

/// Writes sorted `(partition_ts, row_count)` pairs (2 longs each) into `out_addr`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestGetPartitions(
    mut env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
    out_addr: *mut i64,
    capacity: jint,
) -> jint {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<jint, CsvError> {
        let Some(session) = (unsafe { session_ptr.as_ref() }) else {
            return Err(CsvError::invalid_config("null CopyIngestSession handle"));
        };
        let parts = session.partition_summaries();
        let count = parts.len().min(capacity.max(0) as usize);
        if count > 0 {
            if out_addr.is_null() {
                return Err(CsvError::invalid_config(
                    "null output buffer in copyIngestGetPartitions",
                ));
            }
            // SAFETY: caller guarantees `out_addr` holds `capacity * 2` longs.
            let out = unsafe { slice::from_raw_parts_mut(out_addr, count * 2) };
            for (i, &(pts, rows)) in parts.iter().take(count).enumerate() {
                out[i * 2] = pts;
                out[i * 2 + 1] = rows as i64;
            }
        }
        Ok(count as jint)
    })) {
        Ok(Ok(count)) => count,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestGetPartitions").throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestHasSpilled(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
) -> jboolean {
    let spilled = catch_unwind(AssertUnwindSafe(|| {
        unsafe { session_ptr.as_ref() }.is_some_and(CopyIngestSession::has_spilled)
    }))
    .unwrap_or(false);
    if spilled {
        JNI_TRUE
    } else {
        JNI_FALSE
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestGetWorkerCount(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
) -> jint {
    catch_unwind(AssertUnwindSafe(|| {
        unsafe { session_ptr.as_ref() }.map_or(0, |s| s.worker_count() as jint)
    }))
    .unwrap_or(0)
}

/// Flushes remaining buffered partitions of `worker_idx` to its spill file (parallelizable across
/// distinct `worker_idx` on `CopyImportParallelRunner`).
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestFlushWorkerToSpill(
    mut env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
    worker_idx: jint,
    cancel_flag_addr: jlong,
) {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> CsvResult<()> {
        if session_ptr.is_null() || worker_idx < 0 {
            return Err(CsvError::invalid_config(
                "invalid arguments to copyIngestFlushWorkerToSpill",
            ));
        }
        let session = unsafe { &*session_ptr };
        let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
        session.flush_worker_to_spill(worker_idx as usize, cancel_flag)
    })) {
        Ok(Ok(())) => {}
        Ok(Err(err)) => throw_csv_err::<()>(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestFlushWorkerToSpill")
                .throw::<()>(env);
        }
    }
}

/// Extracts all in-RAM worker sinks from `session_ptr` into a lock-free `PartitionMergePlan`
/// (compatible with `ParquetPartitionSink.nativeMergePlan*` methods for both Native and Parquet).
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestCreateMergePlan(
    mut env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
    sym_remaps_ptr: *const CopyIngestSymbolRemap,
    sym_remap_count: jint,
    target_col_count: jint,
) -> *mut PartitionMergePlan {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(
        || -> CsvResult<*mut PartitionMergePlan> {
            if session_ptr.is_null() {
                return Err(CsvError::invalid_config(
                    "null session_ptr in copyIngestCreateMergePlan",
                ));
            }
            let session = unsafe { &mut *session_ptr };
            let unified_to_global = unsafe {
                parse_copy_symbol_remaps(sym_remaps_ptr, sym_remap_count, target_col_count)?
            };
            let plan = session.create_merge_plan(&unified_to_global)?;
            Ok(Box::into_raw(Box::new(plan)))
        },
    )) {
        Ok(Ok(ptr)) => ptr,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestCreateMergePlan").throw(env)
        }
    }
}

/// Finalizes all worker spill files from `session_ptr` into an immutable `SpillRunSet`
/// (compatible with `ParquetPartitionSink.nativeOpenSpilledParquetMerger` and
/// `CsvNativeDecoder.copyIngestOpenSpilledNativeMerger`).
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestCreateSpillRunSet(
    mut env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
    sym_remaps_ptr: *const CopyIngestSymbolRemap,
    sym_remap_count: jint,
    target_col_count: jint,
    cancel_flag_addr: jlong,
) -> *mut SpillRunSet {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> CsvResult<*mut SpillRunSet> {
        if session_ptr.is_null() {
            return Err(CsvError::invalid_config(
                "null session_ptr in copyIngestCreateSpillRunSet",
            ));
        }
        let session = unsafe { &mut *session_ptr };
        let unified_to_global =
            unsafe { parse_copy_symbol_remaps(sym_remaps_ptr, sym_remap_count, target_col_count)? };
        let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
        let run_set = session.create_spill_run_set(&unified_to_global, cancel_flag)?;
        Ok(Box::into_raw(Box::new(run_set)))
    })) {
        Ok(Ok(ptr)) => ptr,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestCreateSpillRunSet").throw(env)
        }
    }
}

// --- Native Spilled Pull Merger JNI (0x disk readback!) ---

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestOpenSpilledNativeMerger(
    mut env: JNIEnv,
    _class: JClass,
    run_set_ptr: *const SpillRunSet,
    part_ts: jlong,
    dest_dir_ptr: *const u8,
    dest_dir_len: jint,
    cancel_flag_addr: jlong,
) -> *mut SpilledNativePartitionMerger {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(
        || -> Result<*mut SpilledNativePartitionMerger, CsvError> {
            if run_set_ptr.is_null() || dest_dir_ptr.is_null() || dest_dir_len <= 0 {
                return Err(CsvError::invalid_config(
                    "invalid arguments to copyIngestOpenSpilledNativeMerger",
                ));
            }
            let dir_str = unsafe {
                std::str::from_utf8(slice::from_raw_parts(dest_dir_ptr, dest_dir_len as usize))
            }
            .map_err(|e| CsvError::invalid_config(format!("invalid dest dir UTF-8: {e}")))?;
            let run_set = unsafe { &*run_set_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            let merger = SpilledNativePartitionMerger::open(
                run_set,
                part_ts,
                PathBuf::from(dir_str),
                cancel_flag,
            )
            .map_err(|e| CsvError {
                is_oom: matches!(
                    e.reason(),
                    crate::parquet::error::ParquetErrorReason::OutOfMemory(_)
                ),
                is_fallback: false,
                message: e.to_string(),
            })?;
            Ok(Box::into_raw(merger))
        },
    )) {
        Ok(Ok(ptr)) => ptr,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestOpenSpilledNativeMerger")
                .throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestNextSpilledNativeChunk(
    mut env: JNIEnv,
    _class: JClass,
    merger_ptr: *mut SpilledNativePartitionMerger,
    cancel_flag_addr: jlong,
) -> jint {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<jint, CsvError> {
        if merger_ptr.is_null() {
            return Err(CsvError::invalid_config(
                "null merger_ptr in copyIngestNextSpilledNativeChunk",
            ));
        }
        let merger = unsafe { &mut *merger_ptr };
        let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
        let rows = merger.next_chunk(cancel_flag).map_err(|e| CsvError {
            is_oom: matches!(
                e.reason(),
                crate::parquet::error::ParquetErrorReason::OutOfMemory(_)
            ),
            is_fallback: false,
            message: e.to_string(),
        })?;
        Ok(rows as jint)
    })) {
        Ok(Ok(rows)) => rows,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => CairoException::new("panic in CsvNativeDecoder.copyIngestNextSpilledNativeChunk")
            .throw(env),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestMaterializeAndWriteSpilledNativeColumn(
    mut env: JNIEnv,
    _class: JClass,
    merger_ptr: *const SpilledNativePartitionMerger,
    col_idx: jint,
    cancel_flag_addr: jlong,
) {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> CsvResult<()> {
        if merger_ptr.is_null() || col_idx < 0 {
            return Err(CsvError::invalid_config(
                "invalid arguments to copyIngestMaterializeAndWriteSpilledNativeColumn",
            ));
        }
        let merger = unsafe { &*merger_ptr };
        let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
        merger
            .materialize_and_write_column(col_idx as usize, cancel_flag)
            .map_err(|e| CsvError {
                is_oom: matches!(
                    e.reason(),
                    crate::parquet::error::ParquetErrorReason::OutOfMemory(_)
                ),
                is_fallback: false,
                message: e.to_string(),
            })
    })) {
        Ok(Ok(())) => {}
        Ok(Err(err)) => throw_csv_err::<()>(env, err),
        Err(_) => CairoException::new(
            "panic in CsvNativeDecoder.copyIngestMaterializeAndWriteSpilledNativeColumn",
        )
        .throw::<()>(env),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestFillSpilledNativeColDescs(
    mut env: JNIEnv,
    _class: JClass,
    merger_ptr: *const SpilledNativePartitionMerger,
    out_descs_ptr: *mut ColBufDesc,
    col_count: jint,
) {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> CsvResult<()> {
        if merger_ptr.is_null() || col_count < 0 || (col_count > 0 && out_descs_ptr.is_null()) {
            return Err(CsvError::invalid_config(
                "invalid arguments to copyIngestFillSpilledNativeColDescs",
            ));
        }
        if col_count == 0 {
            return Ok(());
        }
        let out = unsafe { slice::from_raw_parts_mut(out_descs_ptr, col_count as usize) };
        unsafe { &*merger_ptr }.fill_col_descs(out);
        Ok(())
    })) {
        Ok(Ok(())) => {}
        Ok(Err(err)) => throw_csv_err::<()>(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestFillSpilledNativeColDescs")
                .throw::<()>(env);
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestCommitSpilledNativeChunk(
    mut env: JNIEnv,
    _class: JClass,
    merger_ptr: *mut SpilledNativePartitionMerger,
) {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> CsvResult<()> {
        if merger_ptr.is_null() {
            return Err(CsvError::invalid_config(
                "null merger_ptr in copyIngestCommitSpilledNativeChunk",
            ));
        }
        unsafe { &mut *merger_ptr }
            .commit_chunk()
            .map_err(|e| CsvError {
                is_oom: matches!(
                    e.reason(),
                    crate::parquet::error::ParquetErrorReason::OutOfMemory(_)
                ),
                is_fallback: false,
                message: e.to_string(),
            })
    })) {
        Ok(Ok(())) => {}
        Ok(Err(err)) => throw_csv_err::<()>(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestCommitSpilledNativeChunk")
                .throw::<()>(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestFinishSpilledNativeMerger(
    mut env: JNIEnv,
    _class: JClass,
    merger_ptr: *mut SpilledNativePartitionMerger,
) -> jlong {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> CsvResult<jlong> {
        if merger_ptr.is_null() {
            return Err(CsvError::invalid_config(
                "null merger_ptr in copyIngestFinishSpilledNativeMerger",
            ));
        }
        let merger = unsafe { Box::from_raw(merger_ptr) };
        let rows = merger.finish().map_err(|e| CsvError {
            is_oom: matches!(
                e.reason(),
                crate::parquet::error::ParquetErrorReason::OutOfMemory(_)
            ),
            is_fallback: false,
            message: e.to_string(),
        })?;
        Ok(rows as jlong)
    })) {
        Ok(Ok(rows)) => rows,
        Ok(Err(err)) => throw_csv_err(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestFinishSpilledNativeMerger")
                .throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestDestroySpilledNativeMerger(
    _env: JNIEnv,
    _class: JClass,
    merger_ptr: *mut SpilledNativePartitionMerger,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !merger_ptr.is_null() {
            unsafe {
                drop(Box::from_raw(merger_ptr));
            }
        }
    }));
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestDestroy(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !session_ptr.is_null() {
            // SAFETY: allocated by `Box::into_raw` in `copyIngestReconcileSlices`.
            unsafe {
                drop(Box::from_raw(session_ptr));
            }
        }
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_copy_symbol_remaps_rejects_null_ptr_with_nonzero_len() {
        let bad = [CopyIngestSymbolRemap {
            target_col_idx: 0,
            _pad: 0,
            remap_ptr: 0,
            remap_len: 4,
        }];
        let res = unsafe { parse_copy_symbol_remaps(bad.as_ptr(), 1, 2) };
        assert!(
            res.is_err(),
            "null remap_ptr with non-zero remap_len must be rejected"
        );

        let ok = [CopyIngestSymbolRemap {
            target_col_idx: 0,
            _pad: 0,
            remap_ptr: 0,
            remap_len: 0,
        }];
        let parsed = unsafe { parse_copy_symbol_remaps(ok.as_ptr(), 1, 2) }.unwrap();
        assert_eq!(parsed[0], Some(&[][..]));
    }
}
