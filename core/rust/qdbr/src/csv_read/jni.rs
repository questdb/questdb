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

use std::slice;
use std::sync::atomic::AtomicBool;

use jni::objects::JClass;
use jni::sys::{jboolean, jbyte, jdouble, jint, jlong};
use jni::JNIEnv;
use qdb_core::cairo::CairoException;
use qdb_core::col_type::ColumnType;

use crate::allocator::QdbAllocator;
use crate::kernel::simd::Tier;
use crate::parquet_write::direct_sink::{
    DirectEncodeOptions, PartitionEncodeResult, PartitionEncodeTarget, SymbolEncodeDesc,
};

use super::batch::{CsvBatchBuffers, CsvColumnSpec, CsvCopyOptions};
use super::copy_ingest::{
    parse_native_targets, CopyColSpec, CopyIngestNativeTarget, CopyIngestSession, CopyIngestStats,
    CopyIngestSymbolRemap, COPY_ERR_COL_SYNTAX, COPY_ERR_NONE, COPY_ERR_OOM, COPY_ERR_TS_OOB,
    COPY_ERR_TS_PARSE,
};
use super::simd_scan::{find_first_unquoted_nl, find_last_unquoted_nl, scan_quote_parity};
use super::sniffer::{sniff_sample_with_eof, SniffOptions};
use super::CsvError;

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
    if buf_len < 0 || (buf_len > 0 && buf_addr.is_null()) {
        return CairoException::new("invalid sample buffer passed to CSV sniffer").throw(env);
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

    let sniffed = match sniff_sample_with_eof(sample, options, is_full_file != 0) {
        Ok(s) => s,
        Err(err) => return throw_csv_err(env, err),
    };

    // Binary wire format for Java:
    // [u8 delimiter, u8 has_header, u8 has_quotes, u8 pad,
    //  u32 col_count, u64 data_start_offset, u64 estimated_row_bytes,
    //  for each col: (i32 col_type, u32 name_len, [u8; name_len])]
    let mut out = Vec::with_capacity(24 + sniffed.column_names.len() * 24);
    out.push(sniffed.delimiter);
    out.push(u8::from(sniffed.has_header));
    out.push(u8::from(sniffed.has_quotes));
    out.push(0);
    out.extend_from_slice(&(sniffed.column_names.len() as u32).to_le_bytes());
    out.extend_from_slice(&(sniffed.data_start_offset as u64).to_le_bytes());
    out.extend_from_slice(&(sniffed.estimated_row_bytes as u64).to_le_bytes());
    for (name, col_type) in sniffed.column_names.iter().zip(sniffed.column_types.iter()) {
        out.extend_from_slice(&col_type.code().to_le_bytes());
        let name_bytes = name.as_bytes();
        out.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(name_bytes);
    }

    Box::into_raw(Box::new(SniffResultBuf { bytes: out }))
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
    _env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
) -> jint {
    if buf_len <= 0 || buf_addr.is_null() {
        return 0;
    }
    // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
    let bytes = unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) };
    scan_quote_parity(bytes, Tier::detect()) as jint
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_findFirstUnquotedNewline(
    _env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
    start_in_quote: jboolean,
    has_quotes: jboolean,
) -> jlong {
    if buf_len <= 0 || buf_addr.is_null() {
        return -1;
    }
    // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
    let bytes = unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) };
    find_first_unquoted_nl(bytes, start_in_quote != 0, has_quotes != 0, Tier::detect())
        .map_or(-1, |off| off as jlong)
}

/// Scans `buf_addr[..buf_len]` once and returns:
/// - If an unquoted `\n` was found at `off`: `(off << 1) | (end_in_quote ? 1 : 0)` (>= 0)
/// - If no unquoted `\n` was found: `-1` when `end_in_quote == false`, `-2` when `end_in_quote == true`
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_findLastUnquotedNewline(
    _env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
    start_in_quote: jboolean,
    has_quotes: jboolean,
) -> jlong {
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
    if allocator_ptr.is_null() || num_proj_cols < 0 {
        return CairoException::new("invalid arguments to createBatchBuffers").throw(env);
    }
    // SAFETY: caller passes a valid `*const QdbAllocator`.
    let allocator = unsafe { &*allocator_ptr }.clone();
    let specs = match read_specs(proj_file_cols_addr, proj_col_types_addr, num_proj_cols) {
        Ok(s) => s,
        Err(err) => return throw_csv_err(env, err),
    };
    match CsvBatchBuffers::new(allocator, &specs) {
        Ok(bufs) => Box::into_raw(Box::new(bufs)),
        Err(err) => throw_csv_err(env, err),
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
    if allocator_ptr.is_null() || num_proj_cols < 0 {
        return CairoException::new("invalid arguments to createCopyBatchBuffers").throw(env);
    }
    // SAFETY: caller passes a valid `*const QdbAllocator`.
    let allocator = unsafe { &*allocator_ptr }.clone();
    let specs = match read_specs(proj_file_cols_addr, proj_col_types_addr, num_proj_cols) {
        Ok(s) => s,
        Err(err) => return throw_csv_err(env, err),
    };
    match CsvBatchBuffers::new_for_copy(allocator, &specs) {
        Ok(bufs) => Box::into_raw(Box::new(bufs)),
        Err(err) => throw_csv_err(env, err),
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
    num_file_cols: jint,
    max_rows: jint,
    out_desc_addr: *mut jlong,
) -> jint {
    let env = &mut env;
    if buffers_ptr.is_null()
        || out_desc_addr.is_null()
        || cursor_offset < 0
        || end_offset < cursor_offset
        || num_file_cols <= 0
        || max_rows < 0
    {
        return CairoException::new("invalid arguments to CsvNativeDecoder.parseBatch").throw(env);
    }
    if end_offset > 0 && input_addr.is_null() {
        return CairoException::new("null input address in CsvNativeDecoder.parseBatch").throw(env);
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
    let rows = match buffers.parse_batch(
        input,
        &mut cursor,
        end_offset as usize,
        is_eof != 0,
        delimiter as u8,
        has_quotes != 0,
        num_file_cols as usize,
        max_rows as usize,
        Tier::detect(),
    ) {
        Ok(r) => r,
        Err(err) => return throw_csv_err(env, err),
    };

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

    rows as jint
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
/// Returns `rows_valid` on success or `-1` on structured `ABORT` error (with error metadata
/// written to `out_desc[5..9]`). Throws `CairoException` on OOM or invalid arguments.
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
    out_desc_addr: *mut jlong,
) -> jint {
    let env = &mut env;
    if buffers_ptr.is_null()
        || out_desc_addr.is_null()
        || cursor_offset < 0
        || end_offset < cursor_offset
        || num_file_cols <= 0
        || max_rows < 0
    {
        return CairoException::new("invalid arguments to CsvNativeDecoder.parseBatchCopy")
            .throw(env);
    }
    if end_offset > 0 && input_addr.is_null() {
        return CairoException::new("null input address in CsvNativeDecoder.parseBatchCopy")
            .throw(env);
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
            outcome.rows_valid as jint
        }
        Err(err) => {
            if err.is_oom {
                return CairoException::new(err.message)
                    .out_of_memory(true)
                    .throw(env);
            }
            desc[0] = cursor as jlong;
            desc[1] = 0;
            desc[2] = 0;
            desc[3] = 0;
            desc[4] = 0;
            desc[5] = if err.is_ts_error {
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
            -1
        }
    }
}

/// Stages a partitioned CSV `COPY ... FROM` import in parallel inside Rust.
///
/// Always writes `CopyIngestStats` (9 longs) into `out_stats_addr`. Returns a non-null
/// `*mut CopyIngestSession` handle on success (freed via `copyIngestDestroy`), returns
/// null (`0`) on structured ABORT / cancelled error (inspect `out_stats_addr`), or throws
/// `CairoException` on OOM / invalid arguments.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestStage(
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
    data_start: jlong,
    start_line_num: jlong,
    delimiter: jbyte,
    num_file_cols: jint,
    skip_bad_rows: jboolean,
    worker_count: jint,
    cancel_flag_addr: *const AtomicBool,
    out_stats_addr: *mut CopyIngestStats,
) -> *mut CopyIngestSession {
    let env = &mut env;
    if allocator_ptr.is_null()
        || out_stats_addr.is_null()
        || col_count <= 0
        || col_meta_ptr.is_null()
        || table_name_ptr.is_null()
        || table_name_len <= 0
        || col_names_ptr.is_null()
        || col_names_len < 0
        || input_len < 0
        || data_start < 0
        || num_file_cols <= 0
    {
        return CairoException::new("invalid arguments to CsvNativeDecoder.copyIngestStage")
            .throw(env);
    }
    if input_len > 0 && input_addr.is_null() {
        return CairoException::new("null input address in CsvNativeDecoder.copyIngestStage")
            .throw(env);
    }

    // SAFETY: caller guarantees valid pointers for the duration of this JNI call.
    let allocator = unsafe { &*allocator_ptr }.clone();
    let table_name = match unsafe {
        std::str::from_utf8(slice::from_raw_parts(
            table_name_ptr,
            table_name_len as usize,
        ))
    } {
        Ok(s) => s.to_string(),
        Err(e) => {
            return CairoException::new(format!("invalid table name UTF-8: {e}")).throw(env);
        }
    };
    let col_names_bytes = unsafe { slice::from_raw_parts(col_names_ptr, col_names_len as usize) };
    // Per column, 5 i64s:
    // [0]: name_byte_len, [1]: col_id, [2]: col_type_code,
    // [3]: enc_and_flags (low32=parquetEncConfig, bit32=isBloomFilter),
    // [4]: file_col_and_mode (low32=i32 file_col_idx or -1, bits32..40=u8 ts_format_mode)
    let col_meta = unsafe { slice::from_raw_parts(col_meta_ptr, (col_count as usize) * 5) };
    let mut specs = Vec::with_capacity(col_count as usize);
    let mut name_pos = 0usize;
    for i in 0..col_count as usize {
        let name_len = col_meta[i * 5] as usize;
        let col_id = col_meta[i * 5 + 1] as i32;
        let col_type_code = col_meta[i * 5 + 2] as i32;
        let enc_and_flags = col_meta[i * 5 + 3] as u64;
        let file_col_and_mode = col_meta[i * 5 + 4] as u64;

        let parquet_encoding_config = enc_and_flags as i32;
        let is_bloom_filter = ((enc_and_flags >> 32) & 1) != 0;
        let raw_file_col = (file_col_and_mode & 0xFFFF_FFFF) as i32;
        let file_col_idx = if raw_file_col >= 0 {
            Some(raw_file_col as usize)
        } else {
            None
        };
        let ts_format_mode = ((file_col_and_mode >> 32) & 0xFF) as u8;

        if name_pos + name_len > col_names_bytes.len() {
            return CairoException::new("column name slice out of bounds").throw(env);
        }
        let name = match std::str::from_utf8(&col_names_bytes[name_pos..name_pos + name_len]) {
            Ok(s) => s.to_string(),
            Err(e) => {
                return CairoException::new(format!("invalid column name UTF-8: {e}")).throw(env);
            }
        };
        name_pos += name_len;

        let col_type: ColumnType =
            match (col_type_code & crate::parquet_write::schema::COLUMN_TYPE_ID_MASK).try_into() {
                Ok(t) => t,
                Err(_) => {
                    return CairoException::new(format!("invalid column type {col_type_code}"))
                        .throw(env);
                }
            };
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

    let input = if input_len == 0 {
        &[][..]
    } else {
        // SAFETY: caller guarantees `input_addr` is readable for `input_len` bytes.
        unsafe { slice::from_raw_parts(input_addr, input_len as usize) }
    };
    let cancel_flag = unsafe { cancel_flag_addr.as_ref() };

    match CopyIngestSession::stage(
        allocator,
        table_name,
        specs,
        ts_col_idx.max(0) as usize,
        partition_by,
        is_nano_ts != 0,
        input,
        data_start as usize,
        start_line_num.max(0) as u64,
        delimiter as u8,
        num_file_cols as usize,
        skip_bad_rows != 0,
        worker_count.max(1) as usize,
        cancel_flag,
    ) {
        Ok(session) => {
            // SAFETY: `out_stats_addr` is non-null and writable.
            unsafe {
                out_stats_addr.write_unaligned(session.stats());
            }
            Box::into_raw(Box::new(session))
        }
        Err(err_stats) => {
            // SAFETY: `out_stats_addr` is non-null and writable.
            unsafe {
                out_stats_addr.write_unaligned(err_stats);
            }
            if err_stats.error_kind == COPY_ERR_OOM {
                return throw_csv_err(env, CsvError::out_of_memory());
            }
            std::ptr::null_mut()
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestGetSymbolsPtr(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
) -> jlong {
    // SAFETY: valid handle returned by `copyIngestStage`.
    unsafe { session_ptr.as_ref() }.map_or(0, |s| s.unified_symbols_wire().as_ptr() as jlong)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestGetSymbolsLen(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
) -> jlong {
    // SAFETY: valid handle returned by `copyIngestStage`.
    unsafe { session_ptr.as_ref() }.map_or(0, |s| s.unified_symbols_wire().len() as jlong)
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
    let Some(session) = (unsafe { session_ptr.as_ref() }) else {
        return CairoException::new("null CopyIngestSession handle").throw(env);
    };
    let parts = session.partition_summaries();
    let count = parts.len().min(capacity.max(0) as usize);
    if count > 0 {
        if out_addr.is_null() {
            return CairoException::new("null output buffer in copyIngestGetPartitions").throw(env);
        }
        // SAFETY: caller guarantees `out_addr` holds `capacity * 2` longs.
        let out = unsafe { slice::from_raw_parts_mut(out_addr, count * 2) };
        for (i, &(pts, rows)) in parts.iter().take(count).enumerate() {
            out[i * 2] = pts;
            out[i * 2 + 1] = rows as i64;
        }
    }
    count as jint
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestFinalizeNative(
    mut env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
    targets_ptr: *const CopyIngestNativeTarget,
    target_count: jint,
    sym_remaps_ptr: *const CopyIngestSymbolRemap,
    sym_remap_count: jint,
    target_col_count: jint,
    cancel_flag_addr: *const AtomicBool,
    results_out_ptr: *mut PartitionEncodeResult,
) {
    let env = &mut env;
    let Some(session) = (unsafe { session_ptr.as_mut() }) else {
        CairoException::new("null CopyIngestSession handle").throw::<()>(env);
        return;
    };
    if target_count < 0 || sym_remap_count < 0 || target_col_count <= 0 {
        CairoException::new("invalid counts in copyIngestFinalizeNative").throw::<()>(env);
        return;
    }
    let raw_targets = if target_count == 0 {
        &[]
    } else if targets_ptr.is_null() {
        CairoException::new("null targets pointer in copyIngestFinalizeNative").throw::<()>(env);
        return;
    } else {
        // SAFETY: caller guarantees `targets_ptr` has `target_count` entries.
        unsafe { slice::from_raw_parts(targets_ptr, target_count as usize) }
    };
    let targets = match parse_native_targets(raw_targets) {
        Ok(t) => t,
        Err(err) => {
            throw_csv_err::<()>(env, err);
            return;
        }
    };

    let mut unified_to_global: Vec<Option<&[i32]>> = vec![None; target_col_count as usize];
    if sym_remap_count > 0 {
        if sym_remaps_ptr.is_null() {
            CairoException::new("null symbol remaps pointer in copyIngestFinalizeNative")
                .throw::<()>(env);
            return;
        }
        // SAFETY: caller guarantees `sym_remaps_ptr` has `sym_remap_count` entries.
        let remaps = unsafe { slice::from_raw_parts(sym_remaps_ptr, sym_remap_count as usize) };
        for r in remaps {
            let ci = r.target_col_idx as usize;
            if r.target_col_idx < 0 || ci >= target_col_count as usize {
                CairoException::new("symbol remap column index out of bounds").throw::<()>(env);
                return;
            }
            if r.remap_ptr != 0 && r.remap_len > 0 {
                // SAFETY: caller keeps remap buffer alive across this call.
                let s = unsafe {
                    slice::from_raw_parts(r.remap_ptr as *const i32, r.remap_len as usize)
                };
                unified_to_global[ci] = Some(s);
            } else {
                unified_to_global[ci] = Some(&[]);
            }
        }
    }

    let cancel_flag = unsafe { cancel_flag_addr.as_ref() };
    let results = match session.finalize_native(&targets, &unified_to_global, cancel_flag) {
        Ok(r) => r,
        Err(err) => {
            throw_csv_err::<()>(env, err);
            return;
        }
    };

    if !results.is_empty() && !results_out_ptr.is_null() {
        // SAFETY: caller guarantees `results_out_ptr` holds `target_count` entries.
        let out = unsafe { slice::from_raw_parts_mut(results_out_ptr, results.len()) };
        out.copy_from_slice(&results);
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestFinalizeParquet(
    mut env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
    targets_ptr: *const PartitionEncodeTarget,
    target_count: jint,
    symbol_descs_ptr: *const SymbolEncodeDesc,
    symbol_desc_count: jint,
    compression_codec: jlong,
    is_statistics_enabled: jboolean,
    is_raw_array_encoding: jboolean,
    row_group_size: jlong,
    data_page_size: jlong,
    version: jint,
    bloom_filter_fpp: jdouble,
    min_compression_ratio: jdouble,
    seq_txn: jlong,
    cancel_flag_addr: *const AtomicBool,
    results_out_ptr: *mut PartitionEncodeResult,
) {
    let env = &mut env;
    let Some(session) = (unsafe { session_ptr.as_mut() }) else {
        CairoException::new("null CopyIngestSession handle").throw::<()>(env);
        return;
    };
    if target_count < 0 || symbol_desc_count < 0 {
        CairoException::new("invalid counts in copyIngestFinalizeParquet").throw::<()>(env);
        return;
    }
    let targets = if target_count == 0 {
        &[]
    } else if targets_ptr.is_null() {
        CairoException::new("null targets pointer in copyIngestFinalizeParquet").throw::<()>(env);
        return;
    } else {
        // SAFETY: caller guarantees `targets_ptr` has `target_count` entries.
        unsafe { slice::from_raw_parts(targets_ptr, target_count as usize) }
    };
    let symbol_descs = if symbol_desc_count == 0 {
        &[]
    } else if symbol_descs_ptr.is_null() {
        CairoException::new("null symbol_descs pointer in copyIngestFinalizeParquet")
            .throw::<()>(env);
        return;
    } else {
        // SAFETY: caller guarantees `symbol_descs_ptr` has `symbol_desc_count` entries.
        unsafe { slice::from_raw_parts(symbol_descs_ptr, symbol_desc_count as usize) }
    };

    let opts = DirectEncodeOptions {
        compression_codec,
        statistics_enabled: is_statistics_enabled != 0,
        raw_array_encoding: is_raw_array_encoding != 0,
        row_group_size: if row_group_size > 0 {
            Some(row_group_size as usize)
        } else {
            None
        },
        data_page_size: if data_page_size > 0 {
            Some(data_page_size as usize)
        } else {
            None
        },
        version,
        bloom_filter_fpp,
        min_compression_ratio,
        seq_txn,
    };
    let cancel_flag = unsafe { cancel_flag_addr.as_ref() };

    let results = match session.finalize_parquet(targets, symbol_descs, opts, cancel_flag) {
        Ok(r) => r,
        Err(err) => {
            throw_csv_err::<()>(env, err);
            return;
        }
    };

    if !results.is_empty() && !results_out_ptr.is_null() {
        // SAFETY: caller guarantees `results_out_ptr` holds `target_count` entries.
        let out = unsafe { slice::from_raw_parts_mut(results_out_ptr, results.len()) };
        out.copy_from_slice(&results);
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestDestroy(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
) {
    if !session_ptr.is_null() {
        // SAFETY: allocated by `Box::into_raw` in `copyIngestStage`.
        unsafe {
            drop(Box::from_raw(session_ptr));
        }
    }
}
