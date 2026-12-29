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

use jni::objects::JClass;
use jni::sys::{jboolean, jbyte, jint, jlong};
use jni::JNIEnv;
use qdb_core::cairo::CairoException;
use qdb_core::col_type::ColumnType;

use crate::allocator::QdbAllocator;
use crate::kernel::simd::Tier;

use super::batch::{CsvBatchBuffers, CsvColumnSpec};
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
