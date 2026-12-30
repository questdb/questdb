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
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use jni::objects::{JClass, JObject};
use jni::sys::{jboolean, jbyte, jdouble, jint, jlong, JNI_FALSE, JNI_TRUE};
use jni::JNIEnv;
use qdb_core::cairo::CairoException;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};

use crate::allocator::QdbAllocator;
use crate::kernel::simd::Tier;
use crate::parquet_write::direct_sink::{
    DirectEncodeOptions, PartitionEncodeResult, PartitionEncodeTarget, SymbolEncodeDesc,
};
use crate::POOL;

use super::batch::{CsvBatchBuffers, CsvColumnSpec, CsvCopyOptions};
use super::copy_ingest::{
    CopyColSpec, CopyIngestSession, CopyIngestStats, CopyIngestSymbolRemap, COPY_ERR_CANCELLED,
    COPY_ERR_COL_SYNTAX, COPY_ERR_FALLBACK, COPY_ERR_NONE, COPY_ERR_OOM, COPY_ERR_TS_OOB,
    COPY_ERR_TS_PARSE,
};
use super::simd_scan::{
    find_first_unquoted_nl, find_last_unquoted_nl, scan_chunk_boundary, scan_quote_parity,
};
use super::sniffer::{sniff_sample_with_eof, SniffOptions};
use super::{CsvError, CsvResult};

enum BreakerRunResult<T> {
    Completed(T),
    Cancelled,
    JavaException,
    Panicked,
}

fn run_with_circuit_breaker<T, F>(
    env: &mut JNIEnv,
    circuit_breaker: &JObject,
    work: F,
) -> BreakerRunResult<T>
where
    T: Send + 'static,
    F: FnOnce(Option<&AtomicBool>) -> T + Send + 'static,
{
    if circuit_breaker.is_null() {
        return match catch_unwind(AssertUnwindSafe(|| work(None))) {
            Ok(val) => BreakerRunResult::Completed(val),
            Err(_) => BreakerRunResult::Panicked,
        };
    }

    let pre_tripped = match env.call_method(circuit_breaker, "checkIfTripped", "()Z", &[]) {
        Ok(val) => val.z().unwrap_or(false),
        Err(_) => return BreakerRunResult::JavaException,
    };
    if pre_tripped {
        return BreakerRunResult::Cancelled;
    }

    type DoneState<R> = Arc<(Mutex<Option<Result<R, ()>>>, Condvar)>;

    let cancel_flag = Arc::new(AtomicBool::new(false));
    let done: DoneState<T> = Arc::new((Mutex::new(None), Condvar::new()));

    let flag_worker = Arc::clone(&cancel_flag);
    let done_worker = Arc::clone(&done);

    // Spawn onto rayon POOL while the JNI thread polls `circuit_breaker.checkIfTripped()`.
    // This function unconditionally blocks until `done` is populated before returning, so all
    // raw pointers captured by `work` remain valid for the worker's entire lifetime.
    POOL.spawn(move || {
        let res = catch_unwind(AssertUnwindSafe(|| work(Some(&flag_worker)))).map_err(|_| ());
        let (lock, cvar) = &*done_worker;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(res);
        cvar.notify_one();
    });

    let (lock, cvar) = &*done;
    let mut has_java_exception = false;
    let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    while guard.is_none() {
        let (g, _) = cvar
            .wait_timeout(guard, Duration::from_millis(5))
            .unwrap_or_else(|e| e.into_inner());
        guard = g;
        if guard.is_none() && !has_java_exception && !cancel_flag.load(Ordering::Relaxed) {
            drop(guard);
            match env.call_method(circuit_breaker, "checkIfTripped", "()Z", &[]) {
                Ok(val) => {
                    if val.z().unwrap_or(false) {
                        cancel_flag.store(true, Ordering::Release);
                    }
                }
                Err(_) => {
                    has_java_exception = true;
                    cancel_flag.store(true, Ordering::Release);
                }
            }
            guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        }
    }
    let worker_res = guard.take().unwrap();
    drop(guard);

    if has_java_exception || env.exception_check().unwrap_or(false) {
        return BreakerRunResult::JavaException;
    }
    match worker_res {
        Err(()) => BreakerRunResult::Panicked,
        Ok(val) => {
            if cancel_flag.load(Ordering::Acquire) {
                BreakerRunResult::Cancelled
            } else {
                BreakerRunResult::Completed(val)
            }
        }
    }
}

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
        if st.had_bare_cr || st.had_non_rfc_quote_even || st.quote_parity != 0 {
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

/// Scans a raw mapped chunk in a single SIMD pass and writes three `i64` values to `out_desc_addr`:
/// `[quote_parity (0 or 1), first_even_nl (-1 if none), first_odd_nl (-1 if none)]`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_scanMappedChunkBoundary(
    mut env: JNIEnv,
    _class: JClass,
    buf_addr: *const u8,
    buf_len: jlong,
    delimiter: jbyte,
    out_desc_addr: *mut i64,
) {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<(), CsvError> {
        if buf_len < 0 || (buf_len > 0 && buf_addr.is_null()) || out_desc_addr.is_null() {
            return Err(CsvError::invalid_config(
                "invalid buffer passed to CsvNativeDecoder.scanMappedChunkBoundary",
            ));
        }
        let st = if buf_len == 0 {
            Default::default()
        } else {
            // SAFETY: caller guarantees `buf_addr` is readable for `buf_len` bytes.
            let bytes = unsafe { slice::from_raw_parts(buf_addr, buf_len as usize) };
            scan_chunk_boundary(bytes, delimiter as u8, None, None, None, Tier::detect())
        };
        // SAFETY: caller guarantees `out_desc_addr` points to at least 3 writable `i64` values.
        unsafe {
            *out_desc_addr = st.quote_parity as i64;
            *out_desc_addr.add(1) = st.first_even_nl.map_or(-1, |v| v as i64);
            *out_desc_addr.add(2) = st.first_odd_nl.map_or(-1, |v| v as i64);
        }
        Ok(())
    })) {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            throw_csv_err::<()>(env, err);
        }
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.scanMappedChunkBoundary")
                .throw::<()>(env);
        }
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

/// Stages a partitioned CSV `COPY ... FROM` import in parallel inside Rust.
///
/// Always writes `CopyIngestStats` (9 longs) into `out_stats_addr`. Returns a non-null
/// `*mut CopyIngestSession` handle on success (freed via `copyIngestDestroy`), returns
/// null (`0`) on structured ABORT / fallback / cancelled error (inspect `out_stats_addr`),
/// or throws `CairoException` on OOM / invalid arguments.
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
    circuit_breaker: JObject,
    out_stats_addr: *mut CopyIngestStats,
) -> *mut CopyIngestSession {
    let env = &mut env;
    let parsed = match catch_unwind(AssertUnwindSafe(
        || -> Result<(QdbAllocator, String, Vec<CopyColSpec>), CsvError> {
            if allocator_ptr.is_null()
                || out_stats_addr.is_null()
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
            {
                return Err(CsvError::invalid_config(
                    "invalid arguments to CsvNativeDecoder.copyIngestStage",
                ));
            }
            if input_len > 0 && input_addr.is_null() {
                return Err(CsvError::invalid_config(
                    "null input address in CsvNativeDecoder.copyIngestStage",
                ));
            }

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
            // Per column, 5 i64s:
            // [0]: name_byte_len, [1]: col_id, [2]: col_type_code,
            // [3]: enc_and_flags (low32=parquetEncConfig, bit32=isBloomFilter),
            // [4]: file_col_and_mode (low32=i32 file_col_idx or -1, bits32..40=u8 ts_format_mode)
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

            Ok((allocator, table_name, specs))
        },
    )) {
        Ok(Ok(v)) => v,
        Ok(Err(err)) => return throw_csv_err(env, err),
        Err(_) => {
            return CairoException::new("panic in CsvNativeDecoder.copyIngestStage").throw(env)
        }
    };

    let (allocator, table_name, specs) = parsed;
    let input_raw_addr = input_addr as usize;
    let input_raw_len = input_len as usize;
    let ts_col = ts_col_idx as usize;
    let data_start_u = data_start as usize;
    let start_line_u = start_line_num.max(0) as u64;
    let delim_u8 = delimiter as u8;
    let file_cols_u = num_file_cols as usize;
    let skip_bad = skip_bad_rows != 0;
    let workers_u = worker_count.max(1) as usize;
    let nano_ts = is_nano_ts != 0;

    let run_res = run_with_circuit_breaker(env, &circuit_breaker, move |cancel_flag| {
        let input = if input_raw_len == 0 {
            &[][..]
        } else {
            // SAFETY: caller blocks until this closure returns, keeping `input_addr` alive.
            unsafe { slice::from_raw_parts(input_raw_addr as *const u8, input_raw_len) }
        };
        CopyIngestSession::stage(
            allocator,
            table_name,
            specs,
            ts_col,
            partition_by,
            nano_ts,
            input,
            data_start_u,
            start_line_u,
            delim_u8,
            file_cols_u,
            skip_bad,
            workers_u,
            cancel_flag,
        )
    });

    match run_res {
        BreakerRunResult::Completed(Ok(session)) => {
            // SAFETY: `out_stats_addr` is non-null and writable.
            unsafe {
                out_stats_addr.write_unaligned(session.stats());
            }
            Box::into_raw(Box::new(session))
        }
        BreakerRunResult::Completed(Err(err_stats)) => {
            // SAFETY: `out_stats_addr` is non-null and writable.
            unsafe {
                out_stats_addr.write_unaligned(err_stats);
            }
            if err_stats.error_kind == COPY_ERR_OOM {
                return throw_csv_err(env, CsvError::out_of_memory());
            }
            std::ptr::null_mut()
        }
        BreakerRunResult::Cancelled => {
            // SAFETY: `out_stats_addr` is non-null and writable.
            unsafe {
                out_stats_addr.write_unaligned(CopyIngestStats {
                    error_kind: COPY_ERR_CANCELLED,
                    ..Default::default()
                });
            }
            std::ptr::null_mut()
        }
        BreakerRunResult::JavaException => std::ptr::null_mut(),
        BreakerRunResult::Panicked => {
            CairoException::new("panic inside CsvNativeDecoder.copyIngestStage").throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestGetSymbolsPtr(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
) -> jlong {
    catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: valid handle returned by `copyIngestStage`.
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
        // SAFETY: valid handle returned by `copyIngestStage`.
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

/// Merges per-worker sinks with global symbol remaps and sorts all partitions in parallel,
/// retaining buffers in the session so Java writes native `.attachable` column files through
/// `FilesFacade`. Returns `JNI_TRUE` on success or `JNI_FALSE` when cancelled or on exception.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestPrepareNative(
    mut env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
    sym_remaps_ptr: *const CopyIngestSymbolRemap,
    sym_remap_count: jint,
    target_col_count: jint,
    circuit_breaker: JObject,
) -> jboolean {
    let env = &mut env;
    if session_ptr.is_null() || sym_remap_count < 0 || target_col_count <= 0 {
        CairoException::new("invalid arguments in copyIngestPrepareNative").throw::<()>(env);
        return JNI_FALSE;
    }
    if sym_remap_count > 0 && sym_remaps_ptr.is_null() {
        CairoException::new("null symbol remaps pointer in copyIngestPrepareNative")
            .throw::<()>(env);
        return JNI_FALSE;
    }

    let sess_addr = session_ptr as usize;
    let remaps_addr = sym_remaps_ptr as usize;
    let remaps_len = sym_remap_count as usize;
    let col_cnt = target_col_count as usize;

    let run_res =
        run_with_circuit_breaker(env, &circuit_breaker, move |cancel_flag| -> CsvResult<()> {
            // SAFETY: caller keeps `session_ptr` and `sym_remaps_ptr` valid until this call returns.
            let session = unsafe { &mut *(sess_addr as *mut CopyIngestSession) };
            let mut unified_to_global: Vec<Option<&[i32]>> = vec![None; col_cnt];
            if remaps_len > 0 {
                let remaps = unsafe {
                    slice::from_raw_parts(remaps_addr as *const CopyIngestSymbolRemap, remaps_len)
                };
                for r in remaps {
                    if r.target_col_idx < 0 || (r.target_col_idx as usize) >= col_cnt {
                        return Err(CsvError::invalid_config(
                            "symbol remap column index out of bounds",
                        ));
                    }
                    let ci = r.target_col_idx as usize;
                    if r.remap_ptr != 0 && r.remap_len > 0 {
                        let s = unsafe {
                            slice::from_raw_parts(r.remap_ptr as *const i32, r.remap_len as usize)
                        };
                        unified_to_global[ci] = Some(s);
                    } else {
                        unified_to_global[ci] = Some(&[]);
                    }
                }
            }
            session.prepare_native(&unified_to_global, cancel_flag)
        });

    match run_res {
        BreakerRunResult::Completed(Ok(())) => JNI_TRUE,
        BreakerRunResult::Completed(Err(err)) => {
            throw_csv_err::<()>(env, err);
            JNI_FALSE
        }
        BreakerRunResult::Cancelled | BreakerRunResult::JavaException => JNI_FALSE,
        BreakerRunResult::Panicked => {
            CairoException::new("panic inside CsvNativeDecoder.copyIngestPrepareNative")
                .throw::<()>(env);
            JNI_FALSE
        }
    }
}

/// Writes 4 longs `[data_ptr, data_bytes, aux_ptr, aux_bytes]` for a merged native partition column.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestGetMergedColumnBuffers(
    mut env: JNIEnv,
    _class: JClass,
    session_ptr: *const CopyIngestSession,
    part_idx: jint,
    col_idx: jint,
    out_ptr: *mut i64,
) {
    let env = &mut env;
    match catch_unwind(AssertUnwindSafe(|| -> Result<(), CsvError> {
        if session_ptr.is_null() || out_ptr.is_null() || part_idx < 0 || col_idx < 0 {
            return Err(CsvError::invalid_config(
                "invalid arguments to copyIngestGetMergedColumnBuffers",
            ));
        }
        // SAFETY: valid session handle and 4-long output buffer.
        let session = unsafe { &*session_ptr };
        let Some(ptrs) = session.merged_column_buffer_ptrs(part_idx as usize, col_idx as usize)
        else {
            return Err(CsvError::invalid_config(format!(
                "merged partition {part_idx} or column {col_idx} out of bounds"
            )));
        };
        let out = unsafe { slice::from_raw_parts_mut(out_ptr, 4) };
        out[0] = ptrs[0] as i64;
        out[1] = ptrs[1] as i64;
        out[2] = ptrs[2] as i64;
        out[3] = ptrs[3] as i64;
        Ok(())
    })) {
        Ok(Ok(())) => {}
        Ok(Err(err)) => throw_csv_err::<()>(env, err),
        Err(_) => {
            CairoException::new("panic in CsvNativeDecoder.copyIngestGetMergedColumnBuffers")
                .throw::<()>(env);
        }
    }
}

/// Releases native column buffers for `part_idx` back to `QdbAllocator` once written.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestReleaseMergedPartition(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
    part_idx: jint,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !session_ptr.is_null() && part_idx >= 0 {
            // SAFETY: caller owns `session_ptr` exclusively during finalization.
            unsafe {
                (*session_ptr).release_merged_partition(part_idx as usize);
            }
        }
    }));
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
    circuit_breaker: JObject,
    results_out_ptr: *mut PartitionEncodeResult,
) -> jboolean {
    let env = &mut env;
    if session_ptr.is_null() || target_count < 0 || symbol_desc_count < 0 {
        CairoException::new("invalid arguments in copyIngestFinalizeParquet").throw::<()>(env);
        return JNI_FALSE;
    }
    if target_count > 0 && targets_ptr.is_null() {
        CairoException::new("null targets pointer in copyIngestFinalizeParquet").throw::<()>(env);
        return JNI_FALSE;
    }
    if symbol_desc_count > 0 && symbol_descs_ptr.is_null() {
        CairoException::new("null symbol_descs pointer in copyIngestFinalizeParquet")
            .throw::<()>(env);
        return JNI_FALSE;
    }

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

    let sess_addr = session_ptr as usize;
    let t_addr = targets_ptr as usize;
    let t_cnt = target_count as usize;
    let s_addr = symbol_descs_ptr as usize;
    let s_cnt = symbol_desc_count as usize;

    let run_res = run_with_circuit_breaker(env, &circuit_breaker, move |cancel_flag| {
        // SAFETY: caller keeps all pointers alive until this JNI call returns.
        let session = unsafe { &mut *(sess_addr as *mut CopyIngestSession) };
        let targets = if t_cnt == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(t_addr as *const PartitionEncodeTarget, t_cnt) }
        };
        let symbol_descs = if s_cnt == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(s_addr as *const SymbolEncodeDesc, s_cnt) }
        };
        session.finalize_parquet(targets, symbol_descs, opts, cancel_flag)
    });

    match run_res {
        BreakerRunResult::Completed(Ok(results)) => {
            if !results.is_empty() && !results_out_ptr.is_null() {
                // SAFETY: caller guarantees `results_out_ptr` holds `target_count` entries.
                let out = unsafe { slice::from_raw_parts_mut(results_out_ptr, results.len()) };
                out.copy_from_slice(&results);
            }
            JNI_TRUE
        }
        BreakerRunResult::Completed(Err(err)) => {
            throw_csv_err::<()>(env, err);
            JNI_FALSE
        }
        BreakerRunResult::Cancelled | BreakerRunResult::JavaException => JNI_FALSE,
        BreakerRunResult::Panicked => {
            CairoException::new("panic inside CsvNativeDecoder.copyIngestFinalizeParquet")
                .throw::<()>(env);
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_csv_CsvNativeDecoder_copyIngestDestroy(
    _env: JNIEnv,
    _class: JClass,
    session_ptr: *mut CopyIngestSession,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !session_ptr.is_null() {
            // SAFETY: allocated by `Box::into_raw` in `copyIngestStage`.
            unsafe {
                drop(Box::from_raw(session_ptr));
            }
        }
    }));
}
