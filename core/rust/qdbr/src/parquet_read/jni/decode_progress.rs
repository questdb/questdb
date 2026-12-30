use crate::parquet_read::decode_progress::DecodeProgress;
use crate::parquet_read::DecodeContext;
use jni::objects::JClass;
use jni::JNIEnv;

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_create(
    _env: JNIEnv,
    _class: JClass,
) -> *mut DecodeProgress {
    Box::into_raw(Box::default())
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_destroy(
    _env: JNIEnv,
    _class: JClass,
    progress: *mut DecodeProgress,
) {
    if !progress.is_null() {
        drop(unsafe { Box::from_raw(progress) });
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_forget(
    _env: JNIEnv,
    _class: JClass,
    progress: *mut DecodeProgress,
) {
    if let Some(progress) = unsafe { progress.as_mut() } {
        progress.forget();
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_forgetMorsel(
    _env: JNIEnv,
    _class: JClass,
    progress: *mut DecodeProgress,
) {
    if let Some(progress) = unsafe { progress.as_mut() } {
        progress.forget_morsel();
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_releaseSparePages(
    _env: JNIEnv,
    _class: JClass,
    progress: *mut DecodeProgress,
) {
    if let Some(progress) = unsafe { progress.as_mut() } {
        progress.release_spare_pages();
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_keepNoPages(
    _env: JNIEnv,
    _class: JClass,
    progress: *mut DecodeProgress,
) {
    if let Some(progress) = unsafe { progress.as_mut() } {
        progress.keep_no_pages();
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_begin(
    _env: JNIEnv,
    _class: JClass,
    progress: *mut DecodeProgress,
    is_descending: jni::sys::jboolean,
) {
    if let Some(progress) = unsafe { progress.as_mut() } {
        progress.begin(is_descending != 0);
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_decompressedPages(
    _env: JNIEnv,
    _class: JClass,
    progress: *const DecodeProgress,
) -> i64 {
    unsafe { progress.as_ref() }.map_or(0, |p| p.decompressed_pages() as i64)
}

/// Sets the progress the decodes through `ctx` resume their chunks from, or none for null.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDecodeProgress_bind(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    progress: *mut DecodeProgress,
    is_last: jni::sys::jboolean,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        ctx.progress = progress;
    }
    if let Some(progress) = unsafe { progress.as_mut() } {
        progress.set_last(is_last != 0);
    }
}

/// Sets whether the compacting row-filtered decodes through `ctx` copy the VarcharSlice values of
/// the rows they keep out of their pages, see `DecodeContext::copies_varchar_slices`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_setCopiesVarcharSlices(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    copies: jni::sys::jboolean,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        ctx.copies_varchar_slices = copies != 0;
    }
}

/// Sets whether uncompressed fixed-width PLAIN decodes through `ctx` may borrow zero-copy
/// pointers directly from the backing mmap or explicit-read extents, see
/// `DecodeContext::allow_borrowed_data`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_setAllowBorrowedData(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    allow: jni::sys::jboolean,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        let is_allowed = allow != 0;
        ctx.allow_borrowed_data = is_allowed;
        if !is_allowed {
            ctx.allow_unaligned_borrowed_data = false;
        }
    }
}

/// Sets whether borrowed fixed-width PLAIN slices through `ctx` may omit the `width.min(8)`
/// natural-alignment check, see `DecodeContext::allow_unaligned_borrowed_data`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_setAllowUnalignedBorrowedData(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    allow: jni::sys::jboolean,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        ctx.allow_unaligned_borrowed_data = allow != 0;
    }
}

/// Sets the maximum number of upcoming row groups to prefetch ahead via `MADV_WILLNEED` on
/// `mmap` scans through `ctx`, see `DecodeContext::prefetch_lookahead_rgs`. Set to `0` on brief
/// or small-`LIMIT` early-stop scans.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_setPrefetchLookaheadRgs(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    max_lookahead_rgs: jni::sys::jint,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        ctx.prefetch_lookahead_rgs = if max_lookahead_rgs < 0 {
            DecodeContext::PREFETCH_SUPPRESSED
        } else {
            max_lookahead_rgs.min(DecodeContext::MAX_PREFETCH_LOOKAHEAD_RGS as i32) as u8
        };
    }
}

/// Sets the per-slot bitset of columns requesting `LAYOUT_DICT` dictionary-code output
/// for the next decode call through `ctx`, or clears it when `words_ptr` is null or
/// `word_count <= 0`, see `DecodeContext::dict_columns_ptr`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_setDictColumns(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    words_ptr: *const u64,
    word_count: i32,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        if words_ptr.is_null()
            || word_count <= 0
            || !(words_ptr as usize).is_multiple_of(std::mem::align_of::<u64>())
        {
            ctx.dict_columns_ptr = std::ptr::null();
            ctx.dict_columns_words = 0;
        } else {
            ctx.dict_columns_ptr = words_ptr;
            ctx.dict_columns_words = word_count as usize;
        }
    }
}

/// Sets the per-slot bitset of columns requesting aux-only `VARCHAR_SLICE` output
/// for the next decode call through `ctx`, or clears it when `words_ptr` is null or
/// `word_count <= 0`, see `DecodeContext::aux_only_columns_ptr`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_setAuxOnlyColumns(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    words_ptr: *const u64,
    word_count: i32,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        if words_ptr.is_null()
            || word_count <= 0
            || !(words_ptr as usize).is_multiple_of(std::mem::align_of::<u64>())
        {
            ctx.aux_only_columns_ptr = std::ptr::null();
            ctx.aux_only_columns_words = 0;
        } else {
            ctx.aux_only_columns_ptr = words_ptr;
            ctx.aux_only_columns_words = word_count as usize;
        }
    }
}

/// Returns the cumulative number of bytes partially decompressed by aux-only
/// `DELTA_LENGTH_BYTE_ARRAY` decoding across the process (for deterministic tests).
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_getPartialDecompressedBytes(
    _env: JNIEnv,
    _class: JClass,
) -> i64 {
    crate::parquet_read::decompress::partial_decompressed_bytes() as i64
}

/// Returns the cumulative number of uncompressed payload bytes skipped by aux-only
/// partial decompression across the process (for deterministic tests).
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_getPartialSkippedBytes(
    _env: JNIEnv,
    _class: JClass,
) -> i64 {
    crate::parquet_read::decompress::partial_skipped_bytes() as i64
}
