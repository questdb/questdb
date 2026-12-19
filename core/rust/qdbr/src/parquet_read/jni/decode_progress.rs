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
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        ctx.progress = progress;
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
