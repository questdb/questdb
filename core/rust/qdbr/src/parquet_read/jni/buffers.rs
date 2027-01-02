use crate::allocator::QdbAllocator;
use crate::parquet_read::decode_progress::{DecodeProgress, SharedPage};
use crate::parquet_read::{ColumnChunkBuffers, ExternalColumnView, RowGroupBuffers};
use jni::objects::JClass;
use jni::JNIEnv;
use qdb_core::cairo::CairoException;
use std::mem::{offset_of, size_of};
use std::sync::Arc;
use std::{ptr, slice};

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_create(
    mut env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
) -> *mut RowGroupBuffers {
    let env = &mut env;
    if allocator.is_null() {
        return CairoException::new("allocator pointer is null").throw(env);
    }
    let allocator = unsafe { &*allocator }.clone();
    Box::into_raw(Box::new(RowGroupBuffers::new(allocator)))
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_destroy(
    _env: JNIEnv,
    _class: JClass,
    buffers: *mut RowGroupBuffers,
) {
    if buffers.is_null() {
        return;
    }

    unsafe {
        drop(Box::from_raw(buffers));
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_isMmapReferenced(
    _env: JNIEnv,
    _class: JClass,
    buffers: *const RowGroupBuffers,
) -> jni::sys::jboolean {
    unsafe { buffers.as_ref() }.map_or(0, |b| u8::from(b.is_mmap_referenced()))
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_retainedCapacity(
    _env: JNIEnv,
    _class: JClass,
    buffers: *const RowGroupBuffers,
    include_descriptors: jni::sys::jboolean,
) -> usize {
    unsafe { buffers.as_ref() }.map_or(0, |b| b.retained_capacity(include_descriptors != 0))
}

/// The address of the page `index` among the shared ones of the column in `slot`, or null past the
/// last.
#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_sharedPage(
    _env: JNIEnv,
    _class: JClass,
    buffers: *const RowGroupBuffers,
    slot: i32,
    index: i32,
) -> *const SharedPage {
    let pages = unsafe { buffers.as_ref() }.and_then(|b| b.window_pages.get(slot as usize));
    let page = pages.and_then(|pages| pages.pages().get(index as usize));
    page.map_or(ptr::null(), Arc::as_ptr)
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_sharedPageCapacity(
    _env: JNIEnv,
    _class: JClass,
    page: *const SharedPage,
) -> usize {
    unsafe { page.as_ref() }.map_or(0, SharedPage::capacity)
}

/// The slots of the columns that may have shared pages.
#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_sharedPageSlots(
    _env: JNIEnv,
    _class: JClass,
    buffers: *const RowGroupBuffers,
) -> i32 {
    unsafe { buffers.as_ref() }.map_or(0, |b| b.window_pages.len() as i32)
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_rowBytes(
    _env: JNIEnv,
    _class: JClass,
    buffers: *const RowGroupBuffers,
) -> usize {
    unsafe { buffers.as_ref() }.map_or(0, |b| b.row_bytes())
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_reset(
    _env: JNIEnv,
    _class: JClass,
    buffers: *mut RowGroupBuffers,
) {
    if let Some(buffers) = unsafe { buffers.as_mut() } {
        buffers.reset();
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_resetWithProgress(
    _env: JNIEnv,
    _class: JClass,
    buffers: *mut RowGroupBuffers,
    progress: *mut DecodeProgress,
) {
    if let Some(buffers) = unsafe { buffers.as_mut() } {
        buffers.reset_with_progress(unsafe { progress.as_mut() });
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_installExternalColumnViews(
    mut env: JNIEnv,
    _class: JClass,
    buffers: *mut RowGroupBuffers,
    column_offset: i32,
    views_addr: i64,
    view_count: i32,
) {
    if buffers.is_null()
        || column_offset < 0
        || view_count < 0
        || (view_count > 0
            && (views_addr == 0
                || !(views_addr as usize)
                    .is_multiple_of(std::mem::align_of::<ExternalColumnView>())))
    {
        CairoException::new("invalid external column view arguments").throw::<()>(&mut env);
        return;
    }
    let views = if view_count == 0 {
        &[]
    } else {
        // SAFETY: Java supplies `view_count` four-long descriptors in a live direct
        // buffer for the duration of this call; alignment and non-null are checked.
        unsafe {
            slice::from_raw_parts(views_addr as *const ExternalColumnView, view_count as usize)
        }
    };
    // SAFETY: `buffers` is a live RowGroupBuffers pointer created by `create`;
    // Java serialises mutation of one instance.
    let buffers = unsafe { &mut *buffers };
    if let Err(error) = buffers.install_external_views(column_offset as usize, views) {
        error.into_cairo_exception().throw::<()>(&mut env);
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_columnChunkBuffersSize(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    size_of::<ColumnChunkBuffers>()
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_columnBuffersPtrOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(RowGroupBuffers, column_bufs_ptr)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkDataPtrOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, data_ptr)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkDataSizeOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, data_size)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkPageBuffersSizeOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, page_buffers_size)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkAuxPtrOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, aux_ptr)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkAuxSizeOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, aux_size)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkTopRowsPtrOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, top_rows_ptr)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkTopRowsCountOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, top_rows_count)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkDictIdOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, dict_id)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkIsAuxOnlyOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, is_aux_only)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkSlicePagesPtrOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, slice_pages_ptr)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_RowGroupBuffers_chunkSlicePagesCountOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnChunkBuffers, slice_pages_count)
}
