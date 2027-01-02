use crate::allocator::{AcVec, QdbAllocator};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol};
use crate::parquet_read::column_chunk::{ChunkBytes, ColumnChunk, FileExtents};
use crate::parquet_read::column_sink::var::copy_varchar_slices;
use crate::parquet_read::decode::{
    copy_page, decompress_page, decompress_sliced_data, decompress_sliced_data_into,
    sliced_data_requires_decompression,
};
use crate::parquet_read::decode_column::{
    decode_column_chunk_filtered_with_options, decode_column_chunk_with_options,
    DecodeColumnOptions,
};
use crate::parquet_read::decode_progress::{
    DecodeProgress, SharedPage, WantedRows, WindowDecode, WindowPages,
};
#[cfg(feature = "batch-engine")]
use crate::parquet_read::dictionary_filter::FilterChunk;
use crate::parquet_read::page::{DataPage, DictPage};
use crate::parquet_read::page_index::{
    can_skip_by_stats, compute_rg_page_slices, parse_and_validate_column_index, slice_from_buffers,
    ColumnPagePruneContext, FilePageIndex, RowRangeResult, StatsInput, ValidatedOffsetIndex,
};
use crate::parquet_read::{
    ColumnChunkBuffers, ColumnFilterPacked, ColumnFilterValues, ColumnMeta, DecodeContext,
    PageBufferPool, VarcharSliceBufGuard, FILTER_OP_BETWEEN, FILTER_OP_EQ, FILTER_OP_GE,
    FILTER_OP_GT, FILTER_OP_LE, FILTER_OP_LT, MILLIS_PER_DAY,
};
use nonmax::NonMaxU32;
use parquet2::encoding::Encoding;
use parquet2::metadata::{Descriptor, FileMetaData};
use parquet2::read::{SlicedDataPage, SlicedDictPage};
use parquet2::schema::types::PhysicalType;
use parquet2::types::NativeType;
use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG};
use qdb_parquet_meta::convert::{is_unsigned_parquet_int, is_written_by_questdb};
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use std::{cmp, mem::size_of, ptr, slice};

// The metadata fields are accessed from Java.
// This struct contains only immutable metadata.
// The reader is passed as a parameter to decode methods.
#[repr(C)]
pub struct ParquetDecoder {
    pub allocator: QdbAllocator,
    pub col_count: u32,
    pub row_count: usize,
    pub row_group_count: u32,
    pub row_group_sizes_ptr: *const u32,
    pub row_group_sizes: AcVec<u32>,
    // None (stored as zero, which is equal to ~u32::MAX) means no designated timestamp
    pub timestamp_index: Option<NonMaxU32>,
    pub columns_ptr: *const ColumnMeta,
    pub columns: AcVec<ColumnMeta>,
    pub metadata: FileMetaData,
    pub qdb_meta: Option<QdbMeta>,
    pub row_group_sizes_acc: AcVec<usize>,
    pub unused_bytes: u64,
    /// Per column: the chunk null counts cannot verify its QDB metadata column top, see
    /// verified_leading_nulls().
    pub unverified_column_tops: AcVec<bool>,
    /// Lazily initialized per-file Parquet Page Index cache (`OffsetIndex` + directory).
    /// Placed last so all Java-accessible `#[repr(C)]` field offsets stay unchanged.
    pub page_index: OnceLock<Option<Arc<FilePageIndex>>>,
    /// Monotonic non-zero source identity allocated once when this decoder is opened so
    /// dictionary-filter verdicts never collide across different files or reopens.
    pub source_id: u64,
}

/// The local positional index as it is stored in parquet.
/// Not to be confused with the field_id in the parquet metadata.
pub type ParquetColumnIndex = i32;

// The fields are accessed from Java.
#[repr(C)]
pub struct RowGroupBuffers {
    pub(super) column_bufs_ptr: *const ColumnChunkBuffers,
    pub(super) column_bufs: AcVec<ColumnChunkBuffers>,
    /// The pages that the chunk of each slot, decoded through a progress, shares with the
    /// progress, see [`Self::decode_slot`]: only a decode through a progress grows it to its slot.
    /// Not read from Java.
    pub(super) window_pages: AcVec<WindowPages>,
    /// Whether any column chunk in the last decode borrowed a zero-copy slice
    /// directly from the backing mmap or explicit-read extents. Not read from Java
    /// via field offset; queried via `RowGroupBuffers_isMmapReferenced`.
    pub(super) mmap_referenced: bool,
}

/// Primitive cross-library ABI for a non-owning decoded column. The allocation
/// is owned by a decoder resource outside qdbr; `RowGroupBuffers` exposes it to
/// Java but never frees it.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct ExternalColumnView {
    pub data_ptr: *mut u8,
    pub data_size: usize,
    pub aux_ptr: *mut u8,
    pub aux_size: usize,
}

impl RowGroupBuffers {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            column_bufs_ptr: ptr::null_mut(),
            column_bufs: AcVec::new_in(allocator.clone()),
            window_pages: AcVec::new_in(allocator),
            mmap_referenced: false,
        }
    }

    pub fn is_mmap_referenced(&self) -> bool {
        self.mmap_referenced
    }

    pub fn ensure_n_columns(&mut self, required_cols: usize) -> ParquetResult<()> {
        if self.column_bufs.len() < required_cols {
            let allocator = self.column_bufs.allocator().clone();
            self.column_bufs
                .resize_with(required_cols, || ColumnChunkBuffers::new(allocator.clone()))?;
            self.column_bufs_ptr = self.column_bufs.as_mut_ptr();
        }
        Ok(())
    }

    /// Resets trailing column slots from an earlier wider decode while keeping
    /// their owned `data_vec` / `aux_vec` capacities for reuse.
    pub(super) fn reset_trailing_slots(&mut self, from_slot: usize) {
        if from_slot < self.column_bufs.len() {
            for col in &mut self.column_bufs[from_slot..] {
                col.reset();
            }
        }
        if from_slot < self.window_pages.len() {
            for pages in &mut self.window_pages[from_slot..] {
                pages.release();
            }
        }
    }

    /// The buffers of slot `slot`, which [`Self::ensure_n_columns`] sized, for a decode that
    /// resets them, and for a decode through a progress, the pages the window shares with the
    /// progress. Unique pages of the slot's previous decode recycle into `progress`'s warm buffer
    /// pool before the next decode runs.
    pub(super) fn decode_slot(
        &mut self,
        slot: usize,
        progress: Option<&mut DecodeProgress>,
    ) -> ParquetResult<(&mut ColumnChunkBuffers, Option<&mut WindowPages>)> {
        let is_window = progress.is_some();
        if is_window && self.window_pages.len() <= slot {
            self.window_pages
                .resize_with(slot + 1, WindowPages::default)?;
        }
        let allocator = self.column_bufs.allocator().clone();
        let mut pages = self.window_pages.get_mut(slot);
        if let Some(pages) = pages.as_deref_mut() {
            if let Some(progress) = progress {
                progress.recycle_window_pages(pages, &allocator);
            } else {
                pages.release();
            }
        }
        Ok((&mut self.column_bufs[slot], pages.filter(|_| is_window)))
    }

    /// The memory that the buffers hold, with that of every one of their [`Self::pages`].
    pub(super) fn retained_capacity(&self, include_descriptors: bool) -> usize {
        let mut bytes = if include_descriptors {
            self.column_bufs.capacity() * size_of::<ColumnChunkBuffers>()
                + self.window_pages.capacity() * size_of::<WindowPages>()
        } else {
            0
        };
        for col in self.column_bufs.iter() {
            bytes += col.data_vec.capacity()
                + col.aux_vec.capacity()
                + col.top_rows.capacity() * size_of::<[u64; 2]>()
                + col.page_buffers_capacity
                + if col.dict_aux_owned {
                    col.dict_aux.as_ref().map_or(0, |p| p.capacity())
                } else {
                    0
                };
            if include_descriptors {
                bytes += col.page_buffers.capacity() * size_of::<Vec<u8>>();
            }
        }
        bytes + self.pages().map(|page| page.capacity()).sum::<usize>()
    }

    /// The pages that the values of the last decode point into and that it shares with its
    /// progress, and so perhaps with the buffers of other windows.
    pub(super) fn pages(&self) -> impl Iterator<Item = &SharedPage> {
        let pages = self.window_pages.iter().flat_map(WindowPages::pages);
        pages.map(|page| &**page)
    }

    /// The bytes the rows of the last decode take: the decoded values and offsets, and the pages
    /// VarcharSlice values point into. A window decoded through a progress counts the pages it
    /// shares in proportion to the rows of each page it holds, so a page shared by windows or
    /// holding more rows than a window counts its share; another decode holds its pages whole.
    /// Capacity an earlier, larger decode left in the buffers does not count.
    pub(super) fn row_bytes(&self) -> usize {
        self.column_bufs
            .iter()
            .map(|col| {
                let data_bytes = if col.borrowed_data {
                    col.data_size
                } else {
                    col.data_vec.len()
                };
                let dict_aux_bytes = if col.dict_aux_owned {
                    col.dict_aux.as_ref().map_or(0, |p| p.bytes().len())
                } else {
                    0
                };
                data_bytes
                    + col.aux_vec.len()
                    + col.top_rows.len() * size_of::<[u64; 2]>()
                    + col.page_buffers_size
                    + dict_aux_bytes
            })
            .sum::<usize>()
            + self
                .window_pages
                .iter()
                .map(WindowPages::row_bytes)
                .sum::<usize>()
    }

    /// Forgets the decoded chunks and lets go of the pages their values point into, keeping the
    /// capacity of their values and offsets for the next decode.
    pub(super) fn reset(&mut self) {
        self.reset_with_progress(None);
    }

    /// Like [`Self::reset`], recycling unique decompressed page buffers from `window_pages` into
    /// `progress`'s warm buffer pool when `progress` is `Some`.
    pub(super) fn reset_with_progress(&mut self, progress: Option<&mut DecodeProgress>) {
        self.mmap_referenced = false;
        for col in self.column_bufs.iter_mut() {
            col.reset();
        }
        if let Some(progress) = progress {
            let allocator = self.column_bufs.allocator().clone();
            for pages in self.window_pages.iter_mut() {
                progress.recycle_window_pages(pages, &allocator);
            }
        } else {
            for pages in self.window_pages.iter_mut() {
                pages.release();
            }
        }
    }

    pub fn column_buffers(&self) -> &AcVec<ColumnChunkBuffers> {
        &self.column_bufs
    }

    pub fn install_external_views(
        &mut self,
        column_offset: usize,
        views: &[ExternalColumnView],
    ) -> ParquetResult<()> {
        let required = column_offset
            .checked_add(views.len())
            .ok_or_else(|| fmt_err!(InvalidLayout, "external column range overflow"))?;
        self.ensure_n_columns(required)?;
        if column_offset == 0 {
            self.reset_trailing_slots(views.len());
            self.mmap_referenced = false;
        }
        for (index, view) in views.iter().enumerate() {
            if (view.data_ptr.is_null() && view.data_size != 0)
                || (view.aux_ptr.is_null() && view.aux_size != 0)
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "external column has null pointer with non-zero size, column index: {}",
                    column_offset + index
                ));
            }
            self.column_bufs[column_offset + index].install_external(*view);
        }
        Ok(())
    }

    /// Deep-copies the first `col_count` decoded column buffers into a fresh,
    /// self-owned `RowGroupBuffers`. The streaming parquet export uses this to detach
    /// the encoder's pending partition from decode buffers that a decode resource
    /// (held by the decoder) keeps pinned, so that resource can be released as soon as
    /// the copy returns.
    ///
    /// Only valid for materialized column types: a VarcharSlice column's aux entries
    /// point into `page_buffers`, which this copy does not carry, so the caller must
    /// not request VarcharSlice. Returns `InvalidLayout` if any source column still
    /// carries page buffers, so that contract violation fails loudly in a release build
    /// instead of dropping them and leaving the destination's aux slices dangling.
    pub fn copy_first_n_columns(
        &self,
        col_count: usize,
        allocator: QdbAllocator,
    ) -> ParquetResult<Self> {
        if self.column_bufs.len() < col_count {
            return Err(fmt_err!(
                InvalidLayout,
                "decoded column count {} is less than expected {}",
                self.column_bufs.len(),
                col_count
            ));
        }
        let mut dst = Self::new(allocator);
        dst.ensure_n_columns(col_count)?;
        for i in 0..col_count {
            let src = &self.column_bufs[i];
            // A VarcharSlice or LAYOUT_DICT column's aux entries point into `page_buffers`,
            // borrowed mmap/extents bytes, or shared dictionary memory, which this copy drops;
            // reject it so the destination cannot dangle in a release build.
            if src.page_buffers_size != 0
                || src.dict_id != 0
                || src.borrowed_varchar_bytes
                || src.borrowed_dict_bytes
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "copy_first_n_columns does not carry VarcharSlice page buffers or dict tables, column index: {i}"
                ));
            }
            let dst_col = &mut dst.column_bufs[i];
            if src.data_size > 0 {
                dst_col.data_vec.reserve(src.data_size)?;
                // SAFETY: `src.data_ptr` is valid for `src.data_size` bytes (it points at the
                // source column's owned `data_vec`), and the reserve above guarantees the
                // destination has room. The two vectors are distinct allocations.
                unsafe {
                    ptr::copy_nonoverlapping(
                        src.data_ptr,
                        dst_col.data_vec.as_mut_ptr(),
                        src.data_size,
                    );
                    dst_col.data_vec.set_len(src.data_size);
                }
            }
            if src.aux_size > 0 {
                dst_col.aux_vec.reserve(src.aux_size)?;
                // SAFETY: as above, for the aux buffer.
                unsafe {
                    ptr::copy_nonoverlapping(
                        src.aux_ptr,
                        dst_col.aux_vec.as_mut_ptr(),
                        src.aux_size,
                    );
                    dst_col.aux_vec.set_len(src.aux_size);
                }
            }
            dst_col.refresh_ptrs()?;
        }
        Ok(dst)
    }
}

/// Decompress a varchar_slice data page, choosing the buffer strategy based on encoding.
///
/// For dictionary and DeltaByteArray encodings, aux entries don't reference
/// the data page buffer (they point to the dict buffer or `data_vec`), so
/// the buffer can be reused. For other encodings (Plain, DeltaLengthByteArray),
/// aux entries point directly into the page buffer, so it must persist.
#[cfg(test)]
pub(crate) fn decompress_varchar_slice_data<'a>(
    page: &'a SlicedDataPage<'a>,
    reusable_buf: &'a mut Vec<u8>,
    persistent_bufs: &'a mut Vec<Vec<u8>>,
    buf_pool: &mut PageBufferPool,
    owner: &mut ColumnChunkBuffers,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<DataPage<'a>> {
    decompress_varchar_slice_data_with_copy(
        page,
        false,
        reusable_buf,
        persistent_bufs,
        buf_pool,
        owner,
        zstd_dctx,
    )
}

/// Like [`decompress_varchar_slice_data`], additionally copying uncompressed page bytes into an
/// owned persistent buffer when `copy_uncompressed` is true so `VarcharSlice` aux entries never
/// hold raw pointers into unpinned file mappings.
pub(crate) fn decompress_varchar_slice_data_with_copy<'a>(
    page: &'a SlicedDataPage<'a>,
    copy_uncompressed: bool,
    reusable_buf: &'a mut Vec<u8>,
    persistent_bufs: &'a mut Vec<Vec<u8>>,
    buf_pool: &mut PageBufferPool,
    owner: &mut ColumnChunkBuffers,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<DataPage<'a>> {
    if varchar_slices_point_into(page) {
        if sliced_data_requires_decompression(page) {
            let buffer = fill_persistent_buffer(
                page.uncompressed_size,
                persistent_bufs,
                buf_pool,
                owner,
                |buf| decompress_sliced_data_into(page, buf, zstd_dctx),
            )?;
            return Ok(DataPage {
                buffer,
                header: &page.header,
                descriptor: &page.descriptor,
                position: None,
                delta_resume: None,
            });
        }
        if copy_uncompressed {
            let buffer = fill_persistent_buffer(
                page.buffer.len(),
                persistent_bufs,
                buf_pool,
                owner,
                |buf| copy_page(page.buffer, buf),
            )?;
            return Ok(DataPage {
                buffer,
                header: &page.header,
                descriptor: &page.descriptor,
                position: None,
                delta_resume: None,
            });
        }
    }
    decompress_sliced_data(page, reusable_buf, zstd_dctx)
}

/// Whether the VarcharSlice values of `page` point into its bytes, which must then outlive the
/// column-chunk decode: a dictionary or DeltaByteArray page decodes into the dictionary or into
/// `data_vec`.
pub(crate) fn varchar_slices_point_into(page: &SlicedDataPage<'_>) -> bool {
    !matches!(
        page.encoding(),
        Encoding::RleDictionary | Encoding::PlainDictionary | Encoding::DeltaByteArray
    )
}

/// Fills a page buffer of `size` bytes drawn from `buf_pool` with `fill` and moves it into
/// `persistent_bufs`, which keep it for the column-chunk decode. The buffer is reserved against
/// the query before it may grow, and a failed fill cancels the reservation.
///
/// # Safety
/// Pushing a `Vec<u8>` into the outer `persistent_bufs` only moves the `(ptr, len, cap)`
/// triple; the heap allocation that the inner pointer references stays at the same address.
/// `persistent_bufs` is moved into `column_chunk_bufs.page_buffers` at the end of the
/// column-chunk loop, so the returned slice is valid for the full column-chunk decode.
fn fill_persistent_buffer<'bufs>(
    size: usize,
    persistent_bufs: &'bufs mut Vec<Vec<u8>>,
    buf_pool: &mut PageBufferPool,
    owner: &mut ColumnChunkBuffers,
    fill: impl FnOnce(&mut Vec<u8>) -> ParquetResult<()>,
) -> ParquetResult<&'bufs [u8]> {
    let pooled = buf_pool.pooled_capacity();
    let reserved = size.saturating_sub(pooled);
    owner.reserve_page_buffer(reserved)?;
    let mut buf = buf_pool.take(owner);
    if let Err(error) = fill(&mut buf) {
        drop(buf);
        owner.cancel_page_buffer_reservation(reserved + pooled);
        return Err(error);
    }
    let ptr = buf.as_ptr();
    let len = buf.len();
    persistent_bufs.push(buf);
    // SAFETY: see function-level doc comment.
    Ok(unsafe { slice::from_raw_parts(ptr, len) })
}

/// Apply post-decode conversions that cannot be handled by the per-page decode dispatch,
/// typically because the source and target share the same physical representation.
/// BOOLEAN, BYTE and SHORT have no NULL sentinel: a conversion from one of them to a type
/// with a NULL writes that NULL over the column-top rows of the buffer (`bufs.top_rows()`),
/// which the decode wrote as 0 or false, as native ALTER COLUMN TYPE reads a column top. A
/// decode straight to a target with a NULL (DecodeAs::Target) reads the definition levels of a
/// chunk into that NULL itself, so its callers give it top rows only for a chunk without
/// definition levels (a Required column of QuestDB 9.4.x and older), which decodes its top
/// rows as the stored 0.
pub(super) fn post_convert(
    from_type: ColumnType,
    to_type: ColumnType,
    bufs: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    if bufs.borrowed_data {
        if from_type == to_type {
            return Ok(());
        }
        return Err(fmt_err!(
            InvalidLayout,
            "post_convert cannot mutate borrowed buffer: {} -> {}",
            from_type,
            to_type,
        ));
    }
    let src_tag = from_type.tag();
    let dst_tag = to_type.tag();
    match (src_tag, dst_tag) {
        (ColumnTypeTag::Boolean, ColumnTypeTag::Byte) => {
            // Same physical size (1 byte), no expansion needed.
        }
        (ColumnTypeTag::Boolean, ColumnTypeTag::Short) => {
            expand_bool::<i16>(&mut bufs.data_vec)?;
        }
        // Boolean has no in-band null sentinel, so its only nulls are the column-top rows.
        // Byte/Short targets also lack a sentinel (the top rows read 0, matching native), but
        // sentinel-bearing targets must stamp the target NULL over the column-top rows.
        (ColumnTypeTag::Boolean, ColumnTypeTag::Int) => {
            expand_bool::<i32>(&mut bufs.data_vec)?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, nulls::INT);
        }
        (
            ColumnTypeTag::Boolean,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            expand_bool::<i64>(&mut bufs.data_vec)?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, nulls::LONG);
        }
        (ColumnTypeTag::Boolean, ColumnTypeTag::Float) => {
            expand_bool::<f32>(&mut bufs.data_vec)?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, f32::NAN);
        }
        (ColumnTypeTag::Boolean, ColumnTypeTag::Double) => {
            expand_bool::<f64>(&mut bufs.data_vec)?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, f64::NAN);
        }
        // Fixed → Boolean: contract decoded source-sized values to 1-byte booleans.
        // Null sentinels (i32::MIN, i64::MIN, NaN) map to 0 (false), not 1.
        (ColumnTypeTag::Byte, ColumnTypeTag::Boolean) => {
            contract_to_bool::<i8>(&mut bufs.data_vec, |_| false);
        }
        (ColumnTypeTag::Short | ColumnTypeTag::Char, ColumnTypeTag::Boolean) => {
            contract_to_bool::<i16>(&mut bufs.data_vec, |_| false);
        }
        (ColumnTypeTag::Int | ColumnTypeTag::IPv4, ColumnTypeTag::Boolean) => {
            contract_to_bool::<i32>(&mut bufs.data_vec, |v| v == nulls::INT);
        }
        (
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
            ColumnTypeTag::Boolean,
        ) => {
            contract_to_bool::<i64>(&mut bufs.data_vec, |v| v == nulls::LONG);
        }
        (ColumnTypeTag::Float, ColumnTypeTag::Boolean) => {
            contract_to_bool::<f32>(&mut bufs.data_vec, |v| v.is_nan());
        }
        (ColumnTypeTag::Double, ColumnTypeTag::Boolean) => {
            contract_to_bool::<f64>(&mut bufs.data_vec, |v| v.is_nan());
        }
        // DATE (ms), TIMESTAMP (μs) and TIMESTAMP_NS (ns) differ only in time-unit
        // resolution, so a cross between any two is a single power-of-1000 rescale.
        // Folding the net factor here keeps the conversion one pass: DATE → TIMESTAMP_NS
        // scales ×1_000_000 directly instead of ×1000 (ms→μs) then ×1000 (μs→ns).
        // Matches the native converters (e.g. convert_ms_to_ns), which scale with a
        // single unchecked multiply; scale_i64_in_place mirrors that via wrapping_mul
        // and preserves the LONG null sentinel.
        (
            ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
            ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            let src_pow = time_unit_pow10(from_type);
            let dst_pow = time_unit_pow10(to_type);
            if dst_pow > src_pow {
                scale_i64_in_place(&mut bufs.data_vec, 10i64.pow(dst_pow - src_pow), false);
            } else if dst_pow < src_pow {
                scale_i64_in_place(&mut bufs.data_vec, 10i64.pow(src_pow - dst_pow), true);
            }
        }
        // Fixed → Varchar: Java handles batch conversion after decode.
        (src, ColumnTypeTag::Varchar) if is_fixed_to_var_source(src) => {}
        // Fixed → String: Java handles batch conversion after decode.
        (src, ColumnTypeTag::String) if is_fixed_to_var_source(src) => {}
        // Var → fixed: Java handles batch conversion after decode.
        (ColumnTypeTag::Varchar | ColumnTypeTag::String, dst) if is_var_to_fixed_target(dst) => {}
        // Decimal → Decimal: rescale to the target scale and NULL out any value that does not fit
        // the target exactly (lossy scale-down, scale-up overflow, or magnitude beyond the target
        // precision), mirroring the native DecimalColumnTypeConverter. Runs for any genuine
        // conversion, even at equal scale, so a same-scale precision reduction still clamps
        // out-of-range values to NULL. A true identity read (from_type == to_type) requests no
        // conversion and must pass through untouched: the decoded bytes are already the target
        // representation, and a plain read reconstructs the ColumnType from file metadata that may
        // omit precision/scale (precision 0), which would otherwise clamp every value with
        // |v| >= 10^0 = 1 to NULL. Identity falls through to the `a == b` no-op arm below.
        (src, dst) if is_decimal_tag(src) && is_decimal_tag(dst) && from_type != to_type => {
            if decimal_tag_size(dst) < decimal_tag_size(src) {
                // Narrowing: plan_decode_conversion kept the source width (DecodeAs::Source), so the
                // buffer holds full-width source values; rescale, range-check, then narrow.
                convert_decimal_narrowing(
                    &mut bufs.data_vec,
                    src,
                    dst,
                    from_type.decimal_scale(),
                    to_type.decimal_scale(),
                    to_type.decimal_precision(),
                )?;
            } else {
                // Same width / widening: the decoder produced the target width (DecodeAs::Target).
                convert_decimal_in_place(
                    &mut bufs.data_vec,
                    dst,
                    from_type.decimal_scale(),
                    to_type.decimal_scale(),
                    to_type.decimal_precision(),
                )?;
            }
        }
        // Fixed integer → Decimal: widen to target size and scale by 10^(target_scale).
        // Int/Long carry i32::MIN/i64::MIN in-band (and may have scattered nulls), handled by
        // `is_int_null` inside convert_fixed_to_decimal. Byte/Short have no in-band null
        // sentinel, so their column-top rows convert as the 0 they decoded to and take the
        // decimal NULL afterwards.
        (
            ColumnTypeTag::Byte | ColumnTypeTag::Short | ColumnTypeTag::Int | ColumnTypeTag::Long,
            dst,
        ) if is_decimal_tag(dst) => {
            convert_fixed_to_decimal(
                &mut bufs.data_vec,
                src_tag,
                dst,
                to_type.decimal_scale(),
                to_type.decimal_precision(),
            )?;
            if matches!(src_tag, ColumnTypeTag::Byte | ColumnTypeTag::Short) {
                stamp_decimal_top_rows(&mut bufs.data_vec, dst, &bufs.top_rows);
            }
        }
        // Byte/Short have no in-band null sentinel, so their only nulls are column-top rows,
        // which native ALTER reads as the target NULL. Byte/Short -> Int/Long/Timestamp
        // decode straight to the target (DecodeAs::Target), which reads the def-level-0 rows of
        // a chunk with definition levels as the target NULL wherever they sit. Only a legacy
        // (9.4.x) Required chunk, which has no def levels and stores its top rows as 0, comes
        // with top rows here, see takes_file_column_top().
        (ColumnTypeTag::Byte | ColumnTypeTag::Short, ColumnTypeTag::Int) => {
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, nulls::INT);
        }
        (
            ColumnTypeTag::Byte | ColumnTypeTag::Short,
            ColumnTypeTag::Long | ColumnTypeTag::Timestamp,
        ) => {
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, nulls::LONG);
        }
        // Int32 → Int64 widening. Byte/Short → Date has no dedicated DeltaBinaryPacked
        // decode arm yet, so it stays a two-pass widen.
        (ColumnTypeTag::Byte, ColumnTypeTag::Date) => {
            convert_numeric_in_place::<i8, i64>(&mut bufs.data_vec, |_| false, 0i64, |v| v as i64)?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, nulls::LONG);
        }
        (ColumnTypeTag::Short, ColumnTypeTag::Date) => {
            convert_numeric_in_place::<i16, i64>(
                &mut bufs.data_vec,
                |_| false,
                0i64,
                |v| v as i64,
            )?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, nulls::LONG);
        }
        // Int → Long/Date/Timestamp stays Source: i32::MIN → i64::MIN via the value check.
        (
            ColumnTypeTag::Int,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            convert_numeric_in_place::<i32, i64>(
                &mut bufs.data_vec,
                |v| v == nulls::INT,
                nulls::LONG,
                |v| v as i64,
            )?;
        }
        // Int64 → Int32 narrowing (Long/Date/Timestamp → Byte/Short/Int).
        // Long null (i64::MIN) maps to dst null sentinel (0 for Byte/Short, i32::MIN for Int).
        (
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
            ColumnTypeTag::Byte,
        ) => {
            convert_numeric_in_place::<i64, i8>(
                &mut bufs.data_vec,
                |v| v == nulls::LONG,
                0i8,
                |v| v as i8,
            )?;
        }
        (
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
            ColumnTypeTag::Short,
        ) => {
            convert_numeric_in_place::<i64, i16>(
                &mut bufs.data_vec,
                |v| v == nulls::LONG,
                0i16,
                |v| v as i16,
            )?;
        }
        (
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
            ColumnTypeTag::Int,
        ) => {
            convert_numeric_in_place::<i64, i32>(
                &mut bufs.data_vec,
                |v| v == nulls::LONG,
                nulls::INT,
                |v| v as i32,
            )?;
        }
        // Int → Float
        (ColumnTypeTag::Byte, ColumnTypeTag::Float) => {
            convert_numeric_in_place::<i8, f32>(
                &mut bufs.data_vec,
                |_| false,
                0.0f32,
                |v| v as f32,
            )?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, f32::NAN);
        }
        (ColumnTypeTag::Short, ColumnTypeTag::Float) => {
            convert_numeric_in_place::<i16, f32>(
                &mut bufs.data_vec,
                |_| false,
                0.0f32,
                |v| v as f32,
            )?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, f32::NAN);
        }
        (ColumnTypeTag::Int, ColumnTypeTag::Float) => {
            convert_numeric_in_place::<i32, f32>(
                &mut bufs.data_vec,
                |v| v == nulls::INT,
                f32::NAN,
                |v| v as f32,
            )?;
        }
        (
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
            ColumnTypeTag::Float,
        ) => {
            convert_numeric_in_place::<i64, f32>(
                &mut bufs.data_vec,
                |v| v == nulls::LONG,
                f32::NAN,
                |v| v as f32,
            )?;
        }
        // Int → Double
        (ColumnTypeTag::Byte, ColumnTypeTag::Double) => {
            convert_numeric_in_place::<i8, f64>(
                &mut bufs.data_vec,
                |_| false,
                0.0f64,
                |v| v as f64,
            )?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, f64::NAN);
        }
        (ColumnTypeTag::Short, ColumnTypeTag::Double) => {
            convert_numeric_in_place::<i16, f64>(
                &mut bufs.data_vec,
                |_| false,
                0.0f64,
                |v| v as f64,
            )?;
            stamp_top_rows(&mut bufs.data_vec, &bufs.top_rows, f64::NAN);
        }
        (ColumnTypeTag::Int, ColumnTypeTag::Double) => {
            convert_numeric_in_place::<i32, f64>(
                &mut bufs.data_vec,
                |v| v == nulls::INT,
                f64::NAN,
                |v| v as f64,
            )?;
        }
        (
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
            ColumnTypeTag::Double,
        ) => {
            convert_numeric_in_place::<i64, f64>(
                &mut bufs.data_vec,
                |v| v == nulls::LONG,
                f64::NAN,
                |v| v as f64,
            )?;
        }
        // Float/Double → Byte/Short/Int/Long/Date/Timestamp now decode straight to the
        // target via the FloatToIntRangeCheckConverter arms (DecodeAs::Target), so they
        // reach the no-op block below instead of converting here.
        // Float <-> Double (infinity and out-of-range map to dst null sentinel)
        (ColumnTypeTag::Float, ColumnTypeTag::Double) => {
            convert_numeric_in_place::<f32, f64>(
                &mut bufs.data_vec,
                |v| v.is_nan() || v.is_infinite(),
                f64::NAN,
                |v| v as f64,
            )?;
        }
        (ColumnTypeTag::Double, ColumnTypeTag::Float) => {
            convert_numeric_in_place::<f64, f32>(
                &mut bufs.data_vec,
                |v| v.is_nan() || v > f32::MAX as f64 || v < f32::MIN as f64,
                f32::NAN,
                |v| v as f32,
            )?;
        }
        // No-op pairs reached when plan_decode_conversion chose DecodeAs::Target
        // (decoder produced target-physical bytes directly) or src tag == dst tag.
        // Enumerated explicitly so a new pair added to plan_decode_conversion
        // without a matching arm here fails loudly via the catch-all below
        // instead of silently leaving the buffer in the source layout.
        (a, b) if a == b => {}
        // Byte/Short -> Int reach the stamping arm above; the rest have no target sentinel.
        (
            ColumnTypeTag::Byte | ColumnTypeTag::Short | ColumnTypeTag::Int,
            ColumnTypeTag::Byte | ColumnTypeTag::Short | ColumnTypeTag::Int,
        ) => {}
        (
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {}
        // Float/Double -> int/time: decoded straight to the target by the range-check
        // converter, which already maps NaN/out-of-range to the target null sentinel.
        (
            ColumnTypeTag::Float | ColumnTypeTag::Double,
            ColumnTypeTag::Byte
            | ColumnTypeTag::Short
            | ColumnTypeTag::Int
            | ColumnTypeTag::Long
            | ColumnTypeTag::Date
            | ColumnTypeTag::Timestamp,
        ) => {}
        (
            ColumnTypeTag::String | ColumnTypeTag::Varchar | ColumnTypeTag::Symbol,
            ColumnTypeTag::String | ColumnTypeTag::Varchar,
        ) => {}
        (ColumnTypeTag::Array, ColumnTypeTag::Array) => {}
        _ => {
            return Err(fmt_err!(
                InvalidType,
                "post_convert: unsupported conversion {} -> {}",
                from_type,
                to_type,
            ));
        }
    }
    if !bufs.borrowed_data {
        bufs.data_ptr = bufs.data_vec.as_mut_ptr();
        bufs.data_size = bufs.data_vec.len();
    }
    Ok(())
}

/// Expand 1-byte boolean values (0/1) to wider `T` values in place.
/// Iterates backwards so wider writes don't overwrite unread bytes.
fn expand_bool<T: From<u8> + Copy>(data: &mut AcVec<u8>) -> ParquetResult<()> {
    let n = data.len();
    if n == 0 {
        return Ok(());
    }
    let needed = n * size_of::<T>();
    data.reserve(needed - n)?;
    unsafe { data.set_len(needed) };
    let ptr = data.as_mut_ptr();
    for i in (0..n).rev() {
        let val = T::from(unsafe { *ptr.add(i) });
        unsafe { (ptr.add(i * size_of::<T>()) as *mut T).write_unaligned(val) };
    }
    Ok(())
}

/// Contract wider fixed-size values to 1-byte booleans in place.
/// Non-zero, non-null values become 1; zero and null-sentinel values become 0.
/// The `is_null` predicate identifies the source type's null sentinel (e.g. `i32::MIN`
/// for INT, `NaN` for FLOAT/DOUBLE) so that NULL maps to `false` rather than `true`.
/// Iterates forward because the destination (1 byte) is always <= the source size.
fn contract_to_bool<T: Default + PartialEq + Copy>(
    data: &mut AcVec<u8>,
    is_null: impl Fn(T) -> bool,
) {
    let elem_size = size_of::<T>();
    let n = data.len() / elem_size;
    if n == 0 {
        return;
    }
    let ptr = data.as_mut_ptr();
    let zero = T::default();
    for i in 0..n {
        let val: T = unsafe { (ptr.add(i * elem_size) as *const T).read_unaligned() };
        unsafe { *ptr.add(i) = if val != zero && !is_null(val) { 1 } else { 0 } };
    }
    unsafe { data.set_len(n) };
}

/// Multiply or divide every non-null i64 in the buffer by `factor`.
///
/// Multiplication uses `wrapping_mul` to match the native ALTER COLUMN TYPE
/// path in `core/src/main/c/share/converters.cpp` (e.g. `convert_ms_to_ns`),
/// which scales with plain C++ signed multiplication and wraps on overflow.
/// Both paths must produce identical results for the same input or a lazy
/// parquet read of a type-converted column diverges from the eager native
/// rewrite; see ParquetColumnTypeConversionTest#testDateToOtherFixedTypes.
pub(super) fn scale_i64_in_place(data: &mut AcVec<u8>, factor: i64, divide: bool) {
    let count = data.len() / size_of::<i64>();
    let ptr = data.as_mut_ptr() as *mut i64;
    for i in 0..count {
        let val = unsafe { ptr.add(i).read_unaligned() };
        let converted = if val == qdb_core::col_type::nulls::LONG {
            qdb_core::col_type::nulls::LONG
        } else if divide {
            val / factor
        } else {
            val.wrapping_mul(factor)
        };
        unsafe { ptr.add(i).write_unaligned(converted) };
    }
}

/// Power-of-ten resolution of a DATE / TIMESTAMP value relative to seconds: DATE
/// counts milliseconds (10^3), microsecond TIMESTAMP counts 10^6, and nanosecond
/// TIMESTAMP (the QDB_TIMESTAMP_NS flag) counts 10^9. The gap between two of these
/// exponents is the single power-of-1000 factor that converts one representation
/// to the other. Only DATE and TIMESTAMP column types reach this helper.
fn time_unit_pow10(col_type: ColumnType) -> u32 {
    match col_type.tag() {
        ColumnTypeTag::Date => 3,
        ColumnTypeTag::Timestamp if col_type.has_flag(QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG) => 9,
        // Microsecond TIMESTAMP.
        _ => 6,
    }
}

/// Convert numeric values in place between types of different sizes.
/// Handles null sentinel mapping (e.g. i64::MIN → f32::NAN, f64::NAN → i32::MIN).
/// For widening (smaller→larger), iterates backward to avoid overwriting unread data.
fn convert_numeric_in_place<S, D>(
    data: &mut AcVec<u8>,
    is_null: fn(S) -> bool,
    null_dst: D,
    convert: fn(S) -> D,
) -> ParquetResult<()>
where
    S: Copy,
    D: Copy,
{
    let src_size = size_of::<S>();
    let dst_size = size_of::<D>();
    let n = data.len() / src_size;
    if n == 0 {
        return Ok(());
    }
    let needed = n * dst_size;
    if needed > data.len() {
        data.reserve(needed - data.len())?;
    }
    unsafe { data.set_len(needed) };
    let ptr = data.as_mut_ptr();
    if dst_size <= src_size {
        for i in 0..n {
            let val: S = unsafe { (ptr.add(i * src_size) as *const S).read_unaligned() };
            let out = if is_null(val) { null_dst } else { convert(val) };
            unsafe { (ptr.add(i * dst_size) as *mut D).write_unaligned(out) };
        }
    } else {
        for i in (0..n).rev() {
            let val: S = unsafe { (ptr.add(i * src_size) as *const S).read_unaligned() };
            let out = if is_null(val) { null_dst } else { convert(val) };
            unsafe { (ptr.add(i * dst_size) as *mut D).write_unaligned(out) };
        }
    }
    Ok(())
}

/// Overwrite the column-top rows `top_rows` of `data` (interpreted as `[D]`) with `null_value`.
///
/// Used for conversions whose source type has no in-band null sentinel (BOOLEAN, BYTE, SHORT):
/// their only nulls are the column-top rows, which the decoder materialises as an in-band 0
/// indistinguishable from a real 0, so the target sentinel is stamped over them to keep the
/// lazy parquet read in step with the native ALTER path.
fn stamp_top_rows<D: Copy>(data: &mut AcVec<u8>, top_rows: &[[u64; 2]], null_value: D) {
    let ptr = data.as_mut_ptr();
    for_each_top_row(top_rows, data.len() / size_of::<D>(), |i| {
        // SAFETY: for_each_top_row yields only i < data.len()/size_of::<D>().
        unsafe { (ptr.add(i * size_of::<D>()) as *mut D).write_unaligned(null_value) };
    });
}

/// Overwrite the column-top rows `top_rows` of a decimal buffer of type `dst_tag` with its NULL.
fn stamp_decimal_top_rows(data: &mut AcVec<u8>, dst_tag: ColumnTypeTag, top_rows: &[[u64; 2]]) {
    let dst_size = decimal_tag_size(dst_tag);
    let ptr = data.as_mut_ptr();
    for_each_top_row(top_rows, data.len() / dst_size, |i| {
        // SAFETY: for_each_top_row yields only i < data.len()/dst_size.
        unsafe {
            match dst_tag {
                ColumnTypeTag::Decimal128 => {
                    (ptr.add(i * 16) as *mut i64).write_unaligned(i64::MIN);
                    (ptr.add(i * 16 + 8) as *mut u64).write_unaligned(0);
                }
                ColumnTypeTag::Decimal256 => {
                    (ptr.add(i * 32) as *mut i64).write_unaligned(i64::MIN);
                    (ptr.add(i * 32 + 8) as *mut u64).write_unaligned(0);
                    (ptr.add(i * 32 + 16) as *mut u64).write_unaligned(0);
                    (ptr.add(i * 32 + 24) as *mut u64).write_unaligned(0);
                }
                _ => write_le_i64_at(ptr, i, dst_size, null_i64_for_decimal(dst_tag)),
            }
        }
    });
}

/// Calls `f` with each row of the `[lo, hi)` runs `top_rows` below `len`.
#[inline]
fn for_each_top_row(top_rows: &[[u64; 2]], len: usize, mut f: impl FnMut(usize)) {
    for &[lo, hi] in top_rows {
        let hi = (hi as usize).min(len);
        for i in (lo as usize).min(hi)..hi {
            f(i);
        }
    }
}

/// Returns true for decimal type tags.
fn is_decimal_tag(tag: ColumnTypeTag) -> bool {
    matches!(
        tag,
        ColumnTypeTag::Decimal8
            | ColumnTypeTag::Decimal16
            | ColumnTypeTag::Decimal32
            | ColumnTypeTag::Decimal64
            | ColumnTypeTag::Decimal128
            | ColumnTypeTag::Decimal256
    )
}

/// Convert decoded decimal values in place to the target scale, writing the target NULL sentinel
/// for any value that cannot be represented exactly in the target type. Mirrors the native
/// `DecimalColumnTypeConverter`: a value becomes NULL when a scale reduction would drop non-zero
/// digits, a scale increase overflows, or the magnitude exceeds the target precision.
///
/// The buffer already holds source values sign-extended to the target width (the decoder ran with
/// `DecodeAs::Target`), with target NULL sentinels written for source NULLs - those flow through
/// unchanged. Always run, even at equal scale, so a same-scale precision reduction still clamps
/// out-of-range values to NULL rather than reading a value that does not fit the target precision.
fn convert_decimal_in_place(
    data: &mut AcVec<u8>,
    target_tag: ColumnTypeTag,
    src_scale: u8,
    dst_scale: u8,
    dst_precision: u8,
) -> ParquetResult<()> {
    let scale_diff = (dst_scale as i32 - src_scale as i32).unsigned_abs();
    let divide = dst_scale < src_scale;
    match target_tag {
        ColumnTypeTag::Decimal8
        | ColumnTypeTag::Decimal16
        | ColumnTypeTag::Decimal32
        | ColumnTypeTag::Decimal64 => convert_decimal_i64(
            data,
            decimal_tag_size(target_tag),
            scale_diff,
            divide,
            dst_precision,
            null_i64_for_decimal(target_tag),
        )?,
        ColumnTypeTag::Decimal128 => convert_decimal_i128(data, scale_diff, divide, dst_precision)?,
        ColumnTypeTag::Decimal256 => convert_decimal_i256(data, scale_diff, divide, dst_precision)?,
        _ => {}
    }
    Ok(())
}

/// Rescale a single i64 unscaled decimal. A scale reduction (`divide`) rounds half away from zero
/// to the target scale - it never drops the row to NULL on a lost fraction, matching SQL
/// store-assignment. Returns `None` only when a scale increase (multiply) overflows i64.
#[inline]
fn rescale_one_i64(v: i64, factor: i64, divide: bool) -> Option<i64> {
    if factor == 1 {
        Some(v)
    } else if divide {
        Some(round_div_i64(v, factor))
    } else {
        v.checked_mul(factor)
    }
}

/// Integer division rounding half away from zero. `factor` (= 10^k, k >= 1 on the divide path) is
/// even and the remainder fits i64, so promoting to i128 for the `2*|r|` comparison cannot overflow.
#[inline]
fn round_div_i64(v: i64, factor: i64) -> i64 {
    let q = v / factor;
    let r = (v % factor) as i128;
    if 2 * r.abs() >= factor as i128 {
        q + v.signum()
    } else {
        q
    }
}

/// Integer division rounding half away from zero for i128. `factor` (= 10^k, k >= 1) is even, so
/// `factor / 2` is exact; comparing `|r| >= factor / 2` avoids the `2*|r|` overflow a factor near
/// 10^38 would cause.
#[inline]
fn round_div_i128(v: i128, factor: i128) -> i128 {
    let q = v / factor;
    let r = v % factor;
    if r.abs() >= factor / 2 {
        q + v.signum()
    } else {
        q
    }
}

/// Decimal8/16/32/64 (i64-backed, `size` = 1/2/4/8 bytes) conversion. For these widths the max
/// precision is 18, so 10^scale_diff and 10^precision both fit i64.
fn convert_decimal_i64(
    data: &mut AcVec<u8>,
    size: usize,
    scale_diff: u32,
    divide: bool,
    precision: u8,
    null: i64,
) -> ParquetResult<()> {
    let count = data.len() / size;
    let ptr = data.as_mut_ptr();
    let Some(factor) = 10i64.checked_pow(scale_diff) else {
        return Err(fmt_err!(
            InvalidLayout,
            "decimal scale_diff {} exceeds i64 range",
            scale_diff
        ));
    };
    let Some(limit) = 10i64.checked_pow(precision as u32) else {
        return Err(fmt_err!(
            InvalidLayout,
            "decimal precision {} exceeds i64 range",
            precision
        ));
    };
    for i in 0..count {
        let v = unsafe { read_le_i64_at(ptr, i, size) };
        if v == null {
            continue;
        }
        // |scaled| < 10^precision also guarantees the result fits the `size`-byte width, since the
        // precision of an N-byte decimal never exceeds the digits N bytes can hold.
        let out = match rescale_one_i64(v, factor, divide) {
            Some(scaled) if scaled > -limit && scaled < limit => scaled,
            _ => null,
        };
        unsafe { write_le_i64_at(ptr, i, size, out) };
    }
    Ok(())
}

/// Decimal128 conversion. Layout per element: [hi: i64 LE, lo: u64 LE]. Max precision 38, so
/// 10^scale_diff and 10^precision both fit i128.
fn convert_decimal_i128(
    data: &mut AcVec<u8>,
    scale_diff: u32,
    divide: bool,
    precision: u8,
) -> ParquetResult<()> {
    let count = data.len() / 16;
    let ptr = data.as_mut_ptr();
    let Some(factor) = 10i128.checked_pow(scale_diff) else {
        return Err(fmt_err!(
            InvalidLayout,
            "decimal scale_diff {} exceeds i128 range",
            scale_diff
        ));
    };
    let Some(limit) = 10i128.checked_pow(precision as u32) else {
        return Err(fmt_err!(
            InvalidLayout,
            "decimal precision {} exceeds i128 range",
            precision
        ));
    };
    for i in 0..count {
        let offset = i * 16;
        let hi = unsafe { (ptr.add(offset) as *const i64).read_unaligned() };
        let lo = unsafe { (ptr.add(offset + 8) as *const u64).read_unaligned() };
        if hi == i64::MIN && lo == 0 {
            continue;
        }
        let val = ((hi as i128) << 64) | (lo as i128);
        let scaled = if factor == 1 {
            Some(val)
        } else if divide {
            // Scale reduction rounds half away from zero; it never NULLs on a dropped fraction.
            Some(round_div_i128(val, factor))
        } else {
            val.checked_mul(factor)
        };
        let (nh, nl) = match scaled {
            Some(s) if s > -limit && s < limit => ((s >> 64) as i64, s as u64),
            _ => (i64::MIN, 0u64),
        };
        unsafe {
            (ptr.add(offset) as *mut i64).write_unaligned(nh);
            (ptr.add(offset + 8) as *mut u64).write_unaligned(nl);
        }
    }
    Ok(())
}

/// Decimal256 conversion. Layout per element: [w0(hi): i64 LE, w1, w2, w3: u64 LE].
fn convert_decimal_i256(
    data: &mut AcVec<u8>,
    scale_diff: u32,
    divide: bool,
    precision: u8,
) -> ParquetResult<()> {
    let count = data.len() / 32;
    let ptr = data.as_mut_ptr();
    // 10^precision as a positive i256; the magnitude words bound the representable range.
    let limit = pow10_i256(precision as u32)?;
    let limit_abs = (limit.0 as u64, limit.1, limit.2, limit.3);
    for i in 0..count {
        let offset = i * 32;
        let w0 = unsafe { (ptr.add(offset) as *const i64).read_unaligned() };
        let w1 = unsafe { (ptr.add(offset + 8) as *const u64).read_unaligned() };
        let w2 = unsafe { (ptr.add(offset + 16) as *const u64).read_unaligned() };
        let w3 = unsafe { (ptr.add(offset + 24) as *const u64).read_unaligned() };
        if w0 == i64::MIN && w1 == 0 && w2 == 0 && w3 == 0 {
            continue;
        }
        let scaled = if scale_diff == 0 {
            Some((w0, w1, w2, w3))
        } else if divide {
            // Scale reduction rounds half away from zero; it never NULLs on a dropped fraction.
            Some(round_div_i256_pow10(w0, w1, w2, w3, scale_diff))
        } else {
            checked_mul_i256_pow10(w0, w1, w2, w3, scale_diff)
        };
        let out = match scaled {
            Some(s) if !i256_abs_ge(s, limit_abs) => s,
            _ => (i64::MIN, 0, 0, 0),
        };
        unsafe {
            (ptr.add(offset) as *mut i64).write_unaligned(out.0);
            (ptr.add(offset + 8) as *mut u64).write_unaligned(out.1);
            (ptr.add(offset + 16) as *mut u64).write_unaligned(out.2);
            (ptr.add(offset + 24) as *mut u64).write_unaligned(out.3);
        }
    }
    Ok(())
}

/// Compute 10^exp as a sign-extended 256-bit integer (always positive). Errors if it overflows
/// i256, which cannot happen for a valid Decimal256 precision/scale (both bounded by 76).
fn pow10_i256(exp: u32) -> ParquetResult<(i64, u64, u64, u64)> {
    match checked_mul_i256_pow10(0, 0, 0, 1, exp) {
        Some(v) => Ok(v),
        None => Err(fmt_err!(
            InvalidLayout,
            "decimal 10^{} exceeds i256 range",
            exp
        )),
    }
}

/// Returns true when |value| (256-bit, `value.0` is the signed high word) is >= `limit`
/// (256-bit unsigned magnitude words, high word first). Used for the target-precision check.
#[inline]
fn i256_abs_ge(value: (i64, u64, u64, u64), limit: (u64, u64, u64, u64)) -> bool {
    let abs = if value.0 < 0 {
        let n = negate_i256(value.0, value.1, value.2, value.3);
        (n.0 as u64, n.1, n.2, n.3)
    } else {
        (value.0 as u64, value.1, value.2, value.3)
    };
    abs >= limit
}

/// The low 128 bits of a 256-bit value as i128 (two's complement). Only valid when the value is
/// known to fit i128 (the caller checks it against the target precision first).
#[inline]
fn i256_low_i128(words: (i64, u64, u64, u64)) -> i128 {
    (((words.2 as u128) << 64) | (words.3 as u128)) as i128
}

/// Null sentinel for a narrowing decimal target as i128 (targets are always <= Decimal128 here).
#[inline]
fn decimal_null_i128(tag: ColumnTypeTag) -> i128 {
    match tag {
        ColumnTypeTag::Decimal8 => i8::MIN as i128,
        ColumnTypeTag::Decimal16 => i16::MIN as i128,
        ColumnTypeTag::Decimal32 => i32::MIN as i128,
        ColumnTypeTag::Decimal64 => i64::MIN as i128,
        // Decimal128 null: hi = i64::MIN, lo = 0.
        _ => (i64::MIN as i128) << 64,
    }
}

/// Write `value` (already known to fit the target) at the `dst_size`-byte decimal slot `idx`.
#[inline]
unsafe fn write_decimal_le(ptr: *mut u8, idx: usize, dst_size: usize, value: i128) {
    let off = idx * dst_size;
    match dst_size {
        1 => *(ptr.add(off) as *mut i8) = value as i8,
        2 => (ptr.add(off) as *mut i16).write_unaligned(value as i16),
        4 => (ptr.add(off) as *mut i32).write_unaligned(value as i32),
        8 => (ptr.add(off) as *mut i64).write_unaligned(value as i64),
        // 16: Decimal128, [hi: i64 LE, lo: u64 LE].
        _ => {
            (ptr.add(off) as *mut i64).write_unaligned((value >> 64) as i64);
            (ptr.add(off + 8) as *mut u64).write_unaligned(value as u64);
        }
    }
}

/// Narrowing decimal->decimal: the decoder kept the SOURCE width (DecodeAs::Source), so read each
/// value at the source width, rescale to the target scale (scale-down rounds half away from zero),
/// NULL out only values whose magnitude overflows the target precision, and write the result at the
/// smaller target width. Writes trail reads (dst_size < src_size), so a forward in-place pass
/// is safe; the buffer is then shrunk to `count * dst_size`. This mirrors the native
/// DecimalColumnTypeConverter (widen -> rescale -> range-check -> narrow), keeping narrowing lazy.
fn convert_decimal_narrowing(
    data: &mut AcVec<u8>,
    src_tag: ColumnTypeTag,
    dst_tag: ColumnTypeTag,
    src_scale: u8,
    dst_scale: u8,
    dst_precision: u8,
) -> ParquetResult<()> {
    let src_size = decimal_tag_size(src_tag);
    let dst_size = decimal_tag_size(dst_tag);
    debug_assert!(dst_size < src_size);
    let count = data.len() / src_size;
    let scale_diff = (dst_scale as i32 - src_scale as i32).unsigned_abs();
    let divide = dst_scale < src_scale;
    let dst_null = decimal_null_i128(dst_tag);
    let ptr = data.as_mut_ptr();
    match src_tag {
        // Source fits i64 (Decimal16/32/64); the smaller target is also i64-backed.
        ColumnTypeTag::Decimal16 | ColumnTypeTag::Decimal32 | ColumnTypeTag::Decimal64 => {
            let src_null = null_i64_for_decimal(src_tag);
            let Some(factor) = 10i64.checked_pow(scale_diff) else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decimal scale_diff {} exceeds i64 range",
                    scale_diff
                ));
            };
            let Some(limit) = 10i64.checked_pow(dst_precision as u32) else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decimal precision {} exceeds i64 range",
                    dst_precision
                ));
            };
            for i in 0..count {
                let v = unsafe { read_le_i64_at(ptr, i, src_size) };
                let out = if v == src_null {
                    dst_null
                } else {
                    match rescale_one_i64(v, factor, divide) {
                        Some(s) if s > -limit && s < limit => s as i128,
                        _ => dst_null,
                    }
                };
                unsafe { write_decimal_le(ptr, i, dst_size, out) };
            }
        }
        // Source is Decimal128; the smaller target is Decimal8..64 (i64-backed).
        ColumnTypeTag::Decimal128 => {
            let Some(factor) = 10i128.checked_pow(scale_diff) else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decimal scale_diff {} exceeds i128 range",
                    scale_diff
                ));
            };
            let Some(limit) = 10i128.checked_pow(dst_precision as u32) else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decimal precision {} exceeds i128 range",
                    dst_precision
                ));
            };
            for i in 0..count {
                let offset = i * 16;
                let hi = unsafe { (ptr.add(offset) as *const i64).read_unaligned() };
                let lo = unsafe { (ptr.add(offset + 8) as *const u64).read_unaligned() };
                let out = if hi == i64::MIN && lo == 0 {
                    dst_null
                } else {
                    let val = ((hi as i128) << 64) | (lo as i128);
                    let scaled = if factor == 1 {
                        Some(val)
                    } else if divide {
                        // Scale reduction rounds half away from zero (no NULL on a dropped fraction).
                        Some(round_div_i128(val, factor))
                    } else {
                        val.checked_mul(factor)
                    };
                    match scaled {
                        Some(s) if s > -limit && s < limit => s,
                        _ => dst_null,
                    }
                };
                unsafe { write_decimal_le(ptr, i, dst_size, out) };
            }
        }
        // Source is Decimal256; the smaller target is Decimal8..128.
        ColumnTypeTag::Decimal256 => {
            let limit = pow10_i256(dst_precision as u32)?;
            let limit_abs = (limit.0 as u64, limit.1, limit.2, limit.3);
            for i in 0..count {
                let offset = i * 32;
                let w0 = unsafe { (ptr.add(offset) as *const i64).read_unaligned() };
                let w1 = unsafe { (ptr.add(offset + 8) as *const u64).read_unaligned() };
                let w2 = unsafe { (ptr.add(offset + 16) as *const u64).read_unaligned() };
                let w3 = unsafe { (ptr.add(offset + 24) as *const u64).read_unaligned() };
                let out = if w0 == i64::MIN && w1 == 0 && w2 == 0 && w3 == 0 {
                    dst_null
                } else {
                    let scaled = if scale_diff == 0 {
                        Some((w0, w1, w2, w3))
                    } else if divide {
                        // Scale reduction rounds half away from zero (no NULL on a dropped fraction).
                        Some(round_div_i256_pow10(w0, w1, w2, w3, scale_diff))
                    } else {
                        checked_mul_i256_pow10(w0, w1, w2, w3, scale_diff)
                    };
                    match scaled {
                        Some(s) if !i256_abs_ge(s, limit_abs) => i256_low_i128(s),
                        _ => dst_null,
                    }
                };
                unsafe { write_decimal_le(ptr, i, dst_size, out) };
            }
        }
        _ => {}
    }
    unsafe { data.set_len(count * dst_size) };
    Ok(())
}

fn mul_i256_pow10(w0: i64, w1: u64, w2: u64, w3: u64, scale_diff: u32) -> (i64, u64, u64, u64) {
    let mut r = (w0, w1, w2, w3);
    let mut remaining = scale_diff;
    while remaining > 0 {
        let step = remaining.min(18); // 10^18 fits in u64
        r = mul_i256_u64(r.0, r.1, r.2, r.3, 10u64.pow(step));
        remaining -= step;
    }
    r
}

/// Multiply a sign-extended 256-bit integer by 10^scale_diff with overflow checking.
/// Returns `None` if the magnitude overflows i256 at any intermediate step.
fn checked_mul_i256_pow10(
    w0: i64,
    w1: u64,
    w2: u64,
    w3: u64,
    scale_diff: u32,
) -> Option<(i64, u64, u64, u64)> {
    let mut r = (w0, w1, w2, w3);
    let mut remaining = scale_diff;
    while remaining > 0 {
        let step = remaining.min(18);
        r = checked_mul_i256_u64(r.0, r.1, r.2, r.3, 10u64.pow(step))?;
        remaining -= step;
    }
    Some(r)
}

/// Checked variant of [`mul_i256_u64`].
///
/// Returns `None` if the multiplication overflows i256. The check compares the
/// pre-multiplication sign of the high limb against the post-multiplication
/// sign after stripping the carry: any divergence indicates the high limb
/// truncated significant bits.
fn checked_mul_i256_u64(
    w0: i64,
    w1: u64,
    w2: u64,
    w3: u64,
    factor: u64,
) -> Option<(i64, u64, u64, u64)> {
    let f = factor as u128;
    let p3 = w3 as u128 * f;
    let p2 = w2 as u128 * f + (p3 >> 64);
    let p1 = w1 as u128 * f + (p2 >> 64);
    let p0_full = w0 as i128 * f as i128 + (p1 >> 64) as i128;
    // Overflow detection: a sign-extended i256 multiplied by a positive u64
    // factor preserves sign. The high limb (i64) after truncation must match the
    // sign of the full i128 product. If not, bits were lost.
    let p0_trunc = p0_full as i64;
    if p0_trunc as i128 != p0_full {
        return None;
    }
    Some((p0_trunc, p1 as u64, p2 as u64, p3 as u64))
}

/// Multiply a 256-bit two's complement integer by a u64 factor.
fn mul_i256_u64(w0: i64, w1: u64, w2: u64, w3: u64, factor: u64) -> (i64, u64, u64, u64) {
    let f = factor as u128;
    let p3 = w3 as u128 * f;
    let p2 = w2 as u128 * f + (p3 >> 64);
    let p1 = w1 as u128 * f + (p2 >> 64);
    let p0 = w0 as i128 * f as i128 + (p1 >> 64) as i128;
    (p0 as i64, p1 as u64, p2 as u64, p3 as u64)
}

fn div_i256_pow10(w0: i64, w1: u64, w2: u64, w3: u64, scale_diff: u32) -> (i64, u64, u64, u64) {
    let mut r = (w0, w1, w2, w3);
    let mut remaining = scale_diff;
    while remaining > 0 {
        let step = remaining.min(18);
        r = div_i256_u64(r.0, r.1, r.2, r.3, 10u64.pow(step));
        remaining -= step;
    }
    r
}

/// Divide a 256-bit two's complement integer by a u64 divisor (truncation toward zero).
fn div_i256_u64(w0: i64, w1: u64, w2: u64, w3: u64, divisor: u64) -> (i64, u64, u64, u64) {
    let neg = w0 < 0;
    let (aw0, aw1, aw2, aw3) = if neg {
        negate_i256(w0, w1, w2, w3)
    } else {
        (w0, w1, w2, w3)
    };
    let d = divisor as u128;
    let p0 = aw0 as u64 as u128;
    let q0 = (p0 / d) as u64;
    let p1 = ((p0 % d) << 64) | aw1 as u128;
    let q1 = (p1 / d) as u64;
    let p2 = ((p1 % d) << 64) | aw2 as u128;
    let q2 = (p2 / d) as u64;
    let p3 = ((p2 % d) << 64) | aw3 as u128;
    let q3 = (p3 / d) as u64;
    if neg {
        negate_i256(q0 as i64, q1, q2, q3)
    } else {
        (q0 as i64, q1, q2, q3)
    }
}

fn negate_i256(w0: i64, w1: u64, w2: u64, w3: u64) -> (i64, u64, u64, u64) {
    let (n3, c3) = (!w3).overflowing_add(1);
    let (n2, c2) = (!w2).overflowing_add(c3 as u64);
    let (n1, c1) = (!w1).overflowing_add(c2 as u64);
    let n0 = (!(w0 as u64)).wrapping_add(c1 as u64) as i64;
    (n0, n1, n2, n3)
}

/// Add two 256-bit two's complement integers (wrapping, high word first). Used to bias a magnitude
/// by half the divisor before a truncating divide; callers keep the sum within i256.
#[inline]
fn add_i256(a: (i64, u64, u64, u64), b: (i64, u64, u64, u64)) -> (i64, u64, u64, u64) {
    let (r3, c3) = a.3.overflowing_add(b.3);
    let (s2, c2a) = a.2.overflowing_add(b.2);
    let (r2, c2b) = s2.overflowing_add(c3 as u64);
    let (s1, c1a) = a.1.overflowing_add(b.1);
    let (r1, c1b) = s1.overflowing_add((c2a || c2b) as u64);
    let r0 = (a.0 as u64)
        .wrapping_add(b.0 as u64)
        .wrapping_add((c1a || c1b) as u64) as i64;
    (r0, r1, r2, r3)
}

/// Divide a 256-bit value by 10^scale_diff (scale_diff >= 1), rounding half away from zero. Biases
/// the magnitude by half the divisor (5 * 10^(scale_diff-1)) then truncates toward zero, which is
/// round-half-away. The biased magnitude stays within i256: a valid Decimal256 magnitude is < 10^76
/// and the bias is < 5 * 10^75, so the sum is < 1.5 * 10^76 < i256::MAX.
fn round_div_i256_pow10(
    w0: i64,
    w1: u64,
    w2: u64,
    w3: u64,
    scale_diff: u32,
) -> (i64, u64, u64, u64) {
    let neg = w0 < 0;
    let abs = if neg {
        negate_i256(w0, w1, w2, w3)
    } else {
        (w0, w1, w2, w3)
    };
    // half divisor = 5 * 10^(scale_diff - 1) = (10^scale_diff) / 2
    let half = mul_i256_pow10(0, 0, 0, 5, scale_diff - 1);
    let biased = add_i256(abs, half);
    let q = div_i256_pow10(biased.0, biased.1, biased.2, biased.3, scale_diff);
    if neg {
        negate_i256(q.0, q.1, q.2, q.3)
    } else {
        q
    }
}

/// Convert decoded fixed integer values (BYTE/SHORT/INT/LONG) to a target decimal type.
/// Widens each value from the source size to the target decimal size, then multiplies
/// by 10^scale. Iterates backwards when the target is wider to avoid overwriting unread data.
/// Only an in-band INT/LONG NULL converts to the decimal NULL; the caller stamps the NULL over
/// the column-top rows of a BYTE/SHORT source.
fn convert_fixed_to_decimal(
    data: &mut AcVec<u8>,
    src_tag: ColumnTypeTag,
    dst_tag: ColumnTypeTag,
    dst_scale: u8,
    dst_precision: u8,
) -> ParquetResult<()> {
    let src_size = fixed_tag_size(src_tag);
    let dst_size = decimal_tag_size(dst_tag);
    let count = data.len() / src_size;
    if count == 0 {
        return Ok(());
    }

    // Grow the buffer if target is wider.
    let needed = count * dst_size;
    if needed > data.len() {
        data.reserve(needed - data.len())?;
    }
    unsafe { data.set_len(needed) };
    let ptr = data.as_mut_ptr();

    match dst_tag {
        // Target Decimal8..Decimal64: use i64 arithmetic.
        tag if decimal_tag_size(tag) <= 8 => {
            // checked_pow rejects a corrupt/tampered scale (as the decimal->decimal path does).
            // For Decimal8..64, max scale is 18, so 10^18 fits i64 today; this guards
            // against future scale-bound changes.
            let Some(factor) = 10i64.checked_pow(dst_scale as u32) else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decimal scale {} exceeds i64 range for target {:?}",
                    dst_scale,
                    dst_tag
                ));
            };
            // Clamp to the target precision, not just the byte width: a precision can be tighter
            // than its width admits (e.g. DECIMAL(2,0) is a Decimal8 whose i8 width holds 127 but
            // precision admits only 99). |scaled| < 10^precision is the stricter bound and also
            // guarantees the result fits dst_size, mirroring the decimal->decimal i64 path. For an
            // i64-backed target precision <= 18, so 10^precision fits i64.
            let Some(limit) = 10i64.checked_pow(dst_precision as u32) else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decimal precision {} exceeds i64 range for target {:?}",
                    dst_precision,
                    dst_tag
                ));
            };
            let null_sentinel = null_i64_for_decimal(dst_tag);
            if dst_size >= src_size {
                for i in (0..count).rev() {
                    let val = unsafe { read_le_i64_at(ptr, i, src_size) };
                    let scaled = if is_int_null(val, src_tag) {
                        null_sentinel
                    } else {
                        scale_or_null_i64(val, factor, limit, null_sentinel)
                    };
                    unsafe { write_le_i64_at(ptr, i, dst_size, scaled) };
                }
            } else {
                for i in 0..count {
                    let val = unsafe { read_le_i64_at(ptr, i, src_size) };
                    let scaled = if is_int_null(val, src_tag) {
                        null_sentinel
                    } else {
                        scale_or_null_i64(val, factor, limit, null_sentinel)
                    };
                    unsafe { write_le_i64_at(ptr, i, dst_size, scaled) };
                }
            }
        }
        // Target Decimal128: widen to i128, scale, write as (hi, lo).
        ColumnTypeTag::Decimal128 => {
            // checked_pow rejects a corrupt/tampered scale (as the decimal->decimal path does).
            let Some(factor) = 10i128.checked_pow(dst_scale as u32) else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decimal scale {} exceeds i128 range for Decimal128",
                    dst_scale
                ));
            };
            // Precision <= 38 for Decimal128, so 10^precision fits i128.
            let Some(limit) = 10i128.checked_pow(dst_precision as u32) else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "decimal precision {} exceeds i128 range for Decimal128",
                    dst_precision
                ));
            };
            for i in (0..count).rev() {
                let val = unsafe { read_le_i64_at(ptr, i, src_size) };
                let offset = i * 16;
                // i64 widened to i128 multiplied by 10^scale can exceed i128
                // (e.g. i64::MAX * 10^38 overflows). Use checked_mul and emit
                // the Decimal128 NULL pair on overflow; a result within i128 that
                // still exceeds the target precision (|scaled| >= 10^precision) is
                // also NULLed, mirroring the i64 path in scale_or_null_i64.
                let scaled = if is_int_null(val, src_tag) {
                    None
                } else {
                    (val as i128).checked_mul(factor)
                };
                match scaled {
                    Some(s) if s > -limit && s < limit => unsafe {
                        (ptr.add(offset) as *mut i64).write_unaligned((s >> 64) as i64);
                        (ptr.add(offset + 8) as *mut u64).write_unaligned(s as u64);
                    },
                    _ => unsafe {
                        (ptr.add(offset) as *mut i64).write_unaligned(i64::MIN);
                        (ptr.add(offset + 8) as *mut u64).write_unaligned(0);
                    },
                }
            }
        }
        // Target Decimal256: widen to 256-bit, scale, write as (w0, w1, w2, w3).
        ColumnTypeTag::Decimal256 => {
            // Precision <= 76 for Decimal256, so 10^precision fits i256.
            let limit = pow10_i256(dst_precision as u32)?;
            let limit_abs = (limit.0 as u64, limit.1, limit.2, limit.3);
            for i in (0..count).rev() {
                let val = unsafe { read_le_i64_at(ptr, i, src_size) };
                let offset = i * 32;
                // Sign-extended i64 multiplied by 10^scale can exceed i256 for
                // large scale + large |val| (e.g. i64::MAX * 10^76 overflows).
                // checked_mul_i256_pow10 returns None on overflow; emit the
                // Decimal256 NULL on overflow. A value within i256 that still
                // exceeds the target precision (|scaled| >= 10^precision) is also
                // NULLed, mirroring the Decimal128 path.
                let scaled = if is_int_null(val, src_tag) {
                    None
                } else {
                    let sign = if val < 0 { u64::MAX } else { 0 };
                    checked_mul_i256_pow10(sign as i64, sign, sign, val as u64, dst_scale as u32)
                };
                match scaled {
                    Some(s) if !i256_abs_ge(s, limit_abs) => unsafe {
                        (ptr.add(offset) as *mut i64).write_unaligned(s.0);
                        (ptr.add(offset + 8) as *mut u64).write_unaligned(s.1);
                        (ptr.add(offset + 16) as *mut u64).write_unaligned(s.2);
                        (ptr.add(offset + 24) as *mut u64).write_unaligned(s.3);
                    },
                    _ => unsafe {
                        (ptr.add(offset) as *mut i64).write_unaligned(i64::MIN);
                        (ptr.add(offset + 8) as *mut u64).write_unaligned(0);
                        (ptr.add(offset + 16) as *mut u64).write_unaligned(0);
                        (ptr.add(offset + 24) as *mut u64).write_unaligned(0);
                    },
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[inline]
unsafe fn read_le_i64_at(ptr: *const u8, idx: usize, elem_size: usize) -> i64 {
    let p = ptr.add(idx * elem_size);
    match elem_size {
        1 => *(p as *const i8) as i64,
        2 => (p as *const i16).read_unaligned() as i64,
        4 => (p as *const i32).read_unaligned() as i64,
        _ => (p as *const i64).read_unaligned(),
    }
}

#[inline]
unsafe fn write_le_i64_at(ptr: *mut u8, idx: usize, elem_size: usize, val: i64) {
    let p = ptr.add(idx * elem_size);
    match elem_size {
        1 => *(p as *mut i8) = val as i8,
        2 => (p as *mut i16).write_unaligned(val as i16),
        4 => (p as *mut i32).write_unaligned(val as i32),
        _ => (p as *mut i64).write_unaligned(val),
    }
}

/// Returns true if the value is a null sentinel for the given integer source type.
#[inline]
fn is_int_null(val: i64, src_tag: ColumnTypeTag) -> bool {
    match src_tag {
        // BYTE and SHORT have no null sentinel in QuestDB.
        ColumnTypeTag::Byte | ColumnTypeTag::Short => false,
        ColumnTypeTag::Int => val == i32::MIN as i64,
        _ => val == i64::MIN,
    }
}

/// Returns the null sentinel as i64 for a small decimal target (size <= 8).
#[inline]
fn null_i64_for_decimal(tag: ColumnTypeTag) -> i64 {
    match tag {
        ColumnTypeTag::Decimal8 => i8::MIN as i64,
        ColumnTypeTag::Decimal16 => i16::MIN as i64,
        ColumnTypeTag::Decimal32 => i32::MIN as i64,
        _ => i64::MIN,
    }
}

/// Scales `val` by `factor` (= 10^scale) and clamps the result to the target precision.
/// Returns `null_sentinel` when the i64 multiplication overflows or `|scaled| >= limit`
/// (`limit` = 10^precision). The precision bound is stricter than the destination byte
/// width (a precision never needs more digits than its width holds), so a value that
/// passes it also fits the target width and `write_le_i64_at` will not truncate. Without
/// this guard the low bytes silently truncate and produce a corrupted decimal (see issue:
/// INT 2_000_000 -> Decimal8 scale 2 stored as 0, and INT 100 -> DECIMAL(2,0) stored as 100).
#[inline]
fn scale_or_null_i64(val: i64, factor: i64, limit: i64, null_sentinel: i64) -> i64 {
    let Some(scaled) = val.checked_mul(factor) else {
        return null_sentinel;
    };
    if scaled > -limit && scaled < limit {
        scaled
    } else {
        null_sentinel
    }
}

fn fixed_tag_size(tag: ColumnTypeTag) -> usize {
    match tag {
        ColumnTypeTag::Byte | ColumnTypeTag::Boolean => 1,
        ColumnTypeTag::Short | ColumnTypeTag::Char => 2,
        ColumnTypeTag::Int | ColumnTypeTag::IPv4 | ColumnTypeTag::Float => 4,
        ColumnTypeTag::Long
        | ColumnTypeTag::Double
        | ColumnTypeTag::Date
        | ColumnTypeTag::Timestamp => 8,
        _ => 8,
    }
}

fn decimal_tag_size(tag: ColumnTypeTag) -> usize {
    match tag {
        ColumnTypeTag::Decimal8 => 1,
        ColumnTypeTag::Decimal16 => 2,
        ColumnTypeTag::Decimal32 => 4,
        ColumnTypeTag::Decimal64 => 8,
        ColumnTypeTag::Decimal128 => 16,
        ColumnTypeTag::Decimal256 => 32,
        _ => 8,
    }
}

/// Returns true for source types supported in fixed-to-var conversion.
fn is_fixed_to_var_source(tag: ColumnTypeTag) -> bool {
    matches!(
        tag,
        ColumnTypeTag::Boolean
            | ColumnTypeTag::Byte
            | ColumnTypeTag::Short
            | ColumnTypeTag::Char
            | ColumnTypeTag::Int
            | ColumnTypeTag::Long
            | ColumnTypeTag::Float
            | ColumnTypeTag::Double
            | ColumnTypeTag::Date
            | ColumnTypeTag::Timestamp
            | ColumnTypeTag::IPv4
            | ColumnTypeTag::Uuid
    )
}

/// Returns true for target types supported in var-to-fixed conversion.
fn is_var_to_fixed_target(tag: ColumnTypeTag) -> bool {
    matches!(
        tag,
        ColumnTypeTag::Boolean
            | ColumnTypeTag::Byte
            | ColumnTypeTag::Short
            | ColumnTypeTag::Char
            | ColumnTypeTag::Int
            | ColumnTypeTag::Long
            | ColumnTypeTag::Float
            | ColumnTypeTag::Double
            | ColumnTypeTag::Date
            | ColumnTypeTag::Timestamp
            | ColumnTypeTag::IPv4
            | ColumnTypeTag::Uuid
    )
}

/// Outcome of validating a column-type conversion request.
#[derive(Clone, Copy)]
pub(super) enum DecodeAs {
    /// Decode using the target type directly: source and target share a physical
    /// representation, so the page decoder produces the target width.
    Target,
    /// Decode using the source type; `post_convert` (or Java, for var/fixed swaps)
    /// performs the conversion after decode.
    Source,
}

/// Validates a fixed-to-fixed type conversion request (ALTER COLUMN TYPE)
/// and decides what type the page-decode dispatch should use.
///
/// The output buffer is sized for the target type. Some conversions can be
/// decoded directly into the target representation (`Target`); others require
/// the source physical type during decode because encoding-specific decoders
/// (e.g. DeltaBinaryPacked) cannot cross physical type boundaries — those
/// return `Source` and rely on `post_convert` afterwards.
///
/// Returns `None` when the conversion is not supported.
pub(super) fn plan_decode_conversion(
    src_tag: ColumnTypeTag,
    dst_tag: ColumnTypeTag,
) -> Option<DecodeAs> {
    use ColumnTypeTag::*;
    match (src_tag, dst_tag) {
        // Int32-family widening/narrowing (Byte/Short/Int share Int32 physical).
        // Safe for all encodings: decoder produces target width directly.
        (Byte, Short | Int)
        | (Short, Int | Byte)
        | (Int, Short | Byte)
        // Int64-family reinterpretation (Long/Date/Timestamp share Int64 physical).
        | (Long | Date | Timestamp, Long)
        | (Long, Timestamp | Date)
        // Byte/Short -> Long/Timestamp: Byte/Short have no in-band null sentinel, so the
        // i32->i64 widening decode arm (filling nulls::LONG for def-level=0 rows) is
        // byte-identical to decoding at the source width and widening in post_convert.
        // A legacy Required chunk has no def levels and decodes its column-top rows as
        // the stored 0; post_convert stamps the target NULL over them, as for -> Int.
        // (-> Date stays Source below: no DeltaBinaryPacked Date decode arm exists yet.)
        | (Byte | Short, Long | Timestamp)
        // Float/Double -> int/time: the FloatToIntRangeCheckConverter decode arms map
        // NaN / out-of-range to the target null sentinel with the same range constants
        // and LOWER_STRICT flag that post_convert uses, so decoding straight to the
        // target is byte-identical. DeltaBinaryPacked is impossible for FLOAT/DOUBLE
        // physical, so Plain + dictionary cover every encoding.
        | (Float | Double, Byte | Short | Int | Long | Date | Timestamp) => {
            Some(DecodeAs::Target)
        }

        // Cross-physical int (Int32 <-> Int64) and cross-family numeric:
        // keep source type for decode; post_convert converts.
        // Int is sentinel-bearing (i32::MIN), so a single-pass i32->i64 widening arm
        // (which has no in-band sentinel check) would diverge from the native ALTER on
        // a stored i32::MIN; keep Source so post_convert maps the sentinel to i64::MIN.
        (Int, Long | Date | Timestamp)
        // Byte/Short -> Date: no DeltaBinaryPacked Date decode arm (see Target block).
        | (Byte | Short, Date)
        | (Long | Date | Timestamp, Byte | Short | Int)
        | (Byte | Short | Int | Long | Date | Timestamp, Float | Double)
        | (Float, Double)
        | (Double, Float)
        // Date <-> Timestamp and Timestamp nano <-> micro need post-decode scaling.
        | (Date, Timestamp)
        | (Timestamp, Date)
        | (Timestamp, Timestamp)
        // Fixed -> Boolean: decode at source width, post_convert contracts to 1 byte
        // so that null sentinels (i32::MIN, i64::MIN, NaN) map to 0 (false).
        | (Byte | Short | Int | Long | Date | Timestamp | Float | Double, Boolean)
        // Boolean -> fixed: decode 1-byte booleans, post_convert expands.
        | (Boolean, Byte | Short | Int | Long | Float | Double | Date | Timestamp)
        // Fixed -> var-size (VARCHAR, STRING): post_convert produces var-size output.
        | (Byte | Short | Int | Long | Float | Double | Date | Timestamp
            | Boolean | IPv4 | Uuid | Char,
            Varchar | String) => Some(DecodeAs::Source),

        // Var -> fixed-size: decode as source var type; Java converts after decode.
        (Varchar | String, dst) if is_var_to_fixed_target(dst) => Some(DecodeAs::Source),

        // String / Varchar / Symbol -> String / Varchar: parquet stores all three as
        // BYTE_ARRAY (UTF-8), so just remap to the target type and decode directly.
        (String | Varchar | Symbol, String | Varchar) => Some(DecodeAs::Target),

        // Array pass-through: same element type and dimensions.
        (Array, Array) => Some(DecodeAs::Target),

        // Decimal -> Decimal: different precision/scale.
        // Widening / same width: the decoder sign-extends to the target width during decode, then
        // post_convert rescales and clamps out-of-range values to NULL.
        // Narrowing (target physically smaller): keep the SOURCE width during decode - truncating to
        // the target width here would corrupt the raw value before it could be rescaled - and let
        // post_convert rescale, range-check the target precision, and narrow.
        (
            s @ (Decimal8 | Decimal16 | Decimal32 | Decimal64 | Decimal128 | Decimal256),
            d @ (Decimal8 | Decimal16 | Decimal32 | Decimal64 | Decimal128 | Decimal256),
        ) => {
            if decimal_tag_size(d) < decimal_tag_size(s) {
                Some(DecodeAs::Source)
            } else {
                Some(DecodeAs::Target)
            }
        }

        // Fixed integer -> Decimal: keep source type for decode;
        // post_convert widens and scales by 10^(target_scale).
        (Byte | Short | Int | Long, dst) if is_decimal_tag(dst) => Some(DecodeAs::Source),

        _ => None,
    }
}

/// Whether a type has no NULL sentinel: a column top of BOOLEAN, BYTE, SHORT or CHAR reads 0 or
/// false, a value of the type, and only a conversion to a type with a NULL tells it apart.
pub(super) fn has_no_null_sentinel(tag: ColumnTypeTag) -> bool {
    matches!(
        tag,
        ColumnTypeTag::Boolean | ColumnTypeTag::Byte | ColumnTypeTag::Short | ColumnTypeTag::Char
    )
}

/// Whether a decode of a column chunk records its column-top rows
/// (`ColumnChunkBuffers::top_rows`) from the definition levels. A column of a source type without
/// a NULL sentinel is NULL only in its column tops, which QuestDB writes at definition level 0
/// wherever they sit: CONVERT TO PARQUET of a split or composite partition writes the folders, or
/// the pieces, of a row group one after another, each with its own top, so a row group can hold
/// stored values ahead of top rows. A decode at the width of such a type writes those rows as 0 or
/// false, so when the chunk carries definition levels, the page decode records them as it reads
/// them. A decode to a type with a NULL reads the definition levels into that NULL and needs no
/// list.
///
/// A chunk without definition levels (a Required column of QuestDB 9.4.x and older) stores its
/// top rows as 0: the `_pm` decode takes the top from the chunk null counts. The footer decoder,
/// which serves CONVERT TO NATIVE, records them only for a type with a NULL, see
/// [`footer_records_top_rows`].
pub(super) fn decode_records_top_rows(
    source_type: ColumnType,
    decode_type: ColumnType,
    descriptor: &Descriptor,
) -> bool {
    has_no_null_sentinel(source_type.tag())
        && descriptor.max_def_level > 0
        && matches!(
            (descriptor.primitive_type.physical_type, decode_type.tag()),
            (
                PhysicalType::Int32,
                ColumnTypeTag::Byte | ColumnTypeTag::Short | ColumnTypeTag::Char
            ) | (PhysicalType::Boolean, ColumnTypeTag::Boolean)
        )
}

/// Whether the footer decoder records the column-top rows of a chunk from its definition levels, as
/// a `_pm` decode does (see [`decode_records_top_rows`]): when it decodes a type without a NULL
/// sentinel at its own width for `to_type`, a type with a NULL. The conversion reads that NULL in
/// every column-top row, wherever the row sits, see [`post_convert`], and so do the readers of the
/// table, which decode through `_pm`. The decoder serves CONVERT TO NATIVE, which must keep what
/// they read, and a native column of such a type holds a NULL at any row. A `to_type` of STRING or
/// VARCHAR, which Java converts to after the decode (`TableWriter.produceNativeFromParquet`), counts
/// as such a type. A decode for a type without a NULL takes the column top of the file metadata, see
/// [`takes_file_column_top`].
pub(super) fn footer_records_top_rows(
    source_type: ColumnType,
    decode_type: ColumnType,
    to_type: ColumnType,
    descriptor: &Descriptor,
) -> bool {
    !has_no_null_sentinel(to_type.tag())
        && decode_records_top_rows(source_type, decode_type, descriptor)
}

/// Whether the footer decoder takes the column-top rows of a chunk from the column top of the file
/// metadata, as the leading rows it counts, when it records none from the definition levels (see
/// [`footer_records_top_rows`]). It serves CONVERT TO NATIVE, which keeps only the leading column
/// top of a type without a NULL, as a native column of such a type holds no later one, and the
/// metadata top is the one the PartitionUpdater keeps as a native O3 merge does. An O3 merge that
/// ends a top lowers it in the metadata but can leave the NULLs of the ended rows in the row groups
/// that the update keeps, which then read as the 0 or false that native stores.
///
/// A source type without a NULL sentinel needs the rows for a conversion to read NULL there, see
/// [`post_convert`], wherever the decode wrote them as 0: at the width of such a type, and at any
/// width for a chunk without definition levels (a Required column of QuestDB 9.4.x and older). The
/// decode of a chunk with definition levels to a type with a NULL writes that NULL itself. A source
/// type with a NULL decodes its column top as that NULL, which a conversion to a type without one
/// turns into 0, in post_convert (INT to SHORT) or in Java (VARCHAR to BYTE): CONVERT TO NATIVE
/// needs the rows to keep the column top as the native column top of the new type
/// (`TableWriter.produceNativeFromParquet`). Only the footer metadata records the column top of
/// such a source, and the decode cannot see a conversion Java makes, so it takes the rows for every
/// decode of such a source; the readers of a source with a NULL ignore them.
pub(super) fn takes_file_column_top(
    source_type: ColumnType,
    decode_type: ColumnType,
    has_def_levels: bool,
) -> bool {
    !has_no_null_sentinel(source_type.tag())
        || !has_def_levels
        || has_no_null_sentinel(decode_type.tag())
}

/// Decompress a varchar_slice dictionary page into a fresh buffer drawn from `buf_pool`, then
/// move that buffer into `persistent_bufs` so it lives for the full column-chunk decode.
///
/// `RleDictVarcharSliceDecoder` writes raw pointers from the dict buffer into the persistent
/// `aux_vec`. If multiple dict pages in the same column chunk shared a single backing buffer,
/// each new dict would overwrite the previous one and invalidate aux entries written by the
/// data pages decoded against the earlier dict. Allocating a fresh buffer per dict page keeps
/// every previously-decoded aux pointer valid for the lifetime of the column-chunk decode.
///
/// For uncompressed dict pages the bytes already live in the caller-owned mmap region for the
/// duration of the decode call, so we reuse the existing slice instead of allocating.
///
/// # Safety
/// Pushing a `Vec<u8>` into the outer `persistent_bufs` only moves the `(ptr, len, cap)`
/// triple; the heap allocation that the inner pointer references stays at the same address.
/// `persistent_bufs` is moved into `column_chunk_bufs.page_buffers` at the end of the
/// column-chunk loop, so the returned slice is valid for the full column-chunk decode.
#[cfg(test)]
pub(super) fn decompress_varchar_slice_dict<'bufs>(
    dict_page: SlicedDictPage<'_>,
    persistent_bufs: &'bufs mut Vec<Vec<u8>>,
    buf_pool: &mut PageBufferPool,
    owner: &mut ColumnChunkBuffers,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<DictPage<'bufs>> {
    decompress_varchar_slice_dict_with_copy(
        dict_page,
        false,
        persistent_bufs,
        buf_pool,
        owner,
        zstd_dctx,
    )
}

/// Like [`decompress_varchar_slice_dict`], copying uncompressed dictionary bytes into an owned
/// buffer in `persistent_bufs` when `copy_uncompressed` is true so `dict_aux` never holds a
/// borrowed pointer into the underlying file mapping.
pub(super) fn decompress_varchar_slice_dict_with_copy<'bufs>(
    dict_page: SlicedDictPage<'_>,
    copy_uncompressed: bool,
    persistent_bufs: &'bufs mut Vec<Vec<u8>>,
    buf_pool: &mut PageBufferPool,
    owner: &mut ColumnChunkBuffers,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<DictPage<'bufs>> {
    let num_values = dict_page.num_values;
    let is_sorted = dict_page.is_sorted;
    let buffer: &'bufs [u8] =
        if dict_page.compression == parquet2::compression::Compression::Uncompressed {
            if copy_uncompressed {
                fill_persistent_buffer(
                    dict_page.buffer.len(),
                    persistent_bufs,
                    buf_pool,
                    owner,
                    |buf| copy_page(dict_page.buffer, buf),
                )?
            } else {
                // SAFETY: see function-level doc comment.
                unsafe { slice::from_raw_parts(dict_page.buffer.as_ptr(), dict_page.buffer.len()) }
            }
        } else {
            fill_persistent_buffer(
                dict_page.uncompressed_size,
                persistent_bufs,
                buf_pool,
                owner,
                |buf| {
                    decompress_page(
                        dict_page.compression,
                        &[],
                        dict_page.buffer,
                        dict_page.uncompressed_size,
                        buf,
                        zstd_dctx,
                    )
                },
            )?
        };
    Ok(DictPage { buffer, num_values, is_sorted })
}

/// The mapped file of `ctx`.
/// Source of column-chunk bytes for [`ParquetDecoder`]: either a full-file mmap slice or pooled
/// explicit-IO [`FileExtents`] read directly in place without copying pages.
#[derive(Clone, Copy)]
pub(crate) enum FileSource<'a> {
    File(&'a [u8]),
    Extents(&'a FileExtents),
}

pub(crate) fn file_source_of<'f>(ctx: &DecodeContext) -> ParquetResult<FileSource<'f>> {
    if !ctx.file_ptr.is_null() {
        if ctx.file_size == 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "mapped parquet file pointer is null or empty"
            ));
        }
        let file_size = usize::try_from(ctx.file_size).map_err(|_| {
            fmt_err!(
                InvalidLayout,
                "file size {} exceeds addressable range",
                ctx.file_size
            )
        })?;
        // SAFETY: `DecodeContext` is created from a caller-owned mmap region and guarantees
        // `file_ptr` is valid for `file_size` bytes for the lifetime of the call that uses it.
        return Ok(FileSource::File(unsafe {
            slice::from_raw_parts(ctx.file_ptr, file_size)
        }));
    }
    // SAFETY: the owner of `ctx` keeps the `FileExtents` header and backing buffers alive for the
    // duration of the JNI call.
    if let Some(extents) = unsafe { ctx.extents.as_ref() } {
        return Ok(FileSource::Extents(extents));
    }
    Err(fmt_err!(
        InvalidLayout,
        "mapped parquet file pointer is null or empty"
    ))
}

impl ParquetDecoder {
    pub fn chunk_byte_range(
        &self,
        row_group_index: u32,
        column_index: u32,
    ) -> ParquetResult<(u64, u64)> {
        Ok(self
            .column_chunk_meta(row_group_index, column_index)?
            .byte_range())
    }

    pub fn dictionary_page_size(
        &self,
        row_group_index: u32,
        column_index: u32,
    ) -> ParquetResult<u64> {
        let meta = self.column_chunk_meta(row_group_index, column_index)?;
        let Some(dict_offset) = meta.dictionary_page_offset() else {
            return Ok(0);
        };
        let data_offset = meta.data_page_offset();
        if data_offset > dict_offset {
            Ok((data_offset - dict_offset) as u64)
        } else {
            Ok(0)
        }
    }

    pub fn row_group_column_has_encoding(
        &self,
        row_group_index: u32,
        column_index: u32,
        parquet_encoding: i32,
    ) -> ParquetResult<bool> {
        Ok(self
            .column_chunk_meta(row_group_index, column_index)?
            .column_encoding()
            .iter()
            .any(|encoding| encoding.0 == parquet_encoding))
    }

    fn column_chunk_meta(
        &self,
        row_group_index: u32,
        column_index: u32,
    ) -> ParquetResult<&parquet2::metadata::ColumnChunkMetaData> {
        let row_groups = &self.metadata.row_groups;
        let row_group = row_groups.get(row_group_index as usize).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                row_groups.len()
            )
        })?;
        let columns = row_group.columns();
        columns.get(column_index as usize).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "column index {} out of range [0,{})",
                column_index,
                columns.len()
            )
        })
    }

    // Parquet stores the null count signed, and nothing validates the footer a third-party writer
    // produced. A negative count is not "no nulls" - it is no information at all, so read it as
    // absent: every consumer already treats an absent count conservatively, while a negative one
    // made has_nulls false and let a NULL-sentinel filter prune a row group that does hold nulls.
    // The `_pm` path applies the same rule to its unsigned encoding at both ends - see
    // parquet_metadata::skip for the read and qdb_parquet_meta::convert::apply_thrift_stats for
    // the write.
    pub(crate) fn chunk_null_count(
        column: &parquet2::metadata::ColumnChunkMetaData,
    ) -> Option<i64> {
        column
            .column_chunk()
            .meta_data
            .as_ref()
            .and_then(|m| m.statistics.as_ref())
            .and_then(|s| s.null_count)
            .filter(|&c| c >= 0)
    }

    /// How [`Self::decode_row_group`] decodes column `column_idx` of row group `row_group_index`
    /// as `to_column_type`: the column as it decodes it and the type the file stores, before a
    /// conversion after the decode; None when rows up to `row_group_hi` lie in the column top.
    fn decode_column_info(
        &self,
        column_idx: usize,
        to_column_type: ColumnType,
        row_group_index: u32,
        row_group_hi: u32,
    ) -> ParquetResult<Option<(QdbMetaCol, ColumnType)>> {
        if column_idx >= self.col_count as usize {
            return Err(fmt_err!(
                InvalidType,
                "column index {} out of range [0,{})",
                column_idx,
                self.col_count
            ));
        }
        let mut column_type = self.columns[column_idx].column_type.ok_or_else(|| {
            fmt_err!(
                InvalidType,
                "unknown column type, column index: {}",
                column_idx
            )
        })?;

        // Special case for handling symbol and binary columns in Parquet files.
        // `read_parquet` exposes symbol columns as varchar, and with
        // `binary_as_string` enabled also exposes BYTE_ARRAY (binary) columns
        // as varchar / varchar_slice.
        let is_binary_as_varchar = column_type.tag() == ColumnTypeTag::Binary
            && (to_column_type.tag() == ColumnTypeTag::Varchar
                || to_column_type.tag() == ColumnTypeTag::VarcharSlice);
        if (column_type.tag() == ColumnTypeTag::Symbol
            && (to_column_type.tag() == ColumnTypeTag::Varchar
                || to_column_type.tag() == ColumnTypeTag::VarcharSlice
                || to_column_type.tag() == ColumnTypeTag::String))
            || is_binary_as_varchar
        {
            column_type = to_column_type;
        }

        // Allow requesting VarcharSlice when the file stores Varchar or String.
        // VarcharSlice is a zero-copy decode format; parquet stores both as UTF-8.
        if (column_type.tag() == ColumnTypeTag::Varchar
            || column_type.tag() == ColumnTypeTag::String)
            && to_column_type.tag() == ColumnTypeTag::VarcharSlice
        {
            column_type = to_column_type;
        }

        let original_column_type = column_type;
        let src_tag = column_type.tag();
        if column_type != to_column_type {
            // Fixed-to-fixed type conversion (ALTER COLUMN TYPE). The output
            // buffer is sized for the target type; the decode dispatch reads the
            // source physical type from parquet and either produces the target
            // width directly or relies on post_convert afterwards.
            match plan_decode_conversion(src_tag, to_column_type.tag()) {
                Some(DecodeAs::Target) => column_type = to_column_type,
                Some(DecodeAs::Source) => {} // post_convert handles the conversion
                None => {
                    return Err(fmt_err!(
                        InvalidType,
                        "requested column type {} does not match file column type {}, column index: {}",
                        to_column_type,
                        column_type,
                        column_idx
                    ));
                }
            }
        }

        // Get the column's format from the "questdb" key-value metadata stored in the file.
        let (column_top, format, mut ascii) = self
            .qdb_meta
            .as_ref()
            .and_then(|m| m.schema.get(column_idx))
            .map(|c| (c.column_top, c.format, c.ascii))
            .unwrap_or((0, None, None));
        if is_binary_as_varchar {
            ascii = None;
        }

        let accumulated_size = self.row_group_sizes_acc[row_group_index as usize];
        if column_top >= row_group_hi as usize + accumulated_size {
            return Ok(None);
        }
        Ok(Some((
            QdbMetaCol { column_type, column_top, format, ascii, id: None },
            original_column_type,
        )))
    }

    /// The bytes of the decompressed pages that [`Self::decode_row_group`] of rows
    /// `[row_group_lo, row_group_hi)` of `columns` would hold through the progress of `ctx`, see
    /// [`crate::parquet_read::parquet_meta_decode::window_page_bytes`]; `allocator` charges the
    /// directory the measure reads into the progress.
    pub fn window_page_bytes(
        &self,
        ctx: &mut DecodeContext,
        allocator: &QdbAllocator,
        columns: &[(ParquetColumnIndex, ColumnType)],
        row_group_index: u32,
        row_group_lo: u32,
        row_group_hi: u32,
    ) -> ParquetResult<usize> {
        // SAFETY: as in `decode_row_group`, the owner of the progress keeps it alive for this call.
        let progress = unsafe { ctx.progress.as_mut() }.ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "measure of window pages without a decode progress"
            )
        })?;
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }
        let mut bytes = 0usize;
        let source = file_source_of(ctx)?;
        for &(column_idx, to_column_type) in columns {
            let Some((col_info, _)) = self.decode_column_info(
                column_idx as usize,
                to_column_type,
                row_group_index,
                row_group_hi,
            )?
            else {
                continue;
            };
            let column_metadata =
                &self.metadata.row_groups[row_group_index as usize].columns()[column_idx as usize];
            let (chunk_start, chunk_len) = column_metadata.byte_range();
            let page_index = self.get_or_init_page_index();
            let offset_index = self.resolve_offset_index(
                source,
                page_index,
                row_group_index as usize,
                column_idx as usize,
                chunk_start,
                chunk_len,
            );
            let chunk = self.column_chunk(source, column_metadata)?;
            let parts = progress.chunk(column_idx).begin_with_offset_index(
                &chunk,
                row_group_index as usize,
                col_info.column_type,
                allocator,
                &mut ctx.decompress_buffer,
                &mut ctx.zstd_dctx,
                offset_index.as_deref(),
            )?;
            let was_oi = parts.state.has_offset_index;
            let window = parts.state.window_bytes(
                &chunk,
                col_info.column_type,
                row_group_lo as usize,
                row_group_hi as usize,
                &mut ctx.decompress_buffer,
                &mut ctx.zstd_dctx,
                parts.decompressed_pages,
            )?;
            if was_oi && !parts.state.has_offset_index {
                if let Some(pi) = page_index {
                    pi.mark_offset_index_absent(row_group_index as usize, column_idx as usize);
                }
            }
            bytes = bytes.saturating_add(window);
        }
        Ok(bytes)
    }

    /// Tells the owner of `extents` which byte ranges it must read before decoding `wanted` rows
    /// of `columns` in `row_group_index` through the progress bound to `ctx`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn list_missing(
        &self,
        ctx: &mut DecodeContext,
        allocator: &QdbAllocator,
        extents: &FileExtents,
        columns: &[(ParquetColumnIndex, ColumnType)],
        row_group_index: u32,
        wanted: &WantedRows,
    ) -> ParquetResult<()> {
        // SAFETY: as in `decode_row_group`, the owner of the progress keeps it alive for this call.
        let progress = unsafe { ctx.progress.as_mut() }.ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "missing-range listing without a decode progress"
            )
        })?;
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }
        let rg_idx = row_group_index as usize;
        let rg_rows = self.row_group_sizes[rg_idx];
        let mut missing = std::mem::take(&mut ctx.missing);
        missing.clear();
        let gap_bytes = extents.gap_bytes();
        let page_index = self.get_or_init_page_index();
        let source = FileSource::Extents(extents);
        let result = (|| -> ParquetResult<()> {
            for (dest_col_idx, &(column_idx, to_column_type)) in columns.iter().enumerate() {
                let Some((col_info, _)) = self.decode_column_info(
                    column_idx as usize,
                    to_column_type,
                    row_group_index,
                    rg_rows,
                )?
                else {
                    continue;
                };
                let column_metadata =
                    &self.metadata.row_groups[rg_idx].columns()[column_idx as usize];
                let (chunk_start, chunk_len) = column_metadata.byte_range();
                let offset_index = self.resolve_offset_index(
                    source,
                    page_index,
                    rg_idx,
                    column_idx as usize,
                    chunk_start,
                    chunk_len,
                );
                let chunk = self.column_chunk(source, column_metadata)?;
                let parts = progress.chunk(column_idx).begin_with_offset_index(
                    &chunk,
                    rg_idx,
                    col_info.column_type,
                    allocator,
                    &mut ctx.decompress_buffer,
                    &mut ctx.zstd_dctx,
                    offset_index.as_deref(),
                )?;
                if parts.state.has_offset_index {
                    let intact = parts.state.validate_ready_wanted_headers(
                        &chunk,
                        col_info.column_type,
                        wanted,
                        &mut ctx.decompress_buffer,
                        &mut ctx.zstd_dctx,
                        parts.decompressed_pages,
                    )?;
                    if !intact {
                        if let Some(pi) = page_index {
                            pi.mark_offset_index_absent(rg_idx, column_idx as usize);
                        }
                    }
                }
                let want_aux_only = ctx.wants_aux_only(dest_col_idx)
                    && col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
                parts.state.list_missing_with_mode(
                    &chunk,
                    wanted,
                    gap_bytes,
                    want_aux_only,
                    &mut missing,
                );
            }
            Ok(())
        })();
        extents.set_missing(&mut missing);
        ctx.missing = missing;
        result
    }

    /// The chunk of column `column_idx` in row group `row_group_index` of `file`, whose
    /// dictionary may filter the rows before `row_group_hi` that
    /// [`Self::decode_row_group`] decodes as `to_column_type`.
    #[cfg(feature = "batch-engine")]
    pub fn filter_chunk<'f>(
        &self,
        file: &'f [u8],
        column_idx: ParquetColumnIndex,
        to_column_type: ColumnType,
        row_group_index: u32,
        row_group_hi: u32,
    ) -> ParquetResult<FilterChunk<'f>> {
        self.filter_chunk_from_source(
            FileSource::File(file),
            column_idx,
            to_column_type,
            row_group_index,
            row_group_hi,
        )
    }

    fn column_chunk_has_dictionary(
        column_metadata: &parquet2::metadata::ColumnChunkMetaData,
    ) -> bool {
        if column_metadata.metadata().dictionary_page_offset.is_some() {
            return true;
        }
        let encodings = column_metadata.column_encoding();
        // Empty encodings list falls back to probing the first page header conservatively.
        encodings.is_empty()
            || encodings.iter().any(|enc| {
                *enc == parquet_format_safe::Encoding::RLE_DICTIONARY
                    || *enc == parquet_format_safe::Encoding::PLAIN_DICTIONARY
            })
    }

    #[cfg(feature = "batch-engine")]
    pub(crate) fn filter_chunk_from_source<'f>(
        &self,
        source: FileSource<'f>,
        column_idx: ParquetColumnIndex,
        to_column_type: ColumnType,
        row_group_index: u32,
        row_group_hi: u32,
    ) -> ParquetResult<FilterChunk<'f>> {
        self.filter_chunk_from_source_impl(
            source,
            column_idx,
            to_column_type,
            row_group_index,
            row_group_hi,
            false,
        )
    }

    #[cfg(feature = "batch-engine")]
    pub(crate) fn filter_chunk_from_source_for_rf<'f>(
        &self,
        source: FileSource<'f>,
        column_idx: ParquetColumnIndex,
        to_column_type: ColumnType,
        row_group_index: u32,
        row_group_hi: u32,
    ) -> ParquetResult<FilterChunk<'f>> {
        self.filter_chunk_from_source_impl(
            source,
            column_idx,
            to_column_type,
            row_group_index,
            row_group_hi,
            true,
        )
    }

    #[cfg(feature = "batch-engine")]
    fn filter_chunk_from_source_impl<'f>(
        &self,
        source: FileSource<'f>,
        column_idx: ParquetColumnIndex,
        to_column_type: ColumnType,
        row_group_index: u32,
        row_group_hi: u32,
        is_for_rf: bool,
    ) -> ParquetResult<FilterChunk<'f>> {
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }
        let column = column_idx as usize;
        let Some((col_info, source_type)) =
            self.decode_column_info(column, to_column_type, row_group_index, row_group_hi)?
        else {
            return Ok(FilterChunk::Null);
        };
        let row_group_index = row_group_index as usize;
        let column_metadata = &self.metadata.row_groups[row_group_index].columns()[column];
        let (chunk_start, chunk_len) = column_metadata.byte_range();
        let rg_row_count = self.row_group_sizes[row_group_index] as usize;
        let has_top = col_info.column_top > self.row_group_sizes_acc[row_group_index];
        let null_count = Self::chunk_null_count(column_metadata);
        let desc = &column_metadata.descriptor().descriptor;
        let num_values = column_metadata
            .column_chunk()
            .meta_data
            .as_ref()
            .map(|m| m.num_values);
        let allow_symbol_all_null = is_for_rf && to_column_type.tag() == ColumnTypeTag::Symbol;
        if !has_top
            && desc.max_rep_level == 0
            && desc.max_def_level == 1
            && rg_row_count > 0
            && num_values == Some(rg_row_count as i64)
            && null_count == Some(rg_row_count as i64)
            && !Self::is_null_free_type(to_column_type.code())
            && to_column_type.tag() != ColumnTypeTag::Array
            && (to_column_type.tag() != ColumnTypeTag::Symbol || allow_symbol_all_null)
        {
            return Ok(FilterChunk::Null);
        }
        let effective_null_count = if desc.max_def_level == 0 {
            Some(0)
        } else {
            null_count
        };
        let physical_type = column_metadata.physical_type();
        let has_no_nulls = if !has_top
            && Self::is_null_preserving_decode(source_type, to_column_type, &physical_type)
        {
            let statistics = column_metadata
                .column_chunk()
                .meta_data
                .as_ref()
                .and_then(|m| m.statistics.as_ref());
            let (min_bytes, max_bytes) =
                Self::comparable_min_max(statistics, &physical_type, to_column_type.code());
            let written_by_qdb = is_written_by_questdb(self.metadata.created_by.as_deref());
            Self::has_no_sql_nulls(
                to_column_type.code(),
                &physical_type,
                effective_null_count,
                min_bytes,
                max_bytes,
                written_by_qdb,
            )
        } else {
            false
        };
        let has_dictionary = Self::column_chunk_has_dictionary(column_metadata);
        let page_index = self.get_or_init_page_index();
        let offset_index = self.resolve_offset_index(
            source,
            page_index,
            row_group_index,
            column,
            chunk_start,
            chunk_len,
        );
        let chunk = self.column_chunk(source, column_metadata)?;
        let filter_chunk = if is_for_rf {
            FilterChunk::new_for_rf(
                chunk,
                column_idx,
                col_info,
                source_type,
                to_column_type,
                has_top,
            )
        } else {
            FilterChunk::new(
                chunk,
                column_idx,
                col_info,
                source_type,
                to_column_type,
                has_top,
            )
        };
        Ok(filter_chunk
            .with_source_id(self.source_id)
            .with_offset_index(offset_index)
            .with_owned_page_index(page_index.cloned())
            .with_no_nulls(has_no_nulls)
            .with_has_dictionary(has_dictionary))
    }

    pub fn decode_row_group(
        &self,
        ctx: &mut DecodeContext,
        row_group_bufs: &mut RowGroupBuffers,
        columns: &[(ParquetColumnIndex, ColumnType)],
        row_group_index: u32,
        row_group_lo: u32,
        row_group_hi: u32,
    ) -> ParquetResult<usize> {
        // Release the varchar-slice reuse pool and scratch vecs on every exit
        // path, including the error returns below: buffers stranded in the
        // context after a failed decode are invisible to the Java cache budget.
        let mut ctx_guard = VarcharSliceBufGuard::new(ctx);
        let ctx = ctx_guard.ctx();
        // SAFETY: the owner of the progress sets the pointer for the duration of this call and keeps
        // the progress alive meanwhile; the progress is an allocation of its own, which nothing else
        // the call reaches aliases.
        let mut progress = unsafe { ctx.progress.as_mut() };
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }

        let rg_row_count = self.row_group_sizes[row_group_index as usize] as usize;
        if row_group_lo > row_group_hi || (row_group_hi as usize) > rg_row_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group range [{},{}) exceeds row group {} size {}",
                row_group_lo,
                row_group_hi,
                row_group_index,
                rg_row_count
            ));
        }

        let accumulated_size = self.row_group_sizes_acc[row_group_index as usize];
        row_group_bufs.ensure_n_columns(columns.len())?;
        row_group_bufs.reset_trailing_slots(columns.len());
        row_group_bufs.mmap_referenced = false;

        if row_group_lo == row_group_hi {
            for dest_col_idx in 0..columns.len() {
                let (column_chunk_bufs, _) = row_group_bufs.decode_slot(dest_col_idx, None)?;
                column_chunk_bufs.reset();
            }
            return Ok(0);
        }

        #[cfg(target_os = "linux")]
        {
            let is_descending = progress.as_deref().is_some_and(|p| p.is_descending());
            let is_rg_start = if is_descending {
                row_group_hi as usize >= rg_row_count
            } else {
                row_group_lo == 0
            };
            let is_scan_decode = progress.is_some()
                || (row_group_hi > row_group_lo + 1
                    && (row_group_hi.saturating_sub(row_group_lo) as usize).saturating_mul(2)
                        >= rg_row_count);
            if is_rg_start && is_scan_decode && !columns.is_empty() {
                if let Ok(FileSource::File(file_data)) = file_source_of(ctx) {
                    maybe_prefetch_row_groups(
                        ctx,
                        file_data,
                        row_group_index as usize,
                        self.row_group_count as usize,
                        ctx.prefetch_lookahead_rgs,
                        is_descending,
                        columns,
                        |rg, col| {
                            self.metadata.row_groups[rg]
                                .columns()
                                .get(col)
                                .map(|m| m.byte_range())
                        },
                    );
                }
            }
        }

        let mut decoded: Option<usize> = None;
        for (dest_col_idx, &(column, to_column_type)) in columns.iter().enumerate() {
            let column_idx = column as usize;
            let (column_chunk_bufs, mut pages) =
                row_group_bufs.decode_slot(dest_col_idx, progress.as_deref_mut())?;
            let Some((col_info, original_column_type)) =
                self.decode_column_info(column_idx, to_column_type, row_group_index, row_group_hi)?
            else {
                column_chunk_bufs.reset();
                continue;
            };
            let column_meta =
                &self.metadata.row_groups[row_group_index as usize].columns()[column_idx];
            if column_meta.num_values() < rg_row_count as i64 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "column chunk for column index {} in row group {} declares {} values, fewer than row group size {}",
                    column_idx,
                    row_group_index,
                    column_meta.num_values(),
                    rg_row_count,
                ));
            }
            let (column_type, column_top) = (col_info.column_type, col_info.column_top);
            let records_top_rows = self.records_top_rows(
                column_idx,
                original_column_type,
                column_type,
                to_column_type,
            );
            let will_copy_varchar_slices =
                ctx.copies_varchar_slices && column_type.tag() == ColumnTypeTag::VarcharSlice;
            let allow_borrowed = ctx.allow_borrowed_data
                && original_column_type == to_column_type
                && !records_top_rows
                && column_top == 0;
            let want_aux_only = ctx.wants_aux_only(dest_col_idx)
                && original_column_type == to_column_type
                && column_type.tag() == ColumnTypeTag::VarcharSlice
                && !records_top_rows;
            let want_dict_codes = !want_aux_only
                && ctx.wants_dict_codes(dest_col_idx)
                && !ctx.copies_varchar_slices
                && original_column_type == to_column_type
                && column_type.tag() == ColumnTypeTag::VarcharSlice
                && !records_top_rows
                && column_top == 0;
            let chunk_decoded = self.decode_column_chunk_inner(
                ctx,
                column_chunk_bufs,
                row_group_index as usize,
                row_group_lo as usize,
                row_group_hi as usize,
                column_idx,
                col_info,
                records_top_rows,
                progress
                    .as_deref_mut()
                    .zip(pages.as_deref_mut())
                    .map(|(p, pages)| {
                        let (chunk_progress, pool) = p.chunk_and_pool(column);
                        WindowDecode { progress: chunk_progress, pages, pool }
                    }),
                allow_borrowed,
                want_dict_codes,
                want_aux_only,
            );
            if chunk_decoded.is_err() {
                // a failed decode may have read past what the progress records: the next one starts over
                if let Some(progress) = progress.as_deref_mut() {
                    progress.chunk(column).discard();
                    progress.release_spare_pages();
                }
            }
            match chunk_decoded {
                Ok(column_chunk_decoded) => {
                    if column_chunk_decoded < rg_row_count
                        || column_chunk_decoded < row_group_hi as usize
                    {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "column chunk for column index {} in row group {} decoded {} rows, expected at least {}",
                            column_idx,
                            row_group_index,
                            column_chunk_decoded,
                            rg_row_count.max(row_group_hi as usize),
                        ));
                    }
                    if let Some(prev) = decoded {
                        if prev != column_chunk_decoded {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "column chunk size {column_chunk_decoded} does not match previous size {prev}",
                            ));
                        }
                    }
                    decoded = Some(column_chunk_decoded);
                }
                Err(err) => {
                    return Err(err);
                }
            }

            if will_copy_varchar_slices
                && column_chunk_bufs.dict_id == 0
                && column_chunk_bufs.is_aux_only == 0
            {
                copy_varchar_slices(column_chunk_bufs)?;
                if let Some(pages) = pages {
                    if let Some(p) = progress.as_deref_mut() {
                        p.recycle_window_pages(pages, column_chunk_bufs.data_vec.allocator());
                    } else {
                        pages.release();
                    }
                }
            }

            if !records_top_rows
                && takes_file_column_top(
                    original_column_type,
                    column_type,
                    self.has_def_levels(column_idx),
                )
            {
                // The rows of this chunk that fall in the column top of the file metadata.
                let leading_nulls = column_top
                    .saturating_sub(accumulated_size + row_group_lo as usize)
                    .min(row_group_hi.saturating_sub(row_group_lo) as usize);
                let leading_nulls = self.verified_leading_nulls(
                    column_idx,
                    original_column_type,
                    column_type,
                    leading_nulls,
                    0..leading_nulls,
                    column_chunk_bufs,
                );
                column_chunk_bufs.add_top_rows(0, leading_nulls)?;
            }

            // Post-decode conversions that cannot be handled by the decode dispatch.
            post_convert(original_column_type, to_column_type, column_chunk_bufs)?;
            row_group_bufs.mmap_referenced |= column_chunk_bufs.refers_to_file();
        }

        Ok(decoded.unwrap_or(if columns.is_empty() { 0 } else { rg_row_count }))
    }

    // Prefetch helpers moved to crate-visible free functions below so `parquet_meta_decode` shares
    // the exact same coalescing, byte-budgeting, and bounds checks.

    /// Decode only specific rows from a row group.
    /// The `rows_filter` contains the row indices (relative to the row group) to decode.
    /// For example, if rows_filter = [2, 3, 4, 5, 6, 9], only those rows will be decoded.
    /// With a progress in `ctx`, the rows are a window of the row group, see `decode_window`; a
    /// decode that fills the rows the filter skips reads each chunk without it.
    #[allow(clippy::too_many_arguments)]
    pub fn decode_row_group_filtered<const FILL_NULLS: bool>(
        &self,
        ctx: &mut DecodeContext,
        row_group_bufs: &mut RowGroupBuffers,
        dest_col_offset: usize,
        columns: &[(ParquetColumnIndex, ColumnType)],
        row_group_index: u32,
        row_group_lo: u32,
        row_group_hi: u32,
        rows_filter: &[i64],
    ) -> ParquetResult<usize> {
        // Release the varchar-slice reuse pool and scratch vecs on every exit
        // path, including the error returns below: buffers stranded in the
        // context after a failed decode are invisible to the Java cache budget.
        let mut ctx_guard = VarcharSliceBufGuard::new(ctx);
        let ctx = ctx_guard.ctx();
        // SAFETY: as in `decode_row_group`; a decode that fills the rows the filter skips takes none.
        let mut progress = if FILL_NULLS {
            None
        } else {
            unsafe { ctx.progress.as_mut() }
        };
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }

        let rg_row_count = self.row_group_sizes[row_group_index as usize] as usize;
        if row_group_lo > row_group_hi || (row_group_hi as usize) > rg_row_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group range [{},{}) exceeds row group {} size {}",
                row_group_lo,
                row_group_hi,
                row_group_index,
                rg_row_count
            ));
        }

        let output_count = if FILL_NULLS {
            row_group_hi.saturating_sub(row_group_lo) as usize
        } else {
            rows_filter.len()
        };

        if !FILL_NULLS && rows_filter.is_empty() {
            // No rows to decode
            row_group_bufs.ensure_n_columns(dest_col_offset + columns.len())?;
            if dest_col_offset == 0 {
                row_group_bufs.reset_trailing_slots(columns.len());
                row_group_bufs.mmap_referenced = false;
            }
            for i in 0..columns.len() {
                let (column_chunk_bufs, _) =
                    row_group_bufs.decode_slot(dest_col_offset + i, None)?;
                column_chunk_bufs.reset();
            }
            return Ok(0);
        }

        let accumulated_size = self.row_group_sizes_acc[row_group_index as usize];
        row_group_bufs.ensure_n_columns(dest_col_offset + columns.len())?;
        if dest_col_offset == 0 {
            row_group_bufs.reset_trailing_slots(columns.len());
            row_group_bufs.mmap_referenced = false;
        }

        #[cfg(target_os = "linux")]
        {
            if (FILL_NULLS || !rows_filter.is_empty())
                && row_group_lo < row_group_hi
                && !columns.is_empty()
            {
                if let Ok(FileSource::File(file_data)) = file_source_of(ctx) {
                    let page_index = self.get_or_init_page_index();
                    maybe_prefetch_filtered_row_group(
                        ctx,
                        file_data,
                        columns,
                        row_group_lo as usize,
                        row_group_hi as usize,
                        FILL_NULLS,
                        rows_filter,
                        |col| {
                            self.metadata.row_groups[row_group_index as usize]
                                .columns()
                                .get(col)
                                .map(|m| m.byte_range())
                        },
                        |col, chunk_start, chunk_len| {
                            self.resolve_offset_index(
                                FileSource::File(file_data),
                                page_index,
                                row_group_index as usize,
                                col,
                                chunk_start,
                                chunk_len,
                            )
                        },
                    );
                }
            }
        }

        let mut decoded = 0usize;

        for (i, &(column, to_column_type)) in columns.iter().enumerate() {
            let dest_col_idx = dest_col_offset + i;
            let column_idx = column as usize;
            if column_idx >= self.col_count as usize {
                return Err(fmt_err!(
                    InvalidType,
                    "column index {} out of range [0,{})",
                    column_idx,
                    self.col_count
                ));
            }
            let mut column_type = self.columns[column_idx].column_type.ok_or_else(|| {
                fmt_err!(
                    InvalidType,
                    "unknown column type, column index: {}",
                    column_idx
                )
            })?;

            // Special case for handling symbol and binary columns in Parquet files.
            let is_binary_as_varchar = column_type.tag() == ColumnTypeTag::Binary
                && (to_column_type.tag() == ColumnTypeTag::Varchar
                    || to_column_type.tag() == ColumnTypeTag::VarcharSlice);
            if (column_type.tag() == ColumnTypeTag::Symbol
                && (to_column_type.tag() == ColumnTypeTag::Varchar
                    || to_column_type.tag() == ColumnTypeTag::VarcharSlice
                    || to_column_type.tag() == ColumnTypeTag::String))
                || is_binary_as_varchar
            {
                column_type = to_column_type;
            }

            // Allow requesting VarcharSlice when the file stores Varchar or String.
            // VarcharSlice is a zero-copy decode format; parquet stores both as UTF-8.
            if (column_type.tag() == ColumnTypeTag::Varchar
                || column_type.tag() == ColumnTypeTag::String)
                && to_column_type.tag() == ColumnTypeTag::VarcharSlice
            {
                column_type = to_column_type;
            }

            let original_column_type = column_type;
            let src_tag = column_type.tag();
            if column_type != to_column_type {
                match plan_decode_conversion(src_tag, to_column_type.tag()) {
                    Some(DecodeAs::Target) => column_type = to_column_type,
                    Some(DecodeAs::Source) => {} // post_convert handles the conversion
                    None => {
                        return Err(fmt_err!(
                            InvalidType,
                            "requested column type {} does not match file column type {}, column index: {}",
                            to_column_type,
                            column_type,
                            column_idx
                        ));
                    }
                }
            }

            let (column_chunk_bufs, mut pages) =
                row_group_bufs.decode_slot(dest_col_idx, progress.as_deref_mut())?;

            // Get the column's format from the "questdb" key-value metadata stored in the file.
            let (column_top, format, mut ascii) = self
                .qdb_meta
                .as_ref()
                .and_then(|m| m.schema.get(column_idx))
                .map(|c| (c.column_top, c.format, c.ascii))
                .unwrap_or((0, None, None));
            if is_binary_as_varchar {
                ascii = None;
            }

            if column_top >= row_group_hi as usize + accumulated_size {
                column_chunk_bufs.reset();
                continue;
            }

            let col_info = QdbMetaCol { column_type, column_top, format, ascii, id: None };
            let records_top_rows = self.records_top_rows(
                column_idx,
                original_column_type,
                column_type,
                to_column_type,
            );

            let will_copy_varchar_slices = !FILL_NULLS
                && ctx.copies_varchar_slices
                && column_type.tag() == ColumnTypeTag::VarcharSlice;
            let want_aux_only = ctx.wants_aux_only(i)
                && original_column_type == to_column_type
                && column_type.tag() == ColumnTypeTag::VarcharSlice
                && !records_top_rows;
            let want_dict_codes = !want_aux_only
                && ctx.wants_dict_codes(i)
                && original_column_type == to_column_type
                && column_type.tag() == ColumnTypeTag::VarcharSlice
                && !records_top_rows
                && column_top == 0;

            // Decode the column chunk with row filter
            let filter_result = match self.metadata.version {
                1 | 2 => {
                    let column_metadata =
                        &self.metadata.row_groups[row_group_index as usize].columns()[column_idx];
                    if column_metadata.num_values() < rg_row_count as i64 {
                        Err(fmt_err!(
                            InvalidLayout,
                            "column chunk for column index {} in row group {} declares {} values, fewer than row group size {}",
                            column_idx,
                            row_group_index,
                            column_metadata.num_values(),
                            rg_row_count,
                        ))
                    } else {
                        file_source_of(ctx).and_then(|source| {
                            let (chunk_start, chunk_len) = column_metadata.byte_range();
                            let page_index = self.get_or_init_page_index();
                            let offset_index = self.resolve_offset_index(
                                source,
                                page_index,
                                row_group_index as usize,
                                column_idx,
                                chunk_start,
                                chunk_len,
                            );
                            let chunk = self.column_chunk(source, column_metadata)?;
                            let allow_borrowed_varchar = ctx.allow_borrowed_data
                                || will_copy_varchar_slices
                                || matches!(source, FileSource::Extents(_));
                            decode_column_chunk_filtered_with_options::<FILL_NULLS>(
                                ctx,
                                column_chunk_bufs,
                                chunk,
                                col_info,
                                rows_filter,
                                DecodeColumnOptions {
                                    row_lo: row_group_lo as usize,
                                    row_hi: row_group_hi as usize,
                                    column_name: &self.metadata.schema_descr.columns()[column_idx]
                                        .descriptor
                                        .primitive_type
                                        .field_info
                                        .name,
                                    row_group_index: row_group_index as usize,
                                    reset_bufs: true,
                                    records_top_rows,
                                    window: progress.as_deref_mut().zip(pages.as_deref_mut()).map(
                                        |(p, pages)| {
                                            let (chunk_progress, pool) = p.chunk_and_pool(column);
                                            WindowDecode { progress: chunk_progress, pages, pool }
                                        },
                                    ),
                                    offset_index: offset_index.as_deref(),
                                    page_index: page_index.map(|pi| pi.as_ref()),
                                    col_index: column_idx,
                                    allow_borrowed_data: false,
                                    allow_borrowed_varchar,
                                    want_dict_codes,
                                    want_aux_only,
                                    defer_varchar_slice_fixup: false,
                                    is_returning_chunk_rows: false,
                                },
                            )
                        })
                    }
                }
                ver => Err(fmt_err!(Unsupported, "unsupported parquet version: {ver}")),
            };
            if filter_result.is_err() {
                // a failed decode may have read past what the progress records: the next one starts over
                if let Some(progress) = progress.as_deref_mut() {
                    progress.chunk(column).discard();
                    progress.release_spare_pages();
                }
            }
            match filter_result {
                Ok(column_chunk_decoded) => {
                    if column_chunk_decoded != output_count {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "column chunk for column index {} in row group {} decoded {} rows, expected {}",
                            column_idx,
                            row_group_index,
                            column_chunk_decoded,
                            output_count,
                        ));
                    }
                    if decoded > 0 && decoded != column_chunk_decoded {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "column chunk size {column_chunk_decoded} does not match previous size {decoded}",
                        ));
                    }
                    decoded = column_chunk_decoded;
                }
                Err(err) => {
                    return Err(err);
                }
            }

            if will_copy_varchar_slices
                && column_chunk_bufs.dict_id == 0
                && column_chunk_bufs.is_aux_only == 0
            {
                copy_varchar_slices(column_chunk_bufs)?;
                // no value of the chunk points into the pages its window shares any more
                if let Some(pages) = pages {
                    if let Some(p) = progress.as_deref_mut() {
                        p.recycle_window_pages(pages, column_chunk_bufs.data_vec.allocator());
                    } else {
                        pages.release();
                    }
                }
            }

            if !records_top_rows
                && takes_file_column_top(
                    original_column_type,
                    column_type,
                    self.has_def_levels(column_idx),
                )
            {
                // column_top here is partition-absolute, so make it window-relative the same way
                // as the non-filtered path above. rows_filter is window-relative and ascending
                // and the output preserves order, so the matched column-top rows are a
                // contiguous leading prefix of the (possibly compacted) buffer.
                let window_column_top = column_top
                    .saturating_sub(accumulated_size + row_group_lo as usize)
                    .min(row_group_hi.saturating_sub(row_group_lo) as usize);
                let decoded_top_rows =
                    rows_filter.partition_point(|&r| (r as usize) < window_column_top);
                let leading_nulls = if FILL_NULLS {
                    // the rows the filter skips hold the NULL the decode fills in, so only the
                    // decoded rows of the top tell whether it holds
                    self.verified_leading_nulls(
                        column_idx,
                        original_column_type,
                        column_type,
                        window_column_top,
                        rows_filter[..decoded_top_rows].iter().map(|&r| r as usize),
                        column_chunk_bufs,
                    )
                } else {
                    self.verified_leading_nulls(
                        column_idx,
                        original_column_type,
                        column_type,
                        decoded_top_rows,
                        0..decoded_top_rows,
                        column_chunk_bufs,
                    )
                };
                column_chunk_bufs.add_top_rows(0, leading_nulls)?;
            }
            // Post-decode conversions that cannot be handled by the decode dispatch.
            post_convert(original_column_type, to_column_type, column_chunk_bufs)?;
            row_group_bufs.mmap_referenced |= column_chunk_bufs.refers_to_file();
        }

        Ok(output_count)
    }

    /// Whether the chunks of column `column_idx` carry definition levels, which the page
    /// decode reads the NULLs of the chunk from, see takes_file_column_top(). A column out of
    /// range has none; the callers check the index first.
    fn has_def_levels(&self, column_idx: usize) -> bool {
        self.metadata
            .schema_descr
            .columns()
            .get(column_idx)
            .is_some_and(|column| column.descriptor.max_def_level > 0)
    }

    /// Whether the decode of column `column_idx` from `source_type`, as `decode_type`, for
    /// `to_type` records the column-top rows of its chunks from their definition levels, see
    /// footer_records_top_rows(). A column out of range records none; the callers check the index
    /// first.
    fn records_top_rows(
        &self,
        column_idx: usize,
        source_type: ColumnType,
        decode_type: ColumnType,
        to_type: ColumnType,
    ) -> bool {
        self.metadata
            .schema_descr
            .columns()
            .get(column_idx)
            .is_some_and(|column| {
                footer_records_top_rows(source_type, decode_type, to_type, &column.descriptor)
            })
    }

    /// The `leading_nulls` rows that a decoded chunk of column `column_idx` starts with in its
    /// column top. A column with a top that the chunk null counts cannot verify (see
    /// column_top_evidence()) and no NULL sentinel in `source_type` decodes a NULL to 0, so the
    /// top holds only over rows that decoded, as `decode_type`, to 0: `decoded_top_rows` are the
    /// buffer rows of the top that hold decoded values. A row with another value shows the top
    /// stale: an O3 merge of QuestDB 9.3.3 or older gave it a value in place. The chunk then has
    /// no leading NULL, and its rows read as decoded.
    ///
    /// A source type with a NULL sentinel decodes its rows through their definition levels, so a
    /// stale top hides none of them here. Its leading NULLs matter only to a reader that turns
    /// them into the column top of a type without a NULL sentinel, which checks that they
    /// converted to 0 (TableWriter.produceNativeFromParquet()). A row group that such a top covers
    /// whole holds no value: QuestDB 9.3.3 and older merged rows only into the row group the top
    /// ended in, and the ParquetUpdater keeps no top over a row group whose null count does not
    /// show all its rows NULL.
    fn verified_leading_nulls(
        &self,
        column_idx: usize,
        source_type: ColumnType,
        decode_type: ColumnType,
        leading_nulls: usize,
        decoded_top_rows: impl IntoIterator<Item = usize>,
        bufs: &ColumnChunkBuffers,
    ) -> usize {
        if leading_nulls == 0
            || !self
                .unverified_column_tops
                .get(column_idx)
                .copied()
                .unwrap_or(false)
            || !matches!(
                source_type.tag(),
                ColumnTypeTag::Boolean
                    | ColumnTypeTag::Byte
                    | ColumnTypeTag::Short
                    | ColumnTypeTag::Char
            )
        {
            return leading_nulls;
        }
        // a type without a NULL sentinel decodes as itself or as a fixed-size target, see
        // plan_decode_conversion(); a size of 0 would find no value and keep the top
        let value_size = decode_type.tag().fixed_size().unwrap_or(0);
        debug_assert!(
            value_size > 0,
            "{source_type} decodes as var-size {decode_type}"
        );
        let data = bufs.data_vec.as_slice();
        let has_value_below_top = decoded_top_rows.into_iter().any(|row| {
            data.get(row * value_size..(row + 1) * value_size)
                .is_some_and(|value| value.iter().any(|&byte| byte != 0))
        });
        if has_value_below_top {
            0
        } else {
            leading_nulls
        }
    }

    /// Decodes rows `[row_group_lo, row_group_hi)` of column `column_index` of a row group into
    /// `column_chunk_bufs`, as a `window` when given, see [`decode_column_chunk_with_params`].
    #[allow(clippy::too_many_arguments)]
    pub fn decode_column_chunk(
        &self,
        ctx: &mut DecodeContext,
        column_chunk_bufs: &mut ColumnChunkBuffers,
        row_group_index: usize,
        row_group_lo: usize,
        row_group_hi: usize,
        column_index: usize,
        col_info: QdbMetaCol,
        // Whether the decode records the column-top rows of the chunk from its definition levels, see
        // footer_records_top_rows().
        records_top_rows: bool,
        window: Option<WindowDecode<'_>>,
    ) -> ParquetResult<usize> {
        self.decode_column_chunk_inner(
            ctx,
            column_chunk_bufs,
            row_group_index,
            row_group_lo,
            row_group_hi,
            column_index,
            col_info,
            records_top_rows,
            window,
            false,
            false,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn decode_column_chunk_inner(
        &self,
        ctx: &mut DecodeContext,
        column_chunk_bufs: &mut ColumnChunkBuffers,
        row_group_index: usize,
        row_group_lo: usize,
        row_group_hi: usize,
        column_index: usize,
        col_info: QdbMetaCol,
        records_top_rows: bool,
        window: Option<WindowDecode<'_>>,
        allow_borrowed_data: bool,
        want_dict_codes: bool,
        want_aux_only: bool,
    ) -> ParquetResult<usize> {
        match self.metadata.version {
            1 | 2 => Ok(()),
            ver => Err(fmt_err!(Unsupported, "unsupported parquet version: {ver}")),
        }?;
        let column_metadata = &self.metadata.row_groups[row_group_index].columns()[column_index];
        let source = file_source_of(ctx)?;
        let (chunk_start, chunk_len) = column_metadata.byte_range();
        let page_index = self.get_or_init_page_index();
        let offset_index = self.resolve_offset_index(
            source,
            page_index,
            row_group_index,
            column_index,
            chunk_start,
            chunk_len,
        );
        let chunk = self.column_chunk(source, column_metadata)?;
        let allow_borrowed_varchar = ctx.allow_borrowed_data
            || (ctx.copies_varchar_slices
                && col_info.column_type.tag() == ColumnTypeTag::VarcharSlice)
            || matches!(source, FileSource::Extents(_));
        decode_column_chunk_with_options(
            ctx,
            column_chunk_bufs,
            chunk,
            col_info,
            DecodeColumnOptions {
                row_lo: row_group_lo,
                row_hi: row_group_hi,
                column_name: &self.metadata.schema_descr.columns()[column_index]
                    .descriptor
                    .primitive_type
                    .field_info
                    .name,
                row_group_index,
                reset_bufs: true,
                records_top_rows,
                window,
                offset_index: offset_index.as_deref(),
                page_index: page_index.map(|pi| pi.as_ref()),
                col_index: column_index,
                allow_borrowed_data,
                allow_borrowed_varchar,
                want_dict_codes,
                want_aux_only,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: true,
            },
        )
    }

    fn resolve_offset_index(
        &self,
        source: FileSource<'_>,
        page_index: Option<&Arc<FilePageIndex>>,
        row_group_index: usize,
        column_index: usize,
        chunk_start: u64,
        chunk_len: u64,
    ) -> Option<Arc<ValidatedOffsetIndex>> {
        let pi = page_index?;
        match source {
            FileSource::File(file) => {
                let rg_row_count = self.row_group_sizes[row_group_index] as usize;
                pi.get_or_load_offset_index_from_file(
                    row_group_index,
                    column_index,
                    file,
                    chunk_start,
                    chunk_len,
                    rg_row_count,
                )
            }
            FileSource::Extents(_) => pi.get_cached_offset_index(row_group_index, column_index),
        }
    }

    /// The chunk of `column_metadata` in `source`.
    fn column_chunk<'f>(
        &self,
        source: FileSource<'f>,
        column_metadata: &parquet2::metadata::ColumnChunkMetaData,
    ) -> ParquetResult<ColumnChunk<'f>> {
        let (col_start, col_len) = column_metadata.byte_range();
        let bytes = match source {
            FileSource::File(file) => usize::try_from(col_start)
                .ok()
                .zip(usize::try_from(col_len).ok())
                .and_then(|(start, len)| file.get(start..start.checked_add(len)?))
                .map(ChunkBytes::from)
                .ok_or_else(|| {
                    fmt_err!(
                        Layout,
                        "column chunk range {}..+{} exceeds the file of {} bytes",
                        col_start,
                        col_len,
                        file.len()
                    )
                })?,
            FileSource::Extents(extents) => {
                let start = usize::try_from(col_start).map_err(|_| {
                    fmt_err!(Layout, "column chunk start {} exceeds usize", col_start)
                })?;
                let len = usize::try_from(col_len).map_err(|_| {
                    fmt_err!(Layout, "column chunk length {} exceeds usize", col_len)
                })?;
                ChunkBytes::read(extents, start, len)?
            }
        };
        Ok(ColumnChunk {
            bytes,
            compression: column_metadata.compression(),
            descriptor: column_metadata.descriptor().descriptor.clone(),
            num_values: column_metadata.num_values(),
        })
    }

    /// Reads a column chunk's Parquet Bloom Filter bitset from either a full-file slice or
    /// explicit-IO `(file_offset, slice)` buffers. Returns `&[]` when absent or not covered.
    fn read_bloom_from_buffers<'a>(
        column_metadata: &parquet2::metadata::ColumnChunkMetaData,
        buffers: &[(u64, &'a [u8])],
    ) -> &'a [u8] {
        let Some(off) = column_metadata.metadata().bloom_filter_offset else {
            return &[];
        };
        let Ok(bf_off) = u64::try_from(off) else {
            return &[];
        };
        let bf_len = column_metadata
            .metadata()
            .bloom_filter_length
            .and_then(|l| u64::try_from(l).ok())
            .filter(|&l| l > 0);
        for &(buf_off, slice) in buffers {
            let Some(buf_end) = buf_off.checked_add(slice.len() as u64) else {
                continue;
            };
            if bf_off >= buf_off && bf_off < buf_end {
                if let Some(len) = bf_len {
                    if bf_off.checked_add(len).is_none_or(|end| end > buf_end) {
                        continue;
                    }
                }
                return parquet2::bloom_filter::read_from_slice_at_offset(bf_off - buf_off, slice)
                    .unwrap_or(&[]);
            }
        }
        &[]
    }

    #[cfg(feature = "batch-engine")]
    pub fn can_skip_row_group(
        &self,
        row_group_index: u32,
        file_data: &[u8],
        filters: &[ColumnFilterPacked],
        filter_buf_end: u64,
    ) -> ParquetResult<bool> {
        let buffers = if file_data.is_empty() {
            &[][..]
        } else {
            &[(0u64, file_data)][..]
        };
        Ok(self.can_skip_row_group_with_rf(
            row_group_index,
            buffers,
            filters,
            filter_buf_end,
            &[],
        )? != -2)
    }

    /// Evaluates static `filters` and dynamic single-key [`RfPageFilterDesc`] runtime filters
    /// against row-group min/max/null statistics and Parquet Bloom Filters (from either mmap
    /// `[(0, file_data)]` or explicit-IO buffers).
    ///
    /// Return contract:
    /// - `-2`: row group survives (keep)
    /// - `-1`: row group eliminated by static `filters`
    /// - `>= 0`: row group eliminated by `rf_filters[ret as usize]`
    #[cfg(feature = "batch-engine")]
    pub fn can_skip_row_group_with_rf(
        &self,
        row_group_index: u32,
        buffers: &[(u64, &[u8])],
        filters: &[ColumnFilterPacked],
        filter_buf_end: u64,
        rf_filters: &[crate::parquet_read::page_index::RfPageFilterDesc],
    ) -> ParquetResult<i32> {
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }

        let row_group_index = row_group_index as usize;
        let columns_meta = self.metadata.row_groups[row_group_index].columns();
        let column_count = columns_meta.len();
        let written_by_qdb = is_written_by_questdb(self.metadata.created_by.as_deref());
        for packed_filter in filters {
            let count = packed_filter.count();
            if count > 0 && packed_filter.ptr == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid filter payload: null pointer with non-zero count, column index: {}",
                    packed_filter.column_index()
                ));
            }
            let column_idx = packed_filter.column_index() as usize;
            if column_idx >= column_count {
                continue;
            }

            let column_metadata = &columns_meta[column_idx];
            let column_chunk_meta = column_metadata.column_chunk().meta_data.as_ref();
            let statistics = column_chunk_meta.and_then(|m| m.statistics.as_ref());
            let null_count = Self::chunk_null_count(column_metadata);
            let num_values = column_chunk_meta.map(|m| m.num_values);
            let qdb_column_type = packed_filter.qdb_column_type();
            let physical_type = column_metadata.physical_type();
            let (min_bytes, max_bytes) =
                Self::comparable_min_max(statistics, &physical_type, qdb_column_type);
            let bloom_bitset =
                if packed_filter.operation_type() == FILTER_OP_EQ && !buffers.is_empty() {
                    Self::read_bloom_from_buffers(column_metadata, buffers)
                } else {
                    &[]
                };

            let stats = StatsInput {
                physical_type: &physical_type,
                qdb_column_type,
                is_written_by_questdb: written_by_qdb,
                is_unsigned_parquet_int: Self::is_unsigned_int_type(column_metadata),
                null_count,
                num_values,
                is_all_null_page: false,
                min_bytes,
                max_bytes,
                bloom_bitset,
            };
            if can_skip_by_stats(packed_filter, filter_buf_end, &stats)? {
                return Ok(-1);
            }
        }

        for (rf_idx, rf_desc) in rf_filters.iter().enumerate() {
            if rf_desc.rf.is_null() {
                continue;
            }
            // SAFETY: caller keeps every `Shared<RuntimeFilter>` alive for this call.
            let rf = &unsafe { &*rf_desc.rf }.value;
            let state = rf.state();
            if state == crate::kernel::runtime_filter::FilterState::Empty {
                return Ok(rf_idx as i32);
            }
            if !matches!(
                state,
                crate::kernel::runtime_filter::FilterState::Ready
                    | crate::kernel::runtime_filter::FilterState::MinMaxOnly
            ) || !rf.spec().is_single_key()
            {
                continue;
            }
            let column_idx = rf_desc.parquet_col_idx as usize;
            if column_idx >= column_count {
                continue;
            }
            let column_metadata = &columns_meta[column_idx];
            let column_chunk_meta = column_metadata.column_chunk().meta_data.as_ref();
            let statistics = column_chunk_meta.and_then(|m| m.statistics.as_ref());
            let null_count = Self::chunk_null_count(column_metadata);
            let num_values = column_chunk_meta.map(|m| m.num_values);
            let qdb_column_type = rf_desc.qdb_col_type;
            let physical_type = column_metadata.physical_type();
            let (min_bytes, max_bytes) =
                Self::comparable_min_max(statistics, &physical_type, qdb_column_type);
            let bloom_bitset = if !buffers.is_empty() {
                Self::read_bloom_from_buffers(column_metadata, buffers)
            } else {
                &[]
            };
            let stats = StatsInput {
                physical_type: &physical_type,
                qdb_column_type,
                is_written_by_questdb: written_by_qdb,
                is_unsigned_parquet_int: Self::is_unsigned_int_type(column_metadata),
                null_count,
                num_values,
                is_all_null_page: false,
                min_bytes,
                max_bytes,
                bloom_bitset,
            };
            if crate::parquet_read::page_index::can_skip_stats_by_rf(rf, &stats) {
                return Ok(rf_idx as i32);
            }
        }

        Ok(-2)
    }

    /// Returns whether any column chunk in this Parquet file carries a Bloom Filter.
    pub fn has_bloom_filters(&self) -> bool {
        self.metadata.row_groups.iter().any(|rg| {
            rg.columns()
                .iter()
                .any(|c| c.metadata().bloom_filter_offset.is_some())
        })
    }

    /// Plans coalesced file byte ranges for Parquet Bloom Filters of `cols` in `row_group_index`
    /// (requires valid `bloom_filter_offset` and `bloom_filter_length` within `file_size`).
    pub fn plan_rg_bloom_ranges(
        &self,
        row_group_index: usize,
        cols: &[usize],
        file_size: u64,
        gap_bytes: u64,
        out: &mut Vec<crate::parquet_read::column_chunk::ByteRange>,
    ) {
        out.clear();
        let Some(rg) = self.metadata.row_groups.get(row_group_index) else {
            return;
        };
        let columns_meta = rg.columns();
        for &col in cols {
            let Some(cm) = columns_meta.get(col) else {
                continue;
            };
            let meta = cm.metadata();
            let (Some(off), Some(len)) = (meta.bloom_filter_offset, meta.bloom_filter_length)
            else {
                continue;
            };
            if off < 0 || len <= 0 {
                continue;
            }
            let lo = off as u64;
            let Some(hi) = lo.checked_add(len as u64) else {
                continue;
            };
            if hi <= file_size {
                out.push(crate::parquet_read::column_chunk::ByteRange { lo, hi });
            }
        }
        crate::parquet_read::page_index::coalesce_byte_ranges(out, gap_bytes);
    }

    /// Lazily initializes and returns the file's page-index cache from already-parsed `FileMetaData`.
    pub fn get_or_init_page_index(&self) -> Option<&Arc<FilePageIndex>> {
        self.page_index
            .get_or_init(|| {
                FilePageIndex::from_file_metadata(&self.metadata, self.allocator.clone())
            })
            .as_ref()
    }

    /// Returns whether the file's metadata advertises any valid `ColumnIndex` or `OffsetIndex`.
    pub fn has_page_index(&self) -> bool {
        self.get_or_init_page_index().is_some_and(|pi| {
            pi.directory().has_any_column_index() || pi.directory().has_any_offset_index()
        })
    }

    /// Computes the global `[min_lo, max_hi)` file byte span covering all valid Page Index
    /// (`OffsetIndex` + `ColumnIndex`) entries across all row groups and columns in a single
    /// lock-free, allocation-free pass.
    pub fn page_index_byte_span(&self, file_size: u64) -> Option<std::ops::Range<u64>> {
        self.get_or_init_page_index()?
            .directory()
            .byte_span(file_size)
    }

    /// Plans coalesced file byte ranges for the `ColumnIndex` (for `filter_cols`) and unloaded
    /// `OffsetIndex` (for `filter_cols` + `offset_cols`) of `row_group_index`.
    pub fn plan_rg_index_ranges(
        &self,
        row_group_index: usize,
        filter_cols: &[usize],
        offset_cols: &[usize],
        file_size: u64,
        gap_bytes: u64,
        out: &mut Vec<crate::parquet_read::column_chunk::ByteRange>,
    ) {
        out.clear();
        if let Some(pi) = self.get_or_init_page_index() {
            pi.plan_rg_index_ranges(
                row_group_index,
                filter_cols,
                offset_cols,
                file_size,
                gap_bytes,
                out,
            );
        }
    }

    /// Parses and caches validated `OffsetIndex` entries for `cols` of `row_group_index` directly
    /// from explicit-IO `buffers` (zero `mmap`).
    pub fn load_rg_offset_indexes_from_buffers(
        &self,
        row_group_index: usize,
        cols: &[usize],
        file_size: u64,
        buffers: &[(u64, &[u8])],
    ) {
        let Some(pi) = self.get_or_init_page_index() else {
            return;
        };
        if row_group_index >= self.row_group_count as usize || cols.is_empty() {
            return;
        }
        let rg_rows = self.row_group_sizes[row_group_index] as usize;
        let columns_meta = self.metadata.row_groups[row_group_index].columns();
        pi.load_offset_indexes_from_buffers(
            row_group_index,
            cols,
            file_size,
            rg_rows,
            buffers,
            |c| columns_meta.get(c).map(|cm| cm.byte_range()),
        );
    }

    /// Evaluates page-level `ColumnIndex` + `OffsetIndex` pruning for `row_group_index` over
    /// `file_data` (`mmap` mode). Returns surviving row intervals within `[0, rg_row_count)`.
    #[cfg(feature = "batch-engine")]
    pub fn prune_row_group_pages(
        &self,
        row_group_index: u32,
        file_data: &[u8],
        filters: &[ColumnFilterPacked],
        filter_buf_end: u64,
    ) -> ParquetResult<RowRangeResult> {
        self.prune_row_group_pages_from_buffers(
            row_group_index,
            file_data.len() as u64,
            &[(0u64, file_data)],
            filters,
            filter_buf_end,
        )
    }

    /// Evaluates page-level `ColumnIndex` + `OffsetIndex` pruning for `row_group_index` over
    /// explicit-IO (or single-slice mmap) `buffers`. Returns surviving row intervals within
    /// `[0, rg_row_count)`.
    #[cfg(feature = "batch-engine")]
    pub fn prune_row_group_pages_from_buffers(
        &self,
        row_group_index: u32,
        file_size: u64,
        buffers: &[(u64, &[u8])],
        filters: &[ColumnFilterPacked],
        filter_buf_end: u64,
    ) -> ParquetResult<RowRangeResult> {
        self.prune_row_group_pages_from_buffers_with_rf(
            row_group_index,
            file_size,
            buffers,
            filters,
            filter_buf_end,
            &[],
            &mut [],
        )
    }

    /// Evaluates static `filters` together with dynamic single-key [`RfPageFilterDesc`] runtime
    /// filters against page-level `ColumnIndex` + `OffsetIndex` metadata over mmap or explicit-IO
    /// `buffers`, recording per-RF `(pruned_pages, total_pages)` in `out_rf_page_stats`.
    #[cfg(feature = "batch-engine")]
    #[allow(clippy::too_many_arguments)]
    pub fn prune_row_group_pages_from_buffers_with_rf(
        &self,
        row_group_index: u32,
        file_size: u64,
        buffers: &[(u64, &[u8])],
        filters: &[ColumnFilterPacked],
        filter_buf_end: u64,
        rf_filters: &[crate::parquet_read::page_index::RfPageFilterDesc],
        out_rf_page_stats: &mut [i64],
    ) -> ParquetResult<RowRangeResult> {
        out_rf_page_stats.fill(0);
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }
        let rg = row_group_index as usize;
        let rg_row_count = self.row_group_sizes[rg] as usize;
        if rg_row_count == 0 {
            return Ok(RowRangeResult::Empty);
        }
        if filters.is_empty() && rf_filters.is_empty() {
            return Ok(RowRangeResult::All);
        }
        let Some(page_index) = self.get_or_init_page_index() else {
            return Ok(RowRangeResult::All);
        };
        if !page_index.directory().has_any_column_index()
            || !page_index.directory().has_any_offset_index()
        {
            return Ok(RowRangeResult::All);
        }
        let columns_meta = self.metadata.row_groups[rg].columns();
        let written_by_qdb = is_written_by_questdb(self.metadata.created_by.as_deref());

        crate::parquet_read::page_index::prune_row_group_pages_with_rf(
            rg_row_count,
            filters,
            filter_buf_end,
            rf_filters,
            out_rf_page_stats,
            |col_idx| {
                let column_metadata = columns_meta.get(col_idx)?;
                let loc = page_index.directory().get(rg, col_idx)?;
                let col_idx_range = loc.column_index_range(file_size)?;
                let offset_index = match page_index.get_cached_offset_index(rg, col_idx) {
                    Some(oi) => oi,
                    None => {
                        let (chunk_start, chunk_len) = column_metadata.byte_range();
                        page_index.load_offset_indexes_from_buffers(
                            rg,
                            &[col_idx],
                            file_size,
                            rg_row_count,
                            buffers,
                            |c| (c == col_idx).then_some((chunk_start, chunk_len)),
                        );
                        page_index.get_cached_offset_index(rg, col_idx)?
                    }
                };
                let ci_bytes = slice_from_buffers(buffers, col_idx_range)?;
                let column_index =
                    parse_and_validate_column_index(ci_bytes, offset_index.pages.len())?;
                let descriptor = &column_metadata.descriptor().descriptor;
                Some(ColumnPagePruneContext {
                    physical_type: column_metadata.physical_type(),
                    is_written_by_questdb: written_by_qdb,
                    is_unsigned_parquet_int: Self::is_unsigned_int_type(column_metadata),
                    is_flat: descriptor.max_rep_level == 0,
                    offset_index,
                    column_index,
                })
            },
        )
    }

    /// Computes page-boundary-aligned intra-row-group slices over `[row_lo, row_hi)` of
    /// `row_group_index` using the projected column with the largest compressed chunk size
    /// that carries a valid `OffsetIndex` (falling back to the designated timestamp or first
    /// projected column with a valid `OffsetIndex`).
    #[allow(clippy::too_many_arguments)]
    pub fn compute_rg_page_slices(
        &self,
        row_group_index: u32,
        file_data: &[u8],
        projected_cols: &[i32],
        row_lo: usize,
        row_hi: usize,
        target_slices: usize,
        min_slice_rows: usize,
        out: &mut Vec<Range<usize>>,
    ) -> ParquetResult<()> {
        self.compute_rg_page_slices_opt(
            row_group_index,
            file_data.len() as u64,
            Some(file_data),
            projected_cols,
            row_lo,
            row_hi,
            target_slices,
            min_slice_rows,
            out,
        )
    }

    /// Computes page-boundary-aligned intra-row-group slices over `[row_lo, row_hi)` of
    /// `row_group_index`. When `file_data` is `Some`, loads `OffsetIndex` from the mapped file;
    /// when `None` (explicit IO), uses `OffsetIndex` entries previously loaded via
    /// [`Self::load_rg_offset_indexes_from_buffers`].
    #[allow(clippy::too_many_arguments)]
    pub fn compute_rg_page_slices_opt(
        &self,
        row_group_index: u32,
        file_size: u64,
        file_data: Option<&[u8]>,
        projected_cols: &[i32],
        row_lo: usize,
        row_hi: usize,
        target_slices: usize,
        min_slice_rows: usize,
        out: &mut Vec<Range<usize>>,
    ) -> ParquetResult<()> {
        out.clear();
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }
        if row_lo >= row_hi {
            return Ok(());
        }
        let rg = row_group_index as usize;
        let rg_row_count = self.row_group_sizes[rg] as usize;
        let Some(page_index) = self.get_or_init_page_index() else {
            out.push(row_lo..row_hi);
            return Ok(());
        };
        if !page_index.directory().has_any_offset_index() {
            out.push(row_lo..row_hi);
            return Ok(());
        }
        let columns_meta = self.metadata.row_groups[rg].columns();

        // Pick projected column with the largest compressed size that has an OffsetIndex available.
        let mut best_col: Option<(usize, i64)> = None;
        let try_cols = |col_idx: usize, best: &mut Option<(usize, i64)>| {
            let Some(cm) = columns_meta.get(col_idx) else {
                return;
            };
            let has_oi = if file_data.is_some() {
                page_index
                    .directory()
                    .get(rg, col_idx)
                    .and_then(|l| l.offset_index_range(file_size))
                    .is_some()
            } else {
                page_index.get_cached_offset_index(rg, col_idx).is_some()
            };
            if !has_oi {
                return;
            }
            let compressed = cm.compressed_size();
            if best.is_none_or(|(_, best_sz)| compressed > best_sz) {
                *best = Some((col_idx, compressed));
            }
        };
        for &c in projected_cols {
            if let Ok(col_idx) = usize::try_from(c) {
                try_cols(col_idx, &mut best_col);
            }
        }
        if best_col.is_none() {
            if let Some(ts) = self.timestamp_index {
                try_cols(ts.get() as usize, &mut best_col);
            }
        }
        if best_col.is_none() {
            for col_idx in 0..columns_meta.len() {
                try_cols(col_idx, &mut best_col);
            }
        }

        if let Some((col_idx, _)) = best_col {
            let oi = match file_data {
                Some(bytes) => {
                    let (chunk_start, chunk_len) = columns_meta[col_idx].byte_range();
                    page_index.get_or_load_offset_index_from_file(
                        rg,
                        col_idx,
                        bytes,
                        chunk_start,
                        chunk_len,
                        rg_row_count,
                    )
                }
                None => page_index.get_cached_offset_index(rg, col_idx),
            };
            if let Some(oi) = oi {
                compute_rg_page_slices(row_lo, row_hi, target_slices, min_slice_rows, &oi, out);
                return Ok(());
            }
        }

        out.push(row_lo..row_hi);
        Ok(())
    }

    /// Returns the bounds of a column chunk's statistics that compare in the order the pruner
    /// compares values in.
    ///
    /// `min_value`/`max_value` hold bounds in the column's own sort order and always qualify. The
    /// deprecated `min`/`max` hold bounds in signed order and qualify only where signed order is
    /// the pruner's order:
    ///
    /// - INT32 and INT64: the old writers computed these with the signed numeric comparison the
    ///   pruner uses, and that holds for a DATE, TIMESTAMP and an INT32/INT64 DECIMAL too.
    ///   Third-party unsigned integers never get here; the callers decline them.
    /// - FLOAT and DOUBLE are excluded (PARQUET-1222): writers predating `min_value`/`max_value`
    ///   did not agree on NaN and `-0.0`/`+0.0` handling when computing deprecated `min`/`max`, so
    ///   deprecated bounds can omit valid rows (for example recording `+0.0` as min over `-0.0` or
    ///   poisoning bounds with NaN). Only `min_value`/`max_value` qualify for floating-point types.
    /// - IPv4 is excluded: the pruner compares it as an unsigned 32-bit value.
    /// - BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY are excluded: their deprecated bounds come from a
    ///   signed-byte comparison, which matches neither the unsigned byte order of UTF-8 text, a
    ///   UUID or other binary value, nor the numeric order of a big-endian decimal. parquet-mr
    ///   1.8 records 2.00 as the minimum of a FIXED_LEN_BYTE_ARRAY decimal holding 1.00, and an
    ///   upper bound below every non-ASCII string. Parquet readers ignore these bounds since
    ///   PARQUET-686 for the same reason.
    pub(crate) fn comparable_min_max<'a>(
        statistics: Option<&'a parquet_format_safe::Statistics>,
        physical_type: &PhysicalType,
        qdb_column_type: i32,
    ) -> (Option<&'a [u8]>, Option<&'a [u8]>) {
        let Some(s) = statistics else {
            return (None, None);
        };
        let is_signed_order = matches!(physical_type, PhysicalType::Int32 | PhysicalType::Int64)
            && qdb_column_type & 0xFF != ColumnTypeTag::IPv4 as i32;
        if is_signed_order {
            (
                s.min_value.as_deref().or(s.min.as_deref()),
                s.max_value.as_deref().or(s.max.as_deref()),
            )
        } else {
            (s.min_value.as_deref(), s.max_value.as_deref())
        }
    }

    /// Returns the width of a decimal column's filter values, or `None` for any other column.
    /// `ParquetRowGroupFilter` writes each value big-endian at the width of the QuestDB column
    /// type, whatever physical type the file stores the column in: an external writer picks
    /// INT32, INT64, a FIXED_LEN_BYTE_ARRAY of any length, or a BYTE_ARRAY.
    pub(crate) fn decimal_filter_size(qdb_column_type: i32) -> Option<usize> {
        let tag = ColumnTypeTag::try_from((qdb_column_type & 0xFF) as u8).ok()?;
        is_decimal_tag(tag).then(|| decimal_tag_size(tag))
    }

    #[inline]
    fn is_unsigned_int_type(column_metadata: &parquet2::metadata::ColumnChunkMetaData) -> bool {
        is_unsigned_parquet_int(&column_metadata.descriptor().descriptor.primitive_type)
    }

    #[inline]
    fn validate_filter_span(
        ptr: *const u8,
        count: usize,
        element_size: usize,
        buf_end: u64,
    ) -> ParquetResult<()> {
        let bytes = count
            .checked_mul(element_size)
            .ok_or_else(|| fmt_err!(InvalidLayout, "filter values buffer out of bounds"))?;
        let base = ptr as usize;
        let limit = base
            .checked_add(bytes)
            .ok_or_else(|| fmt_err!(InvalidLayout, "filter values buffer out of bounds"))?;
        if limit > buf_end as usize {
            return Err(fmt_err!(
                InvalidLayout,
                "filter values buffer out of bounds"
            ));
        }
        Ok(())
    }

    #[inline]
    fn millis_to_parquet_day(millis: i64) -> i32 {
        millis.div_euclid(MILLIS_PER_DAY) as i32
    }

    /// `has_implicit_zeros` comes from [`Self::has_matchable_zero_nulls`]: the row group holds
    /// column-top rows that decode to 0 and were never hashed into the bloom set, so a 0 probe must
    /// be treated as present. Widening the statistics cannot express that for a bloom filter, which
    /// stores exact hashes rather than a range.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn all_values_absent_from_bloom(
        bitset: &[u8],
        physical_type: &PhysicalType,
        filter_desc: &ColumnFilterValues,
        has_nulls: bool,
        has_implicit_zeros: bool,
        qdb_column_type: i32,
    ) -> ParquetResult<bool> {
        let count = filter_desc.count as usize;
        if count == 0 {
            return Ok(false);
        }
        // `parquet2::bloom_filter::is_in_set` indexes a whole 32-byte block without bounds
        // checks, so a bitset that is not a whole number of blocks panics - and a panic here
        // aborts the JVM through JNI rather than surfacing as an exception. Answer "cannot
        // prune" instead. Every caller is expected to have rejected such a bitset already
        // (`read_from_slice_at_offset` on the parquet-file path, the length check in
        // `parquet_metadata::skip` on the `_pm` path); this is the last line of defence at the
        // only place that does the indexing.
        if bitset.len() < 32 || !bitset.len().is_multiple_of(32) {
            return Ok(false);
        }
        if let Some(decimal_size) = Self::decimal_filter_size(qdb_column_type) {
            return Self::decimal_values_absent_from_bloom(
                bitset,
                physical_type,
                filter_desc,
                decimal_size,
                has_nulls,
            );
        }

        let ptr = filter_desc.ptr as *const u8;
        match physical_type {
            PhysicalType::Int32 => {
                let col_type_tag = qdb_column_type & 0xFF;
                let is_ipv4 = col_type_tag == ColumnTypeTag::IPv4 as i32;
                let is_date = col_type_tag == ColumnTypeTag::Date as i32;
                if is_date {
                    Self::validate_filter_span(ptr, count, size_of::<i64>(), filter_desc.buf_end)?;
                    for i in 0..count {
                        let millis = unsafe { (ptr as *const i64).add(i).read_unaligned() };
                        if millis == i64::MIN {
                            if has_nulls {
                                return Ok(false);
                            }
                        } else {
                            let days = Self::millis_to_parquet_day(millis);
                            if parquet2::bloom_filter::is_in_set(
                                bitset,
                                parquet2::bloom_filter::hash_native(days),
                            ) {
                                return Ok(false);
                            }
                        }
                    }
                    Ok(true)
                } else {
                    Self::validate_filter_span(ptr, count, size_of::<i32>(), filter_desc.buf_end)?;
                    for i in 0..count {
                        let v = unsafe { (ptr as *const i32).add(i).read_unaligned() };
                        let is_null = if is_ipv4 { v == 0 } else { v == i32::MIN };
                        if is_null {
                            if has_nulls {
                                return Ok(false);
                            }
                        } else if v == 0 && has_implicit_zeros {
                            // Column-top rows decode to 0 and were never hashed into the set.
                            return Ok(false);
                        } else if parquet2::bloom_filter::is_in_set(
                            bitset,
                            parquet2::bloom_filter::hash_native(v),
                        ) {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
            }
            PhysicalType::Int64 => {
                Self::validate_filter_span(ptr, count, size_of::<i64>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const i64).add(i).read_unaligned() };
                    if v == i64::MIN {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else if parquet2::bloom_filter::is_in_set(
                        bitset,
                        parquet2::bloom_filter::hash_native(v),
                    ) {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            PhysicalType::Float => {
                Self::validate_filter_span(ptr, count, size_of::<f32>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const f32).add(i).read_unaligned() };
                    if v.is_nan() {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else {
                        // Canonicalize -0.0 to +0.0
                        let normalized = if v == 0.0 { 0.0f32 } else { v };
                        if parquet2::bloom_filter::is_in_set(
                            bitset,
                            parquet2::bloom_filter::hash_native(normalized),
                        ) {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }
            PhysicalType::Double => {
                Self::validate_filter_span(ptr, count, size_of::<f64>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const f64).add(i).read_unaligned() };
                    if v.is_nan() {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else {
                        // Canonicalize -0.0 to +0.0
                        let normalized = if v == 0.0 { 0.0f64 } else { v };
                        if parquet2::bloom_filter::is_in_set(
                            bitset,
                            parquet2::bloom_filter::hash_native(normalized),
                        ) {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }
            PhysicalType::ByteArray => {
                let buf_end = filter_desc.buf_end as usize;
                let base = ptr as usize;
                let mut offset = 0usize;
                for _ in 0..count {
                    let end = base
                        .checked_add(offset)
                        .and_then(|v| v.checked_add(size_of::<i32>()));
                    if end.is_none_or(|e| e > buf_end) {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "filter values buffer out of bounds"
                        ));
                    }
                    let len = unsafe { (ptr.add(offset) as *const i32).read_unaligned() };
                    offset += size_of::<i32>();
                    if len < 0 {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else {
                        let len = len as usize;
                        let end = base.checked_add(offset).and_then(|v| v.checked_add(len));
                        if end.is_none_or(|e| e > buf_end) {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "filter values buffer out of bounds"
                            ));
                        }
                        let bytes = unsafe { slice::from_raw_parts(ptr.add(offset), len) };
                        offset += len;
                        if parquet2::bloom_filter::is_in_set(
                            bitset,
                            parquet2::bloom_filter::hash_byte(bytes),
                        ) {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }
            PhysicalType::FixedLenByteArray(size) => {
                let size = *size;
                if size == 0 {
                    return Ok(false);
                }
                Self::validate_filter_span(ptr, count, size, filter_desc.buf_end)?;
                for i in 0..count {
                    let bytes = unsafe { slice::from_raw_parts(ptr.add(i * size), size) };
                    if is_fixed_len_null(bytes) {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else if parquet2::bloom_filter::is_in_set(
                        bitset,
                        parquet2::bloom_filter::hash_byte(bytes),
                    ) {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Probes the bloom set with each decimal filter value re-encoded the way the writer hashed
    /// it: a plain INT32 or INT64, or a big-endian FIXED_LEN_BYTE_ARRAY of the column's length.
    /// A value that does not fit that width matches no row. A BYTE_ARRAY writer may store a
    /// value in more bytes than it needs, so no single encoding reproduces its hash and the
    /// probe declines.
    fn decimal_values_absent_from_bloom(
        bitset: &[u8],
        physical_type: &PhysicalType,
        filter_desc: &ColumnFilterValues,
        decimal_size: usize,
        has_nulls: bool,
    ) -> ParquetResult<bool> {
        let physical_size = match physical_type {
            PhysicalType::Int32 => size_of::<i32>(),
            PhysicalType::Int64 => size_of::<i64>(),
            PhysicalType::FixedLenByteArray(size) if (1..=DECIMAL_MAX_SIZE).contains(size) => *size,
            _ => return Ok(false),
        };
        let count = filter_desc.count as usize;
        let ptr = filter_desc.ptr as *const u8;
        Self::validate_filter_span(ptr, count, decimal_size, filter_desc.buf_end)?;
        let mut buf = [0u8; DECIMAL_MAX_SIZE];
        let physical = &mut buf[..physical_size];
        for i in 0..count {
            let value = unsafe { slice::from_raw_parts(ptr.add(i * decimal_size), decimal_size) };
            if is_fixed_len_null_be(value) {
                if has_nulls {
                    return Ok(false);
                }
                continue;
            }
            if !resize_signed_be(value, physical) {
                continue;
            }
            let hash = match physical_type {
                PhysicalType::Int32 => parquet2::bloom_filter::hash_native(i32::from_be_bytes(
                    physical.try_into().unwrap_or_default(),
                )),
                PhysicalType::Int64 => parquet2::bloom_filter::hash_native(i64::from_be_bytes(
                    physical.try_into().unwrap_or_default(),
                )),
                _ => parquet2::bloom_filter::hash_byte(&*physical),
            };
            if parquet2::bloom_filter::is_in_set(bitset, hash) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Reports whether every decimal filter value lies outside the row group's statistics.
    /// Both sides compare as big-endian two's complement integers of any length.
    fn decimal_values_outside_min_max(
        physical_type: &PhysicalType,
        filter_desc: &ColumnFilterValues,
        decimal_size: usize,
        has_nulls: bool,
        min_bytes: Option<&[u8]>,
        max_bytes: Option<&[u8]>,
    ) -> ParquetResult<bool> {
        let count = filter_desc.count as usize;
        let ptr = filter_desc.ptr as *const u8;
        Self::validate_filter_span(ptr, count, decimal_size, filter_desc.buf_end)?;
        let mut min_buf = [0u8; 8];
        let mut max_buf = [0u8; 8];
        let min_max = decimal_stats_be(
            physical_type,
            min_bytes,
            max_bytes,
            &mut min_buf,
            &mut max_buf,
        );
        for i in 0..count {
            let value = unsafe { slice::from_raw_parts(ptr.add(i * decimal_size), decimal_size) };
            if is_fixed_len_null_be(value) {
                if has_nulls {
                    return Ok(false);
                }
            } else if let Some((min, max)) = min_max {
                if compare_signed_be_varlen(value, min) != cmp::Ordering::Less
                    && compare_signed_be_varlen(value, max) != cmp::Ordering::Greater
                {
                    return Ok(false);
                }
            } else {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Reports whether a decimal range bound excludes every value between the row group's
    /// statistics. See [`Self::decimal_values_outside_min_max`] for the comparison.
    fn decimal_value_outside_range(
        physical_type: &PhysicalType,
        filter_desc: &ColumnFilterValues,
        decimal_size: usize,
        op: u8,
        min_bytes: Option<&[u8]>,
        max_bytes: Option<&[u8]>,
    ) -> ParquetResult<bool> {
        let count = filter_desc.count as usize;
        let ptr = filter_desc.ptr as *const u8;
        Self::validate_filter_span(ptr, count, decimal_size, filter_desc.buf_end)?;
        let mut min_buf = [0u8; 8];
        let mut max_buf = [0u8; 8];
        let Some((min, max)) = decimal_stats_be(
            physical_type,
            min_bytes,
            max_bytes,
            &mut min_buf,
            &mut max_buf,
        ) else {
            return Ok(false);
        };
        let value = unsafe { slice::from_raw_parts(ptr, decimal_size) };
        if is_fixed_len_null_be(value) {
            return Ok(false);
        }
        if op == FILTER_OP_BETWEEN {
            let other = unsafe { slice::from_raw_parts(ptr.add(decimal_size), decimal_size) };
            if is_fixed_len_null_be(other) {
                return Ok(false);
            }
            let (lo, hi) = if compare_signed_be_varlen(value, other) == cmp::Ordering::Greater {
                (other, value)
            } else {
                (value, other)
            };
            return Ok(compare_signed_be_varlen(max, lo) == cmp::Ordering::Less
                || compare_signed_be_varlen(min, hi) == cmp::Ordering::Greater);
        }
        let cmp_min = compare_signed_be_varlen(min, value);
        let cmp_max = compare_signed_be_varlen(max, value);
        Ok(match op {
            FILTER_OP_LT => cmp_min != cmp::Ordering::Less,
            FILTER_OP_LE => cmp_min == cmp::Ordering::Greater,
            FILTER_OP_GT => cmp_max != cmp::Ordering::Greater,
            FILTER_OP_GE => cmp_max == cmp::Ordering::Less,
            _ => false,
        })
    }

    /// Reports whether any filter value in `filter_desc` (an `EQ` / `IN` list) is the column's
    /// SQL NULL sentinel. Returns `Ok(true)` conservatively for unsupported physical types.
    /// Used when evaluating `EQ` / `IN` against an all-null page or row group.
    pub(crate) fn filter_contains_null(
        physical_type: &PhysicalType,
        filter_desc: &ColumnFilterValues,
        decimal_size: Option<usize>,
        qdb_column_type: i32,
    ) -> ParquetResult<bool> {
        let count = filter_desc.count as usize;
        if count == 0 {
            return Ok(true);
        }
        let ptr = filter_desc.ptr as *const u8;
        if let Some(decimal_size) = decimal_size {
            Self::validate_filter_span(ptr, count, decimal_size, filter_desc.buf_end)?;
            for i in 0..count {
                let value =
                    unsafe { slice::from_raw_parts(ptr.add(i * decimal_size), decimal_size) };
                if is_fixed_len_null_be(value) {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let col_type_tag = qdb_column_type & 0xFF;
        let is_ipv4 = col_type_tag == ColumnTypeTag::IPv4 as i32;
        let is_date = col_type_tag == ColumnTypeTag::Date as i32;
        let is_geo = col_type_tag == ColumnTypeTag::GeoByte as i32
            || col_type_tag == ColumnTypeTag::GeoShort as i32
            || col_type_tag == ColumnTypeTag::GeoInt as i32
            || col_type_tag == ColumnTypeTag::GeoLong as i32;
        match physical_type {
            PhysicalType::Int32 if is_ipv4 => {
                Self::validate_filter_span(ptr, count, size_of::<u32>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const u32).add(i).read_unaligned() };
                    if v == 0 {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            PhysicalType::Int32 if is_date => {
                Self::validate_filter_span(ptr, count, size_of::<i64>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const i64).add(i).read_unaligned() };
                    if v == i64::MIN {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            PhysicalType::Int32 => {
                Self::validate_filter_span(ptr, count, size_of::<i32>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const i32).add(i).read_unaligned() };
                    if v == i32::MIN || (is_geo && v == -1) {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            PhysicalType::Int64 => {
                Self::validate_filter_span(ptr, count, size_of::<i64>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const i64).add(i).read_unaligned() };
                    if v == i64::MIN || (is_geo && v == -1) {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            PhysicalType::Float => {
                Self::validate_filter_span(ptr, count, size_of::<f32>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const f32).add(i).read_unaligned() };
                    if v.is_nan() {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            PhysicalType::Double => {
                Self::validate_filter_span(ptr, count, size_of::<f64>(), filter_desc.buf_end)?;
                for i in 0..count {
                    let v = unsafe { (ptr as *const f64).add(i).read_unaligned() };
                    if v.is_nan() {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            PhysicalType::ByteArray => {
                let buf_end = filter_desc.buf_end as usize;
                let base = ptr as usize;
                let mut offset = 0usize;
                for _ in 0..count {
                    let end = base
                        .checked_add(offset)
                        .and_then(|v| v.checked_add(size_of::<i32>()));
                    if end.is_none_or(|e| e > buf_end) {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "filter values buffer out of bounds"
                        ));
                    }
                    let len = unsafe { (ptr.add(offset) as *const i32).read_unaligned() };
                    offset += size_of::<i32>();
                    if len < 0 {
                        return Ok(true);
                    }
                    let len = len as usize;
                    let end = base.checked_add(offset).and_then(|v| v.checked_add(len));
                    if end.is_none_or(|e| e > buf_end) {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "filter values buffer out of bounds"
                        ));
                    }
                    offset += len;
                }
                Ok(false)
            }
            PhysicalType::FixedLenByteArray(size) => {
                let size = *size;
                if size == 0 {
                    return Ok(true);
                }
                Self::validate_filter_span(ptr, count, size, filter_desc.buf_end)?;
                for i in 0..count {
                    let bytes = unsafe { slice::from_raw_parts(ptr.add(i * size), size) };
                    if is_fixed_len_null(bytes) {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            _ => Ok(true),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn all_values_outside_min_max_with_stats(
        physical_type: &PhysicalType,
        filter_desc: &ColumnFilterValues,
        has_nulls: bool,
        decimal_size: Option<usize>,
        is_ipv4: bool,
        is_date: bool,
        min_bytes: Option<&[u8]>,
        max_bytes: Option<&[u8]>,
    ) -> ParquetResult<bool> {
        let count = filter_desc.count as usize;
        if count == 0 {
            return Ok(false);
        }
        if let Some(decimal_size) = decimal_size {
            return Self::decimal_values_outside_min_max(
                physical_type,
                filter_desc,
                decimal_size,
                has_nulls,
                min_bytes,
                max_bytes,
            );
        }

        let ptr = filter_desc.ptr as *const u8;
        match physical_type {
            PhysicalType::Int32 if is_ipv4 => {
                Self::validate_filter_span(ptr, count, size_of::<u32>(), filter_desc.buf_end)?;
                let min_max = stat_bounds::<i32>(min_bytes, max_bytes)
                    .map(|(lo, hi)| (lo as u32, hi as u32))
                    .filter(|(lo, hi)| lo <= hi);
                for i in 0..count {
                    let v = unsafe { (ptr as *const u32).add(i).read_unaligned() };
                    if v == 0 {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else if let Some((min_val, max_val)) = min_max {
                        if v >= min_val && v <= max_val {
                            return Ok(false);
                        }
                    } else {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            // Signed Int32 (Byte, Short, Char, Int, Date).
            // DATE: filter values are i64 millis, converted to i32 days.
            // Others: filter values are i32, NULL = i32::MIN.
            PhysicalType::Int32 => {
                let elem_size = if is_date {
                    size_of::<i64>()
                } else {
                    size_of::<i32>()
                };
                Self::validate_filter_span(ptr, count, elem_size, filter_desc.buf_end)?;
                let min_max = stat_bounds::<i32>(min_bytes, max_bytes).filter(|(lo, hi)| lo <= hi);
                for i in 0..count {
                    let (v, is_null) = if is_date {
                        let millis = unsafe { (ptr as *const i64).add(i).read_unaligned() };
                        if millis == i64::MIN {
                            (0, true)
                        } else {
                            (Self::millis_to_parquet_day(millis), false)
                        }
                    } else {
                        let v = unsafe { (ptr as *const i32).add(i).read_unaligned() };
                        (v, v == i32::MIN)
                    };
                    if is_null {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else if let Some((min_val, max_val)) = min_max {
                        if v >= min_val && v <= max_val {
                            return Ok(false);
                        }
                    } else {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            // Signed Int64 (Long, Timestamp, Date): NULL = i64::MIN
            PhysicalType::Int64 => {
                Self::validate_filter_span(ptr, count, size_of::<i64>(), filter_desc.buf_end)?;
                let min_max = stat_bounds::<i64>(min_bytes, max_bytes).filter(|(lo, hi)| lo <= hi);
                for i in 0..count {
                    let v = unsafe { (ptr as *const i64).add(i).read_unaligned() };
                    if v == i64::MIN {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else if let Some((min_val, max_val)) = min_max {
                        if v >= min_val && v <= max_val {
                            return Ok(false);
                        }
                    } else {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            PhysicalType::Float => {
                Self::validate_filter_span(ptr, count, size_of::<f32>(), filter_desc.buf_end)?;
                let min_max = stat_bounds::<f32>(min_bytes, max_bytes)
                    .filter(|(lo, hi)| !lo.is_nan() && !hi.is_nan() && lo <= hi);
                for i in 0..count {
                    let v = unsafe { (ptr as *const f32).add(i).read_unaligned() };
                    if v.is_nan() {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else if let Some((min_val, max_val)) = min_max {
                        if v >= min_val && v <= max_val {
                            return Ok(false);
                        }
                    } else {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            PhysicalType::Double => {
                Self::validate_filter_span(ptr, count, size_of::<f64>(), filter_desc.buf_end)?;
                let min_max = stat_bounds::<f64>(min_bytes, max_bytes)
                    .filter(|(lo, hi)| !lo.is_nan() && !hi.is_nan() && lo <= hi);
                for i in 0..count {
                    let v = unsafe { (ptr as *const f64).add(i).read_unaligned() };
                    if v.is_nan() {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else if let Some((min_val, max_val)) = min_max {
                        if v >= min_val && v <= max_val {
                            return Ok(false);
                        }
                    } else {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            PhysicalType::ByteArray => {
                let (min_b, max_b) = match (min_bytes, max_bytes) {
                    (Some(min_b), Some(max_b)) if min_b <= max_b => (min_b, max_b),
                    _ => return Ok(false),
                };
                let buf_end = filter_desc.buf_end as usize;
                let base = ptr as usize;
                let mut offset = 0usize;
                for _ in 0..count {
                    let end = base
                        .checked_add(offset)
                        .and_then(|v| v.checked_add(size_of::<i32>()));
                    if end.is_none_or(|e| e > buf_end) {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "filter values buffer out of bounds"
                        ));
                    }
                    let len = unsafe { (ptr.add(offset) as *const i32).read_unaligned() };
                    offset += size_of::<i32>();
                    if len < 0 {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else {
                        let len = len as usize;
                        let end = base.checked_add(offset).and_then(|v| v.checked_add(len));
                        if end.is_none_or(|e| e > buf_end) {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "filter values buffer out of bounds"
                            ));
                        }
                        let bytes = unsafe { slice::from_raw_parts(ptr.add(offset), len) };
                        offset += len;
                        if bytes >= min_b && bytes <= max_b {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }
            PhysicalType::FixedLenByteArray(size) => {
                let size = *size;
                if size == 0 {
                    return Ok(false);
                }
                Self::validate_filter_span(ptr, count, size, filter_desc.buf_end)?;
                let min_max = match (min_bytes, max_bytes) {
                    (Some(min_b), Some(max_b))
                        if min_b.len() == size && max_b.len() == size && min_b <= max_b =>
                    {
                        Some((min_b, max_b))
                    }
                    _ => None,
                };
                for i in 0..count {
                    let bytes = unsafe { slice::from_raw_parts(ptr.add(i * size), size) };
                    if is_fixed_len_null(bytes) {
                        if has_nulls {
                            return Ok(false);
                        }
                    } else if let Some((min_b, max_b)) = min_max {
                        if bytes >= min_b && bytes <= max_b {
                            return Ok(false);
                        }
                    } else {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Reports whether this row group holds rows that decode to 0 but appear in no statistic.
    ///
    /// A column top - the region of a partition that predates an `ALTER TABLE ADD COLUMN` - is
    /// written at definition level 0, which keeps those rows out of the min/max statistics and out
    /// of the bloom set. For BYTE, SHORT and CHAR they nonetheless decode back to a plain 0, which
    /// a predicate can match: BYTE and SHORT have no NULL at all, and while `(char) 0` IS CHAR's
    /// NULL, `c = null::char` is compiled to an ordinary equality against 0 rather than to
    /// `IS NULL`, and CHAR equality is a raw comparison. So every pruning decision below saw a row
    /// group whose values look like `[5, 6]` while it also contained matchable zeros, and consulted
    /// `null_count` only when the FILTER value was the type's own null sentinel. `WHERE b = 0`,
    /// `WHERE b < 1` and `WHERE c = null::char` skipped the group and lost rows.
    ///
    /// BOOLEAN is deliberately absent: no EQ or range filter is ever emitted for it (the value arms
    /// end at `default: supported = false`) and its physical type is Boolean, so there is nothing to
    /// widen - but it DOES belong to [`Self::is_null_free_type`]. GEOBYTE and GEOSHORT have a real
    /// out-of-domain sentinel (-1), so their column tops decode to a genuine NULL. IPv4's NULL is 0,
    /// but every pruning path already special-cases that against `has_nulls`.
    pub(crate) fn has_matchable_zero_nulls(qdb_column_type: i32, has_nulls: bool) -> bool {
        if !has_nulls {
            return false;
        }
        let tag = qdb_column_type & 0xFF;
        tag == ColumnTypeTag::Byte as i32
            || tag == ColumnTypeTag::Short as i32
            || tag == ColumnTypeTag::Char as i32
    }

    /// Reports the types with no NULL representation whatsoever, for which `IS NOT NULL` is a
    /// constant TRUE and `IS NULL` a constant FALSE.
    ///
    /// Definition level 0 is the only way a column top can be recorded, so a row group lying wholly
    /// inside one reports `null_count == num_values` - which both decoders read as "every value is
    /// null" and skip. For BYTE and SHORT that is wrong in the losing direction: those rows read
    /// back as 0 and native storage returns every one of them for `IS NOT NULL`.
    ///
    /// CHAR is excluded here even though it shares the zero-decoding problem above, because
    /// `(char) 0` genuinely IS its NULL - so for CHAR the `null_count == num_values` skip is right.
    /// BOOLEAN belongs here for the same reason BYTE and SHORT do: `bool = NULL` folds to constant
    /// FALSE, so `IS NOT NULL` is a constant TRUE over it. It never reaches the value-carrying arms
    /// above (no EQ or range filter is emitted for it, and its physical type is Boolean), so it is
    /// deliberately absent from `has_matchable_zero_nulls`.
    ///
    /// These three plus CHAR are exactly the types `parquet_write::schema` declares Optional purely
    /// to carry a column top. For every type outside that set, def-level 0 is equivalent to a
    /// genuine NULL, so `null_count == num_values` really does mean every row is null.
    ///
    /// That is a statement about definition levels alone, and it does NOT say a writer counts
    /// every QuestDB NULL - CHAR's own `(char) 0`, a FLOAT/DOUBLE infinity, and in-band sentinels
    /// written by external Parquet writers go uncounted. [`Self::has_no_sql_nulls`] carries that
    /// half: this predicate governs the `IS NOT NULL` skip (which reads `null_count == num_values`
    /// and stays sound under an undercount), while [`Self::has_no_sql_nulls`] governs `IS NULL`,
    /// null-matching filters, and NULL equality probes.
    pub(crate) fn is_null_free_type(qdb_column_type: i32) -> bool {
        let tag = qdb_column_type & 0xFF;
        tag == ColumnTypeTag::Boolean as i32
            || tag == ColumnTypeTag::Byte as i32
            || tag == ColumnTypeTag::Short as i32
    }

    /// Returns whether decoding `source_type` into `to_type` preserves non-null SQL values
    /// without mapping any defined Parquet value to SQL NULL.
    pub(crate) fn is_null_preserving_decode(
        source_type: ColumnType,
        to_type: ColumnType,
        physical_type: &PhysicalType,
    ) -> bool {
        source_type == to_type
            || (matches!(physical_type, PhysicalType::ByteArray)
                && matches!(
                    (source_type.tag(), to_type.tag()),
                    (
                        ColumnTypeTag::Varchar
                            | ColumnTypeTag::VarcharSlice
                            | ColumnTypeTag::Binary
                            | ColumnTypeTag::String,
                        ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice,
                    )
                ))
    }

    /// Reports whether a column chunk's statistics prove it holds no SQL NULL, the condition
    /// `IS NULL`, null-matching filters, and NULL-sentinel equality probes need to prune. Both
    /// read paths call it: the parquet footer supplies the statistics and the `created_by` here,
    /// a `_pm` sidecar its own copy of them and its footer flag. A zero null count rules out
    /// Parquet nulls only: an external writer stores a value that reads back as the NULL sentinel
    /// of the column type as an ordinary value and does not count it, so the bounds have to
    /// exclude the sentinel as well.
    ///
    /// - BOOLEAN, BYTE, SHORT, VARCHAR, STRING and SYMBOL have no sentinel among their values.
    /// - INT, IPv4, LONG, DATE (INT64), TIMESTAMP, UUID, LONG128, LONG256, GEOHASH, BINARY and
    ///   DECIMAL*: QuestDB's writer writes every SQL NULL as a Parquet def-level-0 null, so a file
    ///   it wrote needs no bounds beyond `null_count == 0`.
    /// - For other writers:
    ///   - INT and LONG, and DATE and TIMESTAMP stored as INT64, read the stored value as is, and
    ///     their sentinel is the domain minimum, so a minimum above it excludes it. Both bounds
    ///     are read in signed order; a writer that ordered them unsigned leaves a value at or past
    ///     the sign boundary as a minimum above the maximum, which declines.
    ///   - IPv4 reads the stored value as is and its sentinel is 0, which a non-zero minimum in
    ///     unsigned order excludes; a writer that ordered the bounds signed leaves 0 as a minimum,
    ///     or a negative minimum above the maximum in unsigned order, which declines.
    ///   - DATE stored as INT32 reads back as days times 86,400,000 milliseconds, or as the
    ///     widened value, neither of which reaches LONG's minimum.
    ///   - DECIMAL* needs bounds strictly within the precision: every decimal sentinel lies
    ///     outside every precision of its width, whatever the physical type.
    ///   - UUID, LONG128, LONG256, GEOHASH and BINARY decline without a QuestDB writer stamp.
    /// - CHAR reads an INT32 value as a 16-bit char, and its sentinel is 0 (`impl Nullable for
    ///   u16` always returns false even in QuestDB's writer), so bounds inside `1..=65535` are
    ///   required regardless of writer to exclude both a stored 0 and a value that truncates to 0.
    /// - FLOAT and DOUBLE also read +/-Infinity as NULL (which QuestDB's writer does not count in
    ///   `null_count`), so finite bounds (`lo.is_finite() && hi.is_finite() && lo <= hi`) are
    ///   always required; NaN is counted only by QuestDB's writer, so external writers decline.
    /// - ARRAY (nested LIST) leaf `null_count` is element-level rather than top-level array-level,
    ///   so ARRAY never takes the `is_written_by_questdb` shortcut and always declines.
    pub(crate) fn has_no_sql_nulls(
        qdb_column_type: i32,
        physical_type: &PhysicalType,
        null_count: Option<i64>,
        min: Option<&[u8]>,
        max: Option<&[u8]>,
        is_written_by_questdb: bool,
    ) -> bool {
        if null_count != Some(0) {
            return false;
        }
        if Self::is_null_free_type(qdb_column_type) {
            return true;
        }
        let Ok(column_type) = ColumnType::try_from(qdb_column_type) else {
            return false;
        };
        let tag = column_type.tag();
        match (tag, physical_type) {
            (
                ColumnTypeTag::Varchar
                | ColumnTypeTag::VarcharSlice
                | ColumnTypeTag::String
                | ColumnTypeTag::Symbol,
                _,
            ) => true,
            (ColumnTypeTag::Int, PhysicalType::Int32) => {
                is_written_by_questdb
                    || matches!(stat_bounds::<i32>(min, max), Some((lo, hi)) if lo != nulls::INT && lo <= hi)
            }
            (ColumnTypeTag::IPv4, PhysicalType::Int32) => {
                is_written_by_questdb
                    || matches!(stat_bounds::<i32>(min, max), Some((lo, hi)) if lo != nulls::IPV4 && (lo as u32) <= (hi as u32))
            }
            (ColumnTypeTag::Date, PhysicalType::Int32) => true,
            (ColumnTypeTag::Char, PhysicalType::Int32) => {
                matches!(stat_bounds::<i32>(min, max), Some((lo, hi)) if lo > 0 && lo <= hi && hi <= u16::MAX as i32)
            }
            (ColumnTypeTag::Float, PhysicalType::Float) => {
                is_written_by_questdb
                    && matches!(stat_bounds::<f32>(min, max), Some((lo, hi)) if lo.is_finite() && hi.is_finite() && lo <= hi)
            }
            (ColumnTypeTag::Double, PhysicalType::Double) => {
                is_written_by_questdb
                    && matches!(stat_bounds::<f64>(min, max), Some((lo, hi)) if lo.is_finite() && hi.is_finite() && lo <= hi)
            }
            (
                ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
                PhysicalType::Int64,
            ) => {
                is_written_by_questdb
                    || matches!(stat_bounds::<i64>(min, max), Some((lo, hi)) if lo != nulls::LONG && lo <= hi)
            }
            (
                ColumnTypeTag::Uuid
                | ColumnTypeTag::Long128
                | ColumnTypeTag::Long256
                | ColumnTypeTag::GeoByte
                | ColumnTypeTag::GeoShort
                | ColumnTypeTag::GeoInt
                | ColumnTypeTag::GeoLong
                | ColumnTypeTag::Binary,
                _,
            ) => is_written_by_questdb,
            _ if is_decimal_tag(tag) => {
                is_written_by_questdb
                    || decimal_bounds_within_precision(physical_type, min, max, column_type)
            }
            _ => false,
        }
    }

    /// Folds the implicit 0 of [`Self::has_matchable_zero_nulls`] into 4-byte little-endian INT32
    /// statistics, so a predicate matching 0 can no longer prune the row group while one that
    /// excludes 0 still can. Anything that is not a well-formed, ordered 4-byte pair is left
    /// alone: the callers already decline to prune on a statistic they cannot parse or that is
    /// inverted (`min > max`).
    pub(crate) fn widen_int32_stats_to_include_zero<'a>(
        min_bytes: Option<&'a [u8]>,
        max_bytes: Option<&'a [u8]>,
        min_buf: &'a mut [u8; 4],
        max_buf: &'a mut [u8; 4],
    ) -> (Option<&'a [u8]>, Option<&'a [u8]>) {
        let Some((min_val, max_val)) =
            stat_bounds::<i32>(min_bytes, max_bytes).filter(|(lo, hi)| lo <= hi)
        else {
            return (min_bytes, max_bytes);
        };
        *min_buf = min_val.min(0).to_le_bytes();
        *max_buf = max_val.max(0).to_le_bytes();
        (Some(&min_buf[..]), Some(&max_buf[..]))
    }

    /// Check if a range/between filter proves the row group can be skipped.
    ///
    /// For LT/LE/GT/GE (count=1):
    ///   LT: skip if min >= val, LE: skip if min > val,
    ///   GT: skip if max <= val, GE: skip if max < val.
    ///
    /// For BETWEEN (count=2): auto-swaps bounds, so we compute
    ///   lo=min(a,b), hi=max(a,b) and skip if max_stat < lo || min_stat > hi.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn value_outside_range(
        physical_type: &PhysicalType,
        filter_desc: &ColumnFilterValues,
        decimal_size: Option<usize>,
        is_ipv4: bool,
        is_date: bool,
        op: u8,
        min_bytes: Option<&[u8]>,
        max_bytes: Option<&[u8]>,
    ) -> ParquetResult<bool> {
        let count = filter_desc.count as usize;
        let is_between = op == FILTER_OP_BETWEEN;
        if is_between {
            if count != 2 {
                return Ok(false);
            }
        } else if count != 1 {
            return Ok(false);
        }
        if let Some(decimal_size) = decimal_size {
            return Self::decimal_value_outside_range(
                physical_type,
                filter_desc,
                decimal_size,
                op,
                min_bytes,
                max_bytes,
            );
        }
        let ptr = filter_desc.ptr as *const u8;

        match physical_type {
            PhysicalType::Int32 if is_ipv4 => {
                Self::validate_filter_span(ptr, count, size_of::<u32>(), filter_desc.buf_end)?;
                let Some((min_val, max_val)) = stat_bounds::<i32>(min_bytes, max_bytes)
                    .map(|(lo, hi)| (lo as u32, hi as u32))
                    .filter(|(lo, hi)| lo <= hi)
                else {
                    return Ok(false);
                };
                if is_between {
                    let a = unsafe { (ptr as *const u32).read_unaligned() };
                    let b = unsafe { (ptr.add(4) as *const u32).read_unaligned() };
                    if a == 0 || b == 0 {
                        return Ok(false);
                    }
                    Ok(max_val < a.min(b) || min_val > a.max(b))
                } else {
                    let v = unsafe { (ptr as *const u32).read_unaligned() };
                    if v == 0 {
                        return Ok(false);
                    }
                    Ok(match op {
                        FILTER_OP_LT => min_val >= v,
                        FILTER_OP_LE => min_val > v,
                        FILTER_OP_GT => max_val <= v,
                        FILTER_OP_GE => max_val < v,
                        _ => false,
                    })
                }
            }
            // Signed Int32 (Byte, Short, Char, Int, Date).
            // DATE: filter value is i64 millis, converted to i32 days.
            // Others: filter value is i32, NULL = i32::MIN.
            PhysicalType::Int32 => {
                let elem_size = if is_date {
                    size_of::<i64>()
                } else {
                    size_of::<i32>()
                };
                Self::validate_filter_span(ptr, count, elem_size, filter_desc.buf_end)?;
                let Some((min_val, max_val)) =
                    stat_bounds::<i32>(min_bytes, max_bytes).filter(|(lo, hi)| lo <= hi)
                else {
                    return Ok(false);
                };
                if is_date {
                    let min_ms = min_val as i64 * MILLIS_PER_DAY;
                    let max_ms = max_val as i64 * MILLIS_PER_DAY;
                    if is_between {
                        let a_ms = unsafe { (ptr as *const i64).read_unaligned() };
                        let b_ms = unsafe { (ptr.add(8) as *const i64).read_unaligned() };
                        if a_ms == i64::MIN || b_ms == i64::MIN {
                            return Ok(false);
                        }
                        Ok(max_ms < a_ms.min(b_ms) || min_ms > a_ms.max(b_ms))
                    } else {
                        let millis = unsafe { (ptr as *const i64).read_unaligned() };
                        if millis == i64::MIN {
                            return Ok(false);
                        }
                        Ok(match op {
                            FILTER_OP_LT => min_ms >= millis,
                            FILTER_OP_LE => min_ms > millis,
                            FILTER_OP_GT => max_ms <= millis,
                            FILTER_OP_GE => max_ms < millis,
                            _ => false,
                        })
                    }
                } else if is_between {
                    let a = unsafe { (ptr as *const i32).read_unaligned() };
                    let b = unsafe { (ptr.add(4) as *const i32).read_unaligned() };
                    if a == i32::MIN || b == i32::MIN {
                        return Ok(false);
                    }
                    Ok(max_val < a.min(b) || min_val > a.max(b))
                } else {
                    let v = unsafe { (ptr as *const i32).read_unaligned() };
                    if v == i32::MIN {
                        return Ok(false);
                    }
                    Ok(match op {
                        FILTER_OP_LT => min_val >= v,
                        FILTER_OP_LE => min_val > v,
                        FILTER_OP_GT => max_val <= v,
                        FILTER_OP_GE => max_val < v,
                        _ => false,
                    })
                }
            }
            // Signed Int64 (Long, Timestamp, Date): NULL = i64::MIN
            PhysicalType::Int64 => {
                Self::validate_filter_span(ptr, count, size_of::<i64>(), filter_desc.buf_end)?;
                let Some((min_val, max_val)) =
                    stat_bounds::<i64>(min_bytes, max_bytes).filter(|(lo, hi)| lo <= hi)
                else {
                    return Ok(false);
                };
                if is_between {
                    let a = unsafe { (ptr as *const i64).read_unaligned() };
                    let b = unsafe { (ptr.add(8) as *const i64).read_unaligned() };
                    if a == i64::MIN || b == i64::MIN {
                        return Ok(false);
                    }
                    Ok(max_val < a.min(b) || min_val > a.max(b))
                } else {
                    let v = unsafe { (ptr as *const i64).read_unaligned() };
                    if v == i64::MIN {
                        return Ok(false);
                    }
                    Ok(match op {
                        FILTER_OP_LT => min_val >= v,
                        FILTER_OP_LE => min_val > v,
                        FILTER_OP_GT => max_val <= v,
                        FILTER_OP_GE => max_val < v,
                        _ => false,
                    })
                }
            }
            PhysicalType::Float => {
                Self::validate_filter_span(ptr, count, size_of::<f32>(), filter_desc.buf_end)?;
                let Some((min_val, max_val)) = stat_bounds::<f32>(min_bytes, max_bytes)
                    .filter(|(lo, hi)| !lo.is_nan() && !hi.is_nan() && lo <= hi)
                else {
                    return Ok(false);
                };
                if is_between {
                    let a = unsafe { (ptr as *const f32).read_unaligned() };
                    let b = unsafe { (ptr.add(4) as *const f32).read_unaligned() };
                    if a.is_nan() || b.is_nan() {
                        return Ok(false);
                    }
                    Ok(max_val < a.min(b) || min_val > a.max(b))
                } else {
                    let v = unsafe { (ptr as *const f32).read_unaligned() };
                    if v.is_nan() {
                        return Ok(false);
                    }
                    Ok(match op {
                        FILTER_OP_LT => min_val >= v,
                        FILTER_OP_LE => min_val > v,
                        FILTER_OP_GT => max_val <= v,
                        FILTER_OP_GE => max_val < v,
                        _ => false,
                    })
                }
            }
            PhysicalType::Double => {
                Self::validate_filter_span(ptr, count, size_of::<f64>(), filter_desc.buf_end)?;
                let Some((min_val, max_val)) = stat_bounds::<f64>(min_bytes, max_bytes)
                    .filter(|(lo, hi)| !lo.is_nan() && !hi.is_nan() && lo <= hi)
                else {
                    return Ok(false);
                };
                if is_between {
                    let a = unsafe { (ptr as *const f64).read_unaligned() };
                    let b = unsafe { (ptr.add(8) as *const f64).read_unaligned() };
                    if a.is_nan() || b.is_nan() {
                        return Ok(false);
                    }
                    Ok(max_val < a.min(b) || min_val > a.max(b))
                } else {
                    let v = unsafe { (ptr as *const f64).read_unaligned() };
                    if v.is_nan() {
                        return Ok(false);
                    }
                    Ok(match op {
                        FILTER_OP_LT => min_val >= v,
                        FILTER_OP_LE => min_val > v,
                        FILTER_OP_GT => max_val <= v,
                        FILTER_OP_GE => max_val < v,
                        _ => false,
                    })
                }
            }
            PhysicalType::ByteArray => {
                let (min_b, max_b) = match (min_bytes, max_bytes) {
                    (Some(min_b), Some(max_b)) if min_b <= max_b => (min_b, max_b),
                    _ => return Ok(false),
                };
                let buf_end = filter_desc.buf_end as usize;
                let base = ptr as usize;
                let end = base.checked_add(size_of::<i32>());
                if end.is_none_or(|e| e > buf_end) {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "filter values buffer out of bounds"
                    ));
                }
                let len = unsafe { (ptr as *const i32).read_unaligned() };
                if len < 0 {
                    return Ok(false);
                }
                let len = len as usize;
                let end = base
                    .checked_add(size_of::<i32>())
                    .and_then(|v| v.checked_add(len));
                if end.is_none_or(|e| e > buf_end) {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "filter values buffer out of bounds"
                    ));
                }
                let bytes1 = unsafe { slice::from_raw_parts(ptr.add(size_of::<i32>()), len) };

                if is_between {
                    let ptr2 = unsafe { ptr.add(size_of::<i32>() + len) };
                    let base2 = ptr2 as usize;
                    let end = base2.checked_add(size_of::<i32>());
                    if end.is_none_or(|e| e > buf_end) {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "filter values buffer out of bounds"
                        ));
                    }
                    let len2 = unsafe { (ptr2 as *const i32).read_unaligned() };
                    if len2 < 0 {
                        return Ok(false);
                    }
                    let len2 = len2 as usize;
                    let end = base2
                        .checked_add(size_of::<i32>())
                        .and_then(|v| v.checked_add(len2));
                    if end.is_none_or(|e| e > buf_end) {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "filter values buffer out of bounds"
                        ));
                    }
                    let bytes2 = unsafe { slice::from_raw_parts(ptr2.add(size_of::<i32>()), len2) };

                    let (lo, hi) = if bytes1 > bytes2 {
                        (bytes2, bytes1)
                    } else {
                        (bytes1, bytes2)
                    };
                    Ok(max_b < lo || min_b > hi)
                } else {
                    Ok(match op {
                        FILTER_OP_LT => min_b >= bytes1,
                        FILTER_OP_LE => min_b > bytes1,
                        FILTER_OP_GT => max_b <= bytes1,
                        FILTER_OP_GE => max_b < bytes1,
                        _ => false,
                    })
                }
            }
            // Raw bytes do not establish SQL order or a common NULL encoding for LONG128 or
            // LONG256; UUID BETWEEN uses `uuid_outside_between_range` and decimals use
            // `decimal_value_outside_range`.
            _ => Ok(false),
        }
    }

    /// Reports whether a big-endian 16-byte `UUID` `BETWEEN` range excludes every value in a row
    /// group or page whose Parquet `FixedLenByteArray(16)` statistics are `min_bytes` / `max_bytes`
    /// (big-endian unsigned 128-bit order, matching `ParquetRowGroupFilter` and
    /// `MinMax::Unsigned128`).
    pub(crate) fn uuid_outside_between_range(
        physical_type: &PhysicalType,
        filter_desc: &ColumnFilterValues,
        min_bytes: Option<&[u8]>,
        max_bytes: Option<&[u8]>,
    ) -> ParquetResult<bool> {
        if *physical_type != PhysicalType::FixedLenByteArray(16) || filter_desc.count != 2 {
            return Ok(false);
        }
        let ptr = filter_desc.ptr as *const u8;
        Self::validate_filter_span(ptr, 2, 16, filter_desc.buf_end)?;
        let (min_b, max_b) = match (min_bytes, max_bytes) {
            (Some(min_b), Some(max_b))
                if min_b.len() == 16 && max_b.len() == 16 && min_b <= max_b =>
            {
                (min_b, max_b)
            }
            _ => return Ok(false),
        };
        // SAFETY: `validate_filter_span` verified 2 * 16 = 32 readable bytes at `ptr`.
        let a = unsafe { slice::from_raw_parts(ptr, 16) };
        let b = unsafe { slice::from_raw_parts(ptr.add(16), 16) };
        if is_fixed_len_null(a) || is_fixed_len_null(b) {
            return Ok(false);
        }
        let (lo, hi) = if a > b { (b, a) } else { (a, b) };
        Ok(max_b < lo || min_b > hi)
    }

    pub fn find_row_group_by_timestamp(
        &self,
        file_ptr: *const u8,
        file_size: u64,
        timestamp: i64,
        row_lo: usize,
        row_hi: usize,
        timestamp_column_index: u32,
    ) -> ParquetResult<u64> {
        if timestamp_column_index >= self.col_count {
            return Err(fmt_err!(
                InvalidLayout,
                "timestamp column index {} out of range [0,{})",
                timestamp_column_index,
                self.col_count
            ));
        }

        let ts = timestamp_column_index as usize;
        self.validate_timestamp_column(ts)?;

        let row_group_count = self.row_group_count;
        let mut row_count = 0usize;
        let mut sorting_key_validated = false;
        for (row_group_idx, row_group_meta) in self.metadata.row_groups.iter().enumerate() {
            let columns_meta = row_group_meta.columns();
            let column_metadata = &columns_meta[ts];
            let column_chunk = column_metadata.column_chunk();
            let column_chunk_meta = column_chunk.meta_data.as_ref().ok_or_else(|| {
                fmt_err!(
                    InvalidType,
                    "metadata not found for timestamp column, column index: {}",
                    ts
                )
            })?;

            let column_chunk_size = column_chunk_meta.num_values as usize;
            if column_chunk_size == 0 {
                continue;
            }
            if row_hi + 1 < row_count {
                break;
            }
            if row_lo < row_count + column_chunk_size {
                let min_value = match self.row_group_timestamp_stat::<false>(
                    row_group_idx,
                    ts,
                    Some(column_metadata),
                )? {
                    Some(val) => val,
                    None => {
                        if !sorting_key_validated {
                            self.validate_timestamp_sorting_key(ts)?;
                            sorting_key_validated = true;
                        }
                        self.decode_single_timestamp(file_ptr, file_size, row_group_idx, ts, 0, 1)?
                    }
                };

                // Our overall scan direction is Vect#BIN_SEARCH_SCAN_DOWN (increasing
                // scan direction) and we're iterating over row groups left-to-right,
                // so as soon as we find the matching timestamp, we're done.
                //
                // The returned value includes the row group index shifted by +1,
                // as well as a flag to tell the caller that the timestamp is at the
                // right boundary of a row group or in a gap between two row groups
                // and, thus, row group decoding is not needed.

                // The value is to the left of the row group.
                if timestamp < min_value {
                    // We don't need to decode the row group (odd value).
                    return Ok((2 * row_group_idx + 1) as u64);
                }

                let max_value = match self.row_group_timestamp_stat::<true>(
                    row_group_idx,
                    ts,
                    Some(column_metadata),
                )? {
                    Some(val) => val,
                    None => {
                        if !sorting_key_validated {
                            self.validate_timestamp_sorting_key(ts)?;
                            sorting_key_validated = true;
                        }
                        self.decode_single_timestamp(
                            file_ptr,
                            file_size,
                            row_group_idx,
                            ts,
                            column_chunk_size - 1,
                            column_chunk_size,
                        )?
                    }
                };

                if timestamp < max_value {
                    return Ok(2 * (row_group_idx + 1) as u64);
                }
            }
            row_count += column_chunk_size;
        }

        // The value is to the right of the last row group, no need to decode (odd value).
        Ok((2 * row_group_count + 1) as u64)
    }

    fn row_group_timestamp_stat<const IS_MAX: bool>(
        &self,
        row_group_index: usize,
        timestamp_column_index: usize,
        column_chunk_meta: Option<&parquet2::metadata::ColumnChunkMetaData>,
    ) -> ParquetResult<Option<i64>> {
        let owned;
        let chunk_meta = match column_chunk_meta {
            Some(m) => m,
            None => {
                let columns_meta = self.metadata.row_groups[row_group_index].columns();
                owned = &columns_meta[timestamp_column_index];
                owned
            }
        };
        let meta_data = match &chunk_meta.column_chunk().meta_data {
            Some(m) => m,
            None => return Ok(None),
        };
        let statistics = match &meta_data.statistics {
            Some(s) => s,
            None => return Ok(None),
        };
        let value = if IS_MAX {
            &statistics.max_value
        } else {
            &statistics.min_value
        };
        match value {
            Some(v) if v.len() == 8 => Ok(Some(i64::from_le_bytes(
                v[0..8].try_into().expect("unexpected vec length"),
            ))),
            Some(v) => Err(fmt_err!(
                InvalidLayout,
                "unexpected timestamp stat byte array size of {}",
                v.len()
            )),
            None => Ok(None),
        }
    }

    fn validate_timestamp_column(&self, ts: usize) -> ParquetResult<()> {
        let column_type = self.columns[ts].column_type.ok_or_else(|| {
            fmt_err!(
                InvalidType,
                "unknown timestamp column type, column index: {}",
                ts
            )
        })?;
        if column_type.tag() != ColumnTypeTag::Timestamp {
            return Err(fmt_err!(
                InvalidType,
                "expected timestamp column, but got {}, column index: {}",
                column_type,
                ts
            ));
        }
        Ok(())
    }

    fn validate_timestamp_sorting_key(&self, timestamp_column_index: usize) -> ParquetResult<()> {
        if let Some(ts_idx) = self.timestamp_index {
            if ts_idx.get() as usize == timestamp_column_index {
                return Ok(());
            }
        }

        Err(fmt_err!(
            InvalidLayout,
            "timestamp column {} is not an ascending sorting key, \
             cannot determine min/max without statistics",
            timestamp_column_index
        ))
    }

    fn decode_single_timestamp(
        &self,
        file_ptr: *const u8,
        file_size: u64,
        row_group_index: usize,
        timestamp_column_index: usize,
        row_lo: usize,
        row_hi: usize,
    ) -> ParquetResult<i64> {
        let mut ctx = DecodeContext::new(file_ptr, file_size);
        let mut bufs = ColumnChunkBuffers::new(self.allocator.clone());
        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };
        self.decode_column_chunk(
            &mut ctx,
            &mut bufs,
            row_group_index,
            row_lo,
            row_hi,
            timestamp_column_index,
            col_info,
            false,
            None,
        )?;
        let data = &bufs.data_vec;
        if data.len() < std::mem::size_of::<i64>() {
            return Err(fmt_err!(
                InvalidLayout,
                "decoded timestamp buffer too short: expected at least 8 bytes, got {}",
                data.len()
            ));
        }
        Ok(i64::from_le_bytes(data[..8].try_into().unwrap()))
    }

    /// Whether the timestamp statistics prove that each non-empty row group starts no earlier
    /// than the previous one ends. Missing statistics answer false rather than decode pages.
    pub fn are_row_groups_in_timestamp_order(
        &self,
        timestamp_column_index: u32,
    ) -> ParquetResult<bool> {
        if timestamp_column_index >= self.col_count {
            return Err(fmt_err!(
                InvalidLayout,
                "timestamp column index {} out of range [0,{})",
                timestamp_column_index,
                self.col_count
            ));
        }
        let ts = timestamp_column_index as usize;
        self.validate_timestamp_column(ts)?;

        let mut previous_row_group = None;
        for (rg, &row_group_size) in self.row_group_sizes.iter().enumerate() {
            if row_group_size == 0 {
                continue;
            }
            if let Some(previous) = previous_row_group {
                let previous_max = self.row_group_timestamp_stat::<true>(previous, ts, None)?;
                let min = self.row_group_timestamp_stat::<false>(rg, ts, None)?;
                match (previous_max, min) {
                    (Some(previous_max), Some(min)) if min >= previous_max => {}
                    _ => return Ok(false),
                }
            }
            previous_row_group = Some(rg);
        }
        Ok(true)
    }

    pub fn row_group_min_timestamp(
        &self,
        file_ptr: *const u8,
        file_size: u64,
        row_group_index: u32,
        timestamp_column_index: u32,
    ) -> ParquetResult<i64> {
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }
        if timestamp_column_index >= self.col_count {
            return Err(fmt_err!(
                InvalidLayout,
                "timestamp column index {} out of range [0,{})",
                timestamp_column_index,
                self.col_count
            ));
        }

        let rg = row_group_index as usize;
        let ts = timestamp_column_index as usize;
        self.validate_timestamp_column(ts)?;

        // Try statistics first
        if let Some(val) = self.row_group_timestamp_stat::<false>(rg, ts, None)? {
            return Ok(val);
        }

        self.validate_timestamp_sorting_key(ts)?;
        self.decode_single_timestamp(file_ptr, file_size, rg, ts, 0, 1)
    }

    pub fn row_group_max_timestamp(
        &self,
        file_ptr: *const u8,
        file_size: u64,
        row_group_index: u32,
        timestamp_column_index: u32,
    ) -> ParquetResult<i64> {
        if row_group_index >= self.row_group_count {
            return Err(fmt_err!(
                InvalidLayout,
                "row group index {} out of range [0,{})",
                row_group_index,
                self.row_group_count
            ));
        }
        if timestamp_column_index >= self.col_count {
            return Err(fmt_err!(
                InvalidLayout,
                "timestamp column index {} out of range [0,{})",
                timestamp_column_index,
                self.col_count
            ));
        }

        let rg = row_group_index as usize;
        let ts = timestamp_column_index as usize;
        self.validate_timestamp_column(ts)?;
        if let Some(val) = self.row_group_timestamp_stat::<true>(rg, ts, None)? {
            return Ok(val);
        }

        self.validate_timestamp_sorting_key(ts)?;
        let row_group_size = self.row_group_sizes[rg] as usize;
        if row_group_size == 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "row group {} has zero rows for timestamp column {}",
                row_group_index,
                timestamp_column_index
            ));
        }
        self.decode_single_timestamp(
            file_ptr,
            file_size,
            rg,
            ts,
            row_group_size - 1,
            row_group_size,
        )
    }
}

/// Check if a FixedLenByteArray value is the null sentinel (LE format).
/// Matches the write path null_value: `i64::MIN` LE bytes repeated.
/// Used for UUID and LONG128.
fn is_fixed_len_null(bytes: &[u8]) -> bool {
    if bytes.is_empty() || !bytes.len().is_multiple_of(8) {
        return false;
    }
    let le_null = i64::MIN.to_le_bytes();
    bytes.iter().enumerate().all(|(i, &b)| b == le_null[i % 8])
}

/// Check if a big-endian FixedLenByteArray value is the decimal null sentinel.
/// Decimal nulls are stored as the MIN value of the underlying integer type,
/// which in big-endian is [0x80, 0x00, ...].
fn is_fixed_len_null_be(bytes: &[u8]) -> bool {
    !bytes.is_empty() && bytes[0] == 0x80 && bytes[1..].iter().all(|&b| b == 0x00)
}

/// Width of the widest QuestDB decimal, DECIMAL256.
const DECIMAL_MAX_SIZE: usize = 32;

/// Writes the big-endian two's complement `src` into `dst`, sign-extending or truncating it to
/// `dst.len()` bytes. Returns false when the value does not fit `dst`.
pub(crate) fn resize_signed_be(src: &[u8], dst: &mut [u8]) -> bool {
    let fill = if src.first().is_some_and(|&b| (b as i8) < 0) {
        0xFF
    } else {
        0x00
    };
    if dst.len() >= src.len() {
        let pad = dst.len() - src.len();
        dst[..pad].fill(fill);
        dst[pad..].copy_from_slice(src);
        return true;
    }
    let cut = src.len() - dst.len();
    if src[..cut].iter().any(|&b| b != fill) || (src[cut] ^ fill) & 0x80 != 0 {
        return false;
    }
    dst.copy_from_slice(&src[cut..]);
    true
}

/// Decodes a pair of little-endian statistics of a fixed-width physical type, or `None` when either
/// is absent or has another width.
fn stat_bounds<T: NativeType>(min: Option<&[u8]>, max: Option<&[u8]>) -> Option<(T, T)> {
    Some((
        T::from_bytes(min?.try_into().ok()?),
        T::from_bytes(max?.try_into().ok()?),
    ))
}

/// Reports whether a decimal column's statistics prove every value lies strictly between
/// -10^precision and 10^precision.
fn decimal_bounds_within_precision(
    physical_type: &PhysicalType,
    min_bytes: Option<&[u8]>,
    max_bytes: Option<&[u8]>,
    column_type: ColumnType,
) -> bool {
    let precision = column_type.decimal_precision();
    // A column type comes from file contents. Past the precisions of its width, a value within the
    // precision can truncate to the width's sentinel.
    let Some((w0, w1, w2, w3)) = ColumnType::new_decimal(precision, 0)
        .filter(|t| t.tag() == column_type.tag())
        .and_then(|_| pow10_i256(precision as u32).ok())
    else {
        return false;
    };
    let mut min_buf = [0u8; 8];
    let mut max_buf = [0u8; 8];
    let Some((min, max)) = decimal_stats_be(
        physical_type,
        min_bytes,
        max_bytes,
        &mut min_buf,
        &mut max_buf,
    ) else {
        return false;
    };
    let mut upper = [0u8; DECIMAL_MAX_SIZE];
    upper[..8].copy_from_slice(&w0.to_be_bytes());
    upper[8..16].copy_from_slice(&w1.to_be_bytes());
    upper[16..24].copy_from_slice(&w2.to_be_bytes());
    upper[24..].copy_from_slice(&w3.to_be_bytes());
    let mut lower = upper.map(|b| !b);
    for b in lower.iter_mut().rev() {
        let (sum, carry) = b.overflowing_add(1);
        *b = sum;
        if !carry {
            break;
        }
    }
    compare_signed_be_varlen(min, &lower) == cmp::Ordering::Greater
        && compare_signed_be_varlen(max, &upper) == cmp::Ordering::Less
        && compare_signed_be_varlen(min, max) != cmp::Ordering::Greater
}

/// Returns a decimal column's statistics as ordered (`min <= max`) big-endian two's complement
/// integers, or `None` when either bound is missing, malformed, or inverted. INT32 and INT64
/// statistics are little-endian, so this reverses them into the caller's buffers;
/// FIXED_LEN_BYTE_ARRAY and BYTE_ARRAY statistics already are big-endian.
fn decimal_stats_be<'a>(
    physical_type: &PhysicalType,
    min_bytes: Option<&'a [u8]>,
    max_bytes: Option<&'a [u8]>,
    min_buf: &'a mut [u8; 8],
    max_buf: &'a mut [u8; 8],
) -> Option<(&'a [u8], &'a [u8])> {
    let (min, max) = (min_bytes?, max_bytes?);
    let (min_be, max_be) = match physical_type {
        PhysicalType::Int32 | PhysicalType::Int64 => {
            let size = if matches!(physical_type, PhysicalType::Int32) {
                size_of::<i32>()
            } else {
                size_of::<i64>()
            };
            if min.len() != size || max.len() != size {
                return None;
            }
            let min_be = &mut min_buf[..size];
            min_be.copy_from_slice(min);
            min_be.reverse();
            let max_be = &mut max_buf[..size];
            max_be.copy_from_slice(max);
            max_be.reverse();
            (&*min_be, &*max_be)
        }
        PhysicalType::FixedLenByteArray(size) => {
            if *size == 0 || min.len() != *size || max.len() != *size {
                return None;
            }
            (min, max)
        }
        PhysicalType::ByteArray => {
            if min.is_empty() || max.is_empty() {
                return None;
            }
            (min, max)
        }
        _ => return None,
    };
    (compare_signed_be_varlen(min_be, max_be) != cmp::Ordering::Greater).then_some((min_be, max_be))
}

/// Compare two big-endian signed integers of potentially different lengths.
fn compare_signed_be_varlen(a: &[u8], b: &[u8]) -> cmp::Ordering {
    let a_sign = (a.first().copied().unwrap_or(0) as i8).is_negative();
    let b_sign = (b.first().copied().unwrap_or(0) as i8).is_negative();

    if a_sign != b_sign {
        return if a_sign {
            cmp::Ordering::Less
        } else {
            cmp::Ordering::Greater
        };
    }

    // Compare with virtual sign-extension: the shorter operand is logically
    // prefixed with sign bytes (0xFF for negative, 0x00 for non-negative).
    let max_len = a.len().max(b.len());
    let a_pad = max_len - a.len();
    let b_pad = max_len - b.len();
    let a_fill: u8 = if a_sign { 0xFF } else { 0x00 };
    let b_fill: u8 = if b_sign { 0xFF } else { 0x00 };

    for i in 0..max_len {
        let a_byte = if i < a_pad { a_fill } else { a[i - a_pad] };
        let b_byte = if i < b_pad { b_fill } else { b[i - b_pad] };
        let ord = if i == 0 {
            (a_byte as i8).cmp(&(b_byte as i8))
        } else {
            a_byte.cmp(&b_byte)
        };
        if ord != cmp::Ordering::Equal {
            return ord;
        }
    }
    cmp::Ordering::Equal
}

/// Minimum file size (1 MiB) before per-worker `MADV_WILLNEED` prefetching activates on `mmap` scans.
#[cfg(any(target_os = "linux", test))]
pub(crate) const PREFETCH_MIN_FILE_BYTES: usize = 1024 * 1024;
/// Minimum compressed column-chunk size (16 KiB) worth a per-worker `MADV_WILLNEED` hint.
#[cfg(any(target_os = "linux", test))]
pub(crate) const PREFETCH_MIN_CHUNK_BYTES: usize = 16 * 1024;
/// Upper bound on bytes prefetched for the current row group in a single call.
#[cfg(any(target_os = "linux", test))]
pub(crate) const PREFETCH_MAX_CURRENT_RG_BYTES: usize = 64 * 1024 * 1024;
/// Upper bound on cumulative lookahead bytes across upcoming row groups in a single per-worker call.
#[cfg(any(target_os = "linux", test))]
pub(crate) const PREFETCH_MAX_LOOKAHEAD_BYTES: usize = 16 * 1024 * 1024;
/// Upper bound on bytes prefetched in one coordinated cross-worker `MADV_WILLNEED` call.
#[cfg(any(target_os = "linux", test))]
pub(crate) const PREFETCH_MAX_COORDINATED_BYTES: usize = 64 * 1024 * 1024;

#[cfg(any(target_os = "linux", test))]
#[inline]
pub(crate) fn hash_prefetch_columns(columns: &[(ParquetColumnIndex, ColumnType)]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325 ^ (columns.len() as u64);
    for &(col, _) in columns {
        hash ^= (col as u32) as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

#[cfg(target_os = "linux")]
#[inline]
pub(crate) fn prefetch_page_size() -> usize {
    static PAGE_SIZE: OnceLock<usize> = OnceLock::new();
    *PAGE_SIZE.get_or_init(|| {
        #[cfg(unix)]
        {
            // SAFETY: sysconf(_SC_PAGESIZE) is a standard POSIX query with no pointer arguments.
            let sz = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            if sz > 0 && (sz as usize).is_power_of_two() {
                return sz as usize;
            }
        }
        4096
    })
}

#[cfg(any(target_os = "linux", test))]
fn coalesce_sorted_ranges(ranges: &mut Vec<(usize, usize)>, from: usize) {
    if ranges.len().saturating_sub(from) <= 1 {
        return;
    }
    ranges[from..].sort_unstable_by_key(|&(start, end)| (start, end));
    let mut write = from;
    let mut cur = ranges[from];
    for read in (from + 1)..ranges.len() {
        let (next_start, next_end) = ranges[read];
        // Merge only overlapping or strictly page-adjacent ranges; never bridge gaps over
        // unprojected columns.
        if next_start <= cur.1 {
            cur.1 = cur.1.max(next_end);
        } else {
            ranges[write] = cur;
            write += 1;
            cur = (next_start, next_end);
        }
    }
    ranges[write] = cur;
    ranges.truncate(write + 1);
}

/// Appends page-aligned `[start, end)` byte ranges strictly inside `[0, file_len)` for the given
/// projected column chunks, coalescing overlapping/adjacent ranges and capping cumulative bytes at
/// `max_bytes`. Returns total bytes appended.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn collect_coalesced_prefetch_ranges(
    file_len: usize,
    page_size: usize,
    chunks: impl Iterator<Item = (u64, u64)>,
    max_bytes: usize,
    out: &mut Vec<(usize, usize)>,
) -> usize {
    collect_coalesced_prefetch_ranges_with_min(
        file_len,
        page_size,
        PREFETCH_MIN_FILE_BYTES,
        PREFETCH_MIN_CHUNK_BYTES,
        chunks,
        max_bytes,
        out,
    )
}

/// Parameterized variant of [`collect_coalesced_prefetch_ranges`] allowing callers (such as
/// coordinated cross-worker prefetch and filtered `MADV_RANDOM` reads) to include chunks smaller
/// than 16 KiB so small column chunks are coalesced and prefetched instead of taking synchronous
/// 4 KiB page faults.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn collect_coalesced_prefetch_ranges_with_min(
    file_len: usize,
    page_size: usize,
    min_file_bytes: usize,
    min_chunk_bytes: usize,
    chunks: impl Iterator<Item = (u64, u64)>,
    max_bytes: usize,
    out: &mut Vec<(usize, usize)>,
) -> usize {
    if file_len == 0
        || file_len < min_file_bytes
        || max_bytes == 0
        || page_size == 0
        || !page_size.is_power_of_two()
    {
        return 0;
    }
    let page_mask = !(page_size - 1);
    let start_len = out.len();
    for (chunk_start, chunk_len) in chunks {
        let Ok(offset) = usize::try_from(chunk_start) else {
            continue;
        };
        let Ok(len) = usize::try_from(chunk_len) else {
            continue;
        };
        if len == 0 || len < min_chunk_bytes {
            continue;
        }
        let Some(end_offset) = offset.checked_add(len) else {
            continue;
        };
        if end_offset > file_len {
            continue;
        }
        let aligned_start = offset & page_mask;
        let end = end_offset.min(file_len);
        if end <= aligned_start {
            continue;
        }
        out.push((aligned_start, end));
    }
    coalesce_sorted_ranges(out, start_len);
    let mut added = 0usize;
    let mut keep = start_len;
    for i in start_len..out.len() {
        let (s, e) = out[i];
        let span = e - s;
        let room = max_bytes.saturating_sub(added);
        if room == 0 {
            break;
        }
        if span <= room {
            out[keep] = (s, e);
            keep += 1;
            added += span;
        } else {
            out[keep] = (s, s + room);
            keep += 1;
            added += room;
            break;
        }
    }
    out.truncate(keep);
    added
}

/// Plans page-aligned `[start, end)` `MADV_WILLNEED` byte ranges for a filtered row-group read.
/// When a column exposes a validated `OffsetIndex`, plans ONLY the dictionary page (if any) and
/// the exact data pages intersecting `row_group_lo + rows_filter[i]` (or `[row_group_lo, row_group_hi)`
/// when `is_fill_nulls` is true) so untouched pages are never prefetched. Falls back to the full
/// column chunk when no `OffsetIndex` is available. Includes small chunks (`min_chunk_bytes = 1`)
/// because `MADV_RANDOM` turns every un-prefetched chunk into a synchronous 4 KiB page fault.
#[cfg(any(target_os = "linux", test))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_filtered_mmap_prefetch_ranges(
    file_len: usize,
    page_size: usize,
    columns: &[(ParquetColumnIndex, ColumnType)],
    row_group_lo: usize,
    row_group_hi: usize,
    is_fill_nulls: bool,
    rows_filter: &[i64],
    get_chunk: impl Fn(usize) -> Option<(u64, u64)>,
    get_offset_index: impl Fn(usize, u64, u64) -> Option<Arc<ValidatedOffsetIndex>>,
    raw_ranges: &mut Vec<(u64, u64)>,
    out: &mut Vec<(usize, usize)>,
) -> usize {
    out.clear();
    raw_ranges.clear();
    if file_len == 0
        || columns.is_empty()
        || row_group_lo >= row_group_hi
        || (!is_fill_nulls && rows_filter.is_empty())
    {
        return 0;
    }
    for &(col, _) in columns {
        let Ok(col_idx) = usize::try_from(col) else {
            continue;
        };
        let Some((chunk_start, chunk_len)) = get_chunk(col_idx) else {
            continue;
        };
        if chunk_len == 0 {
            continue;
        }
        if let Some(oi) = get_offset_index(col_idx, chunk_start, chunk_len) {
            if let Some(dict_range) = &oi.dict_range {
                let dict_len = dict_range.end.saturating_sub(dict_range.start) as u64;
                if dict_len > 0 {
                    if let Some(abs_start) = chunk_start.checked_add(dict_range.start as u64) {
                        raw_ranges.push((abs_start, dict_len));
                    }
                }
            }
            let pages = oi.pages.as_slice();
            let row_bound = row_group_hi.min(oi.rg_row_count);
            if !pages.is_empty() && row_group_lo < row_bound {
                if is_fill_nulls {
                    let first_page = pages.partition_point(|p| p.row_end() <= row_group_lo);
                    for p in &pages[first_page..] {
                        if p.first_row_index >= row_bound {
                            break;
                        }
                        if let Some(abs_start) = chunk_start.checked_add(p.rel_offset as u64) {
                            raw_ranges.push((abs_start, p.compressed_size as u64));
                        }
                    }
                } else {
                    let mut page_idx = 0usize;
                    let mut last_emitted = usize::MAX;
                    for &raw_row in rows_filter {
                        let Ok(rel_row) = usize::try_from(raw_row) else {
                            continue;
                        };
                        let Some(row) = row_group_lo.checked_add(rel_row) else {
                            continue;
                        };
                        if row >= row_bound {
                            continue;
                        }
                        if page_idx < pages.len() && row < pages[page_idx].first_row_index {
                            // Non-monotonic caller safety: binary-search from start.
                            page_idx = pages
                                .partition_point(|p| p.row_end() <= row)
                                .min(pages.len() - 1);
                        } else if page_idx < pages.len() && row >= pages[page_idx].row_end() {
                            // Advance monotonically via binary search over the remaining suffix.
                            let rel = pages[page_idx + 1..].partition_point(|p| p.row_end() <= row);
                            page_idx = (page_idx + 1 + rel).min(pages.len() - 1);
                        }
                        if page_idx < pages.len() {
                            let p = &pages[page_idx];
                            if row >= p.first_row_index
                                && row < p.row_end()
                                && page_idx != last_emitted
                            {
                                if let Some(abs_start) =
                                    chunk_start.checked_add(p.rel_offset as u64)
                                {
                                    raw_ranges.push((abs_start, p.compressed_size as u64));
                                }
                                last_emitted = page_idx;
                            }
                        }
                    }
                }
            }
        } else {
            raw_ranges.push((chunk_start, chunk_len));
        }
    }
    collect_coalesced_prefetch_ranges_with_min(
        file_len,
        page_size,
        1,
        1,
        raw_ranges.iter().copied(),
        PREFETCH_MAX_CURRENT_RG_BYTES,
        out,
    )
}

/// Plans and issues Linux `MADV_WILLNEED` prefetching for a filtered row-group read on an
/// `mmap`-backed file, using `OffsetIndex` page-level pruning when available.
#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn maybe_prefetch_filtered_row_group(
    ctx: &mut DecodeContext,
    file_data: &[u8],
    columns: &[(ParquetColumnIndex, ColumnType)],
    row_group_lo: usize,
    row_group_hi: usize,
    is_fill_nulls: bool,
    rows_filter: &[i64],
    get_chunk: impl Fn(usize) -> Option<(u64, u64)>,
    get_offset_index: impl Fn(usize, u64, u64) -> Option<Arc<ValidatedOffsetIndex>>,
) {
    if file_data.is_empty()
        || columns.is_empty()
        || row_group_lo >= row_group_hi
        || (!is_fill_nulls && rows_filter.is_empty())
    {
        return;
    }
    plan_filtered_mmap_prefetch_ranges(
        file_data.len(),
        prefetch_page_size(),
        columns,
        row_group_lo,
        row_group_hi,
        is_fill_nulls,
        rows_filter,
        get_chunk,
        get_offset_index,
        &mut ctx.prefetch_raw_ranges_scratch,
        &mut ctx.prefetch_ranges_scratch,
    );
    issue_madvise_willneed(file_data, &ctx.prefetch_ranges_scratch);
}

#[cfg(any(target_os = "linux", test))]
fn insert_coalesced_range(
    committed: &mut std::collections::BTreeMap<usize, usize>,
    start: usize,
    end: usize,
) {
    debug_assert!(start < end);
    let mut merged_start = start;
    let mut merged_end = end;
    if let Some((&prev_s, &prev_e)) = committed.range(..=start).next_back() {
        if prev_e >= start {
            merged_start = prev_s;
            merged_end = merged_end.max(prev_e);
        }
    }
    if let Some(next_e) = committed.remove(&merged_end) {
        merged_end = next_e;
    }
    committed.insert(merged_start, merged_end);
}

/// Plans coalesced `MADV_WILLNEED` byte ranges for a half-open row-group range `[rg_lo, rg_hi)`
/// across projected `columns`, including small column chunks (`min_chunk_bytes = 1`) and capping
/// total planned bytes at `max_bytes.min(PREFETCH_MAX_COORDINATED_BYTES)`. Iterates in descending
/// row-group order when `is_backward` is true so the active row group (`hi - 1`) is prioritized
/// first under tight caps.
#[cfg(any(target_os = "linux", test))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_mmap_prefetch_rg_range(
    file_len: usize,
    page_size: usize,
    rg_lo: usize,
    rg_hi: usize,
    row_group_count: usize,
    is_backward: bool,
    columns: &[(ParquetColumnIndex, ColumnType)],
    max_bytes: usize,
    get_rg_chunk: impl Fn(usize, usize) -> Option<(u64, u64)>,
    out: &mut Vec<(usize, usize)>,
) -> usize {
    out.clear();
    if file_len == 0
        || columns.is_empty()
        || row_group_count == 0
        || max_bytes == 0
        || page_size == 0
        || !page_size.is_power_of_two()
    {
        return 0;
    }
    let lo = rg_lo.min(row_group_count);
    let hi = rg_hi.min(row_group_count);
    if lo >= hi {
        return 0;
    }
    let cap = max_bytes.min(PREFETCH_MAX_COORDINATED_BYTES).min(file_len);
    let mut remaining = cap;
    let mut total_added = 0usize;
    let count = hi - lo;
    let page_mask = !(page_size - 1);
    let mut committed: std::collections::BTreeMap<usize, usize> = std::collections::BTreeMap::new();
    let mut rg_ranges: Vec<(usize, usize)> = Vec::with_capacity(columns.len());
    for step in 0..count {
        if remaining == 0 {
            break;
        }
        let rg = if is_backward {
            hi - 1 - step
        } else {
            lo + step
        };
        rg_ranges.clear();
        for &(col, _) in columns {
            let Ok(c) = usize::try_from(col) else {
                continue;
            };
            let Some((chunk_start, chunk_len)) = get_rg_chunk(rg, c) else {
                continue;
            };
            let Ok(offset) = usize::try_from(chunk_start) else {
                continue;
            };
            let Ok(len) = usize::try_from(chunk_len) else {
                continue;
            };
            if len == 0 {
                continue;
            }
            let Some(end_offset) = offset.checked_add(len) else {
                continue;
            };
            if end_offset > file_len {
                continue;
            }
            let aligned_start = offset & page_mask;
            let end = end_offset.min(file_len);
            if end > aligned_start {
                rg_ranges.push((aligned_start, end));
            }
        }
        coalesce_sorted_ranges(&mut rg_ranges, 0);
        for &(s, e) in &rg_ranges {
            if remaining == 0 {
                break;
            }
            let mut cur = s;
            if let Some((_, &prev_e)) = committed.range(..=s).next_back() {
                if prev_e > cur {
                    cur = prev_e;
                }
            }
            while cur < e && remaining > 0 {
                let next_overlap = committed.range(cur..e).next().map(|(&ks, &ke)| (ks, ke));
                match next_overlap {
                    Some((ks, ke)) if ks == cur => {
                        cur = ke;
                    }
                    Some((ks, ke)) => {
                        let gap = ks - cur;
                        let take = gap.min(remaining);
                        insert_coalesced_range(&mut committed, cur, cur + take);
                        total_added += take;
                        remaining -= take;
                        if take == gap {
                            cur = ke;
                        } else {
                            break;
                        }
                    }
                    None => {
                        let gap = e - cur;
                        let take = gap.min(remaining);
                        insert_coalesced_range(&mut committed, cur, cur + take);
                        total_added += take;
                        remaining -= take;
                        break;
                    }
                }
            }
        }
    }
    out.extend(committed);
    total_added
}

/// Plans and issues coalesced `MADV_WILLNEED` prefetching (on Linux) for a coordinated row-group
/// range `[rg_lo, rg_hi)`, returning total planned bytes. Short-circuits immediately on non-Linux
/// targets where `MADV_WILLNEED` is not issued.
#[allow(clippy::too_many_arguments)]
pub(crate) fn prefetch_mmap_rg_range(
    file_data: &[u8],
    rg_lo: usize,
    rg_hi: usize,
    row_group_count: usize,
    is_backward: bool,
    columns: &[(ParquetColumnIndex, ColumnType)],
    max_bytes: usize,
    get_rg_chunk: impl Fn(usize, usize) -> Option<(u64, u64)>,
) -> usize {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (
            file_data,
            rg_lo,
            rg_hi,
            row_group_count,
            is_backward,
            columns,
            max_bytes,
            get_rg_chunk,
        );
        0
    }
    #[cfg(target_os = "linux")]
    {
        let lo = rg_lo.min(row_group_count);
        let hi = rg_hi.min(row_group_count);
        if lo >= hi || file_data.is_empty() || columns.is_empty() || max_bytes == 0 {
            return 0;
        }
        let init_cap = columns.len().saturating_mul(hi - lo).min(4096);
        let mut ranges = Vec::with_capacity(init_cap);
        let planned = plan_mmap_prefetch_rg_range(
            file_data.len(),
            prefetch_page_size(),
            lo,
            hi,
            row_group_count,
            is_backward,
            columns,
            max_bytes,
            get_rg_chunk,
            &mut ranges,
        );
        issue_madvise_willneed(file_data, &ranges);
        planned
    }
}

/// Plans and issues Linux `MADV_WILLNEED` prefetching for the given row group if the file
/// size and `DecodeContext` deduplication checks pass.
#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn maybe_prefetch_row_groups(
    ctx: &mut DecodeContext,
    file_data: &[u8],
    row_group_index: usize,
    row_group_count: usize,
    lookahead_rgs: u8,
    is_descending: bool,
    columns: &[(ParquetColumnIndex, ColumnType)],
    get_rg_chunk: impl Fn(usize, usize) -> Option<(u64, u64)>,
) {
    if lookahead_rgs == DecodeContext::PREFETCH_SUPPRESSED {
        return;
    }
    let file_len = file_data.len();
    if file_len < PREFETCH_MIN_FILE_BYTES || columns.is_empty() {
        return;
    }
    let cols_hash = hash_prefetch_columns(columns);
    let file_ptr = file_data.as_ptr() as usize;
    if ctx.should_prefetch(file_ptr, file_len as u64, row_group_index as u32, cols_hash) {
        plan_mmap_prefetch_ranges(
            file_len,
            prefetch_page_size(),
            row_group_index,
            row_group_count,
            lookahead_rgs,
            is_descending,
            columns,
            get_rg_chunk,
            &mut ctx.prefetch_ranges_scratch,
        );
        subtract_sorted_ranges(
            &ctx.prefetch_ranges_scratch,
            &ctx.prefetch_prev_ranges,
            &mut ctx.prefetch_delta_scratch,
        );
        issue_madvise_willneed(file_data, &ctx.prefetch_delta_scratch);
        std::mem::swap(
            &mut ctx.prefetch_prev_ranges,
            &mut ctx.prefetch_ranges_scratch,
        );
    }
}

/// Plans bounded `MADV_WILLNEED` byte ranges for `row_group_index` plus up to `lookahead_rgs`
/// upcoming row groups in scan direction (`is_descending`), touching ONLY `columns` and clamping
/// strictly inside `[0, file_len)`.
#[cfg(any(target_os = "linux", test))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_mmap_prefetch_ranges(
    file_len: usize,
    page_size: usize,
    row_group_index: usize,
    row_group_count: usize,
    lookahead_rgs: u8,
    is_descending: bool,
    columns: &[(ParquetColumnIndex, ColumnType)],
    get_rg_chunk: impl Fn(usize, usize) -> Option<(u64, u64)>,
    out: &mut Vec<(usize, usize)>,
) {
    out.clear();
    if file_len < PREFETCH_MIN_FILE_BYTES
        || columns.is_empty()
        || row_group_index >= row_group_count
    {
        return;
    }
    collect_coalesced_prefetch_ranges(
        file_len,
        page_size,
        columns.iter().filter_map(|&(col, _)| {
            usize::try_from(col)
                .ok()
                .and_then(|c| get_rg_chunk(row_group_index, c))
        }),
        PREFETCH_MAX_CURRENT_RG_BYTES,
        out,
    );
    if lookahead_rgs > 0 && row_group_count > 1 {
        let mut remaining = PREFETCH_MAX_LOOKAHEAD_BYTES;
        for step in 1..=(lookahead_rgs as usize) {
            if remaining == 0 {
                break;
            }
            let next_rg = if is_descending {
                row_group_index.checked_sub(step)
            } else {
                row_group_index
                    .checked_add(step)
                    .filter(|&rg| rg < row_group_count)
            };
            let Some(next_rg) = next_rg else {
                break;
            };
            let added = collect_coalesced_prefetch_ranges(
                file_len,
                page_size,
                columns.iter().filter_map(|&(col, _)| {
                    usize::try_from(col)
                        .ok()
                        .and_then(|c| get_rg_chunk(next_rg, c))
                }),
                remaining,
                out,
            );
            remaining = remaining.saturating_sub(added);
        }
    }
    coalesce_sorted_ranges(out, 0);
}

/// Computes the set difference `planned \ prev` for two sorted, disjoint, half-open `[start, end)`
/// byte-range lists into `out`, avoiding redundant `MADV_WILLNEED` syscalls on overlapping
/// consecutive row-group lookahead windows.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn subtract_sorted_ranges(
    planned: &[(usize, usize)],
    prev: &[(usize, usize)],
    out: &mut Vec<(usize, usize)>,
) {
    out.clear();
    if prev.is_empty() {
        out.extend_from_slice(planned);
        return;
    }
    let mut j = 0usize;
    for &(mut start, end) in planned {
        while j < prev.len() && prev[j].1 <= start {
            j += 1;
        }
        let mut k = j;
        while k < prev.len() && prev[k].0 < end {
            let (ps, pe) = prev[k];
            if ps > start {
                out.push((start, ps));
            }
            if pe >= end {
                start = end;
                break;
            }
            start = pe;
            k += 1;
        }
        if start < end {
            out.push((start, end));
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn issue_madvise_willneed(file_data: &[u8], ranges: &[(usize, usize)]) {
    if ranges.is_empty() || file_data.is_empty() {
        return;
    }
    let page_mask = !(prefetch_page_size() - 1);
    let file_start = file_data.as_ptr() as usize;
    let file_end = file_start.saturating_add(file_data.len());
    for &(start, end) in ranges {
        if start >= end || end > file_data.len() {
            continue;
        }
        let aligned_start = ((file_start + start) & page_mask).max(file_start);
        let chunk_end = (file_start + end).min(file_end);
        if chunk_end <= aligned_start {
            continue;
        }
        // SAFETY: [aligned_start, chunk_end) lies inside the live `file_data` mapping and
        // `aligned_start` is page-aligned (or equals `file_start`). MADV_WILLNEED is an
        // advisory read-ahead hint whose return value does not affect memory safety.
        unsafe {
            libc::madvise(
                aligned_start as *mut libc::c_void,
                chunk_end - aligned_start,
                libc::MADV_WILLNEED,
            );
        }
    }
}

#[cfg(all(not(target_os = "linux"), test))]
#[inline(always)]
#[allow(dead_code)]
pub(crate) fn issue_madvise_willneed(_file_data: &[u8], _ranges: &[(usize, usize)]) {}

#[cfg(test)]
mod multi_dict_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use parquet2::compression::Compression;
    use parquet2::compression::CompressionOptions;
    use parquet2::metadata::Descriptor;
    use parquet2::page::{DataPageHeader, DataPageHeaderV1, DataPageHeaderV2};
    use parquet2::schema::types::PrimitiveType;

    fn make_snappy_data(compressed: &[u8], uncompressed_size: usize) -> SlicedDataPage<'_> {
        SlicedDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: 1,
                encoding: Encoding::Plain.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            buffer: compressed,
            compression: Compression::Snappy,
            uncompressed_size,
            descriptor: Descriptor {
                primitive_type: PrimitiveType::from_physical(
                    "c".to_string(),
                    PhysicalType::ByteArray,
                ),
                max_def_level: 0,
                max_rep_level: 0,
            },
        }
    }

    fn make_uncompressed_dict(buf: &[u8], num_values: usize) -> SlicedDictPage<'_> {
        SlicedDictPage {
            buffer: buf,
            compression: Compression::Uncompressed,
            uncompressed_size: buf.len(),
            num_values,
            is_sorted: false,
        }
    }

    fn make_snappy_dict(
        compressed: &[u8],
        uncompressed_size: usize,
        num_values: usize,
    ) -> SlicedDictPage<'_> {
        SlicedDictPage {
            buffer: compressed,
            compression: Compression::Snappy,
            uncompressed_size,
            num_values,
            is_sorted: false,
        }
    }

    fn snappy_compress(input: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        parquet2::compression::compress(
            parquet2::compression::CompressionOptions::Snappy,
            input,
            &mut out,
        )
        .unwrap();
        out
    }

    /// Verifies that consecutive dict-page decompressions through `decompress_varchar_slice_dict`
    /// produce buffers that do not alias each other. Aux entries decoded against the first dict
    /// must remain valid (point at the original bytes) after the second dict is decompressed.
    ///
    /// This is the core invariant the multi-dict-page-per-column-chunk reader path depends on.
    #[test]
    fn multiple_compressed_dict_pages_use_disjoint_buffers() {
        // Use distinct payloads so we can detect any cross-buffer corruption.
        let dict1_raw: Vec<u8> = (b'a'..=b'p').collect();
        let dict2_raw: Vec<u8> = (b'A'..=b'P').collect();

        let dict1_compressed = snappy_compress(&dict1_raw);
        let dict2_compressed = snappy_compress(&dict2_raw);

        let mut persistent: Vec<Vec<u8>> = Vec::new();
        let mut pool = PageBufferPool::default();
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1024);
        let mut owner = ColumnChunkBuffers::new(tas.allocator());

        let dict1_page = make_snappy_dict(&dict1_compressed, dict1_raw.len(), 4);
        let page1 = decompress_varchar_slice_dict(
            dict1_page,
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        )
        .unwrap();
        let page1_ptr = page1.buffer.as_ptr();
        let page1_len = page1.buffer.len();
        // Capture the bytes via raw pointer so the borrow is released for the next call.
        // SAFETY: persistent owns the buffer; we only read from it.
        let page1_view: &[u8] = unsafe { std::slice::from_raw_parts(page1_ptr, page1_len) };
        assert_eq!(page1_view, dict1_raw.as_slice());
        let _ = page1;

        let dict2_page = make_snappy_dict(&dict2_compressed, dict2_raw.len(), 4);
        let page2 = decompress_varchar_slice_dict(
            dict2_page,
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        )
        .unwrap();
        assert_eq!(page2.buffer, dict2_raw.as_slice());
        // dict1 must still be intact after dict2 was decompressed.
        assert_eq!(page1_view, dict1_raw.as_slice());
        // The two buffers must live at different addresses.
        assert_ne!(page1_view.as_ptr(), page2.buffer.as_ptr());
        let _ = page2;
        // Both buffers must end up persisted.
        assert_eq!(persistent.len(), 2);
        assert_eq!(
            tas.tracker_used(),
            dict1_raw.len() + dict2_raw.len(),
            "retained pages must be charged before publication"
        );

        // Publishing the already-reserved pages must not charge them a second
        // time, and reset must release the exact retained amount.
        owner.page_buffers.append(&mut persistent);
        owner.refresh_ptrs().unwrap();
        assert_eq!(tas.tracker_used(), dict1_raw.len() + dict2_raw.len());
        owner.reset();
        assert_eq!(tas.tracker_used(), 0);
    }

    /// post_convert must reject pairs that are not handled by an explicit
    /// conversion arm and are not recognised no-ops. The two upstream gates
    /// (SQL ALTER's columnConversionSupport matrix and plan_decode_conversion)
    /// already prevent these pairs from reaching post_convert today; the
    /// explicit catch-all guarantees a loud failure if either gate loosens
    /// in the future.
    #[test]
    fn post_convert_rejects_unsupported_pairs() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet::tests::ColumnTypeTagExt;
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Pairs that have never been wired up in either gate: their entry to
        // post_convert would represent a real bug.
        let unsupported = [
            (ColumnTypeTag::Boolean, ColumnTypeTag::Char),
            (ColumnTypeTag::Char, ColumnTypeTag::Byte),
            (ColumnTypeTag::Char, ColumnTypeTag::Short),
            (ColumnTypeTag::Char, ColumnTypeTag::Int),
            (ColumnTypeTag::Char, ColumnTypeTag::Long),
            (ColumnTypeTag::Char, ColumnTypeTag::Float),
            (ColumnTypeTag::Char, ColumnTypeTag::Double),
        ];
        for (src, dst) in unsupported {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let err = post_convert(src.into_type(), dst.into_type(), &mut bufs).unwrap_err();
            let msg = err.to_string();
            assert!(
                msg.contains("post_convert: unsupported conversion"),
                "unexpected error for {src:?} -> {dst:?}: {msg}"
            );
        }
    }

    /// Same-physical and identity pairs reach post_convert legitimately when
    /// plan_decode_conversion chose DecodeAs::Target. Each must be accepted
    /// without an error.
    #[test]
    fn post_convert_accepts_known_no_op_pairs() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet::tests::ColumnTypeTagExt;
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let no_ops = [
            (ColumnTypeTag::Byte, ColumnTypeTag::Short),
            (ColumnTypeTag::Short, ColumnTypeTag::Int),
            (ColumnTypeTag::Int, ColumnTypeTag::Byte),
            (ColumnTypeTag::Long, ColumnTypeTag::Date),
            (ColumnTypeTag::Date, ColumnTypeTag::Long),
            (ColumnTypeTag::Long, ColumnTypeTag::Timestamp),
            (ColumnTypeTag::Timestamp, ColumnTypeTag::Long),
            // Flipped to DecodeAs::Target: decoded straight to the target, no-op here
            // (Byte/Short -> Long/Timestamp only stamp a column top, and there is none).
            (ColumnTypeTag::Byte, ColumnTypeTag::Long),
            (ColumnTypeTag::Short, ColumnTypeTag::Timestamp),
            (ColumnTypeTag::Float, ColumnTypeTag::Int),
            (ColumnTypeTag::Float, ColumnTypeTag::Long),
            (ColumnTypeTag::Double, ColumnTypeTag::Short),
            (ColumnTypeTag::Double, ColumnTypeTag::Timestamp),
            (ColumnTypeTag::String, ColumnTypeTag::Varchar),
            (ColumnTypeTag::Varchar, ColumnTypeTag::String),
            (ColumnTypeTag::Symbol, ColumnTypeTag::Varchar),
            (ColumnTypeTag::Int, ColumnTypeTag::Int),
            (ColumnTypeTag::Boolean, ColumnTypeTag::Boolean),
        ];
        for (src, dst) in no_ops {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            post_convert(src.into_type(), dst.into_type(), &mut bufs)
                .unwrap_or_else(|e| panic!("expected no-op for {src:?} -> {dst:?}, got {e}"));
        }
    }

    /// The footer decoder records the column-top rows of a chunk from its definition levels only
    /// for a decode of a type without a NULL sentinel at its own width, of a chunk with definition
    /// levels, for a type with a NULL: the decodes post_convert, or Java for STRING and VARCHAR,
    /// stamps that NULL over the rows of.
    #[test]
    fn footer_records_top_rows_for_a_type_with_a_null_only() {
        use crate::parquet::tests::ColumnTypeTagExt;
        let descriptor = |physical_type: PhysicalType, max_def_level: i16| Descriptor {
            primitive_type: PrimitiveType::from_physical("v".to_string(), physical_type),
            max_def_level,
            max_rep_level: 0,
        };
        let int32 = descriptor(PhysicalType::Int32, 1);
        let boolean = descriptor(PhysicalType::Boolean, 1);
        use ColumnTypeTag::*;
        for (src, physical, decode, to, expected) in [
            // at the width of the source, for a type with a NULL
            (Byte, &int32, Byte, Date, true),
            (Byte, &int32, Byte, Float, true),
            (Short, &int32, Short, Double, true),
            (Short, &int32, Short, Decimal64, true),
            (Byte, &int32, Byte, Varchar, true),
            (Short, &int32, Short, String, true),
            (Char, &int32, Char, Varchar, true),
            (Char, &int32, Char, String, true),
            (Boolean, &boolean, Boolean, Int, true),
            (Boolean, &boolean, Boolean, Timestamp, true),
            (Boolean, &boolean, Boolean, Varchar, true),
            // for a type without a NULL: the leading column top of the file metadata
            (Byte, &int32, Byte, Byte, false),
            (Byte, &int32, Byte, Boolean, false),
            (Short, &int32, Short, Byte, false),
            (Char, &int32, Char, Char, false),
            (Boolean, &boolean, Boolean, Boolean, false),
            (Boolean, &boolean, Boolean, Short, false),
            // straight to the target, which reads the definition levels into its NULL itself
            (Byte, &int32, Int, Int, false),
            (Short, &int32, Timestamp, Timestamp, false),
            // a source with a NULL decodes it from the definition levels
            (Int, &int32, Int, Long, false),
            (Int, &int32, Int, Varchar, false),
        ] {
            assert_eq!(
                footer_records_top_rows(
                    src.into_type(),
                    decode.into_type(),
                    to.into_type(),
                    physical
                ),
                expected,
                "{src:?} as {decode:?} -> {to:?}"
            );
        }
        // a Required chunk of QuestDB 9.4.x and older has no definition levels to read them from
        assert!(!footer_records_top_rows(
            Byte.into_type(),
            Byte.into_type(),
            Date.into_type(),
            &descriptor(PhysicalType::Int32, 0),
        ));
        assert!(!footer_records_top_rows(
            Boolean.into_type(),
            Boolean.into_type(),
            Double.into_type(),
            &descriptor(PhysicalType::Boolean, 0),
        ));
    }

    /// BYTE/SHORT -> INT/LONG/TIMESTAMP decode straight to the target width
    /// (DecodeAs::Target). A legacy Required chunk has no def levels, so its column-top rows
    /// decode as the stored 0, and the decode takes its leading top rows from the file
    /// metadata: post_convert must stamp the target NULL over them, as native ALTER keeps the
    /// column top NULL, and leave every row after the top as it is, a real 0 included. A chunk
    /// with def levels decoded the target NULL into its def-level-0 rows wherever they sit, so
    /// the decode takes no top rows for it and post_convert leaves it as decoded: the rows a
    /// count of NULLs covers can hold stored values, 0 included.
    #[test]
    fn post_convert_stamps_byte_short_top_for_sentinel_targets() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet::tests::ColumnTypeTagExt;
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let make = |bytes: &[u8], leading_nulls: usize| -> ColumnChunkBuffers {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            bufs.data_vec.extend_from_slice(bytes).unwrap();
            bufs.add_top_rows(0, leading_nulls).unwrap();
            bufs
        };

        // rows a Required chunk decodes: its top rows hold the stored 0
        let stored_i32 = [0i32, 0, 0, 5, 0];
        let stored_i32_bytes: Vec<u8> = stored_i32.iter().flat_map(|v| v.to_ne_bytes()).collect();
        // rows a chunk with def levels decodes: 5, 0 and 7 of one folder, then the 2 rows of
        // the next folder's top, which the decode read as NULL
        let decoded_i32 = [5i32, 0, 7, nulls::INT, nulls::INT];
        let decoded_i32_bytes: Vec<u8> = decoded_i32.iter().flat_map(|v| v.to_ne_bytes()).collect();
        let read_i32 = |bufs: &ColumnChunkBuffers| -> Vec<i32> {
            assert_eq!(bufs.data_size, bufs.data_vec.len());
            assert_eq!(bufs.data_ptr, bufs.data_vec.as_ptr() as *mut u8);
            bufs.data_vec
                .as_slice()
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_ne_bytes(*c))
                .collect()
        };
        let int = ColumnTypeTag::Int.into_type();
        for src in [ColumnTypeTag::Byte, ColumnTypeTag::Short] {
            let src_type = src.into_type();
            // the decode takes the file column top for a chunk without def levels only
            assert!(takes_file_column_top(src_type, int, false), "{src:?}");
            assert!(!takes_file_column_top(src_type, int, true), "{src:?}");
            for (leading_nulls, expected) in [
                (3usize, vec![nulls::INT, nulls::INT, nulls::INT, 5, 0]),
                (0, stored_i32.to_vec()),
                (7, vec![nulls::INT; 5]),
            ] {
                let mut bufs = make(&stored_i32_bytes, leading_nulls);
                post_convert(src_type, int, &mut bufs).unwrap();
                assert_eq!(
                    read_i32(&bufs),
                    expected,
                    "{src:?} -> Int, leading_nulls {leading_nulls}"
                );
            }
            let mut bufs = make(&decoded_i32_bytes, 0);
            post_convert(src_type, int, &mut bufs).unwrap();
            assert_eq!(
                read_i32(&bufs),
                decoded_i32.to_vec(),
                "{src:?} -> Int with def levels"
            );
        }

        let stored_i64 = [0i64, 0, 0, 5, 0];
        let stored_i64_bytes: Vec<u8> = stored_i64.iter().flat_map(|v| v.to_ne_bytes()).collect();
        // a composite layout: a merged row with 5 between the top rows of the base folder
        let decoded_i64 = [nulls::LONG, 5i64, nulls::LONG, nulls::LONG, 0];
        let decoded_i64_bytes: Vec<u8> = decoded_i64.iter().flat_map(|v| v.to_ne_bytes()).collect();
        let read_i64 = |bufs: &ColumnChunkBuffers| -> Vec<i64> {
            assert_eq!(bufs.data_size, bufs.data_vec.len());
            bufs.data_vec
                .as_slice()
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_ne_bytes(*c))
                .collect()
        };
        let ts_ns = ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG);
        for src in [ColumnTypeTag::Byte, ColumnTypeTag::Short] {
            let src_type = src.into_type();
            for dst in [
                ColumnTypeTag::Long.into_type(),
                ColumnTypeTag::Timestamp.into_type(),
                ts_ns,
            ] {
                assert!(
                    takes_file_column_top(src_type, dst, false),
                    "{src:?} -> {dst}"
                );
                assert!(
                    !takes_file_column_top(src_type, dst, true),
                    "{src:?} -> {dst}"
                );
                for (leading_nulls, expected) in [
                    (3usize, vec![nulls::LONG, nulls::LONG, nulls::LONG, 5, 0]),
                    (0, stored_i64.to_vec()),
                    (7, vec![nulls::LONG; 5]),
                ] {
                    let mut bufs = make(&stored_i64_bytes, leading_nulls);
                    post_convert(src_type, dst, &mut bufs).unwrap();
                    assert_eq!(
                        read_i64(&bufs),
                        expected,
                        "{src:?} -> {dst}, leading_nulls {leading_nulls}"
                    );
                }
                let mut bufs = make(&decoded_i64_bytes, 0);
                post_convert(src_type, dst, &mut bufs).unwrap();
                assert_eq!(
                    read_i64(&bufs),
                    decoded_i64.to_vec(),
                    "{src:?} -> {dst} with def levels"
                );
            }
        }

        // Byte <-> Short has no target sentinel: native ALTER reads the column top
        // as 0, so post_convert leaves it alone.
        let stored_i16_bytes: Vec<u8> = [0i16, 0, 5].iter().flat_map(|v| v.to_ne_bytes()).collect();
        let stored_i8_bytes = [0u8, 0, 5];
        let mut bufs = make(&stored_i16_bytes, 2);
        post_convert(
            ColumnTypeTag::Byte.into_type(),
            ColumnTypeTag::Short.into_type(),
            &mut bufs,
        )
        .unwrap();
        assert_eq!(bufs.data_vec.as_slice(), stored_i16_bytes.as_slice());
        let mut bufs = make(&stored_i8_bytes, 2);
        post_convert(
            ColumnTypeTag::Short.into_type(),
            ColumnTypeTag::Byte.into_type(),
            &mut bufs,
        )
        .unwrap();
        assert_eq!(bufs.data_vec.as_slice(), stored_i8_bytes.as_slice());
    }

    /// The column-top rows of a buffer need not be one leading block: a run of row groups
    /// decoded into one buffer holds the column top of each group from that group's first
    /// row, and a split or composite day holds the top of each folder after the values of the
    /// folder before it. post_convert stamps the target NULL over the rows of each run,
    /// clamped to the buffer, and leaves the other rows as they are, a real 0 included.
    /// Expected values: the source value widened to the target, NULL in the runs.
    #[test]
    fn post_convert_stamps_each_top_row_run() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet::tests::ColumnTypeTagExt;
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let make = |bytes: &[u8], top_rows: &[[u64; 2]]| -> ColumnChunkBuffers {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            bufs.data_vec.extend_from_slice(bytes).unwrap();
            for &[lo, hi] in top_rows {
                bufs.add_top_rows(lo as usize, hi as usize).unwrap();
            }
            bufs
        };
        // rows 0..6 hold 0, 0, 5, 0, -3, 7; None marks a row the runs cover
        let stored = [0i64, 0, 5, 0, -3, 7];
        type Case<'a> = (&'a [[u64; 2]], [Option<i64>; 6]);
        let cases: [Case; 5] = [
            (
                &[[1, 2], [3, 5]],
                [Some(0), None, Some(5), None, None, Some(7)],
            ),
            // past the end of the buffer: clamped
            (
                &[[4, 100]],
                [Some(0), Some(0), Some(5), Some(0), None, None],
            ),
            (
                &[[10, 12]],
                [Some(0), Some(0), Some(5), Some(0), Some(-3), Some(7)],
            ),
            (&[], [Some(0), Some(0), Some(5), Some(0), Some(-3), Some(7)]),
            (
                &[[0, 2], [5, 6]],
                [None, None, Some(5), Some(0), Some(-3), None],
            ),
        ];
        let rows_of = |bufs: &ColumnChunkBuffers, size: usize| -> Vec<Vec<u8>> {
            assert_eq!(bufs.data_size, bufs.data_vec.len());
            bufs.data_vec
                .as_slice()
                .chunks_exact(size)
                .map(|c| c.to_vec())
                .collect()
        };
        type Encode = fn(Option<i64>) -> Vec<u8>;
        let int: Encode = |v| v.map_or(nulls::INT, |v| v as i32).to_le_bytes().to_vec();
        let long: Encode = |v| v.unwrap_or(nulls::LONG).to_le_bytes().to_vec();
        let float: Encode = |v| v.map_or(f32::NAN, |v| v as f32).to_le_bytes().to_vec();
        let double: Encode = |v| v.map_or(f64::NAN, |v| v as f64).to_le_bytes().to_vec();
        let byte_bytes: Vec<u8> = stored.iter().map(|&v| v as i8 as u8).collect();
        let short_bytes: Vec<u8> = stored
            .iter()
            .flat_map(|&v| (v as i16).to_le_bytes())
            .collect();
        let int_bytes: Vec<u8> = stored
            .iter()
            .flat_map(|&v| (v as i32).to_le_bytes())
            .collect();
        let long_bytes: Vec<u8> = stored.iter().flat_map(|&v| v.to_le_bytes()).collect();
        // (source, decoded source bytes, target, target width, encoding of the expected row)
        let conversions: [(ColumnTypeTag, &[u8], ColumnTypeTag, usize, Encode); 13] = [
            // decoded at the target width, the runs of a legacy Required chunk
            (ColumnTypeTag::Byte, &int_bytes, ColumnTypeTag::Int, 4, int),
            (ColumnTypeTag::Short, &int_bytes, ColumnTypeTag::Int, 4, int),
            (
                ColumnTypeTag::Byte,
                &long_bytes,
                ColumnTypeTag::Long,
                8,
                long,
            ),
            (
                ColumnTypeTag::Short,
                &long_bytes,
                ColumnTypeTag::Timestamp,
                8,
                long,
            ),
            // decoded at the source width and widened
            (
                ColumnTypeTag::Byte,
                &byte_bytes,
                ColumnTypeTag::Date,
                8,
                long,
            ),
            (
                ColumnTypeTag::Short,
                &short_bytes,
                ColumnTypeTag::Date,
                8,
                long,
            ),
            (
                ColumnTypeTag::Byte,
                &byte_bytes,
                ColumnTypeTag::Float,
                4,
                float,
            ),
            (
                ColumnTypeTag::Short,
                &short_bytes,
                ColumnTypeTag::Float,
                4,
                float,
            ),
            (
                ColumnTypeTag::Byte,
                &byte_bytes,
                ColumnTypeTag::Double,
                8,
                double,
            ),
            (
                ColumnTypeTag::Short,
                &short_bytes,
                ColumnTypeTag::Double,
                8,
                double,
            ),
            // a source with a NULL sentinel: the runs do not apply
            (ColumnTypeTag::Int, &int_bytes, ColumnTypeTag::Long, 8, long),
            // no NULL in the target: nothing stamps
            (
                ColumnTypeTag::Byte,
                &short_bytes,
                ColumnTypeTag::Short,
                2,
                |v| (v.unwrap_or(0) as i16).to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Short,
                &byte_bytes,
                ColumnTypeTag::Byte,
                1,
                |v| vec![v.unwrap_or(0) as i8 as u8],
            ),
        ];
        for (src, bytes, dst, size, encode) in conversions {
            // INT has a NULL sentinel of its own, SHORT and BYTE targets have no NULL
            let is_stamped = !matches!(
                (src, dst),
                (ColumnTypeTag::Int, _) | (_, ColumnTypeTag::Short | ColumnTypeTag::Byte)
            );
            for (top_rows, expected) in &cases {
                let mut bufs = make(bytes, top_rows);
                post_convert(src.into_type(), dst.into_type(), &mut bufs).unwrap();
                let expected: Vec<Vec<u8>> = stored
                    .iter()
                    .zip(expected)
                    .map(|(&v, e)| encode(if is_stamped { *e } else { Some(v) }))
                    .collect();
                assert_eq!(
                    rows_of(&bufs, size),
                    expected,
                    "{src:?} -> {dst:?}, top rows {top_rows:?}"
                );
            }
        }

        // Boolean expands to the target width; its top rows decode as false
        let bool_bytes = [0u8, 0, 1, 0, 1, 1];
        let bool_values = [0i64, 0, 1, 0, 1, 1];
        let bool_conversions: [(ColumnTypeTag, usize, Encode); 6] = [
            (ColumnTypeTag::Int, 4, int),
            (ColumnTypeTag::Long, 8, long),
            (ColumnTypeTag::Date, 8, long),
            (ColumnTypeTag::Timestamp, 8, long),
            (ColumnTypeTag::Float, 4, float),
            (ColumnTypeTag::Double, 8, double),
        ];
        for (dst, size, encode) in bool_conversions {
            for (top_rows, covered) in &cases {
                let mut bufs = make(&bool_bytes, top_rows);
                post_convert(
                    ColumnTypeTag::Boolean.into_type(),
                    dst.into_type(),
                    &mut bufs,
                )
                .unwrap();
                let expected: Vec<Vec<u8>> = bool_values
                    .iter()
                    .zip(covered)
                    .map(|(&v, c)| encode(c.map(|_| v)))
                    .collect();
                assert_eq!(
                    rows_of(&bufs, size),
                    expected,
                    "Boolean -> {dst:?}, top rows {top_rows:?}"
                );
            }
        }

        // to DECIMAL(18,2): a BYTE source NULLs the runs, an INT source, which has a NULL
        // sentinel of its own, ignores them
        let decimal = ColumnType::new_decimal(18, 2).unwrap();
        let decimal_long: Encode = |v| v.map_or(nulls::LONG, |v| v * 100).to_le_bytes().to_vec();
        for (src, bytes) in [
            (ColumnTypeTag::Byte, &byte_bytes),
            (ColumnTypeTag::Int, &int_bytes),
        ] {
            for (top_rows, expected) in &cases {
                let mut bufs = make(bytes, top_rows);
                post_convert(src.into_type(), decimal, &mut bufs).unwrap();
                let expected: Vec<Vec<u8>> = stored
                    .iter()
                    .zip(expected)
                    .map(|(&v, e)| {
                        decimal_long(if src == ColumnTypeTag::Byte {
                            *e
                        } else {
                            Some(v)
                        })
                    })
                    .collect();
                assert_eq!(
                    rows_of(&bufs, 8),
                    expected,
                    "{src:?} -> DECIMAL(18,2), top rows {top_rows:?}"
                );
            }
        }
    }

    /// DATE (ms), TIMESTAMP (μs) and TIMESTAMP_NS (ns) conversions are pure
    /// power-of-1000 rescales. post_convert folds the cross-unit factor into a
    /// single pass (DATE → TIMESTAMP_NS is ×1_000_000, not ×1000 then ×1000) while
    /// preserving the LONG null sentinel and wrapping on i64 overflow like the
    /// native converters. Each non-null result is cross-checked against the prior
    /// two-pass formula to prove the fold is behaviour-preserving.
    #[test]
    fn post_convert_scales_time_units_in_one_pass() {
        use crate::allocator::{AcVec, TestAllocatorState};

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        const NULL: i64 = i64::MIN;
        let date = ColumnType::new(ColumnTypeTag::Date, 0);
        let ts_us = ColumnType::new(ColumnTypeTag::Timestamp, 0);
        let ts_ns = ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG);

        let make = |vals: &[i64]| -> ColumnChunkBuffers {
            let mut data_vec = AcVec::new_in(allocator.clone());
            for &v in vals {
                data_vec.extend_from_slice(&v.to_ne_bytes()).unwrap();
            }
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            bufs.data_vec = data_vec;
            bufs
        };
        let read = |bufs: &ColumnChunkBuffers| -> Vec<i64> {
            bufs.data_vec
                .as_slice()
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_ne_bytes(*c))
                .collect()
        };

        // DATE -> TIMESTAMP_NS: ×1_000_000 in one pass. Includes a value whose
        // ×1_000_000 overflows i64 (must wrap, not null) and the NULL sentinel.
        let ms = [1_592_222_400_000i64, 0, 253_402_300_799_999, NULL];
        let mut b = make(&ms);
        post_convert(date, ts_ns, &mut b).unwrap();
        let got = read(&b);
        for (i, &v) in ms.iter().enumerate() {
            // Prior behaviour: ×1000 (ms->μs) then ×1000 (μs->ns).
            let expected = if v == NULL {
                NULL
            } else {
                v.wrapping_mul(1000).wrapping_mul(1000)
            };
            assert_eq!(got[i], expected, "DATE->TIMESTAMP_NS row {i} (v={v})");
        }
        // The overflowing row wraps to the native ×1_000_000 product, not NULL.
        assert_eq!(got[2], 253_402_300_799_999i64.wrapping_mul(1_000_000));
        assert_ne!(got[2], NULL);

        // TIMESTAMP_NS -> DATE: ÷1_000_000 in one pass, truncating toward zero.
        let ns = [1_592_222_400_123_456_789i64, 1_999_999, -1_999_999, NULL];
        let mut b = make(&ns);
        post_convert(ts_ns, date, &mut b).unwrap();
        let got = read(&b);
        for (i, &v) in ns.iter().enumerate() {
            // Prior behaviour: ÷1000 (ns->μs) then ÷1000 (μs->ms).
            let expected = if v == NULL { NULL } else { v / 1000 / 1000 };
            assert_eq!(got[i], expected, "TIMESTAMP_NS->DATE row {i} (v={v})");
        }
        assert_eq!(got[0], 1_592_222_400_123); // sub-ms truncated
        assert_eq!(got[1], 1);
        assert_eq!(got[2], -1);

        // Single-step crosses (already one pass) keep scaling through the same arm.
        let mut b = make(&[5, NULL]); // DATE -> TIMESTAMP (μs): ×1000
        post_convert(date, ts_us, &mut b).unwrap();
        assert_eq!(read(&b), vec![5000, NULL]);
        let mut b = make(&[7, NULL]); // TIMESTAMP (μs) -> TIMESTAMP_NS: ×1000
        post_convert(ts_us, ts_ns, &mut b).unwrap();
        assert_eq!(read(&b), vec![7000, NULL]);
        let mut b = make(&[7654, NULL]); // TIMESTAMP_NS -> TIMESTAMP (μs): ÷1000
        post_convert(ts_ns, ts_us, &mut b).unwrap();
        assert_eq!(read(&b), vec![7, NULL]);
        let mut b = make(&[42, NULL]); // same unit: no-op
        post_convert(ts_us, ts_us, &mut b).unwrap();
        assert_eq!(read(&b), vec![42, NULL]);
    }

    /// Uncompressed dict pages reuse the input mmap slice directly, but the buffer pointer
    /// returned by the helper must still be stable across subsequent helper calls so that the
    /// reader's `dict` slot remains valid.
    #[test]
    fn uncompressed_dict_pages_do_not_alias() {
        let dict1_bytes: Vec<u8> = b"first dict bytes".to_vec();
        let dict2_bytes: Vec<u8> = b"second dict bytes!".to_vec();

        let mut persistent: Vec<Vec<u8>> = Vec::new();
        let mut pool = PageBufferPool::default();
        let mut owner = ColumnChunkBuffers::new(TestAllocatorState::new().allocator());

        let page1 = decompress_varchar_slice_dict(
            make_uncompressed_dict(&dict1_bytes, 1),
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        )
        .unwrap();
        let page1_ptr = page1.buffer.as_ptr();
        let page1_len = page1.buffer.len();
        let page1_view: &[u8] = unsafe { std::slice::from_raw_parts(page1_ptr, page1_len) };
        assert_eq!(page1_view, dict1_bytes.as_slice());
        let _ = page1;

        let page2 = decompress_varchar_slice_dict(
            make_uncompressed_dict(&dict2_bytes, 1),
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        )
        .unwrap();
        assert_eq!(page2.buffer, dict2_bytes.as_slice());
        // dict1's slice still points at the original input.
        assert_eq!(page1_view, dict1_bytes.as_slice());
        assert_ne!(page1_view.as_ptr(), page2.buffer.as_ptr());
        // Uncompressed pages do not allocate, so persistent stays empty.
        assert!(persistent.is_empty());
    }

    /// The varchar aux entries hold pointers into the dict buffer for the whole column-chunk decode,
    /// so a malformed dict page that has fewer bytes than its header tells must not expose what a
    /// pooled buffer held before.
    #[test]
    fn short_dict_does_not_expose_the_bytes_of_a_pooled_buffer() {
        let payload: Vec<u8> = (0..16u8).collect();
        for options in [
            parquet2::compression::CompressionOptions::Snappy,
            parquet2::compression::CompressionOptions::Lz4Raw,
            parquet2::compression::CompressionOptions::Zstd(None),
        ] {
            let mut compressed = Vec::new();
            parquet2::compression::compress(options, &payload, &mut compressed).unwrap();
            let tas = TestAllocatorState::new().with_memory_tracker();
            let mut persistent: Vec<Vec<u8>> = Vec::new();
            let mut pool = charged_pool(&tas, 64);
            let mut owner = ColumnChunkBuffers::new(tas.allocator());

            // uncompressed_size (32) over-claims the real decompressed length (16)
            let dict_page = SlicedDictPage {
                compression: options.into(),
                ..make_snappy_dict(&compressed, 32, 4)
            };
            let error = decompress_varchar_slice_dict(
                dict_page,
                &mut persistent,
                &mut pool,
                &mut owner,
                &mut None,
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .ends_with("the page has 16 bytes instead of 32"),
                "{error}"
            );
            assert!(persistent.is_empty());
            assert_eq!(0, tas.tracker_used());
        }
    }

    /// A pool holding one spare buffer of `capacity` bytes charged to the tracker, parked the
    /// way a previous column chunk parks its page buffers.
    fn charged_pool(tas: &TestAllocatorState, capacity: usize) -> PageBufferPool {
        let mut owner = ColumnChunkBuffers::new(tas.allocator());
        owner.page_buffers.push(Vec::with_capacity(capacity));
        owner.refresh_ptrs().unwrap();
        let mut pool = PageBufferPool::default();
        owner.reset_for_decode(&mut pool);
        pool
    }

    #[test]
    fn pooled_page_buffer_is_reused_with_its_charge() {
        let payload: Vec<u8> = (0..32u8).collect();
        let compressed = snappy_compress(&payload);
        let page = make_snappy_data(&compressed, payload.len());
        let tas = TestAllocatorState::new().with_memory_tracker();
        let mut owner = ColumnChunkBuffers::new(tas.allocator());
        let mut reusable: Vec<u8> = Vec::new();
        let mut persistent: Vec<Vec<u8>> = Vec::new();
        let mut pool = charged_pool(&tas, 256);
        let pooled_ptr = pool.bufs()[0].as_ptr();
        assert_eq!(tas.tracker_used(), 256);

        decompress_varchar_slice_data(
            &page,
            &mut reusable,
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        )
        .unwrap();

        assert!(pool.is_empty());
        assert_eq!(persistent.len(), 1);
        assert_eq!(persistent[0].as_ptr(), pooled_ptr);
        assert_eq!(owner.page_buffers_charged, 256);
        assert_eq!(tas.tracker_used(), 256);
        owner.page_buffers.append(&mut persistent);
        owner.refresh_ptrs().unwrap();
        assert_eq!(tas.tracker_used(), 256);
        pool.release();
        drop(owner);
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn park_all_preserves_page_order_for_multi_page_reuse_without_growing_tail_buffer() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let mut owner = ColumnChunkBuffers::new(tas.allocator());
        let mut pool = PageBufferPool::default();

        // Simulate a 3-page decode where the first two pages are full (256B) and the tail page
        // is smaller (64B).
        let page_sizes = [256usize, 256, 64];
        let mut initial_ptrs = Vec::new();
        for &size in &page_sizes {
            let mut persistent = Vec::new();
            fill_persistent_buffer(size, &mut persistent, &mut pool, &mut owner, |buf| {
                buf.clear();
                buf.reserve_exact(size);
                buf.resize(size, 1);
                Ok(())
            })
            .unwrap();
            initial_ptrs.push(persistent[0].as_ptr());
            owner.page_buffers.append(&mut persistent);
        }
        owner.refresh_ptrs().unwrap();
        let initial_capacity = owner.page_buffers_capacity;
        assert_eq!(initial_capacity, 256 + 256 + 64);

        // Reuse the same buffers for an identical 3-page chunk (256B, 256B, 64B): `park_all`
        // must hand back page 0 -> page 1 -> page 2 in original order so the 64B tail buffer is
        // never given to page 0 and forced to regrow to 256B.
        owner.reset_for_decode(&mut pool);
        let mut reused_ptrs = Vec::new();
        for &size in &page_sizes {
            let mut persistent = Vec::new();
            fill_persistent_buffer(size, &mut persistent, &mut pool, &mut owner, |buf| {
                buf.clear();
                buf.reserve_exact(size.saturating_sub(buf.capacity()));
                buf.resize(size, 2);
                Ok(())
            })
            .unwrap();
            reused_ptrs.push(persistent[0].as_ptr());
            owner.page_buffers.append(&mut persistent);
        }
        owner.refresh_ptrs().unwrap();
        assert_eq!(reused_ptrs, initial_ptrs);
        assert_eq!(owner.page_buffers_capacity, initial_capacity);
        assert!(pool.is_empty());

        pool.release();
        drop(owner);
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn compressed_data_rejects_before_taking_or_growing_a_buffer() {
        let payload: Vec<u8> = (0..32u8).collect();
        let compressed = snappy_compress(&payload);
        let page = make_snappy_data(&compressed, payload.len());
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(payload.len() - 1);
        let mut owner = ColumnChunkBuffers::new(tas.allocator());
        let mut reusable: Vec<u8> = Vec::new();
        let mut persistent: Vec<Vec<u8>> = Vec::new();
        let mut pool = charged_pool(&tas, 16);
        let pooled_ptr = pool.bufs()[0].as_ptr();
        let pooled_capacity = pool.bufs()[0].capacity();

        let error = decompress_varchar_slice_data(
            &page,
            &mut reusable,
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        )
        .unwrap_err();

        assert!(
            error.to_string().contains("query memory limit exceeded"),
            "unexpected error: {error}"
        );
        assert!(reusable.is_empty());
        assert!(persistent.is_empty());
        assert_eq!(
            pool.len(),
            1,
            "reservation must fail before the pooled buffer is taken"
        );
        assert_eq!(pool.bufs()[0].as_ptr(), pooled_ptr);
        assert_eq!(pool.bufs()[0].capacity(), pooled_capacity);
        assert_eq!(owner.page_buffers_charged, 0);
        assert_eq!(tas.tracker_used(), pooled_capacity);
        pool.release();
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn compressed_dict_rejects_before_taking_or_growing_a_buffer() {
        let payload: Vec<u8> = (0..32u8).collect();
        let compressed = snappy_compress(&payload);
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(payload.len() - 1);
        let mut owner = ColumnChunkBuffers::new(tas.allocator());
        let mut persistent: Vec<Vec<u8>> = Vec::new();
        let mut pool = charged_pool(&tas, 16);
        let pooled_ptr = pool.bufs()[0].as_ptr();
        let pooled_capacity = pool.bufs()[0].capacity();

        let error = decompress_varchar_slice_dict(
            make_snappy_dict(&compressed, payload.len(), 4),
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        )
        .unwrap_err();

        assert!(
            error.to_string().contains("query memory limit exceeded"),
            "unexpected error: {error}"
        );
        assert!(persistent.is_empty());
        assert_eq!(
            pool.len(),
            1,
            "reservation must fail before the pooled buffer is taken"
        );
        assert_eq!(pool.bufs()[0].as_ptr(), pooled_ptr);
        assert_eq!(pool.bufs()[0].capacity(), pooled_capacity);
        assert_eq!(owner.page_buffers_charged, 0);
        assert_eq!(tas.tracker_used(), pooled_capacity);
        pool.release();
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn compressed_dict_returns_reservation_when_decompression_fails() {
        let payload: Vec<u8> = (0..32u8).collect();
        let compressed = snappy_compress(&payload);
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1024);
        let mut owner = ColumnChunkBuffers::new(tas.allocator());
        let mut persistent: Vec<Vec<u8>> = Vec::new();
        let mut pool = PageBufferPool::default();

        // The output is deliberately one byte too small, so Snappy rejects the
        // page after its reservation and Vec sizing have both succeeded.
        let result = decompress_varchar_slice_dict(
            make_snappy_dict(&compressed, payload.len() - 1, 4),
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        );

        assert!(result.is_err());
        assert!(persistent.is_empty());
        assert!(pool.is_empty());
        assert_eq!(owner.page_buffers_charged, 0);
        assert_eq!(tas.tracker_used(), 0);
    }

    const CODECS: [CompressionOptions; 5] = [
        CompressionOptions::Lz4Raw,
        CompressionOptions::Zstd(None),
        CompressionOptions::Snappy,
        CompressionOptions::Gzip(None),
        CompressionOptions::Brotli(None),
    ];

    fn compress_with(c: CompressionOptions, input: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        parquet2::compression::compress(c, input, &mut out).unwrap();
        out
    }

    /// A VARCHAR data page: V1 compresses all of `buffer`; V2 stores `levels` uncompressed
    /// ahead of the compressed values, as `buffer` already holds them.
    fn make_data_page(
        compression: Compression,
        buffer: &[u8],
        uncompressed_size: usize,
        levels: Option<usize>,
    ) -> SlicedDataPage<'_> {
        let header = match levels {
            None => DataPageHeader::V1(DataPageHeaderV1 {
                num_values: 1,
                encoding: Encoding::Plain.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            Some(levels) => DataPageHeader::V2(DataPageHeaderV2 {
                num_values: 1,
                num_nulls: 0,
                num_rows: 1,
                encoding: Encoding::Plain.into(),
                definition_levels_byte_length: levels as i32,
                repetition_levels_byte_length: 0,
                is_compressed: Some(true),
                statistics: None,
            }),
        };
        SlicedDataPage {
            header,
            buffer,
            compression,
            uncompressed_size,
            descriptor: Descriptor {
                primitive_type: PrimitiveType::from_physical(
                    "c".to_string(),
                    PhysicalType::ByteArray,
                ),
                max_def_level: 1,
                max_rep_level: 0,
            },
        }
    }

    /// Decompresses `page` the way the VarcharSlice decoder does, from a pool holding
    /// `pooled` (a dirty buffer of a previous page) or from an empty pool.
    fn decompress_varchar_page(
        page: &SlicedDataPage<'_>,
        pooled: Option<Vec<u8>>,
    ) -> (ParquetResult<Vec<u8>>, ColumnChunkBuffers, PageBufferPool) {
        let mut owner = ColumnChunkBuffers::new(TestAllocatorState::new().allocator());
        let mut reusable: Vec<u8> = Vec::new();
        let mut persistent: Vec<Vec<u8>> = Vec::new();
        let mut pool = PageBufferPool::default();
        if let Some(buf) = pooled {
            pool.park(buf);
        }
        let result = decompress_varchar_slice_data(
            page,
            &mut reusable,
            &mut persistent,
            &mut pool,
            &mut owner,
            &mut None,
        )
        .map(|p| p.buffer.to_vec());
        if result.is_ok() {
            assert_eq!(persistent.len(), 1);
            assert!(
                reusable.is_empty(),
                "VarcharSlice pages need their own buffer"
            );
        } else {
            assert!(persistent.is_empty());
        }
        (result, owner, pool)
    }

    #[test]
    fn varchar_data_pages_decompress_for_every_codec() {
        let payload: Vec<u8> = (0..5000u32).map(|x| (x * 31 % 97) as u8).collect();
        let levels = [0x03u8, 0x02, 0x01, 0x07];
        for c in CODECS {
            let compressed = compress_with(c, &payload);
            let mut v2 = levels.to_vec();
            v2.extend_from_slice(&compressed);
            let v1_page = make_data_page(c.into(), &compressed, payload.len(), None);
            let v2_page = make_data_page(
                c.into(),
                &v2,
                levels.len() + payload.len(),
                Some(levels.len()),
            );
            let mut expected_v2 = levels.to_vec();
            expected_v2.extend_from_slice(&payload);
            // A fresh buffer, a dirty pooled buffer longer than the page and a shorter one.
            for pooled in [None, Some(vec![0xABu8; 8192]), Some(vec![0xABu8; 16])] {
                let (out, ..) = decompress_varchar_page(&v1_page, pooled.clone());
                assert_eq!(
                    out.unwrap(),
                    payload,
                    "{c:?} V1 pooled {:?}",
                    pooled.as_ref().map(Vec::len)
                );
                let (out, ..) = decompress_varchar_page(&v2_page, pooled.clone());
                assert_eq!(
                    out.unwrap(),
                    expected_v2,
                    "{c:?} V2 pooled {:?}",
                    pooled.as_ref().map(Vec::len)
                );
            }
        }
    }

    #[test]
    fn varchar_data_page_under_filled_by_its_codec_fails_and_returns_its_buffer_charge() {
        // The page header over-claims the decompressed size: every codec must reject the
        // corrupt page cleanly instead of exposing stale bytes of a reused pool buffer.
        let payload: Vec<u8> = (0..64u8).collect();
        for c in [CompressionOptions::Lz4Raw, CompressionOptions::Snappy] {
            let compressed = compress_with(c, &payload);
            let page = make_data_page(c.into(), &compressed, 128, None);
            let (result, owner, pool) = decompress_varchar_page(&page, Some(vec![0xABu8; 256]));
            let error = result.unwrap_err();
            assert!(
                error
                    .to_string()
                    .ends_with("the page has 64 bytes instead of 128"),
                "{c:?}: {error}"
            );
            assert!(pool.is_empty(), "{c:?}");
            assert_eq!(owner.page_buffers_charged, 0, "{c:?}");
        }
    }

    #[test]
    fn varchar_data_page_with_a_wrong_size_fails_and_returns_its_buffer_charge() {
        let payload: Vec<u8> = (0..64u8).collect();
        // ZSTD and gzip fail on a page that decompresses to fewer bytes than it claims.
        for c in [
            CompressionOptions::Zstd(None),
            CompressionOptions::Gzip(None),
        ] {
            let compressed = compress_with(c, &payload);
            let page = make_data_page(c.into(), &compressed, 128, None);
            let (result, owner, pool) = decompress_varchar_page(&page, None);
            assert!(result.is_err(), "{c:?}");
            assert!(pool.is_empty(), "{c:?}");
            assert_eq!(owner.page_buffers_charged, 0, "{c:?}");
        }
        // Every codec rejects a page whose levels claim more bytes than the page holds.
        for c in CODECS {
            let compressed = compress_with(c, &payload);
            let page = make_data_page(c.into(), &compressed, 8, Some(compressed.len() + 1));
            let (result, owner, _) = decompress_varchar_page(&page, None);
            let error = result.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("incorrect offset to compressed data"),
                "{c:?}: {error}"
            );
            assert_eq!(owner.page_buffers_charged, 0, "{c:?}");
        }
    }

    #[test]
    fn compressed_dict_pages_decompress_for_every_codec() {
        let payload: Vec<u8> = (0..3000u32).map(|x| (x * 17 % 89) as u8).collect();
        for c in CODECS {
            let compressed = compress_with(c, &payload);
            for pooled in [None, Some(vec![0xABu8; 8192])] {
                let mut persistent: Vec<Vec<u8>> = Vec::new();
                let mut pool = PageBufferPool::default();
                if let Some(buf) = pooled {
                    pool.park(buf);
                }
                let mut owner = ColumnChunkBuffers::new(TestAllocatorState::new().allocator());
                let dict = SlicedDictPage {
                    buffer: &compressed,
                    compression: c.into(),
                    uncompressed_size: payload.len(),
                    num_values: 4,
                    is_sorted: false,
                };
                let page = decompress_varchar_slice_dict(
                    dict,
                    &mut persistent,
                    &mut pool,
                    &mut owner,
                    &mut None,
                )
                .unwrap();
                assert_eq!(page.buffer, payload.as_slice(), "{c:?}");
            }
        }
    }

    #[test]
    fn compressed_lz4_dict_under_filled_by_its_codec_fails_cleanly() {
        let payload: Vec<u8> = (0..16u8).collect();
        let compressed = compress_with(CompressionOptions::Lz4Raw, &payload);
        let mut persistent: Vec<Vec<u8>> = Vec::new();
        let mut pool = PageBufferPool::default();
        pool.park(vec![0xABu8; 64]);
        let mut owner = ColumnChunkBuffers::new(TestAllocatorState::new().allocator());
        let dict = SlicedDictPage {
            buffer: &compressed,
            compression: Compression::Lz4Raw,
            uncompressed_size: 32,
            num_values: 4,
            is_sorted: false,
        };
        let error =
            decompress_varchar_slice_dict(dict, &mut persistent, &mut pool, &mut owner, &mut None)
                .unwrap_err();
        assert!(
            error
                .to_string()
                .ends_with("the page has 16 bytes instead of 32"),
            "{error}"
        );
        assert!(persistent.is_empty());
        assert_eq!(owner.page_buffers_charged, 0);
    }
}

#[cfg(test)]
mod decimal_convert_tests {
    use super::*;
    use crate::allocator::{AcVec, QdbAllocator, TestAllocatorState};

    fn buf(allocator: &QdbAllocator, bytes: &[u8]) -> AcVec<u8> {
        let mut v = AcVec::new_in(allocator.clone());
        v.extend_from_slice(bytes).unwrap();
        v
    }

    // --- Decimal8/16/32/64 (i64-backed) helpers ---

    fn le_small(vals: &[i64], size: usize) -> Vec<u8> {
        let mut out = Vec::new();
        for &x in vals {
            out.extend_from_slice(&x.to_le_bytes()[..size]);
        }
        out
    }

    fn read_small(v: &[u8], idx: usize, size: usize) -> i64 {
        let o = idx * size;
        match size {
            1 => v[o] as i8 as i64,
            2 => i16::from_le_bytes(v[o..o + 2].try_into().unwrap()) as i64,
            4 => i32::from_le_bytes(v[o..o + 4].try_into().unwrap()) as i64,
            _ => i64::from_le_bytes(v[o..o + 8].try_into().unwrap()),
        }
    }

    /// Decimal16 (size 2, max precision 4). Covers lossless up/down, lossy down, precision and
    /// width overflow, same-scale precision reduction, and source-NULL passthrough -- all in one
    /// buffer so per-row independence is exercised too.
    #[test]
    fn decimal16_unrepresentable_values_become_null() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let null = i16::MIN as i64;
        // [12.0->scale1 lossless, 5000(scale0)->scale1 overflows prec4, 125(=12.5)->scale0 lossy,
        //  120(=12.0)->scale0 lossless, NULL]
        // We pick a single (src_scale,dst_scale) per buffer, so split into two buffers.

        // Scale up 0 -> 1, precision 4. 12 -> 120; 5000 -> 50000 exceeds precision/width -> null.
        let mut up = buf(&allocator, &le_small(&[12, 5000, null], 2));
        convert_decimal_in_place(&mut up, ColumnTypeTag::Decimal16, 0, 1, 4).unwrap();
        assert_eq!(read_small(up.as_slice(), 0, 2), 120);
        assert_eq!(read_small(up.as_slice(), 1, 2), null);
        assert_eq!(read_small(up.as_slice(), 2, 2), null); // NULL stays NULL

        // Scale down 1 -> 0, precision 4. 120(=12.0)->12 exact; 125(=12.5)->rounds half away to 13.
        let mut down = buf(&allocator, &le_small(&[120, 125], 2));
        convert_decimal_in_place(&mut down, ColumnTypeTag::Decimal16, 1, 0, 4).unwrap();
        assert_eq!(read_small(down.as_slice(), 0, 2), 12);
        assert_eq!(read_small(down.as_slice(), 1, 2), 13);

        // Same scale, precision reduced to 3 (limit 1000): 1234 fits Decimal16 width but exceeds
        // precision 3 -> null; 999 survives.
        let mut prec = buf(&allocator, &le_small(&[1234, 999], 2));
        convert_decimal_in_place(&mut prec, ColumnTypeTag::Decimal16, 0, 0, 3).unwrap();
        assert_eq!(read_small(prec.as_slice(), 0, 2), null);
        assert_eq!(read_small(prec.as_slice(), 1, 2), 999);
    }

    // --- Decimal128 helpers. Layout: [hi: i64 LE @0, lo: u64 LE @8]. ---

    fn d128_bytes(val: i128) -> [u8; 16] {
        let mut b = [0u8; 16];
        b[0..8].copy_from_slice(&((val >> 64) as i64).to_le_bytes());
        b[8..16].copy_from_slice(&(val as u64).to_le_bytes());
        b
    }

    fn read_d128(v: &[u8], idx: usize) -> i128 {
        let o = idx * 16;
        let hi = i64::from_le_bytes(v[o..o + 8].try_into().unwrap());
        let lo = u64::from_le_bytes(v[o + 8..o + 16].try_into().unwrap());
        ((hi as i128) << 64) | (lo as i128)
    }

    fn d128_null() -> i128 {
        (i64::MIN as i128) << 64
    }

    #[test]
    fn decimal128_unrepresentable_values_become_null() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Scale up 4 -> 8, precision 38. A ~37-digit value * 10^4 overflows precision 38 -> null;
        // a small value scales cleanly.
        let big: i128 = 9_000_000_000_000_000_000_000_000_000_000_000_000; // 37 digits
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&d128_bytes(big));
        bytes.extend_from_slice(&d128_bytes(12_3456)); // 12.3456 at scale 4
        bytes.extend_from_slice(&d128_bytes(d128_null()));
        let mut up = buf(&allocator, &bytes);
        convert_decimal_in_place(&mut up, ColumnTypeTag::Decimal128, 4, 8, 38).unwrap();
        assert_eq!(read_d128(up.as_slice(), 0), d128_null()); // overflow -> null
        assert_eq!(read_d128(up.as_slice(), 1), 12_3456 * 10_000); // 12.34560000
        assert_eq!(read_d128(up.as_slice(), 2), d128_null()); // NULL stays NULL

        // Scale down 4 -> 2, precision 38. Lossy digits round half away from zero; exact -> value.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&d128_bytes(12_3456)); // 12.3456 -> scale 2 rounds half away to 12.35
        bytes.extend_from_slice(&d128_bytes(12_3400)); // 12.3400 -> 12.34 exact
        let mut down = buf(&allocator, &bytes);
        convert_decimal_in_place(&mut down, ColumnTypeTag::Decimal128, 4, 2, 38).unwrap();
        assert_eq!(read_d128(down.as_slice(), 0), 1235);
        assert_eq!(read_d128(down.as_slice(), 1), 1234);
    }

    // --- Decimal256 helpers. Layout: [w0(hi) i64 @0, w1 @8, w2 @16, w3(lo) @24], LE. ---

    fn d256_from_i128(val: i128) -> [u8; 32] {
        let sign: u64 = if val < 0 { u64::MAX } else { 0 };
        let mut b = [0u8; 32];
        b[0..8].copy_from_slice(&(sign as i64).to_le_bytes()); // w0 (bits 192-255)
        b[8..16].copy_from_slice(&sign.to_le_bytes()); // w1 (bits 128-191)
        b[16..24].copy_from_slice(&((val >> 64) as u64).to_le_bytes()); // w2 (bits 64-127)
        b[24..32].copy_from_slice(&(val as u64).to_le_bytes()); // w3 (bits 0-63)
        b
    }

    fn d256_null() -> [u8; 32] {
        let mut b = [0u8; 32];
        b[0..8].copy_from_slice(&i64::MIN.to_le_bytes());
        b
    }

    #[test]
    fn decimal256_unrepresentable_values_become_null() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Same scale, precision reduced to 5 (limit 100_000). 200_000 exceeds precision 5 -> null;
        // 99_999 survives. Exercises the i256 magnitude clamp (i256_abs_ge / pow10_i256).
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&d256_from_i128(200_000));
        bytes.extend_from_slice(&d256_from_i128(99_999));
        bytes.extend_from_slice(&d256_from_i128(-99_999));
        bytes.extend_from_slice(&d256_null());
        let mut prec = buf(&allocator, &bytes);
        convert_decimal_in_place(&mut prec, ColumnTypeTag::Decimal256, 0, 0, 5).unwrap();
        assert_eq!(&prec.as_slice()[0..32], &d256_null()); // exceeds precision -> null
        assert_eq!(&prec.as_slice()[32..64], &d256_from_i128(99_999));
        assert_eq!(&prec.as_slice()[64..96], &d256_from_i128(-99_999)); // negative magnitude
        assert_eq!(&prec.as_slice()[96..128], &d256_null()); // NULL stays NULL

        // Scale-down 2 -> 0 rounds half away from zero: 1250(=12.50) -> 13; 1234(=12.34) -> 12.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&d256_from_i128(1250));
        bytes.extend_from_slice(&d256_from_i128(1234));
        let mut down = buf(&allocator, &bytes);
        convert_decimal_in_place(&mut down, ColumnTypeTag::Decimal256, 2, 0, 40).unwrap();
        assert_eq!(&down.as_slice()[0..32], &d256_from_i128(13));
        assert_eq!(&down.as_slice()[32..64], &d256_from_i128(12));
    }

    /// Narrowing from an i64-backed source (Decimal64 -> Decimal16). The decoder kept the source
    /// width, so the input buffer is 8 bytes/elem and the output is 2 bytes/elem.
    #[test]
    fn narrowing_i64_source_clamps_and_shrinks() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dst_null = i16::MIN as i64;

        // Same scale 2, target precision 4. 1234(=12.34) fits; 123456(=1234.56) exceeds prec 4 ->
        // null; source NULL (i64::MIN) -> dst null.
        let mut b = buf(&allocator, &le_small(&[1234, 123456, i64::MIN], 8));
        convert_decimal_narrowing(
            &mut b,
            ColumnTypeTag::Decimal64,
            ColumnTypeTag::Decimal16,
            2,
            2,
            4,
        )
        .unwrap();
        assert_eq!(b.as_slice().len(), 3 * 2); // shrunk
        assert_eq!(read_small(b.as_slice(), 0, 2), 1234);
        assert_eq!(read_small(b.as_slice(), 1, 2), dst_null);
        assert_eq!(read_small(b.as_slice(), 2, 2), dst_null);

        // Scale down 4 -> 2, precision 4. 123400(=12.3400)->1234 exact; 123456(=12.3456) rounds
        // half away to 12.35 (1235).
        let mut b = buf(&allocator, &le_small(&[123400, 123456], 8));
        convert_decimal_narrowing(
            &mut b,
            ColumnTypeTag::Decimal64,
            ColumnTypeTag::Decimal16,
            4,
            2,
            4,
        )
        .unwrap();
        assert_eq!(read_small(b.as_slice(), 0, 2), 1234);
        assert_eq!(read_small(b.as_slice(), 1, 2), 1235);
    }

    /// Narrowing from Decimal128 to Decimal32 (16 -> 4 bytes/elem).
    #[test]
    fn narrowing_i128_source_clamps_and_shrinks() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dst_null = i32::MIN as i64;

        // Same scale 0, precision 9. 123456789 fits; 12345678901 exceeds prec 9 -> null; NULL -> null.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&d128_bytes(123_456_789));
        bytes.extend_from_slice(&d128_bytes(12_345_678_901));
        bytes.extend_from_slice(&d128_bytes(d128_null()));
        let mut b = buf(&allocator, &bytes);
        convert_decimal_narrowing(
            &mut b,
            ColumnTypeTag::Decimal128,
            ColumnTypeTag::Decimal32,
            0,
            0,
            9,
        )
        .unwrap();
        assert_eq!(b.as_slice().len(), 3 * 4);
        assert_eq!(read_small(b.as_slice(), 0, 4), 123_456_789);
        assert_eq!(read_small(b.as_slice(), 1, 4), dst_null);
        assert_eq!(read_small(b.as_slice(), 2, 4), dst_null);
    }

    /// Narrowing from Decimal256 to Decimal64 (32 -> 8 bytes/elem), exercising the i256 read +
    /// precision clamp + lossy detection on the narrowing path.
    #[test]
    fn narrowing_i256_source_clamps_and_shrinks() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dst_null = i64::MIN;

        // Same scale 0, precision 18. 123456 fits; 10^18 and -10^18 exceed prec 18 -> null; NULL.
        let big = 1_000_000_000_000_000_000i128; // 10^18
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&d256_from_i128(123_456));
        bytes.extend_from_slice(&d256_from_i128(big));
        bytes.extend_from_slice(&d256_from_i128(-big));
        bytes.extend_from_slice(&d256_null());
        let mut b = buf(&allocator, &bytes);
        convert_decimal_narrowing(
            &mut b,
            ColumnTypeTag::Decimal256,
            ColumnTypeTag::Decimal64,
            0,
            0,
            18,
        )
        .unwrap();
        assert_eq!(b.as_slice().len(), 4 * 8);
        assert_eq!(read_small(b.as_slice(), 0, 8), 123_456);
        assert_eq!(read_small(b.as_slice(), 1, 8), dst_null);
        assert_eq!(read_small(b.as_slice(), 2, 8), dst_null);
        assert_eq!(read_small(b.as_slice(), 3, 8), dst_null);

        // Scale down 2 -> 0 rounds half away from zero: 1250(=12.50)->13; 1234(=12.34)->12;
        // -560(=-5.60)->-6 (negative rounds away from zero).
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&d256_from_i128(1250));
        bytes.extend_from_slice(&d256_from_i128(1234));
        bytes.extend_from_slice(&d256_from_i128(-560));
        let mut b = buf(&allocator, &bytes);
        convert_decimal_narrowing(
            &mut b,
            ColumnTypeTag::Decimal256,
            ColumnTypeTag::Decimal64,
            2,
            0,
            18,
        )
        .unwrap();
        assert_eq!(read_small(b.as_slice(), 0, 8), 13);
        assert_eq!(read_small(b.as_slice(), 1, 8), 12);
        assert_eq!(read_small(b.as_slice(), 2, 8), -6);
    }

    /// Regression: integer->decimal must clamp to the target PRECISION, not just the destination
    /// byte width. A precision can be tighter than its width admits (DECIMAL(2,0) is a Decimal8
    /// whose i8 width holds 127 but precision admits only 99; DECIMAL(9,0) is a Decimal32 whose
    /// i32 width holds ~2.1e9 but precision admits only 999_999_999; DECIMAL(18,18) scales 1 to
    /// 10^18, which fits i64 but is 19 digits). The lazy parquet decoder must NULL these to match
    /// the native DecimalColumnTypeConverter, which rejects them via comparePrecision.
    #[test]
    fn fixed_to_decimal_i64_target_clamps_to_precision() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // INT -> Decimal8(2,0): 100/-100 fit the i8 width but exceed precision 2 -> null; 99/-99/0 survive.
        let null8 = i8::MIN as i64;
        let mut b = buf(&allocator, &le_small(&[100, 99, -100, -99, 0], 4));
        convert_fixed_to_decimal(&mut b, ColumnTypeTag::Int, ColumnTypeTag::Decimal8, 0, 2)
            .unwrap();
        assert_eq!(read_small(b.as_slice(), 0, 1), null8);
        assert_eq!(read_small(b.as_slice(), 1, 1), 99);
        assert_eq!(read_small(b.as_slice(), 2, 1), null8);
        assert_eq!(read_small(b.as_slice(), 3, 1), -99);
        assert_eq!(read_small(b.as_slice(), 4, 1), 0);

        // INT -> Decimal32(9,0): 1_500_000_000 fits the i32 width but exceeds precision 9 -> null;
        // 999_999_999 survives. Same byte width (4) as the INT source, so no resize.
        let null32 = i32::MIN as i64;
        let mut b = buf(&allocator, &le_small(&[1_500_000_000, 999_999_999], 4));
        convert_fixed_to_decimal(&mut b, ColumnTypeTag::Int, ColumnTypeTag::Decimal32, 0, 9)
            .unwrap();
        assert_eq!(read_small(b.as_slice(), 0, 4), null32);
        assert_eq!(read_small(b.as_slice(), 1, 4), 999_999_999);

        // INT -> Decimal64(18,18): 1 and 2 scale to 10^18 / 2*10^18, both fit i64 (< i64::MAX) but
        // are 19 digits, exceeding precision 18 -> null; 0 stays 0. Only the precision clamp catches
        // these; the old byte-width-only guard stored them verbatim.
        let null64 = i64::MIN;
        let mut b = buf(&allocator, &le_small(&[1, 0, 2], 4));
        convert_fixed_to_decimal(&mut b, ColumnTypeTag::Int, ColumnTypeTag::Decimal64, 18, 18)
            .unwrap();
        assert_eq!(read_small(b.as_slice(), 0, 8), null64);
        assert_eq!(read_small(b.as_slice(), 1, 8), 0);
        assert_eq!(read_small(b.as_slice(), 2, 8), null64);
    }

    /// INT -> Decimal128(20,19): 100 scales to 10^21 (22 digits, exceeds precision 20) -> null;
    /// 5 scales to 5*10^19 (within precision 20) -> stored. Both fit i128, so only the precision
    /// clamp distinguishes them.
    #[test]
    fn fixed_to_decimal128_target_clamps_to_precision() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut b = buf(&allocator, &le_small(&[100, 5, 0], 4));
        convert_fixed_to_decimal(
            &mut b,
            ColumnTypeTag::Int,
            ColumnTypeTag::Decimal128,
            19,
            20,
        )
        .unwrap();
        assert_eq!(read_d128(b.as_slice(), 0), d128_null());
        assert_eq!(read_d128(b.as_slice(), 1), 5i128 * 10i128.pow(19));
        assert_eq!(read_d128(b.as_slice(), 2), 0);
    }

    /// INT -> Decimal256(76,75): 50 scales to 5*10^76, which fits i256 (< i256::MAX ~5.78e76) but
    /// exceeds precision 76 (limit 10^76) -> null; 5 scales to 5*10^75 (< 10^76) -> stored. The
    /// overflow guard (checked_mul_i256_pow10) alone would store the 50 case; only the precision
    /// clamp NULLs it.
    #[test]
    fn fixed_to_decimal256_target_clamps_to_precision() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut b = buf(&allocator, &le_small(&[50, 5], 4));
        convert_fixed_to_decimal(
            &mut b,
            ColumnTypeTag::Int,
            ColumnTypeTag::Decimal256,
            75,
            76,
        )
        .unwrap();
        assert_eq!(&b.as_slice()[0..32], &d256_null());
        assert_ne!(&b.as_slice()[32..64], &d256_null());
    }

    /// A BYTE/SHORT source converts every row, a real 0 included, to the value times 10^scale,
    /// and post_convert then stamps its column-top rows, the runs of `top_rows`, with the decimal
    /// NULL of the target width. Decimal8 from SHORT narrows the buffer, the other small widths
    /// widen it.
    #[test]
    fn convert_fixed_to_decimal_top_rows() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let values = [3i64, 0, -2, 5, 0, 1];
        let top_rows = [[1u64, 2], [3, 5]];
        let is_top = |i: usize| i == 1 || i == 3 || i == 4;
        for (src, src_size) in [(ColumnTypeTag::Byte, 1), (ColumnTypeTag::Short, 2)] {
            for (dst, dst_size, precision, scale, null) in [
                (ColumnTypeTag::Decimal8, 1, 2, 1, i8::MIN as i64),
                (ColumnTypeTag::Decimal16, 2, 4, 2, i16::MIN as i64),
                (ColumnTypeTag::Decimal32, 4, 9, 2, i32::MIN as i64),
                (ColumnTypeTag::Decimal64, 8, 18, 3, i64::MIN),
            ] {
                let mut b = buf(&allocator, &le_small(&values, src_size));
                convert_fixed_to_decimal(&mut b, src, dst, scale, precision).unwrap();
                stamp_decimal_top_rows(&mut b, dst, &top_rows);
                assert_eq!(b.len(), values.len() * dst_size);
                for (i, &v) in values.iter().enumerate() {
                    let expected = if is_top(i) {
                        null
                    } else {
                        v * 10i64.pow(scale as u32)
                    };
                    assert_eq!(
                        read_small(b.as_slice(), i, dst_size),
                        expected,
                        "{src:?} -> {dst:?}, row {i}"
                    );
                }
            }

            let mut b = buf(&allocator, &le_small(&values, src_size));
            convert_fixed_to_decimal(&mut b, src, ColumnTypeTag::Decimal128, 4, 38).unwrap();
            stamp_decimal_top_rows(&mut b, ColumnTypeTag::Decimal128, &top_rows);
            for (i, &v) in values.iter().enumerate() {
                let expected = if is_top(i) {
                    d128_null()
                } else {
                    v as i128 * 10_000
                };
                assert_eq!(
                    read_d128(b.as_slice(), i),
                    expected,
                    "{src:?} -> Decimal128, row {i}"
                );
            }

            let mut b = buf(&allocator, &le_small(&values, src_size));
            convert_fixed_to_decimal(&mut b, src, ColumnTypeTag::Decimal256, 4, 76).unwrap();
            stamp_decimal_top_rows(&mut b, ColumnTypeTag::Decimal256, &top_rows);
            for (i, &v) in values.iter().enumerate() {
                let expected = if is_top(i) {
                    d256_null()
                } else {
                    d256_from_i128(v as i128 * 10_000)
                };
                assert_eq!(
                    &b.as_slice()[i * 32..(i + 1) * 32],
                    &expected,
                    "{src:?} -> Decimal256, row {i}"
                );
            }
        }
    }

    /// An INT source has no column-top rows to NULL: its NULL is i32::MIN, which converts to the
    /// decimal NULL of each target width, while 0 and the other values scale by 10^scale.
    /// Decimal8/16 narrow the buffer, the wider targets widen it.
    #[test]
    fn convert_fixed_to_decimal_int_null() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let values = [3i64, i32::MIN as i64, 0, -2];
        let is_null = |i: usize| i == 1;
        for (dst, dst_size, precision, scale, null) in [
            (ColumnTypeTag::Decimal8, 1, 2, 1, i8::MIN as i64),
            (ColumnTypeTag::Decimal16, 2, 4, 2, i16::MIN as i64),
            (ColumnTypeTag::Decimal32, 4, 9, 2, i32::MIN as i64),
            (ColumnTypeTag::Decimal64, 8, 18, 3, i64::MIN),
        ] {
            let mut b = buf(&allocator, &le_small(&values, 4));
            convert_fixed_to_decimal(&mut b, ColumnTypeTag::Int, dst, scale, precision).unwrap();
            assert_eq!(b.len(), values.len() * dst_size);
            for (i, &v) in values.iter().enumerate() {
                let expected = if is_null(i) {
                    null
                } else {
                    v * 10i64.pow(scale as u32)
                };
                assert_eq!(
                    read_small(b.as_slice(), i, dst_size),
                    expected,
                    "Int -> {dst:?}, row {i}"
                );
            }
        }

        let mut b = buf(&allocator, &le_small(&values, 4));
        convert_fixed_to_decimal(&mut b, ColumnTypeTag::Int, ColumnTypeTag::Decimal128, 4, 38)
            .unwrap();
        for (i, &v) in values.iter().enumerate() {
            let expected = if is_null(i) {
                d128_null()
            } else {
                v as i128 * 10_000
            };
            assert_eq!(
                read_d128(b.as_slice(), i),
                expected,
                "Int -> Decimal128, row {i}"
            );
        }

        let mut b = buf(&allocator, &le_small(&values, 4));
        convert_fixed_to_decimal(&mut b, ColumnTypeTag::Int, ColumnTypeTag::Decimal256, 4, 76)
            .unwrap();
        for (i, &v) in values.iter().enumerate() {
            let expected = if is_null(i) {
                d256_null()
            } else {
                d256_from_i128(v as i128 * 10_000)
            };
            assert_eq!(
                &b.as_slice()[i * 32..(i + 1) * 32],
                &expected,
                "Int -> Decimal256, row {i}"
            );
        }
    }

    /// Pins round-half-away-from-zero on decimal scale reduction across the i64 and i128 backings,
    /// including the exact-half boundary and negative magnitudes (which round away from zero), so a
    /// scale-down conversion never NULLs on a dropped fraction. Matches the native
    /// DecimalColumnTypeConverter, which uses Decimal256.round(targetScale, RoundingMode.HALF_UP).
    #[test]
    fn decimal_scale_down_rounds_half_away_from_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Decimal64 scale 1 -> 0, precision 18. 2.5->3, -2.5->-3 (exact half rounds away);
        // 2.4->2, -2.4->-2; 0 stays 0; NULL stays NULL.
        let null = i64::MIN;
        let mut b = buf(&allocator, &le_small(&[25, -25, 24, -24, 0, null], 8));
        convert_decimal_in_place(&mut b, ColumnTypeTag::Decimal64, 1, 0, 18).unwrap();
        assert_eq!(read_small(b.as_slice(), 0, 8), 3);
        assert_eq!(read_small(b.as_slice(), 1, 8), -3);
        assert_eq!(read_small(b.as_slice(), 2, 8), 2);
        assert_eq!(read_small(b.as_slice(), 3, 8), -2);
        assert_eq!(read_small(b.as_slice(), 4, 8), 0);
        assert_eq!(read_small(b.as_slice(), 5, 8), null);

        // Decimal128 scale 2 -> 0, precision 38. 2.50->3, -2.50->-3 (exact half away); 2.49->2.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&d128_bytes(250));
        bytes.extend_from_slice(&d128_bytes(-250));
        bytes.extend_from_slice(&d128_bytes(249));
        let mut b = buf(&allocator, &bytes);
        convert_decimal_in_place(&mut b, ColumnTypeTag::Decimal128, 2, 0, 38).unwrap();
        assert_eq!(read_d128(b.as_slice(), 0), 3);
        assert_eq!(read_d128(b.as_slice(), 1), -3);
        assert_eq!(read_d128(b.as_slice(), 2), 2);
    }
}

#[cfg(test)]
mod copy_columns_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet::error::ParquetErrorReason;

    #[test]
    fn retained_capacity_counts_spare_storage_and_varchar_pages() {
        let state = TestAllocatorState::new();
        let mut buffers = RowGroupBuffers::new(state.allocator());
        buffers.ensure_n_columns(1).unwrap();
        let descriptors = buffers.retained_capacity(true);
        assert_eq!(0, buffers.retained_capacity(false));
        let col = &mut buffers.column_bufs[0];
        col.data_vec.reserve(321).unwrap();
        col.aux_vec.reserve(160).unwrap();
        col.top_rows.reserve(8).unwrap();
        col.page_buffers.push(Vec::with_capacity(1000));
        col.refresh_ptrs().unwrap();
        let page_descriptors = col.page_buffers.capacity() * size_of::<Vec<u8>>();
        let payload = 321 + 160 + 8 * size_of::<[u64; 2]>() + 1000;
        assert_eq!(payload, buffers.retained_capacity(false));
        assert_eq!(
            payload + descriptors + page_descriptors,
            buffers.retained_capacity(true)
        );
    }

    /// `copy_first_n_columns` does not carry a VarcharSlice column's retained `page_buffers`,
    /// so a source column still holding them must be rejected. Silently dropping them would
    /// leave the destination's aux pointers dangling -- a release-build use-after-free during
    /// the subsequent encode -- which the old `debug_assert` did not prevent in production.
    #[test]
    fn copy_first_n_columns_rejects_varchar_slice_page_buffers() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut src = RowGroupBuffers::new(allocator.clone());
        src.ensure_n_columns(1).unwrap();
        // Stand in for a decoded VarcharSlice column whose aux entries point into these pages.
        src.column_bufs[0].page_buffers.push(vec![0u8; 32]);
        src.column_bufs[0].refresh_ptrs().unwrap();
        assert_ne!(src.column_bufs[0].page_buffers_size, 0);

        // map the Ok value to () so unwrap_err doesn't require RowGroupBuffers: Debug.
        let err = src
            .copy_first_n_columns(1, allocator)
            .map(|_| ())
            .unwrap_err();
        assert!(matches!(err.reason(), ParquetErrorReason::InvalidLayout));
        assert!(err
            .to_string()
            .contains("does not carry VarcharSlice page buffers"));
    }

    /// A materialized column (no retained page buffers -- the only kind the export path
    /// requests) copies into self-owned storage, a distinct allocation with identical bytes.
    #[test]
    fn copy_first_n_columns_copies_materialized_column() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut src = RowGroupBuffers::new(allocator.clone());
        src.ensure_n_columns(1).unwrap();
        src.column_bufs[0]
            .data_vec
            .extend_from_slice(&[1u8, 2, 3, 4])
            .unwrap();
        src.column_bufs[0]
            .aux_vec
            .extend_from_slice(&[10u8, 20])
            .unwrap();
        src.column_bufs[0].refresh_ptrs().unwrap();

        let dst = src.copy_first_n_columns(1, allocator).unwrap();
        let dst_col = &dst.column_buffers()[0];
        assert_eq!(dst_col.data_size, 4);
        assert_eq!(dst_col.aux_size, 2);
        // Distinct allocations from the source.
        assert_ne!(dst_col.data_ptr, src.column_bufs[0].data_ptr);
        assert_ne!(dst_col.aux_ptr, src.column_bufs[0].aux_ptr);
        // SAFETY: dst owns data_vec/aux_vec; the copy filled the recorded sizes at the ptrs.
        let data = unsafe { std::slice::from_raw_parts(dst_col.data_ptr, dst_col.data_size) };
        let aux = unsafe { std::slice::from_raw_parts(dst_col.aux_ptr, dst_col.aux_size) };
        assert_eq!(data, &[1u8, 2, 3, 4]);
        assert_eq!(aux, &[10u8, 20]);
    }
}

#[cfg(test)]
mod column_top_zero_tests {
    use super::*;

    fn qdb_type(tag: ColumnTypeTag) -> i32 {
        tag as i32
    }

    #[test]
    fn has_matchable_zero_nulls_needs_both_a_zero_decoding_type_and_nulls() {
        // BYTE, SHORT and CHAR all decode a column top to a matchable 0.
        assert!(ParquetDecoder::has_matchable_zero_nulls(
            qdb_type(ColumnTypeTag::Byte),
            true
        ));
        assert!(ParquetDecoder::has_matchable_zero_nulls(
            qdb_type(ColumnTypeTag::Short),
            true
        ));
        // No nulls in the row group means no column top to account for.
        assert!(!ParquetDecoder::has_matchable_zero_nulls(
            qdb_type(ColumnTypeTag::Byte),
            false
        ));
        assert!(!ParquetDecoder::has_matchable_zero_nulls(
            qdb_type(ColumnTypeTag::Short),
            false
        ));
        // CHAR shares the zero decoding: c = null::char compiles to an ordinary equality on 0.
        assert!(ParquetDecoder::has_matchable_zero_nulls(
            qdb_type(ColumnTypeTag::Char),
            true
        ));
        // Everything else has a null sentinel the existing has_nulls checks already handle.
        for tag in [
            ColumnTypeTag::Boolean,
            ColumnTypeTag::Int,
            ColumnTypeTag::Long,
            ColumnTypeTag::Date,
            ColumnTypeTag::Timestamp,
            ColumnTypeTag::Float,
            ColumnTypeTag::Double,
            ColumnTypeTag::IPv4,
            ColumnTypeTag::GeoByte,
            ColumnTypeTag::GeoShort,
        ] {
            assert!(
                !ParquetDecoder::has_matchable_zero_nulls(qdb_type(tag), true),
                "{tag:?} must keep the existing sentinel handling"
            );
        }
    }

    #[test]
    fn has_matchable_zero_nulls_ignores_the_high_type_bits() {
        // qdb_column_type packs extra information above the low byte.
        let packed = qdb_type(ColumnTypeTag::Byte) | (7 << 8);
        assert!(ParquetDecoder::has_matchable_zero_nulls(packed, true));
    }

    #[test]
    fn widen_int32_stats_pulls_the_range_over_zero() {
        let mut min_buf = [0u8; 4];
        let mut max_buf = [0u8; 4];
        let min = 5i32.to_le_bytes();
        let max = 6i32.to_le_bytes();
        let (widened_min, widened_max) = ParquetDecoder::widen_int32_stats_to_include_zero(
            Some(&min),
            Some(&max),
            &mut min_buf,
            &mut max_buf,
        );
        assert_eq!(
            i32::from_le_bytes(widened_min.unwrap().try_into().unwrap()),
            0
        );
        assert_eq!(
            i32::from_le_bytes(widened_max.unwrap().try_into().unwrap()),
            6
        );
    }

    #[test]
    fn widen_int32_stats_pulls_a_negative_range_up_to_zero() {
        let mut min_buf = [0u8; 4];
        let mut max_buf = [0u8; 4];
        let min = (-6i32).to_le_bytes();
        let max = (-5i32).to_le_bytes();
        let (widened_min, widened_max) = ParquetDecoder::widen_int32_stats_to_include_zero(
            Some(&min),
            Some(&max),
            &mut min_buf,
            &mut max_buf,
        );
        assert_eq!(
            i32::from_le_bytes(widened_min.unwrap().try_into().unwrap()),
            -6
        );
        assert_eq!(
            i32::from_le_bytes(widened_max.unwrap().try_into().unwrap()),
            0
        );
    }

    #[test]
    fn widen_int32_stats_leaves_a_range_that_already_spans_zero() {
        let mut min_buf = [0u8; 4];
        let mut max_buf = [0u8; 4];
        let min = (-1i32).to_le_bytes();
        let max = 1i32.to_le_bytes();
        let (widened_min, widened_max) = ParquetDecoder::widen_int32_stats_to_include_zero(
            Some(&min),
            Some(&max),
            &mut min_buf,
            &mut max_buf,
        );
        assert_eq!(
            i32::from_le_bytes(widened_min.unwrap().try_into().unwrap()),
            -1
        );
        assert_eq!(
            i32::from_le_bytes(widened_max.unwrap().try_into().unwrap()),
            1
        );
    }

    #[test]
    fn widen_int32_stats_passes_through_what_it_cannot_parse() {
        let mut min_buf = [0u8; 4];
        let mut max_buf = [0u8; 4];
        // A missing statistic: the callers already decline to prune on it.
        let max = 6i32.to_le_bytes();
        let (widened_min, widened_max) = ParquetDecoder::widen_int32_stats_to_include_zero(
            None,
            Some(&max),
            &mut min_buf,
            &mut max_buf,
        );
        assert!(widened_min.is_none());
        assert_eq!(
            i32::from_le_bytes(widened_max.unwrap().try_into().unwrap()),
            6
        );

        // A width the INT32 arms cannot decode either.
        let mut min_buf = [0u8; 4];
        let mut max_buf = [0u8; 4];
        let wide_min = 5i64.to_le_bytes();
        let wide_max = 6i64.to_le_bytes();
        let (widened_min, widened_max) = ParquetDecoder::widen_int32_stats_to_include_zero(
            Some(&wide_min),
            Some(&wide_max),
            &mut min_buf,
            &mut max_buf,
        );
        assert_eq!(widened_min.unwrap(), &wide_min[..]);
        assert_eq!(widened_max.unwrap(), &wide_max[..]);

        // Inverted bounds (min > max, e.g. from an unsigned writer straddling the sign bit) must
        // pass through untouched rather than collapse to [0, 0].
        let mut min_buf = [0u8; 4];
        let mut max_buf = [0u8; 4];
        let inv_min = 5i32.to_le_bytes();
        let inv_max = (-1i32).to_le_bytes();
        let (widened_min, widened_max) = ParquetDecoder::widen_int32_stats_to_include_zero(
            Some(&inv_min),
            Some(&inv_max),
            &mut min_buf,
            &mut max_buf,
        );
        assert_eq!(widened_min.unwrap(), &inv_min[..]);
        assert_eq!(widened_max.unwrap(), &inv_max[..]);
    }
    #[test]
    fn is_null_free_type_covers_boolean_byte_and_short() {
        // These three have no NULL at all, so IS NOT NULL is a constant TRUE and a wholly
        // column-top row group must NOT be skipped for it.
        assert!(ParquetDecoder::is_null_free_type(qdb_type(
            ColumnTypeTag::Boolean
        )));
        assert!(ParquetDecoder::is_null_free_type(qdb_type(
            ColumnTypeTag::Byte
        )));
        assert!(ParquetDecoder::is_null_free_type(qdb_type(
            ColumnTypeTag::Short
        )));
        // CHAR decodes its column top to (char) 0, which IS its NULL, so the skip is correct there.
        for tag in [
            ColumnTypeTag::Char,
            ColumnTypeTag::Int,
            ColumnTypeTag::Long,
            ColumnTypeTag::IPv4,
            ColumnTypeTag::GeoByte,
            ColumnTypeTag::GeoShort,
        ] {
            assert!(
                !ParquetDecoder::is_null_free_type(qdb_type(tag)),
                "{tag:?} has a NULL representation"
            );
        }
    }

    #[test]
    fn has_no_sql_nulls_questdb_fast_path_and_exclusions() {
        // Types whose SQL NULLs QuestDB always writes at def-level 0 take the `is_written_by_questdb`
        // fast path even without min/max bounds, while external files must decline without bounds.
        for (col_type, phys) in [
            (qdb_type(ColumnTypeTag::Int), PhysicalType::Int32),
            (qdb_type(ColumnTypeTag::IPv4), PhysicalType::Int32),
            (qdb_type(ColumnTypeTag::Long), PhysicalType::Int64),
            (qdb_type(ColumnTypeTag::Date), PhysicalType::Int64),
            (qdb_type(ColumnTypeTag::Timestamp), PhysicalType::Int64),
            (
                qdb_type(ColumnTypeTag::Timestamp) | (QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG << 8),
                PhysicalType::Int64,
            ),
            (
                ColumnType::new_decimal(9, 2).unwrap().code(),
                PhysicalType::Int32,
            ),
            (
                ColumnType::new_decimal(18, 2).unwrap().code(),
                PhysicalType::Int64,
            ),
            (
                qdb_type(ColumnTypeTag::Uuid),
                PhysicalType::FixedLenByteArray(16),
            ),
            (
                qdb_type(ColumnTypeTag::Long128),
                PhysicalType::FixedLenByteArray(16),
            ),
            (
                qdb_type(ColumnTypeTag::Long256),
                PhysicalType::FixedLenByteArray(32),
            ),
            (
                qdb_type(ColumnTypeTag::GeoByte) | (5 << 8),
                PhysicalType::Int32,
            ),
            (
                qdb_type(ColumnTypeTag::GeoShort) | (10 << 8),
                PhysicalType::Int32,
            ),
            (
                qdb_type(ColumnTypeTag::GeoInt) | (20 << 8),
                PhysicalType::Int32,
            ),
            (
                qdb_type(ColumnTypeTag::GeoLong) | (40 << 8),
                PhysicalType::Int64,
            ),
            (qdb_type(ColumnTypeTag::Binary), PhysicalType::ByteArray),
        ] {
            assert!(
                ParquetDecoder::has_no_sql_nulls(col_type, &phys, Some(0), None, None, true),
                "QuestDB-written col_type={col_type} {phys:?} with null_count=0 must prove no SQL nulls"
            );
            assert!(
                !ParquetDecoder::has_no_sql_nulls(col_type, &phys, Some(0), None, None, false),
                "external col_type={col_type} {phys:?} without bounds must decline"
            );
            assert!(
                !ParquetDecoder::has_no_sql_nulls(col_type, &phys, Some(1), None, None, true),
                "non-zero null_count must decline for col_type={col_type}"
            );
        }

        // Sentinel-free types need only null_count == 0 regardless of writer.
        for (col_type, phys) in [
            (qdb_type(ColumnTypeTag::Boolean), PhysicalType::Boolean),
            (qdb_type(ColumnTypeTag::Byte), PhysicalType::Int32),
            (qdb_type(ColumnTypeTag::Short), PhysicalType::Int32),
            (qdb_type(ColumnTypeTag::String), PhysicalType::ByteArray),
            (qdb_type(ColumnTypeTag::Varchar), PhysicalType::ByteArray),
            (qdb_type(ColumnTypeTag::Symbol), PhysicalType::ByteArray),
            (qdb_type(ColumnTypeTag::Date), PhysicalType::Int32),
        ] {
            assert!(
                ParquetDecoder::has_no_sql_nulls(col_type, &phys, Some(0), None, None, false),
                "col_type={col_type} {phys:?} with null_count=0 should prove no SQL nulls"
            );
            assert!(
                ParquetDecoder::has_no_sql_nulls(col_type, &phys, Some(0), None, None, true),
                "col_type={col_type} {phys:?} with null_count=0 should prove no SQL nulls"
            );
        }

        // CHAR, FLOAT, DOUBLE and ARRAY must NEVER take the `is_written_by_questdb` shortcut
        // without bounds: CHAR stores (char) 0 at def-level 1, FLOAT/DOUBLE store +/-Infinity at
        // def-level 1, and ARRAY's leaf null_count is element-level rather than top-level.
        let array_type = qdb_core::col_type::encode_array_type(ColumnTypeTag::Double, 1)
            .unwrap()
            .code();
        for (col_type, phys) in [
            (qdb_type(ColumnTypeTag::Char), PhysicalType::Int32),
            (qdb_type(ColumnTypeTag::Float), PhysicalType::Float),
            (qdb_type(ColumnTypeTag::Double), PhysicalType::Double),
            (array_type, PhysicalType::Double),
            (array_type, PhysicalType::ByteArray),
        ] {
            assert!(
                !ParquetDecoder::has_no_sql_nulls(col_type, &phys, Some(0), None, None, true),
                "col_type={col_type} {phys:?} must not take is_written_by_questdb shortcut"
            );
            assert!(
                !ParquetDecoder::has_no_sql_nulls(col_type, &phys, Some(0), None, None, false),
                "col_type={col_type} {phys:?} without bounds must decline"
            );
        }

        // Inverted finite float/double bounds must also decline even when written by QuestDB.
        assert!(!ParquetDecoder::has_no_sql_nulls(
            qdb_type(ColumnTypeTag::Float),
            &PhysicalType::Float,
            Some(0),
            Some(&5.0f32.to_le_bytes()),
            Some(&1.0f32.to_le_bytes()),
            true,
        ));
        assert!(!ParquetDecoder::has_no_sql_nulls(
            qdb_type(ColumnTypeTag::Double),
            &PhysicalType::Double,
            Some(0),
            Some(&5.0f64.to_le_bytes()),
            Some(&1.0f64.to_le_bytes()),
            true,
        ));
    }
}

#[cfg(test)]
mod decimal_pruning_tests {
    use super::*;

    const NULL: Option<i128> = None;
    const MIN: i128 = -150;
    const MAX: i128 = 250;
    // DECIMAL16, DECIMAL64 and DECIMAL256: narrower than, as wide as and wider than the stats.
    const WIDTHS: [usize; 3] = [2, 8, 32];

    fn physical_types() -> [PhysicalType; 5] {
        [
            PhysicalType::Int32,
            PhysicalType::Int64,
            PhysicalType::FixedLenByteArray(5),
            PhysicalType::FixedLenByteArray(16),
            PhysicalType::ByteArray,
        ]
    }

    fn decimal_type(width: usize) -> i32 {
        let precision = match width {
            2 => 4,
            8 => 18,
            _ => 40,
        };
        ColumnType::new_decimal(precision, 2).unwrap().code()
    }

    /// Encodes filter values the way `ParquetRowGroupFilter` does: big-endian two's complement
    /// at the width of the QuestDB decimal type.
    fn filter_values(width: usize, values: &[Option<i128>]) -> Vec<u8> {
        let mut buf = Vec::new();
        for value in values {
            match value {
                Some(v) => {
                    let fill = if *v < 0 { 0xFF } else { 0x00 };
                    buf.extend(std::iter::repeat_n(fill, width.saturating_sub(16)));
                    buf.extend_from_slice(&v.to_be_bytes()[16 - width.min(16)..]);
                }
                None => {
                    buf.push(0x80);
                    buf.extend(std::iter::repeat_n(0, width - 1));
                }
            }
        }
        buf
    }

    fn desc(buf: &[u8], count: usize) -> ColumnFilterValues {
        ColumnFilterValues {
            count: count as u32,
            ptr: buf.as_ptr() as u64,
            buf_end: buf.as_ptr() as u64 + buf.len() as u64,
        }
    }

    /// Encodes a statistic the way an external writer stores it: INT32 and INT64 plain
    /// little-endian, FIXED_LEN_BYTE_ARRAY big-endian at its length, BYTE_ARRAY big-endian in
    /// more bytes than the value needs.
    fn stat(physical_type: &PhysicalType, value: i128) -> Vec<u8> {
        match physical_type {
            PhysicalType::Int32 => (value as i32).to_le_bytes().to_vec(),
            PhysicalType::Int64 => (value as i64).to_le_bytes().to_vec(),
            PhysicalType::FixedLenByteArray(size) => value.to_be_bytes()[16 - size..].to_vec(),
            _ => value.to_be_bytes()[12..].to_vec(),
        }
    }

    fn range_skips(
        physical_type: &PhysicalType,
        width: usize,
        op: u8,
        values: &[Option<i128>],
    ) -> bool {
        let buf = filter_values(width, values);
        let (min, max) = (stat(physical_type, MIN), stat(physical_type, MAX));
        ParquetDecoder::value_outside_range(
            physical_type,
            &desc(&buf, values.len()),
            Some(width),
            false,
            false,
            op,
            Some(&min),
            Some(&max),
        )
        .unwrap()
    }

    fn equality_skips(
        physical_type: &PhysicalType,
        width: usize,
        has_nulls: bool,
        values: &[Option<i128>],
    ) -> bool {
        let buf = filter_values(width, values);
        let (min, max) = (stat(physical_type, MIN), stat(physical_type, MAX));
        ParquetDecoder::all_values_outside_min_max_with_stats(
            physical_type,
            &desc(&buf, values.len()),
            has_nulls,
            Some(width),
            false,
            false,
            Some(&min),
            Some(&max),
        )
        .unwrap()
    }

    fn bloom_absent(
        bitset: &[u8],
        physical_type: &PhysicalType,
        width: usize,
        has_nulls: bool,
        values: &[Option<i128>],
    ) -> bool {
        let buf = filter_values(width, values);
        ParquetDecoder::all_values_absent_from_bloom(
            bitset,
            physical_type,
            &desc(&buf, values.len()),
            has_nulls,
            false,
            decimal_type(width),
        )
        .unwrap()
    }

    #[test]
    fn decimal_filter_size_follows_the_questdb_type() {
        for width in WIDTHS {
            assert_eq!(
                ParquetDecoder::decimal_filter_size(decimal_type(width)),
                Some(width)
            );
        }
        assert_eq!(
            ParquetDecoder::decimal_filter_size(ColumnTypeTag::Long as i32),
            None
        );
    }

    #[test]
    fn range_bounds_compare_across_physical_widths() {
        for physical_type in physical_types() {
            for width in WIDTHS {
                let skips =
                    |op, values: &[Option<i128>]| range_skips(&physical_type, width, op, values);
                let case = format!("{physical_type:?} at width {width}");
                assert!(skips(FILTER_OP_LT, &[Some(MIN)]), "{case}");
                assert!(!skips(FILTER_OP_LT, &[Some(MIN + 1)]), "{case}");
                assert!(skips(FILTER_OP_LE, &[Some(MIN - 1)]), "{case}");
                assert!(!skips(FILTER_OP_LE, &[Some(MIN)]), "{case}");
                assert!(skips(FILTER_OP_GT, &[Some(MAX)]), "{case}");
                assert!(!skips(FILTER_OP_GT, &[Some(MAX - 1)]), "{case}");
                assert!(skips(FILTER_OP_GE, &[Some(MAX + 1)]), "{case}");
                assert!(!skips(FILTER_OP_GE, &[Some(MAX)]), "{case}");
                assert!(
                    skips(FILTER_OP_BETWEEN, &[Some(300), Some(MAX + 1)]),
                    "{case}"
                );
                assert!(
                    skips(FILTER_OP_BETWEEN, &[Some(MIN - 1), Some(-200)]),
                    "{case}"
                );
                assert!(
                    !skips(FILTER_OP_BETWEEN, &[Some(MAX + 1), Some(MAX)]),
                    "{case}"
                );
                assert!(
                    !skips(FILTER_OP_BETWEEN, &[Some(MIN - 1), Some(MIN)]),
                    "{case}"
                );
                assert!(!skips(FILTER_OP_LT, &[NULL]), "{case}");
                assert!(!skips(FILTER_OP_BETWEEN, &[NULL, Some(-1000)]), "{case}");
                assert!(!skips(FILTER_OP_BETWEEN, &[Some(-1000), NULL]), "{case}");
                assert!(!skips(FILTER_OP_EQ, &[Some(MAX + 1)]), "{case}");
            }
        }
    }

    #[test]
    fn equality_values_compare_across_physical_widths() {
        for physical_type in physical_types() {
            for width in WIDTHS {
                let skips = |has_nulls, values: &[Option<i128>]| {
                    equality_skips(&physical_type, width, has_nulls, values)
                };
                let case = format!("{physical_type:?} at width {width}");
                assert!(skips(false, &[Some(MIN - 1), Some(MAX + 1)]), "{case}");
                assert!(!skips(false, &[Some(MIN - 1), Some(MIN)]), "{case}");
                assert!(!skips(false, &[Some(MAX + 1), Some(MAX)]), "{case}");
                assert!(!skips(false, &[Some(0)]), "{case}");
                assert!(skips(false, &[NULL, Some(1000)]), "{case}");
                assert!(!skips(true, &[NULL]), "{case}");
            }
        }
    }

    #[test]
    fn statistics_of_the_wrong_length_never_prune() {
        let buf = filter_values(8, &[Some(1000)]);
        for (physical_type, bad) in [
            (PhysicalType::Int32, vec![0u8; 8]),
            (PhysicalType::Int64, vec![0u8; 4]),
            (PhysicalType::FixedLenByteArray(5), vec![0u8; 4]),
            (PhysicalType::ByteArray, vec![]),
            (PhysicalType::Double, vec![0u8; 8]),
        ] {
            assert!(!ParquetDecoder::value_outside_range(
                &physical_type,
                &desc(&buf, 1),
                Some(8),
                false,
                false,
                FILTER_OP_GT,
                Some(&bad),
                Some(&bad),
            )
            .unwrap());
            assert!(!ParquetDecoder::all_values_outside_min_max_with_stats(
                &physical_type,
                &desc(&buf, 1),
                false,
                Some(8),
                false,
                false,
                Some(&bad),
                Some(&bad),
            )
            .unwrap());
        }
    }

    #[test]
    fn bloom_probe_hashes_the_physical_encoding() {
        for physical_type in [
            PhysicalType::Int32,
            PhysicalType::Int64,
            PhysicalType::FixedLenByteArray(5),
        ] {
            let hash = |v: i128| match physical_type {
                PhysicalType::Int32 => parquet2::bloom_filter::hash_native(v as i32),
                PhysicalType::Int64 => parquet2::bloom_filter::hash_native(v as i64),
                _ => parquet2::bloom_filter::hash_byte(&v.to_be_bytes()[11..]),
            };
            let mut bitset = vec![0u8; 32];
            parquet2::bloom_filter::insert(&mut bitset, hash(MAX));
            parquet2::bloom_filter::insert(&mut bitset, hash(MIN));
            for width in WIDTHS {
                let absent = |has_nulls, values: &[Option<i128>]| {
                    bloom_absent(&bitset, &physical_type, width, has_nulls, values)
                };
                let case = format!("{physical_type:?} at width {width}");
                assert!(!absent(false, &[Some(MAX)]), "{case}");
                assert!(!absent(false, &[Some(MIN)]), "{case}");
                assert!(absent(false, &[Some(MAX - 1), Some(0)]), "{case}");
                assert!(absent(false, &[NULL]), "{case}");
                assert!(!absent(true, &[NULL]), "{case}");
            }
        }
    }

    #[test]
    fn bloom_probe_treats_a_value_wider_than_the_column_as_absent() {
        let physical_type = PhysicalType::FixedLenByteArray(1);
        let mut bitset = vec![0u8; 32];
        parquet2::bloom_filter::insert(&mut bitset, parquet2::bloom_filter::hash_byte([0x2C]));
        // 300 = 0x012C: its low byte is in the set, but no FIXED_LEN_BYTE_ARRAY(1) row holds it.
        assert!(bloom_absent(
            &bitset,
            &physical_type,
            8,
            false,
            &[Some(300)]
        ));
        assert!(!bloom_absent(
            &bitset,
            &physical_type,
            8,
            false,
            &[Some(0x2C)]
        ));
    }

    #[test]
    fn bloom_probe_declines_byte_array_decimals() {
        let mut bitset = vec![0u8; 32];
        parquet2::bloom_filter::insert(
            &mut bitset,
            parquet2::bloom_filter::hash_byte([0x00, 0xFA]),
        );
        for value in [MAX, MAX - 1] {
            assert!(!bloom_absent(
                &bitset,
                &PhysicalType::ByteArray,
                8,
                false,
                &[Some(value)]
            ));
        }
    }

    #[test]
    fn resize_signed_be_sign_extends_and_rejects_values_that_do_not_fit() {
        let mut wide = [0u8; 4];
        assert!(resize_signed_be(&[0xFF, 0x6A], &mut wide));
        assert_eq!(wide, (-150i32).to_be_bytes());
        let mut narrow = [0u8; 1];
        for (value, fits) in [
            (127i64, true),
            (-128, true),
            (128, false),
            (-129, false),
            (-1, true),
        ] {
            assert_eq!(
                resize_signed_be(&value.to_be_bytes(), &mut narrow),
                fits,
                "{value}"
            );
            if fits {
                assert_eq!(narrow[0] as i8 as i64, value);
            }
        }
    }
}

#[cfg(test)]
mod legacy_stats_tests {
    use super::*;

    fn stats(
        min: Option<&[u8]>,
        max: Option<&[u8]>,
        min_value: Option<&[u8]>,
        max_value: Option<&[u8]>,
    ) -> parquet_format_safe::Statistics {
        parquet_format_safe::Statistics {
            max: max.map(<[u8]>::to_vec),
            min: min.map(<[u8]>::to_vec),
            null_count: Some(0),
            distinct_count: None,
            max_value: max_value.map(<[u8]>::to_vec),
            min_value: min_value.map(<[u8]>::to_vec),
            is_max_value_exact: None,
            is_min_value_exact: None,
        }
    }

    #[test]
    fn deprecated_bounds_serve_signed_numeric_types_only() {
        let deprecated = stats(Some(b"lo"), Some(b"hi"), None, None);
        for (physical_type, tag) in [
            (PhysicalType::Int32, ColumnTypeTag::Int),
            (PhysicalType::Int32, ColumnTypeTag::Date),
            (PhysicalType::Int64, ColumnTypeTag::Long),
            (PhysicalType::Int64, ColumnTypeTag::Decimal64),
        ] {
            assert_eq!(
                ParquetDecoder::comparable_min_max(Some(&deprecated), &physical_type, tag as i32),
                (Some(&b"lo"[..]), Some(&b"hi"[..])),
                "{physical_type:?} {tag:?}"
            );
        }
        for (physical_type, tag) in [
            (PhysicalType::Float, ColumnTypeTag::Float),
            (PhysicalType::Double, ColumnTypeTag::Double),
            (PhysicalType::Int32, ColumnTypeTag::IPv4),
            (PhysicalType::ByteArray, ColumnTypeTag::Varchar),
            (PhysicalType::ByteArray, ColumnTypeTag::Binary),
            (PhysicalType::FixedLenByteArray(16), ColumnTypeTag::Uuid),
            (PhysicalType::FixedLenByteArray(5), ColumnTypeTag::Decimal64),
            (PhysicalType::Boolean, ColumnTypeTag::Boolean),
        ] {
            assert_eq!(
                ParquetDecoder::comparable_min_max(Some(&deprecated), &physical_type, tag as i32),
                (None, None),
                "{physical_type:?} {tag:?}"
            );
        }
    }

    #[test]
    fn current_bounds_serve_every_type() {
        let current = stats(Some(b"lo"), Some(b"hi"), Some(b"a"), Some(b"z"));
        for (physical_type, tag) in [
            (PhysicalType::Int64, ColumnTypeTag::Long),
            (PhysicalType::Float, ColumnTypeTag::Float),
            (PhysicalType::Double, ColumnTypeTag::Double),
            (PhysicalType::Int32, ColumnTypeTag::IPv4),
            (PhysicalType::ByteArray, ColumnTypeTag::Varchar),
            (PhysicalType::FixedLenByteArray(16), ColumnTypeTag::Uuid),
        ] {
            assert_eq!(
                ParquetDecoder::comparable_min_max(Some(&current), &physical_type, tag as i32),
                (Some(&b"a"[..]), Some(&b"z"[..])),
                "{physical_type:?} {tag:?}"
            );
        }
        assert_eq!(
            ParquetDecoder::comparable_min_max(
                None,
                &PhysicalType::Int64,
                ColumnTypeTag::Long as i32
            ),
            (None, None)
        );
    }
}

#[cfg(test)]
mod range_bounds_tests {
    use super::*;

    fn desc(buf: &[u8], count: usize) -> ColumnFilterValues {
        ColumnFilterValues {
            count: count as u32,
            ptr: buf.as_ptr() as u64,
            buf_end: buf.as_ptr() as u64 + buf.len() as u64,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn assert_no_prune_all_ops(
        physical_type: &PhysicalType,
        decimal_size: Option<usize>,
        is_ipv4: bool,
        is_date: bool,
        min_bytes: &[u8],
        max_bytes: &[u8],
        single_val: &[u8],
        between_vals: &[u8],
        label: &str,
    ) {
        assert!(
            !ParquetDecoder::all_values_outside_min_max_with_stats(
                physical_type,
                &desc(single_val, 1),
                false,
                decimal_size,
                is_ipv4,
                is_date,
                Some(min_bytes),
                Some(max_bytes),
            )
            .unwrap(),
            "{label}: EQ must not prune with inverted bounds"
        );
        for op in [FILTER_OP_LT, FILTER_OP_LE, FILTER_OP_GT, FILTER_OP_GE] {
            assert!(
                !ParquetDecoder::value_outside_range(
                    physical_type,
                    &desc(single_val, 1),
                    decimal_size,
                    is_ipv4,
                    is_date,
                    op,
                    Some(min_bytes),
                    Some(max_bytes),
                )
                .unwrap(),
                "{label}: op {op} must not prune with inverted bounds"
            );
        }
        assert!(
            !ParquetDecoder::value_outside_range(
                physical_type,
                &desc(between_vals, 2),
                decimal_size,
                is_ipv4,
                is_date,
                FILTER_OP_BETWEEN,
                Some(min_bytes),
                Some(max_bytes),
            )
            .unwrap(),
            "{label}: BETWEEN must not prune with inverted bounds"
        );
    }

    #[test]
    fn non_decimal_fixed_bytes_do_not_prove_range_exclusion() {
        // A raw byte comparison cannot establish SQL order for UUID, LONG128 or LONG256.
        for width in [16, 32] {
            let ty = PhysicalType::FixedLenByteArray(width);
            let min = vec![0x40; width];
            let max = vec![0x60; width];
            let low = vec![0x10; width];
            let high = vec![0x70; width];
            let le_null = i64::MIN.to_le_bytes().repeat(width / 8);
            let be_null = i64::MIN.to_be_bytes().repeat(width / 8);
            let check = |op, values: &[u8]| {
                assert!(
                    !ParquetDecoder::value_outside_range(
                        &ty,
                        &desc(values, values.len() / width),
                        None,
                        false,
                        false,
                        op,
                        Some(&min),
                        Some(&max),
                    )
                    .unwrap(),
                    "width {width}, op {op}, values {values:?}"
                );
            };
            check(FILTER_OP_LT, &low);
            check(FILTER_OP_LE, &low);
            check(FILTER_OP_GT, &high);
            check(FILTER_OP_GE, &high);
            check(FILTER_OP_LT, &le_null);
            check(FILTER_OP_GT, &be_null);
            for pair in [[&low, &low], [&high, &be_null], [&le_null, &low]] {
                check(
                    FILTER_OP_BETWEEN,
                    &[pair[0].as_slice(), pair[1].as_slice()].concat(),
                );
            }
        }
    }

    #[test]
    fn uuid_between_prunes_unsigned_128_ranges_and_rejects_nulls_and_bad_bounds() {
        let ty = PhysicalType::FixedLenByteArray(16);
        let uuid_be = |hi: u64, lo: u64| -> [u8; 16] {
            let mut out = [0u8; 16];
            out[..8].copy_from_slice(&hi.to_be_bytes());
            out[8..].copy_from_slice(&lo.to_be_bytes());
            out
        };
        let min_stat = uuid_be(0x7FFF_FFFF_FFFF_FFFF, 0);
        let max_stat = uuid_be(0x8000_0000_0000_0010, 0);
        let check = |a: [u8; 16], b: [u8; 16]| -> bool {
            let buf = [a.as_slice(), b.as_slice()].concat();
            ParquetDecoder::uuid_outside_between_range(
                &ty,
                &desc(&buf, 2),
                Some(&min_stat),
                Some(&max_stat),
            )
            .unwrap()
        };

        // Strictly below min_stat (positive hi < 0x7FFF...) -> prunes!
        assert!(check(
            uuid_be(0x0000_0000_0000_0001, 0),
            uuid_be(0x7FFF_FFFF_FFFF_FFFE, u64::MAX)
        ));
        // Strictly above max_stat (unsigned high-bit hi > 0x8000...0010!) -> prunes!
        assert!(check(
            uuid_be(0x8000_0000_0000_0011, 0),
            uuid_be(u64::MAX, u64::MAX)
        ));
        // Swapped (hi, lo) bounds still prune disjoint ranges!
        assert!(check(
            uuid_be(u64::MAX, u64::MAX),
            uuid_be(0x8000_0000_0000_0011, 0)
        ));
        // Overlapping / boundary-touching ranges do NOT prune!
        assert!(!check(uuid_be(0, 0), min_stat));
        assert!(!check(max_stat, uuid_be(u64::MAX, u64::MAX)));
        assert!(!check(
            uuid_be(0x8000_0000_0000_0005, 0),
            uuid_be(0x8000_0000_0000_0008, 0)
        ));
        // LE NULL sentinel bound never prunes!
        let mut le_null = [0u8; 16];
        le_null[..8].copy_from_slice(&i64::MIN.to_le_bytes());
        le_null[8..].copy_from_slice(&i64::MIN.to_le_bytes());
        assert!(!check(le_null, uuid_be(0x0000_0000_0000_0001, 0)));
        assert!(!check(uuid_be(u64::MAX, u64::MAX), le_null));
        // Inverted stats, malformed stat length, wrong physical type, or count != 2 never prune.
        let disjoint = [uuid_be(0, 1).as_slice(), uuid_be(0, 2).as_slice()].concat();
        assert!(!ParquetDecoder::uuid_outside_between_range(
            &ty,
            &desc(&disjoint, 2),
            Some(&max_stat),
            Some(&min_stat),
        )
        .unwrap());
        assert!(!ParquetDecoder::uuid_outside_between_range(
            &ty,
            &desc(&disjoint, 2),
            Some(&min_stat[..15]),
            Some(&max_stat),
        )
        .unwrap());
        assert!(!ParquetDecoder::uuid_outside_between_range(
            &PhysicalType::FixedLenByteArray(32),
            &desc(&disjoint, 2),
            Some(&min_stat),
            Some(&max_stat),
        )
        .unwrap());
        assert!(!ParquetDecoder::uuid_outside_between_range(
            &ty,
            &desc(&disjoint, 1),
            Some(&min_stat),
            Some(&max_stat),
        )
        .unwrap());
        // Truncated buf_end returns Err(InvalidLayout).
        let trunc = ColumnFilterValues {
            count: 2,
            ptr: disjoint.as_ptr() as u64,
            buf_end: disjoint.as_ptr() as u64 + 31,
        };
        assert!(ParquetDecoder::uuid_outside_between_range(
            &ty,
            &trunc,
            Some(&min_stat),
            Some(&max_stat),
        )
        .is_err());
    }

    #[test]
    fn inverted_bounds_never_prune_any_type() {
        // Signed Int32 (Int/Short/Byte/Char): min=10, max=-1 (e.g. unsigned stats straddling sign bit).
        let i32_single = 5i32.to_le_bytes();
        let i32_pair: Vec<u8> = [2i32, 8i32].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_no_prune_all_ops(
            &PhysicalType::Int32,
            None,
            false,
            false,
            &10i32.to_le_bytes(),
            &(-1i32).to_le_bytes(),
            &i32_single,
            &i32_pair,
            "Int32 signed",
        );

        // Date (Int32 days): min=100, max=50.
        let date_single = (75i64 * MILLIS_PER_DAY).to_le_bytes();
        let date_pair: Vec<u8> = [60i64 * MILLIS_PER_DAY, 80i64 * MILLIS_PER_DAY]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        assert_no_prune_all_ops(
            &PhysicalType::Int32,
            None,
            false,
            true,
            &100i32.to_le_bytes(),
            &50i32.to_le_bytes(),
            &date_single,
            &date_pair,
            "Int32 Date",
        );

        // IPv4 (unsigned Int32): signed writer wrote min=-1 (0xFFFF_FFFF), max=10.
        let ip_single = 5u32.to_le_bytes();
        let ip_pair: Vec<u8> = [2u32, 8u32].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_no_prune_all_ops(
            &PhysicalType::Int32,
            None,
            true,
            false,
            &(-1i32).to_le_bytes(),
            &10i32.to_le_bytes(),
            &ip_single,
            &ip_pair,
            "Int32 IPv4",
        );

        // Signed Int64 (Long/Timestamp/Date): min=10, max=-1 (e.g. UInt64 straddling sign bit).
        let i64_single = 5i64.to_le_bytes();
        let i64_pair: Vec<u8> = [2i64, 8i64].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_no_prune_all_ops(
            &PhysicalType::Int64,
            None,
            false,
            false,
            &10i64.to_le_bytes(),
            &(-1i64).to_le_bytes(),
            &i64_single,
            &i64_pair,
            "Int64 signed",
        );

        // Float: inverted and NaN bounds.
        let f32_single = 5.0f32.to_le_bytes();
        let f32_pair: Vec<u8> = [2.0f32, 8.0f32]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        assert_no_prune_all_ops(
            &PhysicalType::Float,
            None,
            false,
            false,
            &10.0f32.to_le_bytes(),
            &1.0f32.to_le_bytes(),
            &f32_single,
            &f32_pair,
            "Float inverted",
        );
        assert_no_prune_all_ops(
            &PhysicalType::Float,
            None,
            false,
            false,
            &f32::NAN.to_le_bytes(),
            &10.0f32.to_le_bytes(),
            &f32_single,
            &f32_pair,
            "Float NaN min",
        );

        // Double: inverted and NaN bounds.
        let f64_single = 5.0f64.to_le_bytes();
        let f64_pair: Vec<u8> = [2.0f64, 8.0f64]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        assert_no_prune_all_ops(
            &PhysicalType::Double,
            None,
            false,
            false,
            &10.0f64.to_le_bytes(),
            &1.0f64.to_le_bytes(),
            &f64_single,
            &f64_pair,
            "Double inverted",
        );
        assert_no_prune_all_ops(
            &PhysicalType::Double,
            None,
            false,
            false,
            &1.0f64.to_le_bytes(),
            &f64::NAN.to_le_bytes(),
            &f64_single,
            &f64_pair,
            "Double NaN max",
        );

        // ByteArray: min="z", max="a".
        let mut ba_single = Vec::new();
        ba_single.extend_from_slice(&1i32.to_le_bytes());
        ba_single.extend_from_slice(b"m");
        let mut ba_pair = Vec::new();
        ba_pair.extend_from_slice(&1i32.to_le_bytes());
        ba_pair.extend_from_slice(b"d");
        ba_pair.extend_from_slice(&1i32.to_le_bytes());
        ba_pair.extend_from_slice(b"p");
        assert_no_prune_all_ops(
            &PhysicalType::ByteArray,
            None,
            false,
            false,
            b"z",
            b"a",
            &ba_single,
            &ba_pair,
            "ByteArray",
        );

        // FixedLenByteArray(16) (UUID): min=0xFF.., max=0x11..
        let flba_single = [0x55u8; 16];
        let mut flba_pair = Vec::new();
        flba_pair.extend_from_slice(&[0x22u8; 16]);
        flba_pair.extend_from_slice(&[0x88u8; 16]);
        assert_no_prune_all_ops(
            &PhysicalType::FixedLenByteArray(16),
            None,
            false,
            false,
            &[0xFFu8; 16],
            &[0x11u8; 16],
            &flba_single,
            &flba_pair,
            "FixedLenByteArray(16)",
        );

        // Decimals across Int32, Int64, FLBA(5), ByteArray.
        let dec_single = 50i64.to_be_bytes();
        let dec_pair: Vec<u8> = [20i64, 80i64]
            .iter()
            .flat_map(|v| v.to_be_bytes())
            .collect();
        for (phys, min, max, name) in [
            (
                PhysicalType::Int32,
                100i32.to_le_bytes().to_vec(),
                (-10i32).to_le_bytes().to_vec(),
                "Decimal Int32",
            ),
            (
                PhysicalType::Int64,
                100i64.to_le_bytes().to_vec(),
                (-10i64).to_le_bytes().to_vec(),
                "Decimal Int64",
            ),
            (
                PhysicalType::FixedLenByteArray(5),
                100i64.to_be_bytes()[3..].to_vec(),
                (-10i64).to_be_bytes()[3..].to_vec(),
                "Decimal FLBA(5)",
            ),
            (
                PhysicalType::ByteArray,
                100i64.to_be_bytes().to_vec(),
                (-10i64).to_be_bytes().to_vec(),
                "Decimal ByteArray",
            ),
        ] {
            assert_no_prune_all_ops(
                &phys,
                Some(8),
                false,
                false,
                &min,
                &max,
                &dec_single,
                &dec_pair,
                name,
            );
        }
    }

    #[test]
    fn decode_row_group_filtered_v1_multipage_list_early_exit() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet::tests::ColumnTypeTagExt;
        use crate::parquet_read::{DecodeContext, ParquetDecoder, RowGroupBuffers};
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, Partition};
        use parquet2::write::Version;
        use qdb_core::col_type::{encode_array_type, ColumnTypeTag};
        use std::io::Cursor;

        let tas = TestAllocatorState::new();
        let arr_type = encode_array_type(ColumnTypeTag::Double, 1).unwrap();
        let row_count = 64usize;
        let ts: Vec<i64> = (0..row_count as i64).map(|i| i * 1_000).collect();
        let mut arr_data = Vec::new();
        let mut arr_aux = Vec::new();
        for i in 0..row_count {
            let off = arr_data.len();
            arr_data.extend_from_slice(&2u32.to_le_bytes()); // shape [2]
            arr_data.extend_from_slice(&0u32.to_le_bytes()); // pad
            arr_data.extend_from_slice(&(i as f64).to_le_bytes());
            arr_data.extend_from_slice(&((i * 10) as f64).to_le_bytes());
            let len = arr_data.len() - off;
            arr_aux.extend_from_slice(&(off as u64).to_le_bytes());
            arr_aux.extend_from_slice(&(len as u64).to_le_bytes());
        }

        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                Column::from_raw_data(
                    0,
                    "ts",
                    ColumnTypeTag::Timestamp.into_type().code(),
                    0,
                    row_count,
                    ts.as_ptr() as *const u8,
                    ts.len() * std::mem::size_of::<i64>(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    true,
                    false,
                    0,
                )
                .unwrap(),
                Column::from_raw_data(
                    1,
                    "arr",
                    arr_type.code(),
                    0,
                    row_count,
                    arr_data.as_ptr(),
                    arr_data.len(),
                    arr_aux.as_ptr(),
                    arr_aux.len(),
                    std::ptr::null(),
                    0,
                    false,
                    false,
                    0,
                )
                .unwrap(),
            ],
        };

        let mut bytes = Vec::new();
        ParquetWriter::new(Cursor::new(&mut bytes))
            .with_version(Version::V1)
            .with_data_page_size(Some(64))
            .with_raw_array_encoding(false)
            .finish(partition)
            .unwrap();

        let mut cursor = Cursor::new(bytes.as_slice());
        let decoder =
            ParquetDecoder::read(tas.allocator(), &mut cursor, bytes.len() as u64).unwrap();

        let read_arr = |bufs: &RowGroupBuffers, idx: usize| -> Option<[f64; 2]> {
            let base = idx * 16;
            let off = u64::from_le_bytes(
                bufs.column_bufs[0].aux_vec[base..base + 8]
                    .try_into()
                    .unwrap(),
            ) as usize;
            let len = u64::from_le_bytes(
                bufs.column_bufs[0].aux_vec[base + 8..base + 16]
                    .try_into()
                    .unwrap(),
            ) as usize;
            if len == 0 {
                return None;
            }
            assert_eq!(len, 24);
            let v0 = f64::from_le_bytes(
                bufs.column_bufs[0].data_vec[off + 8..off + 16]
                    .try_into()
                    .unwrap(),
            );
            let v1 = f64::from_le_bytes(
                bufs.column_bufs[0].data_vec[off + 16..off + 24]
                    .try_into()
                    .unwrap(),
            );
            Some([v0, v1])
        };

        // FILL_NULLS = false: filter matching page 0 only (exercises early-exit break).
        {
            let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let decoded = decoder
                .decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    0,
                    &[(1, arr_type)],
                    0,
                    0,
                    row_count as u32,
                    &[0, 1],
                )
                .unwrap();
            assert_eq!(decoded, 2);
            assert_eq!(read_arr(&bufs, 0), Some([0.0, 0.0]));
            assert_eq!(read_arr(&bufs, 1), Some([1.0, 10.0]));
        }

        // FILL_NULLS = false: filter spanning page 0 and later pages.
        {
            let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let decoded = decoder
                .decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    0,
                    &[(1, arr_type)],
                    0,
                    0,
                    row_count as u32,
                    &[0, 31, 63],
                )
                .unwrap();
            assert_eq!(decoded, 3);
            assert_eq!(read_arr(&bufs, 0), Some([0.0, 0.0]));
            assert_eq!(read_arr(&bufs, 1), Some([31.0, 310.0]));
            assert_eq!(read_arr(&bufs, 2), Some([63.0, 630.0]));
        }

        // FILL_NULLS = true: filter matching page 0 only still fills trailing rows with NULL.
        {
            let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let decoded = decoder
                .decode_row_group_filtered::<true>(
                    &mut ctx,
                    &mut bufs,
                    0,
                    &[(1, arr_type)],
                    0,
                    0,
                    row_count as u32,
                    &[0, 1],
                )
                .unwrap();
            assert_eq!(decoded, row_count);
            assert_eq!(read_arr(&bufs, 0), Some([0.0, 0.0]));
            assert_eq!(read_arr(&bufs, 1), Some([1.0, 10.0]));
            assert_eq!(read_arr(&bufs, 2), None);
            assert_eq!(read_arr(&bufs, row_count - 1), None);
        }
    }

    #[test]
    #[cfg(feature = "batch-engine")]
    fn decode_rle_dictionary_binary_as_varchar_slice_layout_dict_and_filter() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::tests::{state, Writer};
        use crate::kernel::expr::types::SqlType;
        use crate::parquet::tests::ColumnTypeTagExt;
        use crate::parquet_read::dictionary_filter::{Chunks, Claim, DictionaryFilter};
        use crate::parquet_read::{DecodeContext, DecodeProgress, ParquetDecoder, RowGroupBuffers};
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, Partition};
        use parquet2::write::Version;
        use qdb_core::col_type::ColumnTypeTag;
        use std::io::Cursor;

        let tas = TestAllocatorState::new();
        let row_count = 32usize;
        let dict_vals: [Option<&[u8]>; 4] = [
            None,
            Some(b""),
            Some(b"https://example.org/rle_binary"),
            Some(&[0xFF, 0xFE, 0x00, 0x80]),
        ];
        // Build QuestDB native BINARY data + aux buffers (8-byte length prefix + payload in data, 8-byte offsets in aux).
        let mut bin_data: Vec<u8> = Vec::new();
        let mut bin_aux: Vec<u8> = Vec::new();
        for i in 0..row_count {
            bin_aux.extend_from_slice(&(bin_data.len() as u64).to_le_bytes());
            match dict_vals[i % dict_vals.len()] {
                None => bin_data.extend_from_slice(&(-1i64).to_le_bytes()),
                Some(b) => {
                    bin_data.extend_from_slice(&(b.len() as i64).to_le_bytes());
                    bin_data.extend_from_slice(b);
                }
            }
        }
        bin_aux.extend_from_slice(&(bin_data.len() as u64).to_le_bytes());

        // Encoding id 2 = RleDictionary with explicit user override flag (bit 24).
        let rle_dict_encoding = 2 | (1 << 24);
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![Column::from_raw_data(
                0,
                "bin_col",
                ColumnTypeTag::Binary.into_type().code(),
                0,
                row_count,
                bin_data.as_ptr(),
                bin_data.len(),
                bin_aux.as_ptr(),
                bin_aux.len(),
                std::ptr::null(),
                0,
                false,
                false,
                rle_dict_encoding,
            )
            .unwrap()],
        };

        let mut bytes = Vec::new();
        ParquetWriter::new(Cursor::new(&mut bytes))
            .with_version(Version::V1)
            .with_statistics(true)
            .finish(partition)
            .unwrap();

        let mut cursor = Cursor::new(bytes.as_slice());
        let decoder =
            ParquetDecoder::read(tas.allocator(), &mut cursor, bytes.len() as u64).unwrap();
        assert_eq!(
            decoder.columns[0].column_type,
            Some(ColumnTypeTag::Binary.into_type())
        );
        // 8 == Encoding::RleDictionary
        assert!(decoder.row_group_column_has_encoding(0, 0, 8).unwrap());

        let vs_type = ColumnTypeTag::VarcharSlice.into_type();
        let read_slice = |aux: &[u8], idx: usize| -> Option<&[u8]> {
            let base = idx * 16;
            let header = u32::from_le_bytes(aux[base..base + 4].try_into().unwrap());
            if (header & 4) != 0 {
                return None;
            }
            let len = (header >> 4) as usize;
            let ptr = u64::from_le_bytes(aux[base + 8..base + 16].try_into().unwrap()) as *const u8;
            if len == 0 {
                return Some(&[]);
            }
            Some(unsafe { std::slice::from_raw_parts(ptr, len) })
        };

        // 1. Standard VarcharSlice decode over RLE_DICTIONARY Binary column.
        {
            let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let decoded = decoder
                .decode_row_group(&mut ctx, &mut bufs, &[(0, vs_type)], 0, 0, row_count as u32)
                .unwrap();
            assert_eq!(decoded, row_count);
            for i in 0..row_count {
                assert_eq!(
                    read_slice(&bufs.column_bufs[0].aux_vec, i),
                    dict_vals[i % dict_vals.len()]
                );
            }
        }

        // 2. LAYOUT_DICT passthrough decode over RLE_DICTIONARY Binary -> VarcharSlice column.
        {
            let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
            let dict_mask = [1u64];
            ctx.dict_columns_ptr = dict_mask.as_ptr();
            ctx.dict_columns_words = dict_mask.len();
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let decoded = decoder
                .decode_row_group(&mut ctx, &mut bufs, &[(0, vs_type)], 0, 0, row_count as u32)
                .unwrap();
            assert_eq!(decoded, row_count);
            let col_buf = &bufs.column_bufs[0];
            assert_ne!(
                col_buf.dict_id, 0,
                "expected LAYOUT_DICT output for RLE_DICTIONARY Binary->VarcharSlice"
            );
            let codes: &[i32] = unsafe {
                std::slice::from_raw_parts(col_buf.data_vec.as_ptr() as *const i32, row_count)
            };
            let dict_aux = unsafe { std::slice::from_raw_parts(col_buf.aux_ptr, col_buf.aux_size) };
            for i in 0..row_count {
                let expected = dict_vals[i % dict_vals.len()];
                if expected.is_none() {
                    assert!(codes[i] < 0, "expected NULL code at row {i}");
                } else {
                    assert!(codes[i] >= 0, "expected non-NULL code at row {i}");
                    assert_eq!(read_slice(dict_aux, codes[i] as usize), expected);
                }
            }
        }

        // 3. DictionaryFilter over RLE_DICTIONARY Binary column requested as VarcharSlice.
        {
            let mut w = Writer::default();
            let col_node = w.column(0, SqlType::VARCHAR);
            let lit_node = w.constant(SqlType::VARCHAR, b"https://example.org/rle_binary");
            let eq_node = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[col_node, lit_node]);
            w.root(eq_node);
            let mut eval_state = state(&w, &tas);

            let mut filter = DictionaryFilter::new(&tas.allocator());
            let mut progress = DecodeProgress::default();
            let mut missing = Vec::new();
            let mut claim = Claim {
                state: &mut eval_state,
                row_group: 0,
                rows: 0..row_count,
                share: 1 << 20,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            filter
                .apply(&mut claim, &mut chunks, 1, |_| {
                    decoder.filter_chunk(&bytes, 0, vs_type, 0, row_count as u32)
                })
                .unwrap();
            assert_eq!(filter.applied().is_decided, 1);
            let expected_rows: Vec<u32> = (0..row_count as u32).filter(|i| i % 4 == 2).collect();
            assert_eq!(filter.applied().count as usize, expected_rows.len());
            let mut listed = vec![0u32; expected_rows.len()];
            filter.list_rows(0, false, &mut listed);
            assert_eq!(listed, expected_rows);
        }
    }

    #[test]
    fn mmap_prefetch_projects_only_requested_columns_without_bridging_gaps() {
        let long_ty = ColumnType::new(ColumnTypeTag::Long, 0);
        let file_len = 10 * 1024 * 1024;
        let page_size = 4096;
        // col 0: [4096, 69632), col 1 (unprojected gap): [69632, 593920), col 2: [593920, 659456)
        let chunks: [(u64, u64); 3] = [
            (4096, 64 * 1024),
            (4096 + 64 * 1024, 512 * 1024),
            (4096 + 576 * 1024, 64 * 1024),
        ];
        let mut out = Vec::new();
        let projected = [(0, long_ty), (2, long_ty)];
        plan_mmap_prefetch_ranges(
            file_len,
            page_size,
            0,
            1,
            2,
            false,
            &projected,
            |_rg, col| chunks.get(col).copied(),
            &mut out,
        );
        assert_eq!(
            out,
            vec![
                (4096, 4096 + 64 * 1024),
                (4096 + 576 * 1024, 4096 + 640 * 1024)
            ],
            "unprojected column gap must never be bridged"
        );

        // Adjacent projected columns [0, 1] coalesce into a single range.
        let adjacent = [(1, long_ty), (0, long_ty)];
        plan_mmap_prefetch_ranges(
            file_len,
            page_size,
            0,
            1,
            2,
            false,
            &adjacent,
            |_rg, col| chunks.get(col).copied(),
            &mut out,
        );
        assert_eq!(out, vec![(4096, 4096 + 576 * 1024)]);
    }

    #[test]
    fn mmap_prefetch_clamps_invalid_oob_and_tiny_chunks_and_caps_budgets() {
        let long_ty = ColumnType::new(ColumnTypeTag::Long, 0);
        let page_size = 4096;
        let cols = [(0, long_ty)];
        let mut out = Vec::new();

        // Files smaller than PREFETCH_MIN_FILE_BYTES emit nothing.
        plan_mmap_prefetch_ranges(
            PREFETCH_MIN_FILE_BYTES - 1,
            page_size,
            0,
            2,
            2,
            false,
            &cols,
            |rg, _| Some(((rg as u64) * 65_536, 65_536)),
            &mut out,
        );
        assert!(out.is_empty());

        // Chunks below PREFETCH_MIN_CHUNK_BYTES or out-of-bounds/overflowing are ignored.
        let file_len = 2 * 1024 * 1024;
        let bad_chunks: [(u64, u64); 4] = [
            (4096, (PREFETCH_MIN_CHUNK_BYTES - 1) as u64), // too tiny
            (file_len as u64 - 4096, 64 * 1024),           // past EOF
            (u64::MAX - 16, 64 * 1024),                    // overflow
            (128 * 1024 + 123, 32 * 1024),                 // valid, unaligned start
        ];
        let added = collect_coalesced_prefetch_ranges(
            file_len,
            page_size,
            bad_chunks.into_iter(),
            PREFETCH_MAX_CURRENT_RG_BYTES,
            &mut out,
        );
        assert_eq!(out, vec![(128 * 1024, 128 * 1024 + 123 + 32 * 1024)]);
        assert_eq!(added, 123 + 32 * 1024);

        // Current RG cap (64 MiB) and lookahead cap (16 MiB) are enforced strictly.
        let huge_file = 256 * 1024 * 1024;
        plan_mmap_prefetch_ranges(
            huge_file,
            page_size,
            0,
            4,
            2,
            false,
            &cols,
            |rg, _| match rg {
                0 => Some((0, 80 * 1024 * 1024)),
                1 => Some((90 * 1024 * 1024, 12 * 1024 * 1024)),
                2 => Some((110 * 1024 * 1024, 12 * 1024 * 1024)),
                _ => None,
            },
            &mut out,
        );
        assert_eq!(
            out,
            vec![
                (0, PREFETCH_MAX_CURRENT_RG_BYTES),
                (90 * 1024 * 1024, 102 * 1024 * 1024),
                (110 * 1024 * 1024, 114 * 1024 * 1024),
            ]
        );
        let lookahead_bytes: usize = out[1..].iter().map(|&(s, e)| e - s).sum();
        assert_eq!(lookahead_bytes, PREFETCH_MAX_LOOKAHEAD_BYTES);
        for &(s, e) in &out {
            assert!(s < e && e <= huge_file && s % page_size == 0);
        }
    }

    #[test]
    fn mmap_prefetch_lookahead_direction_zero_and_dedup() {
        let long_ty = ColumnType::new(ColumnTypeTag::Long, 0);
        let file_len = 20 * 1024 * 1024;
        let page_size = 4096;
        let cols = [(0, long_ty)];
        let rg_chunk = |rg: usize, _col: usize| -> Option<(u64, u64)> {
            Some(((rg as u64) * 2 * 1024 * 1024, 1024 * 1024))
        };
        let mut out = Vec::new();

        // lookahead_rgs = 0 (brief/small-LIMIT scan): ONLY current RG, never next RG.
        plan_mmap_prefetch_ranges(
            file_len, page_size, 1, 5, 0, false, &cols, rg_chunk, &mut out,
        );
        assert_eq!(out, vec![(2 * 1024 * 1024, 3 * 1024 * 1024)]);

        // Forward lookahead 2 from rg 1 -> rgs 1, 2, 3.
        plan_mmap_prefetch_ranges(
            file_len, page_size, 1, 5, 2, false, &cols, rg_chunk, &mut out,
        );
        assert_eq!(
            out,
            vec![
                (2 * 1024 * 1024, 3 * 1024 * 1024),
                (4 * 1024 * 1024, 5 * 1024 * 1024),
                (6 * 1024 * 1024, 7 * 1024 * 1024),
            ]
        );

        // Descending lookahead 2 from rg 3 -> rgs 1, 2, 3 (sorted ascending).
        plan_mmap_prefetch_ranges(
            file_len, page_size, 3, 5, 2, true, &cols, rg_chunk, &mut out,
        );
        assert_eq!(
            out,
            vec![
                (2 * 1024 * 1024, 3 * 1024 * 1024),
                (4 * 1024 * 1024, 5 * 1024 * 1024),
                (6 * 1024 * 1024, 7 * 1024 * 1024),
            ]
        );

        // Boundary RGs: last RG forward and first RG descending emit only current RG.
        plan_mmap_prefetch_ranges(
            file_len, page_size, 4, 5, 2, false, &cols, rg_chunk, &mut out,
        );
        assert_eq!(out, vec![(8 * 1024 * 1024, 9 * 1024 * 1024)]);
        plan_mmap_prefetch_ranges(
            file_len, page_size, 0, 5, 2, true, &cols, rg_chunk, &mut out,
        );
        assert_eq!(out, vec![(0, 1024 * 1024)]);

        // DecodeContext deduplication across windows of the same RG and invalidation on change.
        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        let h1 = hash_prefetch_columns(&cols);
        let h2 = hash_prefetch_columns(&[(1, long_ty)]);
        assert!(ctx.should_prefetch(0x1000, file_len as u64, 0, h1));
        assert!(!ctx.should_prefetch(0x1000, file_len as u64, 0, h1));
        assert!(ctx.should_prefetch(0x1000, file_len as u64, 1, h1));
        assert!(ctx.should_prefetch(0x1000, file_len as u64, 1, h2));
        assert!(ctx.should_prefetch(0x2000, file_len as u64, 1, h2));
    }

    #[test]
    fn subtract_sorted_ranges_eliminates_overlapping_lookahead() {
        let mut out = Vec::new();
        // Empty prev returns planned verbatim.
        subtract_sorted_ranges(&[(0, 100), (200, 300)], &[], &mut out);
        assert_eq!(out, vec![(0, 100), (200, 300)]);

        // Sliding window: RG 0..=2 covered, next plans RG 1..=3 -> only RG 3 emitted.
        let prev = [(0, 100), (200, 300), (400, 500)];
        let next = [(200, 300), (400, 500), (600, 700)];
        subtract_sorted_ranges(&next, &prev, &mut out);
        assert_eq!(out, vec![(600, 700)]);

        // Partial left/right overlap and interior hole splitting.
        subtract_sorted_ranges(&[(50, 350)], &[(0, 100), (150, 200), (300, 400)], &mut out);
        assert_eq!(out, vec![(100, 150), (200, 300)]);

        // Fully covered returns empty.
        subtract_sorted_ranges(&[(10, 20), (30, 40)], &[(0, 50)], &mut out);
        assert!(out.is_empty());
    }

    #[test]
    fn filtered_mmap_prefetch_uses_offset_index_and_handles_sparse_and_small_chunks() {
        use crate::allocator::TestAllocatorState;
        use crate::parquet_read::page_index::ValidatedPageLocation;

        let long_ty = ColumnType::new(ColumnTypeTag::Long, 0);
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut pages = AcVec::new_in(alloc.clone());
        // 4 pages of 4096 bytes each starting after a 4096-byte dict page at chunk_start = 8192.
        // Page 0: rows 0..1000, Page 1: rows 1000..2000, Page 2: rows 2000..3000, Page 3: rows 3000..4000.
        for p in 0..4usize {
            pages
                .push(ValidatedPageLocation {
                    rel_offset: 4096 + p * 4096,
                    compressed_size: 4096,
                    first_row_index: p * 1000,
                    row_count: 1000,
                })
                .unwrap();
        }
        let oi = Arc::new(ValidatedOffsetIndex {
            dict_range: Some(0..4096),
            pages,
            rg_row_count: 4000,
        });
        // Column 0 has OffsetIndex at 8192 (len 20480); Column 1 has NO OffsetIndex at 65536 (small 2048B chunk).
        let cols = [(0, long_ty), (1, long_ty)];
        let rows_filter = [5i64, 3500i64]; // 0.05% selectivity (< 6.25%!) hitting ONLY Page 0 and Page 3.
        let mut raw = Vec::new();
        let mut out = Vec::new();
        let planned = plan_filtered_mmap_prefetch_ranges(
            256 * 1024,
            4096,
            &cols,
            0,
            4000,
            false,
            &rows_filter,
            |col| match col {
                0 => Some((8192, 20480)),
                1 => Some((65536, 2048)), // < 16 KiB small chunk must NOT be skipped under MADV_RANDOM
                _ => None,
            },
            |col, _, _| {
                if col == 0 {
                    Some(Arc::clone(&oi))
                } else {
                    None
                }
            },
            &mut raw,
            &mut out,
        );
        // Col 0: dict [8192, 12288) + Page 0 [12288, 16384) coalesce to [8192, 16384);
        //        Pages 1 and 2 [16384, 24576) are STRICTLY SKIPPED;
        //        Page 3 [24576, 28672) is prefetched.
        // Col 1: small 2048B chunk [65536, 67584) is prefetched (no OffsetIndex fallback).
        assert_eq!(out, vec![(8192, 16384), (24576, 28672), (65536, 67584)]);
        assert_eq!(planned, 8192 + 4096 + 2048);

        // H1 regression: non-zero `row_group_lo = 1500`, `row_group_hi = 3500` with 0-based
        // relative `rows_filter = [10, 1600]` -> absolute rows 1510 (Page 1) and 3100 (Page 3),
        // skipping Page 0 and Page 2; also verify `rel_row` past `row_group_hi` is ignored.
        let shifted_filter = [10i64, 1600i64, 2500i64];
        let shifted_planned = plan_filtered_mmap_prefetch_ranges(
            256 * 1024,
            4096,
            &[(0, long_ty)],
            1500,
            3500,
            false,
            &shifted_filter,
            |_| Some((8192, 20480)),
            |_, _, _| Some(Arc::clone(&oi)),
            &mut raw,
            &mut out,
        );
        // dict [8192, 12288), Page 1 [16384, 20480), Page 3 [24576, 28672)
        assert_eq!(out, vec![(8192, 12288), (16384, 20480), (24576, 28672)]);
        assert_eq!(shifted_planned, 4096 * 3);

        // H1 fill-nulls mode (`is_fill_nulls = true`, empty `rows_filter`): prefetches every page
        // overlapping `[row_group_lo, row_group_hi) = [1000, 2500)` -> Pages 1 and 2 + dict.
        let fill_planned = plan_filtered_mmap_prefetch_ranges(
            256 * 1024,
            4096,
            &[(0, long_ty)],
            1000,
            2500,
            true,
            &[],
            |_| Some((8192, 20480)),
            |_, _, _| Some(Arc::clone(&oi)),
            &mut raw,
            &mut out,
        );
        // dict [8192, 12288) + Page 1 [16384, 20480) + Page 2 [20480, 24576) -> [8192, 12288), [16384, 24576)
        assert_eq!(out, vec![(8192, 12288), (16384, 24576)]);
        assert_eq!(fill_planned, 4096 * 3);
    }

    #[test]
    fn coordinated_rg_range_prefetch_includes_small_chunks_and_caps_budget() {
        let long_ty = ColumnType::new(ColumnTypeTag::Long, 0);
        let cols = [(0, long_ty), (2, long_ty)];
        let mut out = Vec::new();
        let file_len = 256 * 1024 * 1024;
        // Small 2 KiB chunks in RG 0..4 plus a large 40 MiB chunk in RG 4 & 5 to test 64 MiB cap.
        let planned = plan_mmap_prefetch_rg_range(
            file_len,
            4096,
            0,
            6,
            6,
            false,
            &cols,
            PREFETCH_MAX_COORDINATED_BYTES,
            |rg, col| match (rg, col) {
                (0..=3, 0) => Some(((rg as u64) * 65536, 2048)), // < 16 KiB included
                (0..=3, 2) => Some(((rg as u64) * 65536 + 32768, 4096)),
                (4, 0) => Some((10 * 1024 * 1024, 40 * 1024 * 1024)),
                (5, 0) => Some((60 * 1024 * 1024, 40 * 1024 * 1024)),
                _ => None,
            },
            &mut out,
        );
        assert_eq!(planned, PREFETCH_MAX_COORDINATED_BYTES);
        // Verify RG 0 small chunk [0, 2048) is present and RG 5 was truncated to cap.
        assert_eq!(out[0], (0, 2048));
        assert!(out.last().unwrap().1 <= file_len);

        // H3 regression: 25 MiB/RG across 4 RGs hitting 64 MiB cap in BOTH forward and backward order.
        // Forward [0, 4) prioritizes RG 0, RG 1, and partial RG 2 (never skipping RG 0).
        // Backward [0, 4) prioritizes active RG 3, RG 2, and partial RG 1 (never starving active RG 3!).
        let rg_size = 25usize * 1024 * 1024;
        let stride = 32usize * 1024 * 1024;
        let fwd_planned = plan_mmap_prefetch_rg_range(
            file_len,
            4096,
            0,
            4,
            4,
            false,
            &[(0, long_ty)],
            PREFETCH_MAX_COORDINATED_BYTES,
            |rg, _| Some(((rg * stride) as u64, rg_size as u64)),
            &mut out,
        );
        assert_eq!(fwd_planned, PREFETCH_MAX_COORDINATED_BYTES);
        assert_eq!(
            out,
            vec![
                (0, rg_size),
                (stride, stride + rg_size),
                (
                    2 * stride,
                    2 * stride + (PREFETCH_MAX_COORDINATED_BYTES - 2 * rg_size)
                ),
            ]
        );

        let bwd_planned = plan_mmap_prefetch_rg_range(
            file_len,
            4096,
            0,
            4,
            4,
            true,
            &[(0, long_ty)],
            PREFETCH_MAX_COORDINATED_BYTES,
            |rg, _| Some(((rg * stride) as u64, rg_size as u64)),
            &mut out,
        );
        assert_eq!(bwd_planned, PREFETCH_MAX_COORDINATED_BYTES);
        assert_eq!(
            out,
            vec![
                (
                    stride,
                    stride + (PREFETCH_MAX_COORDINATED_BYTES - 2 * rg_size)
                ),
                (2 * stride, 2 * stride + rg_size),
                (3 * stride, 3 * stride + rg_size),
            ]
        );

        // H4 regression: hostile `rg_hi = usize::MAX / 2` clamps safely with zero panic/OOM,
        // and overlapping/duplicate RG ranges never double-count planned bytes on any OS page size.
        let dummy = [0u8; 4096];
        let hostile_planned = prefetch_mmap_rg_range(
            &dummy,
            0,
            usize::MAX / 2,
            2,
            false,
            &cols,
            PREFETCH_MAX_COORDINATED_BYTES,
            |rg, _| if rg < 2 { Some((0, 4096)) } else { None },
        );
        assert!(hostile_planned <= 4096);

        // Verify cross-RG deduplication directly across 4 KiB, 16 KiB, and 64 KiB OS page sizes
        // (exercises the Linux planner on all hosts, including macOS).
        for page_size in [4096usize, 16384, 65536] {
            // Identical overlapping chunks across multiple RGs in a 4 KiB file and an 8 KiB file.
            for host_file_len in [4096usize, 8192] {
                let p = plan_mmap_prefetch_rg_range(
                    host_file_len,
                    page_size,
                    0,
                    usize::MAX / 2,
                    4,
                    false,
                    &cols,
                    PREFETCH_MAX_COORDINATED_BYTES,
                    |rg, _| if rg < 4 { Some((0, 4096)) } else { None },
                    &mut out,
                );
                assert_eq!(p, 4096, "page_size={page_size} file_len={host_file_len}");
                assert_eq!(out, vec![(0, 4096)]);
            }

            // Adjacent/page-sharing RGs: RG 0 = [0, 2048), RG 1 = [2048, 6144), RG 2 = [page_size, page_size + 2048).
            // Under 16 KiB / 64 KiB pages, RG 1 aligns down to 0 and overlaps RG 0; under 4 KiB pages,
            // RG 1 [2048, 6144) also aligns down to 0 and overlaps RG 0. Neither may double-count.
            for is_backward in [false, true] {
                let planned_shared = plan_mmap_prefetch_rg_range(
                    256 * 1024,
                    page_size,
                    0,
                    3,
                    3,
                    is_backward,
                    &[(0, long_ty)],
                    PREFETCH_MAX_COORDINATED_BYTES,
                    |rg, _| match rg {
                        0 => Some((0, 2048)),
                        1 => Some((2048, 4096)),
                        2 => Some((page_size as u64, 2048)),
                        _ => None,
                    },
                    &mut out,
                );
                let span_sum: usize = out.iter().map(|&(s, e)| e - s).sum();
                assert_eq!(planned_shared, span_sum);
                for w in out.windows(2) {
                    assert!(
                        w[0].1 < w[1].0,
                        "ranges must be disjoint and coalesced: {out:?}"
                    );
                }
                for &(s, e) in &out {
                    assert_eq!(
                        s & (page_size - 1),
                        0,
                        "start must be page-aligned: {out:?}"
                    );
                    assert!(s < e && e <= 256 * 1024);
                }
            }

            // Tight budget truncation across an existing committed island:
            // backward order commits RG 1 [page_size, page_size + 2048) first, then RG 0 spans
            // [0, 2 * page_size) with only 2048 bytes of remaining budget -> takes [0, 2048).
            let cap = 4096usize;
            let planned_cap = plan_mmap_prefetch_rg_range(
                256 * 1024,
                page_size,
                0,
                2,
                2,
                true,
                &[(0, long_ty)],
                cap,
                |rg, _| match rg {
                    0 => Some((0, (2 * page_size) as u64)),
                    1 => Some((page_size as u64, 2048)),
                    _ => None,
                },
                &mut out,
            );
            assert_eq!(planned_cap, cap);
            assert_eq!(out, vec![(0, 2048), (page_size, page_size + 2048)]);
        }

        // Out-of-bounds rg range clamps cleanly and empty/reversed range returns 0.
        assert_eq!(
            plan_mmap_prefetch_rg_range(
                file_len,
                4096,
                5,
                5,
                6,
                false,
                &cols,
                1024 * 1024,
                |_, _| Some((0, 4096)),
                &mut out
            ),
            0
        );
        assert!(out.is_empty());

        // DecodeContext::rebind preserves PREFETCH_SUPPRESSED on mmap files.
        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        ctx.rebind(
            std::ptr::dangling(),
            4096,
            std::ptr::null(),
            std::ptr::null(),
            DecodeContext::PREFETCH_SUPPRESSED,
        );
        assert_eq!(
            ctx.prefetch_lookahead_rgs,
            DecodeContext::PREFETCH_SUPPRESSED
        );
    }
}
