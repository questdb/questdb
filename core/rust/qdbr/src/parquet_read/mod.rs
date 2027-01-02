use crate::allocator::{AcVec, QdbAllocator};
use crate::parquet_read::column_chunk::{ByteRange, FileExtents};
use crate::parquet_read::decode_progress::{DecodeProgress, SharedPage};
use crate::parquet_read::page_index::FilePageIndex;
use qdb_core::col_type::ColumnType;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static NEXT_PARQUET_SOURCE_ID: AtomicU64 = AtomicU64::new(1);

/// Allocates a globally unique non-zero identity for a Parquet file or partition metadata reader.
#[inline]
pub(crate) fn next_parquet_source_id() -> u64 {
    NEXT_PARQUET_SOURCE_ID.fetch_add(1, Ordering::Relaxed)
}

pub(crate) mod array_levels;
pub mod column_chunk;
pub mod column_sink;
pub mod decode;
pub mod decode_column;
pub mod decode_progress;
pub mod decoders;
mod decompress;
#[cfg(feature = "batch-engine")]
pub mod dictionary_filter;
#[cfg(feature = "jni-exports")]
pub mod jni;
pub mod meta;
pub mod page;
pub mod page_index;
pub mod parquet_meta_decode;
#[cfg(test)]
mod plain_zero_copy_tests;
#[cfg(test)]
mod room_tests;
pub mod row_groups;
pub mod slicer;
mod snappy_simd;
#[cfg(test)]
mod top_rows_tests;

pub use row_groups::{ExternalColumnView, ParquetDecoder, RowGroupBuffers};

#[repr(C)]
pub struct DecodeContext {
    pub file_ptr: *const u8,
    pub file_size: u64,
    pub dict_decompress_buffer: Vec<u8>,
    pub decompress_buffer: Vec<u8>,
    pub varchar_slice_buf_pool: PageBufferPool,
    /// Scratch outer-vec for varchar_slice data-page buffers, hoisted out of the
    /// per-column-chunk decode loop so the heap-allocated outer storage is reused
    /// across calls. The inner `Vec<u8>` buffers are still moved into
    /// `ColumnChunkBuffers::page_buffers` at the end of the column-chunk decode.
    pub varchar_slice_page_bufs_scratch: Vec<Vec<u8>>,
    /// Scratch outer-vec for varchar_slice dict-page buffers, hoisted for the same
    /// reason as `varchar_slice_page_bufs_scratch`.
    pub varchar_slice_dict_bufs_scratch: Vec<Vec<u8>>,
    /// The progress the row-group decodes of the call that set it resume their chunks from, see
    /// `decode_progress`; null otherwise. Its owner sets it for the duration of one decode call.
    pub progress: *mut DecodeProgress,
    /// Whether a compacting row-filtered decode of the call that set it copies the VarcharSlice
    /// values of the rows it keeps into the chunk's own data, so the chunk holds no page, see
    /// `ColumnChunkBuffers::copy_varchar_slices`. Its owner sets it for the duration of one call.
    pub copies_varchar_slices: bool,
    /// The parts of the file that its owner reads into memory, for a file without a mapping,
    /// whose `file_ptr` is null; null for a mapped file. The owner sets it for the calls on a
    /// row group and keeps it meanwhile.
    pub extents: *const FileExtents,
    /// The ranges that the last call told the owner of `extents` to read.
    pub missing: Vec<ByteRange>,
    /// Optional lazily loaded per-file page index cache (`OffsetIndex` directory),
    /// non-owning for the duration of a call. Null when absent or unused.
    pub page_index: *const FilePageIndex,
    /// Whether uncompressed fixed-width PLAIN pages may be borrowed zero-copy
    /// directly from the backing mmap or explicit-read extents. Set ONLY by callers
    /// that pin the backing storage with a `BufferOwner` for the lifetime of the
    /// decoded `RowGroupBuffers`.
    pub allow_borrowed_data: bool,
    /// Whether borrowed fixed-width PLAIN slices may have arbitrary byte alignment
    /// (skipping the `width.min(8)` natural-alignment requirement). Set ONLY by BATCH
    /// scan callers whose downstream Rust kernels handle unaligned pointers safely;
    /// legacy C++ vectorized aggregations, `FrameReader` time joins, and Parquet export
    /// require natural alignment (`false`).
    pub allow_unaligned_borrowed_data: bool,
    /// Per-slot bitset (little-endian `u64` words) indicating which slots in the
    /// current decode call request `LAYOUT_DICT` code output for eligible
    /// `RLE_DICTIONARY` `VARCHAR_SLICE` columns. Non-owning pointer valid only
    /// for the duration of the decode call; cleared by the caller in `finally`.
    pub dict_columns_ptr: *const u64,
    pub dict_columns_words: usize,
    /// Per-slot bitset (little-endian `u64` words) indicating which slots in the
    /// current decode call request aux-only `VARCHAR_SLICE` output (`[header, 0]` aux entries,
    /// zero UTF-8 payload reads/retention). Non-owning pointer valid only for the duration of
    /// the decode call; cleared by the caller in `finally`.
    pub aux_only_columns_ptr: *const u64,
    pub aux_only_columns_words: usize,
    /// Lazily created ZSTD decompression context reused across the ZSTD pages this context
    /// decodes. Remains `None` until the first ZSTD page.
    pub(crate) zstd_dctx: Option<zstd::zstd_safe::DCtx<'static>>,
    /// Maximum number of upcoming row groups to prefetch ahead via `MADV_WILLNEED` on `mmap`
    /// scans (strictly bounded by byte budget and projected columns). Set to `0` on brief or
    /// small-`LIMIT` early-stop scans to avoid reading past the first row group.
    pub prefetch_lookahead_rgs: u8,
    /// Per-context deduplication state so windowed row-group decodes issue `MADV_WILLNEED` once
    /// per `(file, row_group, projected_columns)` rather than repeating on every window.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) prefetch_last_file_ptr: usize,
    #[cfg(any(target_os = "linux", test))]
    pub(crate) prefetch_last_file_size: u64,
    #[cfg(any(target_os = "linux", test))]
    pub(crate) prefetch_last_rg: u32,
    #[cfg(any(target_os = "linux", test))]
    pub(crate) prefetch_last_cols_hash: u64,
    /// Reusable scratch buffer holding coalesced `[start, end)` prefetch byte ranges.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) prefetch_ranges_scratch: Vec<(usize, usize)>,
    /// Reusable scratch buffer holding raw `(offset, len)` byte ranges for filtered prefetch planning.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) prefetch_raw_ranges_scratch: Vec<(u64, u64)>,
    /// Previous planned `[start, end)` ranges for `(prefetch_last_file_ptr, prefetch_last_file_size,
    /// prefetch_last_cols_hash)` so consecutive row-group lookaheads only issue `MADV_WILLNEED`
    /// on newly uncovered byte ranges.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) prefetch_prev_ranges: Vec<(usize, usize)>,
    /// Scratch buffer holding the newly uncovered delta of `prefetch_ranges_scratch \ prefetch_prev_ranges`.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) prefetch_delta_scratch: Vec<(usize, usize)>,
}

impl DecodeContext {
    pub const DEFAULT_PREFETCH_LOOKAHEAD_RGS: u8 = 2;
    pub const MAX_PREFETCH_LOOKAHEAD_RGS: u8 = 32;
    /// Sentinel value disabling per-worker `DecodeContext` prefetching when an outer
    /// partition-level coordinator (e.g. `MmapPrefetchCoordinator`) already schedules
    /// deduplicated cross-worker `MADV_WILLNEED` ranges.
    pub const PREFETCH_SUPPRESSED: u8 = u8::MAX;

    pub fn new(file_ptr: *const u8, file_size: u64) -> Self {
        Self {
            file_ptr,
            file_size,
            dict_decompress_buffer: Vec::new(),
            decompress_buffer: Vec::new(),
            varchar_slice_buf_pool: PageBufferPool::default(),
            varchar_slice_page_bufs_scratch: Vec::new(),
            varchar_slice_dict_bufs_scratch: Vec::new(),
            progress: std::ptr::null_mut(),
            copies_varchar_slices: false,
            extents: std::ptr::null(),
            missing: Vec::new(),
            page_index: std::ptr::null(),
            allow_borrowed_data: false,
            allow_unaligned_borrowed_data: false,
            dict_columns_ptr: std::ptr::null(),
            dict_columns_words: 0,
            aux_only_columns_ptr: std::ptr::null(),
            aux_only_columns_words: 0,
            zstd_dctx: None,
            prefetch_lookahead_rgs: Self::DEFAULT_PREFETCH_LOOKAHEAD_RGS,
            #[cfg(any(target_os = "linux", test))]
            prefetch_last_file_ptr: 0,
            #[cfg(any(target_os = "linux", test))]
            prefetch_last_file_size: 0,
            #[cfg(any(target_os = "linux", test))]
            prefetch_last_rg: u32::MAX,
            #[cfg(any(target_os = "linux", test))]
            prefetch_last_cols_hash: 0,
            #[cfg(any(target_os = "linux", test))]
            prefetch_ranges_scratch: Vec::new(),
            #[cfg(any(target_os = "linux", test))]
            prefetch_raw_ranges_scratch: Vec::new(),
            #[cfg(any(target_os = "linux", test))]
            prefetch_prev_ranges: Vec::new(),
            #[cfg(any(target_os = "linux", test))]
            prefetch_delta_scratch: Vec::new(),
        }
    }

    /// Rebinds this decode context to another mapped file, explicit-IO extents, or page index while
    /// preserving warm scratch allocations (`decompress_buffer`, `dict_decompress_buffer`,
    /// `zstd_dctx`, `prefetch_ranges_scratch`, `missing` capacity) across partition switches.
    pub fn rebind(
        &mut self,
        file_ptr: *const u8,
        file_size: u64,
        extents: *const FileExtents,
        page_index: *const FilePageIndex,
        prefetch_lookahead_rgs: u8,
    ) {
        self.file_ptr = file_ptr;
        self.file_size = file_size;
        self.extents = extents;
        self.page_index = page_index;
        self.progress = std::ptr::null_mut();
        self.copies_varchar_slices = false;
        self.allow_borrowed_data = false;
        self.allow_unaligned_borrowed_data = false;
        self.dict_columns_ptr = std::ptr::null();
        self.dict_columns_words = 0;
        self.aux_only_columns_ptr = std::ptr::null();
        self.aux_only_columns_words = 0;
        self.missing.clear();
        self.varchar_slice_buf_pool.release();
        self.varchar_slice_page_bufs_scratch.clear();
        self.varchar_slice_dict_bufs_scratch.clear();
        self.prefetch_lookahead_rgs = if !extents.is_null() {
            0
        } else if prefetch_lookahead_rgs == Self::PREFETCH_SUPPRESSED {
            Self::PREFETCH_SUPPRESSED
        } else {
            prefetch_lookahead_rgs.min(Self::MAX_PREFETCH_LOOKAHEAD_RGS)
        };
        #[cfg(any(target_os = "linux", test))]
        {
            self.prefetch_last_file_ptr = 0;
            self.prefetch_last_file_size = 0;
            self.prefetch_last_rg = u32::MAX;
            self.prefetch_last_cols_hash = 0;
            self.prefetch_prev_ranges.clear();
        }
    }

    /// Returns `true` and records `(file_ptr, file_size, rg, cols_hash)` when this context has
    /// not yet prefetched this `(file, row_group, column_set)` tuple. Clears previously recorded
    /// lookahead coverage whenever the file or projected column set changes.
    #[cfg(any(target_os = "linux", test))]
    #[inline]
    pub(crate) fn should_prefetch(
        &mut self,
        file_ptr: usize,
        file_size: u64,
        rg: u32,
        cols_hash: u64,
    ) -> bool {
        let same_stream = self.prefetch_last_file_ptr == file_ptr
            && self.prefetch_last_file_size == file_size
            && self.prefetch_last_cols_hash == cols_hash;
        if same_stream && self.prefetch_last_rg == rg {
            return false;
        }
        if !same_stream {
            self.prefetch_prev_ranges.clear();
        }
        self.prefetch_last_file_ptr = file_ptr;
        self.prefetch_last_file_size = file_size;
        self.prefetch_last_rg = rg;
        self.prefetch_last_cols_hash = cols_hash;
        true
    }

    #[inline]
    pub(crate) fn wants_dict_codes(&self, slot: usize) -> bool {
        let word_idx = slot >> 6;
        if self.dict_columns_ptr.is_null() || word_idx >= self.dict_columns_words {
            return false;
        }
        // SAFETY: caller ensures `dict_columns_ptr` points to `dict_columns_words`
        // aligned, readable `u64` words for the duration of the decode call.
        let word = unsafe { *self.dict_columns_ptr.add(word_idx) };
        (word & (1u64 << (slot & 63))) != 0
    }

    #[inline]
    pub(crate) fn wants_aux_only(&self, slot: usize) -> bool {
        let word_idx = slot >> 6;
        if self.aux_only_columns_ptr.is_null() || word_idx >= self.aux_only_columns_words {
            return false;
        }
        // SAFETY: caller ensures `aux_only_columns_ptr` points to `aux_only_columns_words`
        // aligned, readable `u64` words for the duration of the decode call.
        let word = unsafe { *self.aux_only_columns_ptr.add(word_idx) };
        (word & (1u64 << (slot & 63))) != 0
    }
}

/// Spare VarcharSlice page buffers parked between the column chunks of one row-group
/// decode. A parked buffer keeps the per-query charge for its capacity, so reuse cannot
/// bypass the memory ceiling: the charge moves to the chunk that takes the buffer, and
/// whatever is still parked is credited when the pool is released.
#[derive(Default)]
pub struct PageBufferPool {
    allocator: Option<QdbAllocator>,
    bufs: Vec<Vec<u8>>,
    charged: usize,
}

impl PageBufferPool {
    #[cfg(test)]
    pub(crate) fn bufs(&self) -> &[Vec<u8>] {
        &self.bufs
    }

    pub fn is_empty(&self) -> bool {
        self.bufs.is_empty()
    }

    pub fn len(&self) -> usize {
        self.bufs.len()
    }

    pub fn park(&mut self, buf: Vec<u8>) {
        self.charged += buf.capacity();
        self.bufs.push(buf);
    }

    pub(crate) fn pooled_capacity(&self) -> usize {
        self.bufs.last().map_or(0, Vec::capacity)
    }

    pub(crate) fn release(&mut self) {
        if let Some(allocator) = self.allocator.take() {
            allocator.credit_tracked(self.charged);
        }
        self.charged = 0;
        self.bufs.clear();
    }

    pub(crate) fn take(&mut self, owner: &mut ColumnChunkBuffers) -> Vec<u8> {
        let Some(buf) = self.bufs.pop() else {
            return Vec::new();
        };
        let capacity = buf.capacity();
        debug_assert!(self.charged >= capacity);
        self.charged -= capacity;
        owner.page_buffers_charged += capacity;
        buf
    }

    fn park_all(&mut self, allocator: &QdbAllocator, bufs: &mut Vec<Vec<u8>>) {
        if self.allocator.is_none() {
            self.allocator = Some(allocator.clone());
        }
        for buf in bufs.iter() {
            self.charged += buf.capacity();
        }
        // Push in reverse so LIFO `take()` returns buffers in original page order
        // (matching earlier full pages to earlier full pages and the smaller tail page
        // to the tail page without regrowing the tail buffer on reuse).
        self.bufs.extend(bufs.drain(..).rev());
    }
}

/// Scope guard that releases the VarcharSlice reuse pool and scratch vecs when it drops, so
/// a row-group decode returns them on success and error paths alike. On success the scratch
/// vecs have already drained into `ColumnChunkBuffers::page_buffers` and only spares remain
/// in the pool; on an error the parked and in-flight buffers would otherwise survive as RSS
/// invisible to the Java cache budget, because Java only closes the `RowGroupBuffers` shell
/// when a decode fails. Freeing scratch buffers the failed chunk's aux entries still point
/// into is safe: no caller reads a chunk after a failed decode.
pub struct VarcharSliceBufGuard<'a> {
    ctx: &'a mut DecodeContext,
}

impl<'a> VarcharSliceBufGuard<'a> {
    pub fn new(ctx: &'a mut DecodeContext) -> Self {
        Self { ctx }
    }

    /// Reborrows the guarded context for the decode body.
    pub fn ctx(&mut self) -> &mut DecodeContext {
        self.ctx
    }
}

impl Drop for VarcharSliceBufGuard<'_> {
    fn drop(&mut self) {
        self.ctx.varchar_slice_buf_pool.release();
        self.ctx.varchar_slice_page_bufs_scratch.clear();
        self.ctx.varchar_slice_dict_bufs_scratch.clear();
    }
}

pub const FILTER_OP_EQ: u8 = 0;
pub const FILTER_OP_LT: u8 = 1;
pub const FILTER_OP_LE: u8 = 2;
pub const FILTER_OP_GT: u8 = 3;
pub const FILTER_OP_GE: u8 = 4;
pub const FILTER_OP_IS_NULL: u8 = 5;
pub const FILTER_OP_IS_NOT_NULL: u8 = 6;
pub const FILTER_OP_BETWEEN: u8 = 7;
/// Set in a filter's op byte when NULL rows satisfy the filter as well, as they do a negated range
/// comparison. Such a filter prunes only a row group whose statistics prove it holds no SQL NULL;
/// see [`ParquetDecoder::has_no_sql_nulls`].
pub const FILTER_OP_NULL_MATCHING_FLAG: u8 = 0x80;

/// Milliseconds per day, used to convert QuestDB DATE (millis) to Parquet DATE (days).
pub(crate) const MILLIS_PER_DAY: i64 = 86_400_000;

#[repr(C)]
#[derive(Copy, Clone)]
pub struct ColumnFilterPacked {
    pub col_idx_and_count: u64,
    pub ptr: u64,
    pub column_type: u64,
}

impl ColumnFilterPacked {
    #[inline]
    pub fn column_index(&self) -> u32 {
        (self.col_idx_and_count & 0xFFFFFFFF) as u32
    }

    #[inline]
    pub fn count(&self) -> u32 {
        ((self.col_idx_and_count >> 32) & 0x00FFFFFF) as u32
    }

    #[inline]
    pub fn operation_type(&self) -> u8 {
        self.op_byte() & !FILTER_OP_NULL_MATCHING_FLAG
    }

    #[inline]
    pub fn is_null_matching(&self) -> bool {
        self.op_byte() & FILTER_OP_NULL_MATCHING_FLAG != 0
    }

    #[inline]
    fn op_byte(&self) -> u8 {
        (self.col_idx_and_count >> 56) as u8
    }

    #[inline]
    pub fn qdb_column_type(&self) -> i32 {
        self.column_type as i32
    }
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct ColumnFilterValues {
    pub count: u32,
    pub ptr: u64,
    pub buf_end: u64,
}

#[repr(C)]
#[derive(Debug)]
pub struct ColumnMeta {
    // None (zero) means unsupported column type
    pub column_type: Option<ColumnType>,
    pub id: i32,
    pub name_size: i32,
    pub name_ptr: *const u16,
    pub name_vec: AcVec<u16>,
}

/// QuestDB-format Column Data
///
/// The memory is owned by the Rust code, read by Java.
/// The `(data|aux)_vec` are vectors since these are grown dynamically.
/// After each growth the `_size` and `_ptr` fields are updated
/// and then accessed from Java via base pointer + field offset via `Unsafe`.
#[repr(C)]
pub struct ColumnChunkBuffers {
    pub data_size: usize,
    pub data_ptr: *mut u8,
    pub data_vec: AcVec<u8>,

    pub aux_size: usize,
    pub aux_ptr: *mut u8,
    pub aux_vec: AcVec<u8>,

    /// Total `len()` of the buffers retained in `page_buffers`. For VarcharSlice
    /// columns under the Plain / DeltaLengthByteArray / dictionary encodings the
    /// decoded string bytes live in these retained pages (the aux entries hold
    /// pointers into them) while `data_vec` stays empty, so this is the decode's
    /// heap footprint beyond `data_size` + `aux_size`. Java's decode-cache byte
    /// budget adds it so VarcharSlice frames are not undercounted. Refreshed by
    /// `refresh_ptrs` at the end of each column-chunk decode; 0 for every other
    /// column type (and for uncompressed pages borrowed from the mmap).
    pub page_buffers_size: usize,
    pub page_buffers: Vec<Vec<u8>>,

    /// Address and run count of `top_rows`, refreshed with the data pointers and read from
    /// Java via the `chunkTopRowsPtrOffset` and `chunkTopRowsCountOffset` field offsets.
    pub top_rows_ptr: *const [u64; 2],
    pub top_rows_count: usize,

    /// The column-top rows of the decoded chunk, as ascending, disjoint `[lo, hi)` runs of buffer
    /// rows. A decode at the width of a type without a NULL sentinel (BOOLEAN, BYTE, SHORT, CHAR)
    /// writes these rows as 0 or false, a value of the type, so a conversion to a type with a NULL
    /// reads NULL in them only through this list. A `_pm` decode records them from the definition
    /// levels where the chunk has them, see `row_groups::decode_records_top_rows`, and otherwise
    /// takes the leading rows the chunk null count gives. The footer decoder records them from the
    /// definition levels as well for a type with a NULL, see
    /// `row_groups::footer_records_top_rows`, and otherwise takes the leading rows of the column top
    /// that the file metadata records, see `row_groups::takes_file_column_top`.
    top_rows: AcVec<[u64; 2]>,

    /// Allocated capacity of `page_buffers` last published by `refresh_ptrs`.
    /// This is tracked separately from the exposed logical byte size so spare
    /// system-allocator capacity cannot escape a hard query-memory ceiling.
    /// Not read from Java.
    page_buffers_capacity: usize,

    /// Bytes of `page_buffers` currently charged against the per-query memory
    /// tracker. The payload is backed by the system allocator, not the
    /// tracker-aware `AcVec`, so VarcharSlice decompression reserves it explicitly
    /// before allowing a buffer to grow. `refresh_ptrs` reconciles the published
    /// payload, and `reset` / `Drop` credit it back. Always equals the amount this
    /// chunk added to the tracker; 0 when nothing is charged. Not read from Java.
    page_buffers_charged: usize,

    /// Count of `page_buffers` entries already summed into `page_buffers_size`.
    /// `refresh_ptrs` adds only the buffers appended since the last refresh
    /// instead of re-summing the whole vector, keeping a multi-row-group decode
    /// (decode_row_group_range concatenates into the same buffers without
    /// resetting between groups) linear rather than quadratic. Entries below
    /// this index stay immutable once retained -- aux entries hold raw pointers
    /// into them -- so the partial sum is exact; a shrink (len below this index)
    /// falls back to a full recompute, and `reset` zeroes it. Not read from Java.
    page_buffers_counted: usize,

    /// Whether `data_ptr`/`data_size` currently borrow a zero-copy fixed-width PLAIN
    /// slice directly from the backing file mapping, explicit-read extents, or a decompressed
    /// page in `RowGroupBuffers::window_pages` instead of pointing into `data_vec`. Not read
    /// from Java.
    pub(crate) borrowed_data: bool,

    /// Whether the slice of `borrowed_data` lies in the backing file mapping or explicit-read
    /// extents (requiring `mmap_referenced` pinning).
    pub(crate) borrowed_file_data: bool,

    /// Globally unique non-zero dictionary ID when this chunk emitted `LAYOUT_DICT`
    /// (`i32` codes in `data_vec`, 16-byte `VarcharSlice` dict aux entries at `aux_ptr`/`aux_size`),
    /// or `0` for all standard layouts. Read from Java via `chunkDictIdOffset`.
    pub dict_id: u64,

    /// Shared `LAYOUT_DICT` aux table (`[u64; 2]` entries) kept alive until `reset` / `Drop`.
    /// Not read from Java.
    pub(crate) dict_aux: Option<Arc<SharedPage>>,

    /// Whether `dict_aux`'s capacity is owned exclusively by this chunk (non-windowed decode)
    /// rather than shared inside `RowGroupBuffers::window_pages`. Not read from Java.
    pub(crate) dict_aux_owned: bool,

    /// Whether `dict_aux` entries point directly into an uncompressed dictionary page in the
    /// backing mmap or explicit-read extents (requiring `mmap_referenced` pinning).
    pub(crate) borrowed_dict_bytes: bool,

    /// Whether non-`LAYOUT_DICT` `VarcharSlice` aux entries point directly into uncompressed
    /// page or dictionary bytes in the backing mmap or explicit-read extents (requiring
    /// `mmap_referenced` pinning).
    pub(crate) borrowed_varchar_bytes: bool,

    /// Non-zero (`1`) when this chunk holds aux-only `VarcharSlice` entries (`aux_ptr` holds
    /// `[header_with_len_and_flags, 0]`, `data_ptr == null`, no retained page buffers). Read
    /// from Java via `chunkIsAuxOnlyOffset`.
    pub is_aux_only: u8,

    /// Address and count of `slice_pages`, refreshed with the data pointers and read from Java
    /// via `chunkSlicePagesPtrOffset` and `chunkSlicePagesCountOffset`. Each entry is
    /// `[page_start_addr, page_byte_len]` for a backing page referenced by `VarcharSlice` aux
    /// entries, enabling contiguous multi-page SIMD buffer scanning in the expression engine.
    pub slice_pages_ptr: *const [u64; 2],
    pub slice_pages_count: usize,
    slice_pages: Vec<[u64; 2]>,
    slice_pages_incomplete: bool,
}

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::parquet::error::ParquetResult;
    use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol};
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_read::{
        ColumnFilterPacked, DecodeContext, ParquetDecoder, RowGroupBuffers, FILTER_OP_BETWEEN,
        FILTER_OP_EQ, FILTER_OP_GE, FILTER_OP_GT, FILTER_OP_IS_NOT_NULL, FILTER_OP_IS_NULL,
        FILTER_OP_LE, FILTER_OP_LT, FILTER_OP_NULL_MATCHING_FLAG,
    };
    use parquet::basic::{ConvertedType, LogicalType, Type as PhysicalType};
    use parquet::data_type::{ByteArray, ByteArrayType};
    use parquet::file::properties::{BloomFilterPosition, WriterProperties, WriterVersion};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::format::KeyValue;
    use parquet::schema::types::Type;
    use parquet2::metadata::{ColumnChunkMetaData, RowGroupMetaData};
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};
    use qdb_parquet_meta::convert::is_written_by_questdb;
    use std::io::Cursor;
    use std::sync::Arc;

    #[test]
    fn fn_load_symbol_without_local_is_global_format_meta() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut qdb_meta = QdbMeta::new(1);
        qdb_meta.schema.insert(
            0,
            QdbMetaCol {
                column_type: ColumnTypeTag::Symbol.into_type(),
                column_top: 0,
                format: None, // It should error because this is missing.
                ascii: None,
                id: None,
            },
        );

        let (buf, row_count) = gen_test_symbol_parquet(Some(qdb_meta.serialize()?))?;
        let buf_len = buf.len() as u64;

        let mut reader = Cursor::new(&buf);
        let parquet_decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)?;
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let res = parquet_decoder.decode_row_group(
            &mut ctx,
            &mut rgb,
            &[(0, ColumnTypeTag::Symbol.into_type())],
            0,
            0,
            row_count as u32,
        );
        let err = res.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("could not decode page for column \"sym\" in row group 0"));
        assert!(msg.contains("only special LocalKeyIsGlobal-encoded symbol columns are supported"));

        Ok(())
    }

    // The values of decoded VARCHAR aux entries whose values are all inlined or NULL.
    fn inlined_varchar_values(aux: &[u8]) -> Vec<Option<String>> {
        const HEADER_FLAG_INLINED: u8 = 1;
        const HEADER_FLAG_NULL: u8 = 1 << 2;
        aux.as_chunks::<16>()
            .0
            .iter()
            .map(|entry| {
                let header = entry[0];
                if header & HEADER_FLAG_NULL != 0 {
                    return None;
                }
                assert_ne!(header & HEADER_FLAG_INLINED, 0, "expected an inlined value");
                let len = (header >> 4) as usize;
                Some(String::from_utf8(entry[1..1 + len].to_vec()).expect("utf8"))
            })
            .collect()
    }

    #[test]
    fn are_row_groups_in_timestamp_order_reads_statistics_of_timestamp_column() -> ParquetResult<()>
    {
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, Partition};

        let timestamps: Vec<i64> = vec![1, 2, 3, 4, 5, 6];
        let values: Vec<i64> = vec![10, 20, 30, 40, 50, 60];
        let ts = Column::from_raw_data(
            0,
            "ts",
            ColumnTypeTag::Timestamp.into_type().code(),
            0,
            timestamps.len(),
            timestamps.as_ptr() as *const u8,
            std::mem::size_of_val(timestamps.as_slice()),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            true,
            true,
            0,
        )?;
        let v = Column::from_raw_data(
            1,
            "v",
            ColumnTypeTag::Long.into_type().code(),
            0,
            values.len(),
            values.as_ptr() as *const u8,
            std::mem::size_of_val(values.as_slice()),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )?;
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_row_group_size(Some(2))
            .finish(Partition { table: "t".to_string(), columns: vec![ts, v] })?;
        let file = buf.into_inner();

        let tas = TestAllocatorState::new();
        let decoder =
            ParquetDecoder::read(tas.allocator(), &mut Cursor::new(&file), file.len() as u64)?;
        assert_eq!(decoder.row_group_count, 3);
        assert!(decoder.are_row_groups_in_timestamp_order(0)?);

        let out_of_range = decoder
            .are_row_groups_in_timestamp_order(2)
            .expect_err("column 2 does not exist");
        assert!(
            out_of_range
                .to_string()
                .contains("timestamp column index 2 out of range [0,2)"),
            "{out_of_range}"
        );
        let not_timestamp = decoder
            .are_row_groups_in_timestamp_order(1)
            .expect_err("column 1 is a LONG");
        assert!(
            not_timestamp
                .to_string()
                .contains("expected timestamp column"),
            "{not_timestamp}"
        );
        Ok(())
    }

    #[test]
    fn dense_symbol_chunk_decoded_as_symbol_fails() -> ParquetResult<()> {
        // The dictionary indices of a dense symbol column chunk are not the table's symbol
        // keys, so its file does not mark the column LocalKeyIsGlobal: a decode into a
        // SYMBOL column fails instead of taking indices for keys, while a decode into
        // VARCHAR reads the values through the dictionary.
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, Partition};

        // QuestDB's symbol map layout: per symbol a 4-byte length and its UTF-16 chars, and
        // the offset of each symbol in that buffer.
        let mut chars: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = Vec::new();
        for symbol in ["s0", "s1", "s2", "s3"] {
            offsets.push(chars.len() as u64);
            let utf16: Vec<u16> = symbol.encode_utf16().collect();
            chars.extend_from_slice(&(utf16.len() as u32).to_le_bytes());
            for unit in utf16 {
                chars.extend_from_slice(&unit.to_le_bytes());
            }
        }
        let keys: Vec<i32> = vec![3, i32::MIN, 1, 3];
        let mut column = Column::from_raw_data(
            0,
            "sym",
            ColumnTypeTag::Symbol.into_type().code(),
            0,
            keys.len(),
            keys.as_ptr() as *const u8,
            std::mem::size_of_val(keys.as_slice()),
            chars.as_ptr(),
            chars.len(),
            offsets.as_ptr(),
            offsets.len(),
            false,
            false,
            0,
        )?;
        column.dense_symbol_dictionary = true;
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .finish(Partition { table: "t".to_string(), columns: vec![column] })?;
        let file = buf.into_inner();
        let file_len = file.len() as u64;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let decoder = ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&file), file_len)?;

        let mut rgb = RowGroupBuffers::new(allocator.clone());
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        let err = decoder
            .decode_row_group(
                &mut ctx,
                &mut rgb,
                &[(0, ColumnTypeTag::Symbol.into_type())],
                0,
                0,
                keys.len() as u32,
            )
            .expect_err("a dense symbol chunk must not decode into a SYMBOL column");
        assert!(
            err.to_string()
                .contains("only special LocalKeyIsGlobal-encoded symbol columns are supported"),
            "got: {err}"
        );

        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        decoder.decode_row_group(
            &mut ctx,
            &mut rgb,
            &[(0, ColumnTypeTag::Varchar.into_type())],
            0,
            0,
            keys.len() as u32,
        )?;
        let bufs = &rgb.column_buffers()[0];
        assert_eq!(
            inlined_varchar_values(&bufs.aux_vec),
            vec![
                Some("s3".to_string()),
                None,
                Some("s1".to_string()),
                Some("s3".to_string())
            ]
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_error_releases_varchar_slice_bufs() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut qdb_meta = QdbMeta::new(1);
        qdb_meta.schema.insert(
            0,
            QdbMetaCol {
                column_type: ColumnTypeTag::Symbol.into_type(),
                column_top: 0,
                format: None, // Missing format makes the page decode fail mid-chunk.
                ascii: None,
                id: None,
            },
        );

        let (buf, row_count) = gen_test_symbol_parquet(Some(qdb_meta.serialize()?))?;
        let buf_len = buf.len() as u64;

        let mut reader = Cursor::new(&buf);
        let parquet_decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)?;
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);

        // Simulate buffers parked or staged by an in-flight decode.
        ctx.varchar_slice_buf_pool.park(vec![0u8; 4096]);
        ctx.varchar_slice_page_bufs_scratch.push(vec![0u8; 1024]);
        ctx.varchar_slice_dict_bufs_scratch.push(vec![0u8; 1024]);

        let res = parquet_decoder.decode_row_group(
            &mut ctx,
            &mut rgb,
            &[(0, ColumnTypeTag::Symbol.into_type())],
            0,
            0,
            row_count as u32,
        );
        assert!(res.is_err());
        assert!(
            ctx.varchar_slice_buf_pool.is_empty(),
            "a failed row-group decode must release the varchar-slice reuse pool"
        );
        assert!(
            ctx.varchar_slice_page_bufs_scratch.is_empty(),
            "a failed row-group decode must release the page-buffer scratch"
        );
        assert!(
            ctx.varchar_slice_dict_bufs_scratch.is_empty(),
            "a failed row-group decode must release the dict-buffer scratch"
        );

        Ok(())
    }

    #[test]
    fn decode_row_group_filtered_error_releases_varchar_slice_bufs() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut qdb_meta = QdbMeta::new(1);
        qdb_meta.schema.insert(
            0,
            QdbMetaCol {
                column_type: ColumnTypeTag::Symbol.into_type(),
                column_top: 0,
                format: None, // Missing format makes the page decode fail mid-chunk.
                ascii: None,
                id: None,
            },
        );

        let (buf, row_count) = gen_test_symbol_parquet(Some(qdb_meta.serialize()?))?;
        let buf_len = buf.len() as u64;

        let mut reader = Cursor::new(&buf);
        let parquet_decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)?;
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);

        // Simulate buffers parked or staged by an in-flight decode.
        ctx.varchar_slice_buf_pool.park(vec![0u8; 4096]);
        ctx.varchar_slice_page_bufs_scratch.push(vec![0u8; 1024]);
        ctx.varchar_slice_dict_bufs_scratch.push(vec![0u8; 1024]);

        let res = parquet_decoder.decode_row_group_filtered::<false>(
            &mut ctx,
            &mut rgb,
            0,
            &[(0, ColumnTypeTag::Symbol.into_type())],
            0,
            0,
            row_count as u32,
            &[0, 1],
        );
        assert!(res.is_err());
        assert!(
            ctx.varchar_slice_buf_pool.is_empty(),
            "a failed filtered decode must release the varchar-slice reuse pool"
        );
        assert!(
            ctx.varchar_slice_page_bufs_scratch.is_empty(),
            "a failed filtered decode must release the page-buffer scratch"
        );
        assert!(
            ctx.varchar_slice_dict_bufs_scratch.is_empty(),
            "a failed filtered decode must release the dict-buffer scratch"
        );

        Ok(())
    }

    // A 9.4.x-shaped file: BYTE column `b` and SHORT column `s`, both stored Required
    // (no def levels), added after 3 rows (QdbMeta column_top 3). Row group 0 holds 2
    // rows, all in the top. Row group 1 holds 5 rows: 1 top row stored as 0, then a real
    // 0, the type's smallest and largest values, and 5. The arrow writer counts no NULL in a
    // Required chunk, where a QuestDB writer counted the top rows: `statistics` false writes
    // none, so no null count can verify the top, true leaves a null count of 0 below it.
    fn gen_legacy_required_byte_short_top_parquet(statistics: bool) -> ParquetResult<Vec<u8>> {
        gen_legacy_required_byte_short_parquet(statistics, 3)
    }

    // gen_legacy_required_byte_short_top_parquet() with QdbMeta column top `column_top`.
    fn gen_legacy_required_byte_short_parquet(
        statistics: bool,
        column_top: usize,
    ) -> ParquetResult<Vec<u8>> {
        let mut qdb_meta = QdbMeta::new(2);
        for tag in [ColumnTypeTag::Byte, ColumnTypeTag::Short] {
            qdb_meta.schema.push(QdbMetaCol {
                column_type: tag.into_type(),
                column_top,
                format: None,
                ascii: None,
                id: None,
            });
        }
        let mut fields = Vec::new();
        for (id, name) in [(0, "b"), (1, "s")] {
            fields.push(Arc::new(
                Type::primitive_type_builder(name, PhysicalType::INT32)
                    .with_id(Some(id))
                    .with_repetition(parquet::basic::Repetition::REQUIRED)
                    .build()?,
            ));
        }
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(fields)
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_statistics_enabled(if statistics {
                    parquet::file::properties::EnabledStatistics::Chunk
                } else {
                    parquet::file::properties::EnabledStatistics::None
                })
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    "questdb".to_string(),
                    qdb_meta.serialize()?,
                )]))
                .build(),
        );
        let row_groups: [[&[i32]; 2]; 2] = [
            [&[0, 0], &[0, 0]],
            [&[0, 0, -128, 127, 5], &[0, 0, -32768, 32767, 5]],
        ];
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        for columns in row_groups {
            let mut rg = fw.next_row_group()?;
            for values in columns {
                let mut cw = rg.next_column()?.expect("schema has two columns");
                cw.typed::<parquet::data_type::Int32Type>()
                    .write_batch(values, None, None)?;
                cw.close()?;
            }
            rg.close()?;
        }
        fw.close()?;
        Ok(cursor.into_inner())
    }

    fn read_i32s(rgb: &RowGroupBuffers, col: usize) -> Vec<i32> {
        rgb.column_bufs[col]
            .data_vec
            .as_slice()
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| i32::from_ne_bytes(*c))
            .collect()
    }

    fn read_i64s(rgb: &RowGroupBuffers, col: usize) -> Vec<i64> {
        rgb.column_bufs[col]
            .data_vec
            .as_slice()
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_ne_bytes(*c))
            .collect()
    }

    // The footer decoder reads the column top from QdbMeta. A Required BYTE/SHORT chunk
    // read as INT/LONG must return NULL for the top rows of a row group the top only
    // partly covers, as native ALTER does, and keep the stored values after the top. No
    // null count verifies the top here: it holds over the rows that decode to 0.
    #[test]
    fn decode_row_group_stamps_legacy_required_byte_short_top() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf = gen_legacy_required_byte_short_top_parquet(false)?;
        let buf_len = buf.len() as u64;
        let mut reader = Cursor::new(&buf);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)?;
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let columns = [
            (0, ColumnTypeTag::Int.into_type()),
            (1, ColumnTypeTag::Long.into_type()),
        ];
        const INT_NULL: i32 = i32::MIN;
        const LONG_NULL: i64 = i64::MIN;

        assert_eq!(
            decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 1, 0, 5)?,
            5
        );
        assert_eq!(read_i32s(&rgb, 0), vec![INT_NULL, 0, -128, 127, 5]);
        assert_eq!(read_i64s(&rgb, 1), vec![LONG_NULL, 0, -32768, 32767, 5]);

        // A window that starts after the top keeps every row. decode_row_group returns
        // the row count of the pages it read, which is the whole chunk.
        assert_eq!(
            decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 1, 1, 5)?,
            5
        );
        assert_eq!(read_i32s(&rgb, 0), vec![0, -128, 127, 5]);
        assert_eq!(read_i64s(&rgb, 1), vec![0, -32768, 32767, 5]);

        // Compacting filtered decode: rows 0, 1 and 4 of the window.
        assert_eq!(
            decoder.decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                1,
                0,
                5,
                &[0, 1, 4],
            )?,
            3
        );
        assert_eq!(read_i32s(&rgb, 0), vec![INT_NULL, 0, 5]);
        assert_eq!(read_i64s(&rgb, 1), vec![LONG_NULL, 0, 5]);

        // Filling filtered decode: rows 0 and 2 decode, the others read NULL.
        assert_eq!(
            decoder.decode_row_group_filtered::<true>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                1,
                0,
                5,
                &[0, 2],
            )?,
            5
        );
        assert_eq!(
            read_i32s(&rgb, 0),
            vec![INT_NULL, INT_NULL, -128, INT_NULL, INT_NULL]
        );
        assert_eq!(
            read_i64s(&rgb, 1),
            vec![LONG_NULL, LONG_NULL, -32768, LONG_NULL, LONG_NULL]
        );
        Ok(())
    }

    // A chunk below the top that counts no NULL contradicts it: the merge of QuestDB 9.3.3 or
    // older that wrote such a row group kept the top of the old footer, and the `_pm` decoder
    // reads the rows as stored. The footer decoder reads them as stored too: the top ends, row
    // group 0 decodes, and nothing is stamped NULL.
    #[test]
    fn decode_row_group_ignores_top_contradicted_by_null_counts() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf = gen_legacy_required_byte_short_top_parquet(true)?;
        let buf_len = buf.len() as u64;
        let mut reader = Cursor::new(&buf);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)?;
        assert_eq!(
            decoder.qdb_meta.as_ref().map(|m| m
                .schema
                .iter()
                .map(|c| c.column_top)
                .collect::<Vec<_>>()),
            Some(vec![0, 0])
        );
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let columns = [
            (0, ColumnTypeTag::Int.into_type()),
            (1, ColumnTypeTag::Long.into_type()),
        ];
        assert_eq!(
            decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 0, 2)?,
            2
        );
        assert_eq!(read_i32s(&rgb, 0), vec![0, 0]);
        assert!(rgb.column_bufs[0].top_rows().is_empty());
        assert_eq!(
            decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 1, 0, 5)?,
            5
        );
        assert_eq!(read_i32s(&rgb, 0), vec![0, 0, -128, 127, 5]);
        assert_eq!(read_i64s(&rgb, 1), vec![0, 0, -32768, 32767, 5]);
        assert!(rgb.column_bufs[0].top_rows().is_empty());
        Ok(())
    }

    // Without null counts, a value that decodes below the top shows it stale: the chunk has no
    // leading NULL, and every row reads as stored.
    #[test]
    fn decode_row_group_ends_unverified_top_over_value() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        // the top of 5 covers rows 0, 1, 2 of row group 1, which hold 0, 0 and the minimum
        let buf = gen_legacy_required_byte_short_parquet(false, 5)?;
        let buf_len = buf.len() as u64;
        let mut reader = Cursor::new(&buf);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)?;
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let columns = [
            (0, ColumnTypeTag::Int.into_type()),
            (1, ColumnTypeTag::Long.into_type()),
        ];
        assert_eq!(
            decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 1, 0, 5)?,
            5
        );
        assert_eq!(read_i32s(&rgb, 0), vec![0, 0, -128, 127, 5]);
        assert_eq!(read_i64s(&rgb, 1), vec![0, 0, -32768, 32767, 5]);
        assert!(rgb.column_bufs[0].top_rows().is_empty());
        assert!(rgb.column_bufs[1].top_rows().is_empty());
        // a window that ends past the top decides on the top rows it holds
        assert_eq!(
            decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 1, 0, 4)?,
            5
        );
        assert_eq!(read_i32s(&rgb, 0), vec![0, 0, -128, 127]);
        assert!(rgb.column_bufs[0].top_rows().is_empty());
        Ok(())
    }

    // A file with definition levels and a stale QdbMeta column top: BYTE column `b` and SHORT
    // column `s`, Optional, with QdbMeta column_top 3 and no statistics, so no null count can
    // verify the top. Its one row group of 5 rows stores 0, 0 and 0 below the top, as a merge
    // that gave the top rows values writes them, then holds 2 def-level-0 NULLs.
    fn gen_optional_byte_short_stale_top_parquet() -> ParquetResult<Vec<u8>> {
        let mut qdb_meta = QdbMeta::new(2);
        for tag in [ColumnTypeTag::Byte, ColumnTypeTag::Short] {
            qdb_meta.schema.push(QdbMetaCol {
                column_type: tag.into_type(),
                column_top: 3,
                format: None,
                ascii: None,
                id: None,
            });
        }
        let mut fields = Vec::new();
        for (id, name) in [(0, "b"), (1, "s")] {
            fields.push(Arc::new(
                Type::primitive_type_builder(name, PhysicalType::INT32)
                    .with_id(Some(id))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()?,
            ));
        }
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(fields)
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    "questdb".to_string(),
                    qdb_meta.serialize()?,
                )]))
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        for _ in 0..2 {
            let mut cw = rg.next_column()?.expect("schema has two columns");
            cw.typed::<parquet::data_type::Int32Type>().write_batch(
                &[0, 0, 0],
                Some(&[1, 1, 1, 0, 0]),
                None,
            )?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    // The definition levels of a chunk hold its NULLs. The footer decoder reads a BYTE/SHORT
    // chunk with def levels as INT/LONG through them alone, as the `_pm` decoder does: the 0s
    // stored below a stale QdbMeta top stay 0, and the def-level-0 rows read NULL, in plain,
    // compacting and filling decodes.
    #[test]
    fn decode_row_group_reads_nulls_of_chunk_with_def_levels() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf = gen_optional_byte_short_stale_top_parquet()?;
        let buf_len = buf.len() as u64;
        let mut reader = Cursor::new(&buf);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)?;
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let columns = [
            (0, ColumnTypeTag::Int.into_type()),
            (1, ColumnTypeTag::Long.into_type()),
        ];
        const INT_NULL: i32 = i32::MIN;
        const LONG_NULL: i64 = i64::MIN;

        assert_eq!(
            decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 0, 5)?,
            5
        );
        assert_eq!(read_i32s(&rgb, 0), vec![0, 0, 0, INT_NULL, INT_NULL]);
        assert_eq!(read_i64s(&rgb, 1), vec![0, 0, 0, LONG_NULL, LONG_NULL]);

        // Compacting filtered decode: rows 0 and 4.
        assert_eq!(
            decoder.decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                5,
                &[0, 4],
            )?,
            2
        );
        assert_eq!(read_i32s(&rgb, 0), vec![0, INT_NULL]);
        assert_eq!(read_i64s(&rgb, 1), vec![0, LONG_NULL]);

        // Filling filtered decode: rows 1 and 3 decode, the others read NULL.
        assert_eq!(
            decoder.decode_row_group_filtered::<true>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                5,
                &[1, 3],
            )?,
            5
        );
        assert_eq!(
            read_i32s(&rgb, 0),
            vec![INT_NULL, 0, INT_NULL, INT_NULL, INT_NULL]
        );
        assert_eq!(
            read_i64s(&rgb, 1),
            vec![LONG_NULL, 0, LONG_NULL, LONG_NULL, LONG_NULL]
        );
        Ok(())
    }

    // A filling filtered decode decides on the rows of the top it decodes, not on the NULLs it
    // fills in for the rows it skips.
    #[test]
    fn decode_row_group_filtered_checks_decoded_rows_of_unverified_top() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf = gen_legacy_required_byte_short_top_parquet(false)?;
        let buf_len = buf.len() as u64;
        let mut reader = Cursor::new(&buf);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len)?;
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let columns = [(0, ColumnTypeTag::Int.into_type())];
        const INT_NULL: i32 = i32::MIN;
        // the top of 3 covers row 0 of row group 1, which holds 0: it holds
        assert_eq!(
            decoder.decode_row_group_filtered::<true>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                1,
                0,
                5,
                &[0, 3],
            )?,
            5
        );
        assert_eq!(
            read_i32s(&rgb, 0),
            vec![INT_NULL, INT_NULL, INT_NULL, 127, INT_NULL]
        );
        assert_eq!(rgb.column_bufs[0].top_rows(), &[[0, 1]]);
        Ok(())
    }

    fn gen_test_symbol_parquet(qdb_metadata: Option<String>) -> ParquetResult<(Vec<u8>, usize)> {
        let symbol_col_data: Vec<ByteArray> = vec![
            ByteArray::from("abc"),
            ByteArray::from("defg"),
            ByteArray::from("hijkl"),
            ByteArray::from("mn"),
            ByteArray::from(""),
            ByteArray::from("o"),
        ];

        let def_levels = vec![1, 1, 0, 0, 1, 1, 0, 1, 0, 1];

        let col_type = Arc::new(
            Type::primitive_type_builder("sym", PhysicalType::BYTE_ARRAY)
                // We need parquet fields to have an assigned ID
                // This gets matched up against the QuestDB column type in the JSON metadata.
                .with_id(Some(0))
                .with_converted_type(ConvertedType::UTF8)
                .with_logical_type(Some(LogicalType::String))
                .build()?,
        );

        let schema_type = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col_type])
                .build()?,
        );

        let kv_metadata = qdb_metadata
            .map(|qdb_meta_string| vec![KeyValue::new("questdb".to_string(), qdb_meta_string)]);

        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(true)
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_key_value_metadata(kv_metadata)
                .build(),
        );

        let mut cursor = Cursor::new(Vec::new());
        let mut file_writer = SerializedFileWriter::new(&mut cursor, schema_type, props)?;

        let mut row_group_writer = file_writer.next_row_group()?;
        if let Some(mut col_writer) = row_group_writer.next_column()? {
            let typed_writer = col_writer.typed::<ByteArrayType>();
            typed_writer.write_batch(&symbol_col_data, Some(&def_levels), None)?;
            col_writer.close()?;
        }
        row_group_writer.close()?;
        file_writer.close()?;

        Ok((cursor.into_inner(), symbol_col_data.len()))
    }

    fn gen_i64_parquet_with_bloom(values: &[i64]) -> ParquetResult<Vec<u8>> {
        let col = Arc::new(
            Type::primitive_type_builder("val", PhysicalType::INT64)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .build()?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_bloom_filter_enabled(true)
                .set_bloom_filter_ndv(values.len() as u64)
                .set_bloom_filter_fpp(0.01)
                .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::Int64Type>();
            tw.write_batch(values, None, None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    fn gen_string_parquet_with_bloom(values: &[&str]) -> ParquetResult<Vec<u8>> {
        let col = Arc::new(
            Type::primitive_type_builder("name", PhysicalType::BYTE_ARRAY)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .with_logical_type(Some(LogicalType::String))
                .with_converted_type(ConvertedType::UTF8)
                .build()?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_bloom_filter_enabled(true)
                .set_bloom_filter_ndv(values.len() as u64)
                .set_bloom_filter_fpp(0.01)
                .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<ByteArrayType>();
            let ba: Vec<ByteArray> = values.iter().map(|s| ByteArray::from(*s)).collect();
            tw.write_batch(&ba, None, None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    fn make_filter(column_index: u32, count: usize, ptr: u64) -> ColumnFilterPacked {
        make_filter_with_op(column_index, count, ptr, FILTER_OP_EQ)
    }

    fn make_filter_with_op(
        column_index: u32,
        count: usize,
        ptr: u64,
        op: u8,
    ) -> ColumnFilterPacked {
        ColumnFilterPacked {
            col_idx_and_count: (column_index as u64)
                | (((count as u64) & 0x00FFFFFF) << 32)
                | ((op as u64) << 56),
            ptr,
            column_type: 0,
        }
    }

    fn make_i64_filter(values: &[i64]) -> ColumnFilterPacked {
        make_filter(0, values.len(), values.as_ptr() as u64)
    }

    fn make_string_filter_buf(values: &[&str]) -> Vec<u8> {
        let mut buf = Vec::new();
        for s in values {
            buf.extend_from_slice(&(s.len() as i32).to_le_bytes());
            buf.extend_from_slice(s.as_bytes());
        }
        buf
    }

    fn read_decoder(buf: &[u8]) -> ParquetResult<ParquetDecoder> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut reader = Cursor::new(buf);
        ParquetDecoder::read(allocator, &mut reader, buf.len() as u64)
    }

    #[test]
    fn skip_row_group_bloom_filter_i64_all_absent() -> ParquetResult<()> {
        let data: Vec<i64> = (100..110).collect();
        let buf = gen_i64_parquet_with_bloom(&data)?;
        let decoder = read_decoder(&buf)?;
        let filter_vals: Vec<i64> = vec![0, 1, 2, 999];
        let filters = [make_i64_filter(&filter_vals)];
        let can_skip = decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?;
        assert!(
            can_skip,
            "should skip: none of the filter values are in the row group"
        );
        Ok(())
    }

    #[test]
    fn no_skip_row_group_bloom_filter_i64_some_present() -> ParquetResult<()> {
        let data: Vec<i64> = (100..110).collect();
        let buf = gen_i64_parquet_with_bloom(&data)?;
        let decoder = read_decoder(&buf)?;
        let filter_vals: Vec<i64> = vec![0, 105, 999];
        let filters = [make_i64_filter(&filter_vals)];
        let can_skip = decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?;
        assert!(!can_skip, "should not skip: 105 is in the row group");
        Ok(())
    }

    #[test]
    fn skip_row_group_min_max_i64() -> ParquetResult<()> {
        let data: Vec<i64> = (100..110).collect();
        let col = Arc::new(
            Type::primitive_type_builder("val", PhysicalType::INT64)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_bloom_filter_enabled(false)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::Int64Type>();
            tw.write_batch(&data, None, None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        let buf = cursor.into_inner();
        let decoder = read_decoder(&buf)?;

        // All filter values are outside [100, 109].
        let filter_vals: Vec<i64> = vec![0, 50, 200];
        let filters = [make_i64_filter(&filter_vals)];
        let can_skip = decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?;
        assert!(can_skip);

        // One filter value is inside [100, 109].
        let filter_vals: Vec<i64> = vec![0, 105, 200];
        let filters = [make_i64_filter(&filter_vals)];
        let can_skip = decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?;
        assert!(!can_skip);

        Ok(())
    }

    #[test]
    fn skip_row_group_bloom_filter_string_all_absent() -> ParquetResult<()> {
        let data = vec!["alice", "bob", "charlie", "diana"];
        let buf = gen_string_parquet_with_bloom(&data)?;
        let decoder = read_decoder(&buf)?;

        let filter_buf = make_string_filter_buf(&["xyz", "unknown"]);
        let filters = [make_filter(0, 2, filter_buf.as_ptr() as u64)];
        let can_skip = decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?;
        assert!(
            can_skip,
            "should skip: none of the filter strings are in the row group"
        );
        Ok(())
    }

    #[test]
    fn no_skip_row_group_bloom_filter_string_some_present() -> ParquetResult<()> {
        let data = vec!["alice", "bob", "charlie", "diana"];
        let buf = gen_string_parquet_with_bloom(&data)?;
        let decoder = read_decoder(&buf)?;

        let filter_buf = make_string_filter_buf(&["xyz", "bob"]);
        let filters = [make_filter(0, 2, filter_buf.as_ptr() as u64)];
        let can_skip = decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?;
        assert!(!can_skip, "should not skip: 'bob' is in the row group");
        Ok(())
    }

    #[test]
    fn skip_row_group_and_filters_any_column_skips() -> ParquetResult<()> {
        // if one column's filter proves no match, the row group is skipped.
        let col_a = Arc::new(
            Type::primitive_type_builder("a", PhysicalType::INT64)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let col_b = Arc::new(
            Type::primitive_type_builder("b", PhysicalType::INT64)
                .with_id(Some(1))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col_a, col_b])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_bloom_filter_enabled(true)
                .set_bloom_filter_ndv(10)
                .set_bloom_filter_fpp(0.01)
                .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        // column a: 100..110
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::Int64Type>();
            let vals_a: Vec<i64> = (100..110).collect();
            tw.write_batch(&vals_a, None, None)?;
            cw.close()?;
        }
        // column b: 200..210
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::Int64Type>();
            let vals_b: Vec<i64> = (200..210).collect();
            tw.write_batch(&vals_b, None, None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        let buf = cursor.into_inner();
        let decoder = read_decoder(&buf)?;

        // Filter on column a: value 105 IS present.
        // Filter on column b: value 999 is NOT present.
        // AND semantics: column b proves no match → skip.
        let fa: Vec<i64> = vec![105];
        let fb: Vec<i64> = vec![999];
        let filters = [
            make_filter(0, fa.len(), fa.as_ptr() as u64),
            make_filter(1, fb.len(), fb.as_ptr() as u64),
        ];
        let can_skip = decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?;
        assert!(can_skip);

        // Both columns have matching values → cannot skip.
        let fa2: Vec<i64> = vec![105];
        let fb2: Vec<i64> = vec![205];
        let filters2 = [
            make_filter(0, fa2.len(), fa2.as_ptr() as u64),
            make_filter(1, fb2.len(), fb2.as_ptr() as u64),
        ];
        let can_skip = decoder.can_skip_row_group(0, &buf, &filters2, u64::MAX)?;
        assert!(!can_skip,);
        Ok(())
    }

    #[test]
    fn skip_row_group_invalid_index_returns_error() {
        let data: Vec<i64> = (0..10).collect();
        let buf = gen_i64_parquet_with_bloom(&data).unwrap();
        let decoder = read_decoder(&buf).unwrap();

        let filter_vals: Vec<i64> = vec![0];
        let filters = [make_i64_filter(&filter_vals)];
        let result = decoder.can_skip_row_group(99, &buf, &filters, u64::MAX);
        assert!(result.is_err(), "should error on invalid row group index");
    }

    fn gen_i64_parquet_with_stats(values: &[i64]) -> ParquetResult<Vec<u8>> {
        let col = Arc::new(
            Type::primitive_type_builder("val", PhysicalType::INT64)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .build()?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_bloom_filter_enabled(false)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::Int64Type>();
            tw.write_batch(values, None, None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    fn gen_nullable_i64_parquet(values: &[i64], def_levels: &[i16]) -> ParquetResult<Vec<u8>> {
        let col = Arc::new(
            Type::primitive_type_builder("val", PhysicalType::INT64)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::OPTIONAL)
                .build()?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_bloom_filter_enabled(false)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::Int64Type>();
            tw.write_batch(values, Some(def_levels), None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    #[test]
    fn skip_row_group_range_lt_below_min() -> ParquetResult<()> {
        let data: Vec<i64> = (100..110).collect();
        let buf = gen_i64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // col < 100: min=100, so min >= val → skip
        let filter_vals: Vec<i64> = vec![100];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_LT,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col < 99: min=100 >= 99 → skip
        let filter_vals: Vec<i64> = vec![99];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_LT,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col < 101: min=100 < 101 → cannot skip
        let filter_vals: Vec<i64> = vec![101];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_LT,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_range_le_below_min() -> ParquetResult<()> {
        let data: Vec<i64> = (100..110).collect();
        let buf = gen_i64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // col <= 99: min=100 > 99 → skip
        let filter_vals: Vec<i64> = vec![99];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_LE,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col <= 100: min=100 > 100 is false → cannot skip
        let filter_vals: Vec<i64> = vec![100];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_LE,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_range_gt_above_max() -> ParquetResult<()> {
        let data: Vec<i64> = (100..110).collect();
        let buf = gen_i64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // col > 109: max=109, so max <= val → skip
        let filter_vals: Vec<i64> = vec![109];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_GT,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col > 110: max=109 <= 110 → skip
        let filter_vals: Vec<i64> = vec![110];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_GT,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col > 108: max=109 <= 108 is false → cannot skip
        let filter_vals: Vec<i64> = vec![108];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_GT,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_range_ge_above_max() -> ParquetResult<()> {
        let data: Vec<i64> = (100..110).collect();
        let buf = gen_i64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // col >= 110: max=109 < 110 → skip
        let filter_vals: Vec<i64> = vec![110];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_GE,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col >= 109: max=109 < 109 is false → cannot skip
        let filter_vals: Vec<i64> = vec![109];
        let filters = [make_filter_with_op(
            0,
            1,
            filter_vals.as_ptr() as u64,
            FILTER_OP_GE,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_is_null_no_nulls() -> ParquetResult<()> {
        // All non-null: null_count=0 and bounds exclude i64::MIN → IS NULL should skip
        let data: Vec<i64> = (100..110).collect();
        let buf = gen_i64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        let filters = [make_filter_with_op_and_type(
            0,
            0,
            0,
            FILTER_OP_IS_NULL,
            ColumnTypeTag::Long as i32,
        )];
        assert!(
            decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "IS NULL should skip when null_count=0 and bounds exclude sentinel"
        );
        Ok(())
    }

    #[test]
    fn no_skip_row_group_is_null_has_nulls() -> ParquetResult<()> {
        // Some nulls present: IS NULL should not skip
        let data: Vec<i64> = vec![100, 200];
        let def_levels: Vec<i16> = vec![1, 0, 1]; // 3 rows: non-null, null, non-null
        let buf = gen_nullable_i64_parquet(&data, &def_levels)?;
        let decoder = read_decoder(&buf)?;

        let filters = [make_filter_with_op_and_type(
            0,
            0,
            0,
            FILTER_OP_IS_NULL,
            ColumnTypeTag::Long as i32,
        )];
        assert!(
            !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "IS NULL should not skip when nulls exist"
        );
        Ok(())
    }

    #[test]
    fn decimal_bounds_prune_external_files_at_their_physical_width() -> ParquetResult<()> {
        let fixture = |path: &str| {
            std::fs::read(format!(
                "{}/../../src/test/resources/{path}",
                env!("CARGO_MANIFEST_DIR")
            ))
            .unwrap()
        };
        let skips = |buf: &[u8], column: u32, column_type: i32, op: u8, bound: &[u8]| {
            let filters = [make_filter_with_op_and_type(
                column,
                1,
                bound.as_ptr() as u64,
                op,
                column_type,
            )];
            let buf_end = bound.as_ptr() as u64 + bound.len() as u64;
            read_decoder(buf)?.can_skip_row_group(0, buf, &filters, buf_end)
        };
        let decimal64 = ColumnType::new_decimal(10, 2).unwrap().code();
        let decimal128 = ColumnType::new_decimal(25, 2).unwrap().code();

        // INT64 DECIMAL(10,2) holding 1.00 to 24.00, bound at DECIMAL64 width.
        let buf = fixture("sqllogictest/data/parquet-testing/decimal/int64_decimal.parquet");
        assert!(skips(
            &buf,
            0,
            decimal64,
            FILTER_OP_GT,
            &2400i64.to_be_bytes()
        )?);
        assert!(!skips(
            &buf,
            0,
            decimal64,
            FILTER_OP_LT,
            &1000i64.to_be_bytes()
        )?);

        // parquet-mr 1.8.2 wrote only the deprecated min/max for this FIXED_LEN_BYTE_ARRAY(11)
        // DECIMAL(25,2), in signed-byte order: [2.00, 24.00] over values 1.00 to 24.00.
        let buf = fixture("sqllogictest/data/parquet-testing/decimal/fixed_length_decimal.parquet");
        assert!(!skips(
            &buf,
            0,
            decimal128,
            FILTER_OP_LT,
            &150i128.to_be_bytes()
        )?);
        assert!(!skips(
            &buf,
            0,
            decimal128,
            FILTER_OP_GT,
            &2400i128.to_be_bytes()
        )?);

        // PyArrow writes min_value/max_value; its FIXED_LEN_BYTE_ARRAY(5) DECIMAL(11,1) column d11
        // holds [-9.0, -5.0] in the first row group.
        let buf = fixture("parquet/decimal_flba_physical.parquet");
        let decimal11 = ColumnType::new_decimal(11, 1).unwrap().code();
        assert!(skips(
            &buf,
            5,
            decimal11,
            FILTER_OP_GT,
            &(-50i64).to_be_bytes()
        )?);
        assert!(!skips(
            &buf,
            5,
            decimal11,
            FILTER_OP_GT,
            &(-51i64).to_be_bytes()
        )?);
        Ok(())
    }

    #[test]
    fn deprecated_string_bounds_never_prune() -> ParquetResult<()> {
        let varchar = ColumnTypeTag::Varchar as i32;
        let skips = |buf: &[u8], column: u32, op: u8, bound: &str| {
            let filter_buf = make_string_filter_buf(&[bound]);
            let filters = [make_filter_with_op_and_type(
                column,
                1,
                filter_buf.as_ptr() as u64,
                op,
                varchar,
            )];
            read_decoder(buf)?.can_skip_row_group(0, buf, &filters, u64::MAX)
        };

        // parquet-mr 1.8.1 wrote only the deprecated min/max for column 12, `comments`, ordered
        // by signed bytes: its upper bound starts with 't' although 82 values start with a byte
        // above 0x7F, which sort above 'u' in UTF-8 order.
        let buf = std::fs::read(format!(
            "{}/../../src/test/resources/sqllogictest/data/parquet-testing/userdata1.parquet",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        assert!(!skips(&buf, 12, FILTER_OP_GT, "u")?);
        assert!(!skips(&buf, 12, FILTER_OP_GE, "u")?);

        // min_value/max_value order UTF-8 bytes unsigned: "bé" sorts above "bz".
        let buf = gen_string_parquet_with_bloom(&["a", "bé", "bz"])?;
        assert!(!skips(&buf, 0, FILTER_OP_GT, "bz")?);
        assert!(skips(&buf, 0, FILTER_OP_GT, "c")?);
        Ok(())
    }

    #[test]
    fn no_skip_row_group_is_null_char_with_stored_zero() -> ParquetResult<()> {
        // A CHAR NULL is (char) 0, an in-domain value the writer stores at definition level 1,
        // so null_count stays 0 while the row IS null to QuestDB. Skipping on that count drops
        // every row native storage returns. A REQUIRED column reproduces it exactly: no row can
        // reach definition level 0, so null_count is Some(0) whatever the values are.
        //
        // This covers ParquetDecoder::can_skip_row_group, the arm read_parquet() takes. Its twin in
        // parquet_metadata::skip is what a CONVERT PARTITION TO PARQUET table reads, and the two
        // must agree - see has_no_sql_nulls.
        let buf = gen_i32_parquet_with_stats(&[0, 97, 98])?;
        let decoder = read_decoder(&buf)?;

        let filters = [make_filter_with_op_and_type(
            0,
            0,
            0,
            FILTER_OP_IS_NULL,
            ColumnTypeTag::Char as i32,
        )];
        assert!(
            !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "IS NULL must not skip a CHAR group: null_count cannot see a stored (char) 0"
        );

        // An INT group of the same shape has no such hidden null, so it still skips - the gate is
        // per type, not a blanket surrender of the IS NULL skip.
        let filters = [make_filter_with_op_and_type(
            0,
            0,
            0,
            FILTER_OP_IS_NULL,
            ColumnTypeTag::Int as i32,
        )];
        assert!(
            decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "IS NULL should still skip an INT group whose null_count is 0"
        );
        Ok(())
    }

    #[test]
    fn no_skip_row_group_eq_null_double_with_infinity() -> ParquetResult<()> {
        // Numbers.isNull(double) is an exponent-bits test, so QuestDB calls +/-Infinity NULL and
        // Numbers.equals calls it EQUAL to a NaN bound - `d = null::double` matches that row
        // natively. The writer counts only is_nan(), so null_count stays 0 and the EQ arm, which
        // keeps the group only `if has_nulls`, pruned the row away.
        //
        // Same division as the CHAR test above: this is the read_parquet() arm.
        let buf = gen_f64_parquet_with_stats(&[1.0, f64::INFINITY])?;
        let decoder = read_decoder(&buf)?;

        let v: Vec<f64> = vec![f64::NAN];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_EQ,
            ColumnTypeTag::Double as i32,
        )];
        assert!(
            !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "EQ on a NULL bound must not skip a DOUBLE group: an infinity is an uncounted null"
        );

        // A finite bound outside the range still prunes, so the group did not simply become
        // unprunable.
        let v: Vec<f64> = vec![-5.0];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_EQ,
            ColumnTypeTag::Double as i32,
        )];
        assert!(
            decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "a finite bound outside [min, max] should still skip"
        );
        Ok(())
    }

    #[test]
    fn skip_row_group_is_not_null_all_nulls() -> ParquetResult<()> {
        // All nulls: null_count == num_values → IS NOT NULL should skip
        let data: Vec<i64> = vec![];
        let def_levels: Vec<i16> = vec![0, 0, 0]; // 3 rows, all null
        let buf = gen_nullable_i64_parquet(&data, &def_levels)?;
        let decoder = read_decoder(&buf)?;

        let filters = [make_filter_with_op(0, 0, 0, FILTER_OP_IS_NOT_NULL)];
        assert!(
            decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "IS NOT NULL should skip when all values are null"
        );
        Ok(())
    }

    #[test]
    fn no_skip_row_group_is_not_null_has_non_nulls() -> ParquetResult<()> {
        // Some non-null values: IS NOT NULL should not skip
        let data: Vec<i64> = vec![100];
        let def_levels: Vec<i16> = vec![1, 0, 0]; // 3 rows: non-null, null, null
        let buf = gen_nullable_i64_parquet(&data, &def_levels)?;
        let decoder = read_decoder(&buf)?;

        let filters = [make_filter_with_op(0, 0, 0, FILTER_OP_IS_NOT_NULL)];
        assert!(
            !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "IS NOT NULL should not skip when some non-nulls exist"
        );
        Ok(())
    }

    #[test]
    fn no_skip_row_group_is_not_null_over_column_top_of_null_free_type() -> ParquetResult<()> {
        // BOOLEAN, BYTE and SHORT carry no NULL sentinel, so `IS NOT NULL` is a constant TRUE over
        // them: a column-top row decodes back as 0/false and native storage returns it. The writer
        // still records that row at definition level 0, so a row group lying wholly inside a column
        // top reports null_count == num_values, which this arm otherwise reads as "every value is
        // null" and skips. See ParquetDecoder::is_null_free_type.
        //
        // This test is the guard's only coverage on this arm - ParquetDecoder::can_skip_row_group,
        // the one read_parquet() takes. Its twin in parquet_metadata::skip, which a CONVERT
        // PARTITION TO PARQUET table reads, carries its own guard coverage in
        // parquet_metadata::skip::tests::no_skip_is_not_null_over_column_top_of_null_free_type.
        // ParquetPushdownPlanning.isNullOpPushable refuses a null op for these three types, so no
        // SQL query reaches the guard - see its doc comment for why opening that gate would recover
        // nothing.
        let data: Vec<i64> = vec![];
        let def_levels: Vec<i16> = vec![0, 0, 0]; // 3 rows, all column top
        let buf = gen_nullable_i64_parquet(&data, &def_levels)?;
        let decoder = read_decoder(&buf)?;

        // The arm answers from the null count alone and returns before it reads the physical type,
        // so an INT64 file carries these narrower QuestDB types faithfully for this branch.
        for tag in [
            ColumnTypeTag::Boolean,
            ColumnTypeTag::Byte,
            ColumnTypeTag::Short,
        ] {
            let filters = [make_filter_with_op_and_type(
                0,
                0,
                0,
                FILTER_OP_IS_NOT_NULL,
                tag as i32,
            )];
            assert!(
                !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{tag:?}: IS NOT NULL must not skip a group lying wholly inside a column top"
            );
        }

        // CHAR shares the zero decoding, but `(char) 0` genuinely IS its NULL, and every other type
        // reaches definition level 0 only for a real NULL. The skip stays right for all of them, so
        // the guard costs only the pruning that was wrong.
        for tag in [ColumnTypeTag::Char, ColumnTypeTag::Int, ColumnTypeTag::Long] {
            let filters = [make_filter_with_op_and_type(
                0,
                0,
                0,
                FILTER_OP_IS_NOT_NULL,
                tag as i32,
            )];
            assert!(
                decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{tag:?}: an all-null group should still skip for IS NOT NULL"
            );
        }
        Ok(())
    }

    #[test]
    fn skip_row_group_string_range() -> ParquetResult<()> {
        let data = vec!["alice", "bob", "charlie"];
        let buf = gen_string_parquet_with_bloom(&data)?;
        let decoder = read_decoder(&buf)?;

        // col > "zzz": max is "charlie", "charlie" <= "zzz" → skip
        let filter_buf = make_string_filter_buf(&["zzz"]);
        let filters = [make_filter_with_op(
            0,
            1,
            filter_buf.as_ptr() as u64,
            FILTER_OP_GT,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col < "aaa": min is "alice", "alice" >= "aaa" → skip
        let filter_buf = make_string_filter_buf(&["aaa"]);
        let filters = [make_filter_with_op(
            0,
            1,
            filter_buf.as_ptr() as u64,
            FILTER_OP_LT,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col > "bob": max is "charlie", "charlie" > "bob" → cannot skip
        let filter_buf = make_string_filter_buf(&["bob"]);
        let filters = [make_filter_with_op(
            0,
            1,
            filter_buf.as_ptr() as u64,
            FILTER_OP_GT,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    // Helper functions for additional type coverage
    fn gen_i32_parquet_with_stats(values: &[i32]) -> ParquetResult<Vec<u8>> {
        let col = Arc::new(
            Type::primitive_type_builder("val", PhysicalType::INT32)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .build()?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_bloom_filter_enabled(false)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::Int32Type>();
            tw.write_batch(values, None, None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    fn gen_f64_parquet_with_stats(values: &[f64]) -> ParquetResult<Vec<u8>> {
        let col = Arc::new(
            Type::primitive_type_builder("val", PhysicalType::DOUBLE)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .build()?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_bloom_filter_enabled(false)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::DoubleType>();
            tw.write_batch(values, None, None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    fn make_filter_with_op_and_type(
        column_index: u32,
        count: usize,
        ptr: u64,
        op: u8,
        column_type: i32,
    ) -> ColumnFilterPacked {
        ColumnFilterPacked {
            col_idx_and_count: (column_index as u64)
                | (((count as u64) & 0x00FFFFFF) << 32)
                | ((op as u64) << 56),
            ptr,
            column_type: column_type as u64,
        }
    }

    /// Writes a nullable INT32 column. A `def_levels` entry of 0 is the definition level a QuestDB
    /// column top is stored at, so the row group carries both real values and rows a BYTE, SHORT or
    /// CHAR reader decodes back as 0.
    fn gen_nullable_i32_parquet(
        values: &[i32],
        def_levels: &[i16],
        with_bloom: bool,
    ) -> ParquetResult<Vec<u8>> {
        let col = Arc::new(
            Type::primitive_type_builder("val", PhysicalType::INT32)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::OPTIONAL)
                .build()?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()?,
        );
        let mut props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_bloom_filter_enabled(with_bloom)
            .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk);
        if with_bloom {
            props = props
                .set_bloom_filter_ndv(values.len() as u64)
                .set_bloom_filter_fpp(0.001)
                .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup);
        }
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, Arc::new(props.build()))?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            let tw = cw.typed::<parquet::data_type::Int32Type>();
            tw.write_batch(values, Some(def_levels), None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    /// The tags [`crate::parquet_read::ParquetDecoder::has_matchable_zero_nulls`] reports: their
    /// column tops sit at definition level 0 yet decode back as 0, so 0 is a value the row group
    /// can match even though no statistic and no bloom entry mentions it.
    fn zero_decoding_tags() -> [(ColumnTypeTag, &'static str); 3] {
        [
            (ColumnTypeTag::Byte, "BYTE"),
            (ColumnTypeTag::Short, "SHORT"),
            (ColumnTypeTag::Char, "CHAR"),
        ]
    }

    /// Covers the min/max half of the column-top zero guard on the `read_parquet()` arm, the one
    /// `widen_int32_stats_to_include_zero` implements.
    ///
    /// A BYTE, SHORT or CHAR column top is written at definition level 0 and decodes back as 0, but
    /// it never reaches the statistics: a row group holding `[5, 6]` plus a column top reports
    /// min=5. `WHERE c = 0` and `WHERE c < 1` both match those rows natively, so pruning on the raw
    /// statistics dropped rows native storage returns.
    ///
    /// Its twin in `parquet_metadata::skip` calls the same widening helper for the
    /// CONVERT PARTITION TO PARQUET path, and the two must agree.
    #[test]
    fn no_skip_row_group_zero_matching_filter_over_column_top() -> ParquetResult<()> {
        // 5 rows: two values, three column-top rows. Statistics report min=5, max=6, null_count=3.
        let buf = gen_nullable_i32_parquet(&[5, 6], &[0, 1, 1, 0, 0], false)?;
        let decoder = read_decoder(&buf)?;

        for (tag, name) in zero_decoding_tags() {
            // c = 0 matches every column-top row, so the group must survive.
            let v: Vec<i32> = vec![0];
            let filters = [make_filter_with_op_and_type(
                0,
                1,
                v.as_ptr() as u64,
                FILTER_OP_EQ,
                tag as i32,
            )];
            assert!(
                !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{name}: EQ 0 must not skip a group whose column top decodes as 0"
            );

            // c < 1 matches them too, and a raw min of 5 says otherwise.
            let v: Vec<i32> = vec![1];
            let filters = [make_filter_with_op_and_type(
                0,
                1,
                v.as_ptr() as u64,
                FILTER_OP_LT,
                tag as i32,
            )];
            assert!(
                !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{name}: LT 1 must not skip a group whose column top decodes as 0"
            );

            // Widening reaches 0 and stops there: a bound outside [0, 6] still prunes, so the
            // guard costs only the pruning that was wrong.
            let v: Vec<i32> = vec![7];
            let filters = [make_filter_with_op_and_type(
                0,
                1,
                v.as_ptr() as u64,
                FILTER_OP_EQ,
                tag as i32,
            )];
            assert!(
                decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{name}: EQ 7 lies outside the widened [0, 6] and should still skip"
            );

            let v: Vec<i32> = vec![6];
            let filters = [make_filter_with_op_and_type(
                0,
                1,
                v.as_ptr() as u64,
                FILTER_OP_GT,
                tag as i32,
            )];
            assert!(
                decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{name}: GT 6 lies above the widened max of 6 and should still skip"
            );
        }

        // An INT column top decodes as i32::MIN, a genuine NULL, so nothing is widened and EQ 0
        // still prunes. The guard is per type, not a blanket surrender of the skip.
        let v: Vec<i32> = vec![0];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_EQ,
            ColumnTypeTag::Int as i32,
        )];
        assert!(
            decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "EQ 0 should still skip an INT group: its column top is not a zero"
        );
        Ok(())
    }

    /// Covers the bloom half of the same guard on the `read_parquet()` arm: the
    /// `has_implicit_zeros` arm of `all_values_absent_from_bloom`.
    ///
    /// A bloom filter stores exact hashes, so widening the statistics cannot express the implicit
    /// zero. The column-top rows were never hashed into the set, a 0 probe therefore reports
    /// absent, and the EQ arm skips on that answer before it ever consults min/max.
    #[test]
    fn no_skip_row_group_bloom_zero_probe_over_column_top() -> ParquetResult<()> {
        let values: Vec<i32> = vec![5, 6, 7, 9, 11, 13, 15, 17, 19, 21];
        let mut def_levels: Vec<i16> = vec![1; values.len()];
        def_levels.extend_from_slice(&[0, 0, 0]);
        let buf = gen_nullable_i32_parquet(&values, &def_levels, true)?;
        let decoder = read_decoder(&buf)?;

        // The bloom filter is live and doing the pruning: 8 lies inside [5, 21], so min/max cannot
        // prune it, yet the set reports it absent and the group is skipped on that alone. Without
        // this the assertions below would pass on an empty bitset and prove nothing.
        let v: Vec<i32> = vec![8];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_EQ,
            ColumnTypeTag::Int as i32,
        )];
        assert!(
            decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "the bloom filter must prune 8, which lies inside [5, 21]"
        );

        for (tag, name) in zero_decoding_tags() {
            // 0 is absent from the set, yet three column-top rows decode as 0.
            let v: Vec<i32> = vec![0];
            let filters = [make_filter_with_op_and_type(
                0,
                1,
                v.as_ptr() as u64,
                FILTER_OP_EQ,
                tag as i32,
            )];
            assert!(
                !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{name}: a 0 probe must not prune on a bloom set the column top never entered"
            );

            // Only the 0 probe is spared: any other absent value still prunes on the bloom answer.
            let v: Vec<i32> = vec![8];
            let filters = [make_filter_with_op_and_type(
                0,
                1,
                v.as_ptr() as u64,
                FILTER_OP_EQ,
                tag as i32,
            )];
            assert!(
                decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{name}: EQ 8 is absent from the set and should still skip"
            );

            // A value the set does hold keeps the group, as it always did.
            let v: Vec<i32> = vec![13];
            let filters = [make_filter_with_op_and_type(
                0,
                1,
                v.as_ptr() as u64,
                FILTER_OP_EQ,
                tag as i32,
            )];
            assert!(
                !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "{name}: EQ 13 is in the row group and must not skip"
            );
        }

        // INT once more: its column top is a genuine NULL, so a 0 probe prunes on the bloom answer.
        let v: Vec<i32> = vec![0];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_EQ,
            ColumnTypeTag::Int as i32,
        )];
        assert!(
            decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "EQ 0 should still skip an INT group: no column-top zero was left out of the set"
        );
        Ok(())
    }

    #[test]
    fn skip_row_group_range_i32() -> ParquetResult<()> {
        let data: Vec<i32> = (10..20).collect(); // min=10, max=19
        let buf = gen_i32_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // col < 10: min=10 >= 10 → skip
        let v: Vec<i32> = vec![10];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_LT)];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        let v: Vec<i32> = vec![19];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_GT)];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        let v: Vec<i32> = vec![20];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_GE)];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        let v: Vec<i32> = vec![9];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_LE)];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        let v: Vec<i32> = vec![15];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_GT)];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_range_f64() -> ParquetResult<()> {
        let data: Vec<f64> = vec![1.0, 2.5, 5.0, 7.5, 10.0]; // min=1.0, max=10.0
        let buf = gen_f64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // col < 1.0: min=1.0 >= 1.0 → skip
        let v: Vec<f64> = vec![1.0];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_LT)];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col > 10.0: max=10.0 <= 10.0 → skip
        let v: Vec<f64> = vec![10.0];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_GT)];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col >= 5.0: max=10.0 >= 5.0 → cannot skip
        let v: Vec<f64> = vec![5.0];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_GE)];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_range_date_millis_to_days() -> ParquetResult<()> {
        // Parquet stores DATE as INT32 days. Filter values arrive as i64 millis.
        let day_values: Vec<i32> = vec![100, 150, 200]; // min=100, max=200 days
        let buf = gen_i32_parquet_with_stats(&day_values)?;
        let decoder = read_decoder(&buf)?;

        let millis_per_day: i64 = 86_400_000;

        // col > day 200: max=200 <= 200 → skip
        let v: Vec<i64> = vec![200 * millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_GT,
            ColumnTypeTag::Date as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col < day 100: min=100 >= 100 → skip
        let v: Vec<i64> = vec![100 * millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_LT,
            ColumnTypeTag::Date as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col >= day 150: max=200 >= 150 → cannot skip
        let v: Vec<i64> = vec![150 * millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_GE,
            ColumnTypeTag::Date as i32,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN day 250 AND day 300: [250,300] doesn't overlap [100,200] → skip
        let v: Vec<i64> = vec![250 * millis_per_day, 300 * millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
            ColumnTypeTag::Date as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN day 120 AND day 180: overlaps [100,200] → cannot skip
        let v: Vec<i64> = vec![120 * millis_per_day, 180 * millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
            ColumnTypeTag::Date as i32,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // Sub-day precision: col < (day 100 - 1ms). The filter value
        // 100*86_400_000 - 1 = day 99 end-of-day. min_stat = day 100 =
        // 100*86_400_000 ms > filter value → skip is correct.
        let v: Vec<i64> = vec![100 * millis_per_day - 1];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_LT,
            ColumnTypeTag::Date as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // Sub-day precision: col < (day 100 + 1ms). The filter value is
        // just past midnight of day 100. min_stat = day 100 = 100*86_400_000 ms
        // which is < filter value → cannot skip (some rows may match).
        let v: Vec<i64> = vec![100 * millis_per_day + 1];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_LT,
            ColumnTypeTag::Date as i32,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // Sub-day precision: col > (day 200 + half day).
        // max_stat = day 200 = 200*86_400_000 ms < filter value → skip.
        let v: Vec<i64> = vec![200 * millis_per_day + millis_per_day / 2];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_GT,
            ColumnTypeTag::Date as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // Sub-day BETWEEN: BETWEEN (day 201 - 1ms) AND (day 300).
        // Filter lo = 200*86_400_000 + 86_399_999 ms. Stat max = day 200 =
        // 200*86_400_000 ms < lo → skip.
        let v: Vec<i64> = vec![201 * millis_per_day - 1, 300 * millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
            ColumnTypeTag::Date as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_range_date_pre_epoch() -> ParquetResult<()> {
        // Pre-epoch dates: day -3, -2, -1 (i.e. 1969-12-29, 30, 31)
        let day_values: Vec<i32> = vec![-3, -2, -1];
        let buf = gen_i32_parquet_with_stats(&day_values)?;
        let decoder = read_decoder(&buf)?;

        let millis_per_day: i64 = 86_400_000;

        // col < -1ms: min_stat = day -3 = -3*86_400_000 ms, filter = -1.
        // -259_200_000 >= -1 is false → cannot skip.
        let v: Vec<i64> = vec![-1];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_LT,
            ColumnTypeTag::Date as i32,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col > day -1: max_stat = day -1 = -86_400_000 ms, filter = -1*86_400_000.
        // -86_400_000 <= -86_400_000 → skip.
        let v: Vec<i64> = vec![-millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_GT,
            ColumnTypeTag::Date as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col >= day -2: max_stat = day -1 = -86_400_000 ms, filter = -2*86_400_000.
        // -86_400_000 < -172_800_000 is false → cannot skip.
        let v: Vec<i64> = vec![-2 * millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            v.as_ptr() as u64,
            FILTER_OP_GE,
            ColumnTypeTag::Date as i32,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN day -10 AND day -5: [-10,-5] doesn't overlap [-3,-1] → skip.
        let v: Vec<i64> = vec![-10 * millis_per_day, -5 * millis_per_day];
        let filters = [make_filter_with_op_and_type(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
            ColumnTypeTag::Date as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN day -2 AND day 0: overlaps [-3,-1] → cannot skip.
        let v: Vec<i64> = vec![-2 * millis_per_day, 0];
        let filters = [make_filter_with_op_and_type(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
            ColumnTypeTag::Date as i32,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_between_i64() -> ParquetResult<()> {
        let data: Vec<i64> = (100..110).collect(); // min=100, max=109
        let buf = gen_i64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // BETWEEN 200 AND 300: [200,300] doesn't overlap [100,109] → skip
        let v: Vec<i64> = vec![200, 300];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 50 AND 80: [50,80] doesn't overlap [100,109] → skip
        let v: Vec<i64> = vec![50, 80];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 95 AND 105: overlaps [100,109] → cannot skip
        let v: Vec<i64> = vec![95, 105];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_between_reversed_bounds() -> ParquetResult<()> {
        // Reversed bounds (lo > hi): auto-swap must still produce correct results.
        let data: Vec<i64> = (100..110).collect(); // min=100, max=109
        let buf = gen_i64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // BETWEEN 300 AND 200 (reversed): swaps to [200,300] → skip
        let v: Vec<i64> = vec![300, 200];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 80 AND 50 (reversed): swaps to [50,80] → skip
        let v: Vec<i64> = vec![80, 50];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 105 AND 95 (reversed): swaps to [95,105] → overlaps → cannot skip
        let v: Vec<i64> = vec![105, 95];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_range_all_equal_boundary() -> ParquetResult<()> {
        // All values equal: min=max=42
        let data: Vec<i64> = vec![42, 42, 42, 42];
        let buf = gen_i64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // col < 42: min=42 >= 42 → skip
        let v: Vec<i64> = vec![42];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_LT)];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col > 42: max=42 <= 42 → skip
        let v: Vec<i64> = vec![42];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_GT)];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col <= 42: min=42 > 42 is false → cannot skip (42 matches)
        let v: Vec<i64> = vec![42];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_LE)];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // col >= 42: max=42 < 42 is false → cannot skip (42 matches)
        let v: Vec<i64> = vec![42];
        let filters = [make_filter_with_op(0, 1, v.as_ptr() as u64, FILTER_OP_GE)];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 42 AND 42: [42,42] overlaps [42,42] → cannot skip
        let v: Vec<i64> = vec![42, 42];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 43 AND 50: [43,50] doesn't overlap [42,42] → skip
        let v: Vec<i64> = vec![43, 50];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_between_string() -> ParquetResult<()> {
        let data = vec!["alice", "bob", "charlie"]; // min="alice", max="charlie"
        let buf = gen_string_parquet_with_bloom(&data)?;
        let decoder = read_decoder(&buf)?;

        // BETWEEN "dog" AND "zebra": ["dog","zebra"] doesn't overlap ["alice","charlie"] → skip
        let filter_buf = make_string_filter_buf(&["dog", "zebra"]);
        let filters = [make_filter_with_op(
            0,
            2,
            filter_buf.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN "aaa" AND "bbb": overlaps ["alice","charlie"] → cannot skip
        let filter_buf = make_string_filter_buf(&["aaa", "bbb"]);
        let filters = [make_filter_with_op(
            0,
            2,
            filter_buf.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN "zebra" AND "dog" (reversed): swaps to ["dog","zebra"] → skip
        let filter_buf = make_string_filter_buf(&["zebra", "dog"]);
        let filters = [make_filter_with_op(
            0,
            2,
            filter_buf.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_between_f64() -> ParquetResult<()> {
        let data: Vec<f64> = vec![1.0, 2.5, 5.0, 7.5, 10.0]; // min=1.0, max=10.0
        let buf = gen_f64_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // BETWEEN 20.0 AND 30.0: [20,30] doesn't overlap [1,10] → skip
        let v: Vec<f64> = vec![20.0, 30.0];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 30.0 AND 20.0 (reversed): swaps to [20,30] → skip
        let v: Vec<f64> = vec![30.0, 20.0];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 3.0 AND 8.0: overlaps [1,10] → cannot skip
        let v: Vec<f64> = vec![3.0, 8.0];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    #[test]
    fn skip_row_group_between_i32() -> ParquetResult<()> {
        let data: Vec<i32> = (10..20).collect(); // min=10, max=19
        let buf = gen_i32_parquet_with_stats(&data)?;
        let decoder = read_decoder(&buf)?;

        // BETWEEN 30 AND 50: [30,50] doesn't overlap [10,19] → skip
        let v: Vec<i32> = vec![30, 50];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 50 AND 30 (reversed): swaps to [30,50] → skip
        let v: Vec<i32> = vec![50, 30];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // BETWEEN 5 AND 15: overlaps [10,19] → cannot skip
        let v: Vec<i32> = vec![5, 15];
        let filters = [make_filter_with_op(
            0,
            2,
            v.as_ptr() as u64,
            FILTER_OP_BETWEEN,
        )];
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        Ok(())
    }

    // ── Group 5: bloom filter read_from_slice_at_offset tests ───────

    #[test]
    fn bloom_at_offset_matches_column_metadata_path() -> ParquetResult<()> {
        use parquet2::bloom_filter::{read_from_slice, read_from_slice_at_offset};
        use parquet2::read::read_metadata_with_size;

        let data: Vec<i64> = (100..200).collect();
        let buf = gen_i64_parquet_with_bloom(&data)?;

        // Read metadata via parquet2.
        let mut cursor = Cursor::new(&buf);
        let metadata = read_metadata_with_size(&mut cursor, buf.len() as u64)
            .map_err(|e| crate::parquet::error::fmt_err!(Unsupported, "metadata: {}", e))?;

        let chunk_meta = &metadata.row_groups[0].columns()[0];

        // Path A: read bloom via column metadata reference.
        let bitset_a = read_from_slice(chunk_meta, &buf)
            .map_err(|e| crate::parquet::error::fmt_err!(Unsupported, "bloom read: {}", e))?;

        // Path B: read bloom at raw offset (the _pm path).
        let offset = chunk_meta
            .metadata()
            .bloom_filter_offset
            .expect("bloom filter offset should be present");
        let bitset_b = read_from_slice_at_offset(offset as u64, &buf).map_err(|e| {
            crate::parquet::error::fmt_err!(Unsupported, "bloom offset read: {}", e)
        })?;

        assert!(
            !bitset_a.is_empty(),
            "bloom filter bitset should not be empty"
        );
        assert_eq!(
            bitset_a, bitset_b,
            "read_from_slice and read_from_slice_at_offset should return identical bitsets"
        );
        Ok(())
    }

    #[test]
    fn bloom_at_offset_out_of_bounds() {
        use parquet2::bloom_filter::read_from_slice_at_offset;
        let data = vec![0u8; 100];
        let result = read_from_slice_at_offset(200, &data);
        assert!(result.is_err(), "should error on out-of-bounds offset");
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("exceeds"),
            "error should mention 'exceeds': {err_msg}"
        );
    }

    /// Rewrite the `null_count` statistic of row group 0, column 0. Parquet stores the count
    /// signed and QuestDB reads files other tools wrote, so a negative count is something the
    /// decoder has to survive; nothing in the writer can produce one.
    fn override_null_count(decoder: &mut ParquetDecoder, null_count: Option<i64>) {
        override_statistics(decoder, |statistics| statistics.null_count = null_count);
    }

    /// Rewrite the statistics of row group 0, column 0, as a third-party writer may have written them.
    fn override_statistics(
        decoder: &mut ParquetDecoder,
        rewrite: impl FnOnce(&mut parquet_format_safe::Statistics),
    ) {
        let row_group = &mut decoder.metadata.row_groups[0];
        let num_rows = row_group.num_rows();
        let total_byte_size = row_group.total_byte_size();
        let mut columns = row_group.take_columns();
        let column = columns.remove(0);
        let descriptor = column.descriptor().clone();
        let mut column_chunk = column.into_thrift();
        let statistics = column_chunk
            .meta_data
            .as_mut()
            .expect("column chunk has metadata")
            .statistics
            .as_mut()
            .expect("column chunk has statistics");
        rewrite(statistics);
        columns.insert(0, ColumnChunkMetaData::new(column_chunk, descriptor));
        *row_group = RowGroupMetaData::_new(columns, num_rows, total_byte_size);
    }

    /// Writes one REQUIRED column of the given physical and logical type, the way an external writer
    /// does, with chunk statistics. A QuestDB column type, when given, goes into the QuestDB
    /// metadata, as the QuestDB writer records it.
    fn gen_typed_parquet<T: parquet::data_type::DataType>(
        physical_type: PhysicalType,
        logical_type: Option<LogicalType>,
        length: i32,
        values: &[T::T],
        qdb_column_type: Option<ColumnType>,
    ) -> ParquetResult<Vec<u8>> {
        let (precision, scale) = match logical_type {
            Some(LogicalType::Decimal { precision, scale }) => (precision, scale),
            _ => (-1, -1),
        };
        let col = Arc::new(
            Type::primitive_type_builder("val", physical_type)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .with_logical_type(logical_type)
                .with_length(length)
                .with_precision(precision)
                .with_scale(scale)
                .build()?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()?,
        );
        let kv_metadata = match qdb_column_type {
            Some(column_type) => {
                let mut qdb_meta = QdbMeta::new(1);
                qdb_meta.schema.insert(
                    0,
                    QdbMetaCol {
                        column_type,
                        column_top: 0,
                        format: None,
                        ascii: None,
                        id: None,
                    },
                );
                Some(vec![KeyValue::new(
                    "questdb".to_string(),
                    qdb_meta.serialize()?,
                )])
            }
            None => None,
        };
        let props = Arc::new(
            WriterProperties::builder()
                .set_bloom_filter_enabled(false)
                .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
                .set_key_value_metadata(kv_metadata)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        if let Some(mut cw) = rg.next_column()? {
            cw.typed::<T>().write_batch(values, None, None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;
        Ok(cursor.into_inner())
    }

    /// Applies the no-SQL-NULL rule to row group 0, column 0, with the inputs
    /// `ParquetDecoder::can_skip_row_group` reads from the parquet footer for a null-matching filter.
    fn chunk_has_no_sql_nulls(decoder: &ParquetDecoder) -> bool {
        let column = &decoder.metadata.row_groups[0].columns()[0];
        let qdb_column_type = decoder.columns[0].column_type.map_or(0, |t| t.code());
        let physical_type = column.physical_type();
        let statistics = column
            .column_chunk()
            .meta_data
            .as_ref()
            .and_then(|m| m.statistics.as_ref());
        let (min, max) =
            ParquetDecoder::comparable_min_max(statistics, &physical_type, qdb_column_type);
        ParquetDecoder::has_no_sql_nulls(
            qdb_column_type,
            &physical_type,
            ParquetDecoder::chunk_null_count(column),
            min,
            max,
            is_written_by_questdb(decoder.metadata.created_by.as_deref()),
        )
    }

    fn has_no_sql_nulls(buf: &[u8]) -> ParquetResult<bool> {
        Ok(chunk_has_no_sql_nulls(&read_decoder(buf)?))
    }

    /// Rewrites that leave a chunk bound missing or of the wrong width, as a third-party writer may.
    fn malformed_bound_rewrites() -> [fn(&mut parquet_format_safe::Statistics); 4] {
        [
            |s| {
                s.min = None;
                s.min_value = None;
            },
            |s| {
                s.max = None;
                s.max_value = None;
            },
            |s| {
                s.min = Some(vec![1]);
                s.min_value = Some(vec![1]);
            },
            |s| {
                s.max = Some(vec![1]);
                s.max_value = Some(vec![1]);
            },
        ]
    }

    /// Asserts that a file that reads as null-free declines once a bound is malformed, see
    /// [`malformed_bound_rewrites`].
    fn assert_malformed_bounds_decline(buf: &[u8]) -> ParquetResult<()> {
        assert!(has_no_sql_nulls(buf)?);
        for rewrite in malformed_bound_rewrites() {
            let mut decoder = read_decoder(buf)?;
            override_statistics(&mut decoder, rewrite);
            assert!(!chunk_has_no_sql_nulls(&decoder));
        }
        Ok(())
    }

    /// Asserts that a bound above every value of row group 0 prunes it, and that the group stays once
    /// a chunk bound is malformed, see [`malformed_bound_rewrites`], or has `nan` as its minimum when
    /// given.
    fn assert_malformed_bounds_keep_row_group(
        buf: &[u8],
        column_type: ColumnTypeTag,
        bound: &[u8],
        nan: Option<&[u8]>,
    ) -> ParquetResult<()> {
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            bound.as_ptr() as u64,
            FILTER_OP_GT,
            column_type as i32,
        )];
        let buf_end = bound.as_ptr_range().end as u64;
        assert!(
            read_decoder(buf)?.can_skip_row_group(0, buf, &filters, buf_end)?,
            "{column_type:?}"
        );
        for rewrite in malformed_bound_rewrites() {
            let mut decoder = read_decoder(buf)?;
            override_statistics(&mut decoder, rewrite);
            assert!(
                !decoder.can_skip_row_group(0, buf, &filters, buf_end)?,
                "{column_type:?}"
            );
        }
        if let Some(nan) = nan {
            let mut decoder = read_decoder(buf)?;
            override_statistics(&mut decoder, |s| {
                s.min = Some(nan.to_vec());
                s.min_value = Some(nan.to_vec());
            });
            assert!(
                !decoder.can_skip_row_group(0, buf, &filters, buf_end)?,
                "{column_type:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn malformed_bounds_never_prune_numeric_row_groups() -> ParquetResult<()> {
        use parquet::data_type::{DoubleType, FloatType, Int32Type, Int64Type};

        let ints: Vec<i32> = (1..=10).collect();
        let longs: Vec<i64> = (1..=10).collect();
        let floats: Vec<f32> = (1..=10).map(|v| v as f32).collect();
        let doubles: Vec<f64> = (1..=10).map(f64::from).collect();
        assert_malformed_bounds_keep_row_group(
            &gen_typed_parquet::<Int32Type>(
                PhysicalType::INT32,
                None,
                -1,
                &ints,
                Some(ColumnTypeTag::IPv4.into_type()),
            )?,
            ColumnTypeTag::IPv4,
            &100u32.to_le_bytes(),
            None,
        )?;
        assert_malformed_bounds_keep_row_group(
            &gen_typed_parquet::<Int32Type>(
                PhysicalType::INT32,
                None,
                -1,
                &ints,
                Some(ColumnTypeTag::Int.into_type()),
            )?,
            ColumnTypeTag::Int,
            &100i32.to_le_bytes(),
            None,
        )?;
        assert_malformed_bounds_keep_row_group(
            &gen_typed_parquet::<Int64Type>(
                PhysicalType::INT64,
                None,
                -1,
                &longs,
                Some(ColumnTypeTag::Long.into_type()),
            )?,
            ColumnTypeTag::Long,
            &100i64.to_le_bytes(),
            None,
        )?;
        assert_malformed_bounds_keep_row_group(
            &gen_typed_parquet::<FloatType>(
                PhysicalType::FLOAT,
                None,
                -1,
                &floats,
                Some(ColumnTypeTag::Float.into_type()),
            )?,
            ColumnTypeTag::Float,
            &100f32.to_le_bytes(),
            Some(&f32::NAN.to_le_bytes()),
        )?;
        assert_malformed_bounds_keep_row_group(
            &gen_typed_parquet::<DoubleType>(
                PhysicalType::DOUBLE,
                None,
                -1,
                &doubles,
                Some(ColumnTypeTag::Double.into_type()),
            )?,
            ColumnTypeTag::Double,
            &100f64.to_le_bytes(),
            Some(&f64::NAN.to_le_bytes()),
        )
    }

    #[test]
    fn has_no_sql_nulls_excludes_parquet_nulls_and_long_sentinels() -> ParquetResult<()> {
        let values: Vec<i64> = (100..110).collect();
        let buf = gen_nullable_i64_parquet(&values, &[1; 10])?;
        assert_malformed_bounds_decline(&buf)?;

        let with_nulls: Vec<i16> = (0..10).map(|i| i % 2).collect();
        assert!(!has_no_sql_nulls(&gen_nullable_i64_parquet(
            &values,
            &with_nulls
        )?)?);

        // An external writer stores LONG's NULL sentinel as an ordinary value and counts no null.
        let mut with_sentinel = values.clone();
        with_sentinel[3] = i64::MIN;
        assert!(!has_no_sql_nulls(&gen_nullable_i64_parquet(
            &with_sentinel,
            &[1; 10]
        )?)?);

        for null_count in [None, Some(-1i64), Some(i64::MIN)] {
            let mut decoder = read_decoder(&buf)?;
            override_null_count(&mut decoder, null_count);
            assert!(
                !chunk_has_no_sql_nulls(&decoder),
                "an unknown null count must not read as null-free [null_count={null_count:?}]"
            );
        }
        Ok(())
    }

    #[test]
    fn has_no_sql_nulls_excludes_int_sentinel() -> ParquetResult<()> {
        let values: Vec<i32> = (-5..5).collect();
        assert_malformed_bounds_decline(&gen_nullable_i32_parquet(&values, &[1; 10], false)?)?;
        let mut with_sentinel = values.clone();
        with_sentinel[7] = i32::MIN;
        assert!(!has_no_sql_nulls(&gen_nullable_i32_parquet(
            &with_sentinel,
            &[1; 10],
            false
        )?)?);
        Ok(())
    }

    #[test]
    fn has_no_sql_nulls_reads_date_days_and_decimals() -> ParquetResult<()> {
        use parquet::data_type::{FixedLenByteArray, FixedLenByteArrayType, Int32Type};

        // DATE days read back as days * 86,400,000 milliseconds, which never reach LONG's minimum.
        let days = [i32::MIN, 0, 19_000];
        assert!(has_no_sql_nulls(&gen_typed_parquet::<Int32Type>(
            PhysicalType::INT32,
            Some(LogicalType::Date),
            -1,
            &days,
            None
        )?)?);

        // DECIMAL(4,0): every value strictly between -10^4 and 10^4 excludes the DECIMAL16 sentinel.
        let in_precision = [-9_999, 0, 9_999];
        assert_malformed_bounds_decline(&gen_typed_parquet::<Int32Type>(
            PhysicalType::INT32,
            Some(LogicalType::Decimal { scale: 0, precision: 4 }),
            -1,
            &in_precision,
            None,
        )?)?;
        for out_of_precision in [10_000, -10_000, i16::MIN as i32, i32::MIN] {
            assert!(
                !has_no_sql_nulls(&gen_typed_parquet::<Int32Type>(
                    PhysicalType::INT32,
                    Some(LogicalType::Decimal {
                        scale: 0,
                        precision: 4
                    }),
                    -1,
                    &[0, out_of_precision],
                    None
                )?)?,
                "a value outside the precision must not read as null-free [value={out_of_precision}]"
            );
        }

        // DECIMAL(20,0) in a 16-byte FIXED_LEN_BYTE_ARRAY, big-endian two's complement.
        let flba = |v: i128| FixedLenByteArray::from(v.to_be_bytes().to_vec());
        let limit = 10i128.pow(20);
        assert!(has_no_sql_nulls(&gen_typed_parquet::<
            FixedLenByteArrayType,
        >(
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            Some(LogicalType::Decimal { scale: 0, precision: 20 }),
            16,
            &[flba(-(limit - 1)), flba(0), flba(limit - 1)],
            None
        )?)?);
        for out_of_precision in [limit, -limit, i128::MIN] {
            assert!(!has_no_sql_nulls(&gen_typed_parquet::<
                FixedLenByteArrayType,
            >(
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                Some(LogicalType::Decimal { scale: 0, precision: 20 }),
                16,
                &[flba(0), flba(out_of_precision)],
                None
            )?)?);
        }

        // A QuestDB column type comes from file contents, so its precision field can exceed what
        // its width holds.
        let mut qdb_column_type = ColumnType::new_decimal(76, 0).unwrap().code();
        qdb_column_type = (qdb_column_type & !(0xFF << 8)) | (100 << 8);
        let wide = |v: i128| {
            let mut bytes = vec![if v < 0 { 0xFF } else { 0 }; 16];
            bytes.extend_from_slice(&v.to_be_bytes());
            FixedLenByteArray::from(bytes)
        };
        let buf = gen_typed_parquet::<FixedLenByteArrayType>(
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            Some(LogicalType::Decimal { scale: 0, precision: 76 }),
            32,
            &[wide(-1), wide(1)],
            Some(ColumnType::try_from(qdb_column_type).unwrap()),
        )?;
        assert!(!has_no_sql_nulls(&buf)?);
        Ok(())
    }

    #[test]
    fn has_no_sql_nulls_excludes_ipv4_sentinel_in_either_bound_order() -> ParquetResult<()> {
        use parquet::data_type::Int32Type;

        let ipv4 = |values: &[i32]| {
            gen_typed_parquet::<Int32Type>(
                PhysicalType::INT32,
                None,
                -1,
                values,
                Some(ColumnTypeTag::IPv4.into_type()),
            )
        };
        assert!(has_no_sql_nulls(&ipv4(&[1, 5, 10])?)?);
        // 0.0.0.0 is IPv4's NULL. This writer orders the bounds signed, so 0 lies between a negative
        // minimum (an address from 128.0.0.0 up) and the maximum, and must not read as absent.
        assert!(!has_no_sql_nulls(&ipv4(&[0, 5])?)?);
        assert!(!has_no_sql_nulls(&ipv4(&[-1, 0, 5])?)?);
        Ok(())
    }

    #[test]
    fn has_no_sql_nulls_reads_sentinel_free_and_unsupported_types() -> ParquetResult<()> {
        use parquet::data_type::{
            ByteArrayType, FixedLenByteArray, FixedLenByteArrayType, Int32Type,
        };

        assert!(has_no_sql_nulls(&gen_typed_parquet::<ByteArrayType>(
            PhysicalType::BYTE_ARRAY,
            Some(LogicalType::String),
            -1,
            &[ByteArray::from("a"), ByteArray::from("")],
            None
        )?)?);
        assert!(has_no_sql_nulls(&gen_typed_parquet::<Int32Type>(
            PhysicalType::INT32,
            Some(LogicalType::Integer { bit_width: 16, is_signed: true }),
            -1,
            &[i16::MIN as i32, 0, i16::MAX as i32],
            None
        )?)?);
        // A FIXED_LEN_BYTE_ARRAY(8) maps to no QuestDB column type.
        assert!(!has_no_sql_nulls(&gen_typed_parquet::<
            FixedLenByteArrayType,
        >(
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            None,
            8,
            &[FixedLenByteArray::from(vec![0u8; 8])],
            None
        )?)?);
        // A BINARY column has no comparison to prune.
        assert!(!has_no_sql_nulls(&gen_typed_parquet::<ByteArrayType>(
            PhysicalType::BYTE_ARRAY,
            None,
            -1,
            &[ByteArray::from("a")],
            None
        )?)?);
        Ok(())
    }

    /// Writes one column with QuestDB's own parquet writer, with chunk statistics.
    fn gen_questdb_parquet(
        column_type: ColumnType,
        data: &[u8],
        row_count: usize,
    ) -> ParquetResult<Vec<u8>> {
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, Partition};

        let column = Column::from_raw_data(
            0,
            "val",
            column_type.code(),
            0,
            row_count,
            data.as_ptr(),
            data.len(),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )?;
        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .finish(Partition { table: "t".to_string(), columns: vec![column] })?;
        Ok(buf.into_inner())
    }

    #[test]
    fn has_no_sql_nulls_proves_questdb_floating_point_free_of_nan_and_infinity() -> ParquetResult<()>
    {
        let doubles = |values: &[f64]| {
            let data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
            gen_questdb_parquet(ColumnTypeTag::Double.into_type(), &data, values.len())
        };
        assert_malformed_bounds_decline(&doubles(&[1.0, -2.5, 3.0])?)?;
        // QuestDB's writer writes NaN as a Parquet null, so the null count records it.
        assert!(!has_no_sql_nulls(&doubles(&[1.0, f64::NAN])?)?);
        // QuestDB reads an infinity as NULL, and the writer keeps it in the bounds.
        assert!(!has_no_sql_nulls(&doubles(&[1.0, f64::INFINITY])?)?);
        assert!(!has_no_sql_nulls(&doubles(&[f64::NEG_INFINITY, 1.0])?)?);

        let floats = |values: &[f32]| {
            let data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
            gen_questdb_parquet(ColumnTypeTag::Float.into_type(), &data, values.len())
        };
        assert_malformed_bounds_decline(&floats(&[1.0, -2.5, 3.0])?)?;
        assert!(!has_no_sql_nulls(&floats(&[1.0, f32::NAN])?)?);
        assert!(!has_no_sql_nulls(&floats(&[1.0, f32::INFINITY])?)?);
        assert!(!has_no_sql_nulls(&floats(&[f32::NEG_INFINITY, 1.0])?)?);
        Ok(())
    }

    #[test]
    fn has_no_sql_nulls_reads_decimals_of_other_writers_in_every_physical_type() -> ParquetResult<()>
    {
        use parquet::data_type::{ByteArrayType, Int64Type};

        // DECIMAL(18,0) as INT64.
        let limit = 10i64.pow(18);
        let int64 = |values: &[i64]| {
            gen_typed_parquet::<Int64Type>(
                PhysicalType::INT64,
                Some(LogicalType::Decimal { scale: 0, precision: 18 }),
                -1,
                values,
                None,
            )
        };
        assert_malformed_bounds_decline(&int64(&[-(limit - 1), 0, limit - 1])?)?;
        for out_of_precision in [limit, -limit, i64::MIN] {
            assert!(!has_no_sql_nulls(&int64(&[0, out_of_precision])?)?);
        }

        // DECIMAL(20,0) as a BYTE_ARRAY, each value in its shortest big-endian two's complement.
        let shortest = |v: i128| {
            let bytes = v.to_be_bytes();
            let fill = if v < 0 { 0xFF } else { 0x00 };
            let mut start = 0;
            while start < bytes.len() - 1
                && bytes[start] == fill
                && (bytes[start + 1] ^ fill) & 0x80 == 0
            {
                start += 1;
            }
            ByteArray::from(bytes[start..].to_vec())
        };
        // parquet-rs records these bounds in the deprecated min/max only, which the pruner ignores
        // for a BYTE_ARRAY; copy them where other writers record them.
        let limit = 10i128.pow(20);
        let byte_array = |values: &[i128]| -> ParquetResult<bool> {
            let values: Vec<ByteArray> = values.iter().map(|&v| shortest(v)).collect();
            let buf = gen_typed_parquet::<ByteArrayType>(
                PhysicalType::BYTE_ARRAY,
                Some(LogicalType::Decimal { scale: 0, precision: 20 }),
                -1,
                &values,
                None,
            )?;
            let mut decoder = read_decoder(&buf)?;
            override_statistics(&mut decoder, |s| {
                s.min_value = s.min.clone();
                s.max_value = s.max.clone();
            });
            Ok(chunk_has_no_sql_nulls(&decoder))
        };
        assert!(byte_array(&[-(limit - 1), -1, 0, 1, limit - 1])?);
        for out_of_precision in [limit, -limit, i128::MIN] {
            assert!(!byte_array(&[0, out_of_precision])?);
        }
        Ok(())
    }

    #[test]
    fn has_no_sql_nulls_trusts_questdb_written_decimals_without_bounds() -> ParquetResult<()> {
        // DECIMAL(2,0) holding 120, a value outside its precision that its width still stores.
        let decimal8 = ColumnType::new_decimal(2, 0).unwrap();
        let buf = gen_questdb_parquet(decimal8, &[1u8, 120], 2)?;
        // QuestDB's writer writes a decimal NULL as a Parquet null, so the null count suffices.
        assert!(has_no_sql_nulls(&buf)?);
        // Another writer may store the sentinel as a value, and these bounds do not exclude it.
        let mut decoder = read_decoder(&buf)?;
        decoder.metadata.created_by = None;
        assert!(!chunk_has_no_sql_nulls(&decoder));
        let mut decoder = read_decoder(&gen_questdb_parquet(decimal8, &[1u8, 99], 2)?)?;
        decoder.metadata.created_by = None;
        assert!(chunk_has_no_sql_nulls(&decoder));

        assert!(!has_no_sql_nulls(&gen_questdb_parquet(
            decimal8,
            &[1u8, i8::MIN as u8],
            2
        )?)?);
        Ok(())
    }

    #[test]
    fn null_matching_filter_prunes_only_row_groups_without_sql_nulls() -> ParquetResult<()> {
        let values: Vec<i64> = (100..110).collect();
        let mut with_sentinel = values.clone();
        with_sentinel[3] = i64::MIN;
        let with_nulls: Vec<i16> = (0..10).map(|i| i % 2).collect();
        let bound = [200i64];
        let buf_end = bound.as_ptr_range().end as u64;
        let filter = |op: u8| {
            [make_filter_with_op_and_type(
                0,
                1,
                bound.as_ptr() as u64,
                op,
                ColumnTypeTag::Long as i32,
            )]
        };
        let null_matching = filter(FILTER_OP_GT | FILTER_OP_NULL_MATCHING_FLAG);
        let plain = filter(FILTER_OP_GT);
        for (buf, has_sql_nulls) in [
            (gen_nullable_i64_parquet(&values, &[1; 10])?, false),
            (gen_nullable_i64_parquet(&with_sentinel, &[1; 10])?, true),
            (gen_nullable_i64_parquet(&values, &with_nulls)?, true),
        ] {
            let decoder = read_decoder(&buf)?;
            assert!(decoder.can_skip_row_group(0, &buf, &plain, buf_end)?);
            assert_eq!(
                !has_sql_nulls,
                decoder.can_skip_row_group(0, &buf, &null_matching, buf_end)?
            );
        }
        Ok(())
    }

    #[test]
    fn has_no_sql_nulls_declines_floating_point_of_other_writers() -> ParquetResult<()> {
        use parquet::data_type::FloatType;

        // Another writer stores NaN as an ordinary value that neither the null count nor the
        // bounds record, so nothing proves its absence.
        assert!(!has_no_sql_nulls(&gen_f64_parquet_with_stats(&[
            1.0, 2.0, 3.0
        ])?)?);
        assert!(!has_no_sql_nulls(&gen_typed_parquet::<FloatType>(
            PhysicalType::FLOAT,
            None,
            -1,
            &[1.0, 2.0],
            None
        )?)?);
        Ok(())
    }

    /// `questdb_8_3_5_nan.parquet` holds DOUBLE `d` and FLOAT `f`, both `1, 2 | NaN, 4 | 5, 6` in
    /// row groups of two, as QuestDB 8.3.5's parquet writer wrote them under `QuestDB version 8.0`.
    #[test]
    fn null_matching_range_prunes_finite_row_groups_questdb_8_wrote() -> ParquetResult<()> {
        let buf = std::fs::read(format!(
            "{}/../../src/test/resources/parquet/questdb_8_3_5_nan.parquet",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let decoder = read_decoder(&buf)?;
        let double_bound = 5.0f64.to_le_bytes();
        let float_bound = 5.0f32.to_le_bytes();
        for (column, column_type, bound) in [
            (0, ColumnTypeTag::Double, &double_bound[..]),
            (1, ColumnTypeTag::Float, &float_bound[..]),
        ] {
            // NOT (v < 5.0)
            let filters = [make_filter_with_op_and_type(
                column,
                1,
                bound.as_ptr() as u64,
                FILTER_OP_GE | FILTER_OP_NULL_MATCHING_FLAG,
                column_type as i32,
            )];
            let buf_end = bound.as_ptr_range().end as u64;
            let skips = (0..3)
                .map(|rg| decoder.can_skip_row_group(rg, &buf, &filters, buf_end))
                .collect::<ParquetResult<Vec<_>>>()?;
            assert_eq!(vec![true, false, false], skips, "{column_type:?}");
        }
        Ok(())
    }

    #[test]
    fn has_no_sql_nulls_excludes_char_sentinel_and_truncation() -> ParquetResult<()> {
        use parquet::data_type::Int32Type;

        let chars = |values: &[i32]| {
            gen_typed_parquet::<Int32Type>(
                PhysicalType::INT32,
                None,
                -1,
                values,
                Some(ColumnTypeTag::Char.into_type()),
            )
        };
        assert!(has_no_sql_nulls(&chars(&[65, 66, 65_535])?)?);
        // (char) 0 is CHAR's NULL, stored as an ordinary value.
        assert!(!has_no_sql_nulls(&chars(&[0, 65])?)?);
        // A value outside 0..=65535 truncates to a char, possibly to 0.
        assert!(!has_no_sql_nulls(&chars(&[65, 65_536])?)?);
        assert!(!has_no_sql_nulls(&chars(&[-65_536, 65])?)?);
        Ok(())
    }

    #[test]
    fn no_skip_eq_null_when_parquet_null_count_is_negative() -> ParquetResult<()> {
        // Ten values, every other one null, so the row group genuinely holds nulls.
        let values: Vec<i64> = (100..110).collect();
        let def_levels: Vec<i16> = (0..10).map(|i| i % 2).collect();
        let buf = gen_nullable_i64_parquet(&values, &def_levels)?;

        let sentinel: Vec<i64> = vec![i64::MIN]; // the LONG null sentinel
        let filters = [make_filter_with_op_and_type(
            0,
            1,
            sentinel.as_ptr() as u64,
            FILTER_OP_EQ,
            ColumnTypeTag::Long as i32,
        )];

        // A negative count carries no information, but reading it as "no nulls" let the sentinel
        // be pruned against min/max - the sentinel is below every real value, so the row group
        // and its null rows disappeared.
        for null_count in [Some(-1i64), Some(-5), Some(i64::MIN)] {
            let mut decoder = read_decoder(&buf)?;
            override_null_count(&mut decoder, null_count);
            assert!(
                !decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
                "a negative null count must not read as null-free [null_count={null_count:?}]"
            );
        }

        // An absent count was already conservative; keep it that way.
        let mut decoder = read_decoder(&buf)?;
        override_null_count(&mut decoder, None);
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // The writer's own count says nulls are present, so this cannot prune either.
        let decoder = read_decoder(&buf)?;
        assert!(!decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?);

        // Control: an honest zero count really is null-free, so the sentinel still prunes. Without
        // this the assertions above would pass on a decoder that never prunes anything.
        let mut decoder = read_decoder(&buf)?;
        override_null_count(&mut decoder, Some(0));
        assert!(
            decoder.can_skip_row_group(0, &buf, &filters, u64::MAX)?,
            "a zero null count must keep pruning the NULL sentinel"
        );
        Ok(())
    }

    #[test]
    fn no_skip_is_null_and_eq_null_on_external_sentinel_values() -> ParquetResult<()> {
        // PyArrow external file: null_count=0 on every column, row 1 holds i=i32::MIN, l=i64::MIN,
        // f=NaN, d=NaN, and id holds [1, 2].
        let buf = std::fs::read(format!(
            "{}/../../src/test/resources/sqllogictest/data/parquet-testing/null_sentinel_values.parquet",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let decoder = read_decoder(&buf)?;

        // Map column names to indices so the test doesn't depend on column ordering.
        let col_idx = |name: &str| -> u32 {
            decoder
                .metadata
                .schema_descr
                .columns()
                .iter()
                .position(|c| c.base_type.get_field_info().name == name)
                .unwrap_or_else(|| panic!("column {name} not found")) as u32
        };

        let i_col = col_idx("i");
        let l_col = col_idx("l");
        let f_col = col_idx("f");
        let d_col = col_idx("d");
        let id_col = col_idx("id");

        for (col, tag) in [
            (i_col, ColumnTypeTag::Int),
            (l_col, ColumnTypeTag::Long),
            (f_col, ColumnTypeTag::Float),
            (d_col, ColumnTypeTag::Double),
        ] {
            let is_null = [make_filter_with_op_and_type(
                col,
                0,
                0,
                FILTER_OP_IS_NULL,
                tag as i32,
            )];
            assert!(
                !decoder.can_skip_row_group(0, &buf, &is_null, 0)?,
                "IS NULL must not skip external sentinel row group for {tag:?}"
            );
        }

        // EQ [999, NULL_SENTINEL] must not skip either.
        let i_vals = [999i32, i32::MIN];
        let l_vals = [999i64, i64::MIN];
        let f_vals = [999.0f32, f32::NAN];
        let d_vals = [999.0f64, f64::NAN];
        for (col, tag, ptr, end) in [
            (
                i_col,
                ColumnTypeTag::Int,
                i_vals.as_ptr() as u64,
                i_vals.as_ptr_range().end as u64,
            ),
            (
                l_col,
                ColumnTypeTag::Long,
                l_vals.as_ptr() as u64,
                l_vals.as_ptr_range().end as u64,
            ),
            (
                f_col,
                ColumnTypeTag::Float,
                f_vals.as_ptr() as u64,
                f_vals.as_ptr_range().end as u64,
            ),
            (
                d_col,
                ColumnTypeTag::Double,
                d_vals.as_ptr() as u64,
                d_vals.as_ptr_range().end as u64,
            ),
        ] {
            let eq = [make_filter_with_op_and_type(
                col,
                2,
                ptr,
                FILTER_OP_EQ,
                tag as i32,
            )];
            assert!(
                !decoder.can_skip_row_group(0, &buf, &eq, end)?,
                "EQ with NULL sentinel must not skip external row group for {tag:?}"
            );
        }

        // Positive control: `id` has [1, 2] with null_count=0, so bounds exclude i64::MIN.
        let id_type = decoder.columns[id_col as usize].column_type.unwrap().code();
        let is_null_id = [make_filter_with_op_and_type(
            id_col,
            0,
            0,
            FILTER_OP_IS_NULL,
            id_type,
        )];
        assert!(
            decoder.can_skip_row_group(0, &buf, &is_null_id, 0)?,
            "IS NULL should still skip external column whose bounds exclude the sentinel"
        );

        // External INT32 with bloom filter containing [1, 2, i32::MIN] and null_count=0:
        // EQ [999, i32::MIN] must NOT skip via bloom filter!
        let buf_bloom = gen_nullable_i32_parquet(&[1, 2, i32::MIN], &[1, 1, 1], true)?;
        let decoder_bloom = read_decoder(&buf_bloom)?;
        let eq_i32 = [make_filter_with_op_and_type(
            0,
            2,
            i_vals.as_ptr() as u64,
            FILTER_OP_EQ,
            ColumnTypeTag::Int as i32,
        )];
        assert!(!decoder_bloom.can_skip_row_group(
            0,
            &buf_bloom,
            &eq_i32,
            i_vals.as_ptr_range().end as u64,
        )?);
        Ok(())
    }

    #[test]
    fn deprecated_float_and_double_bounds_never_prune() -> ParquetResult<()> {
        use parquet::data_type::{DoubleType, FloatType};

        let f_buf = gen_typed_parquet::<FloatType>(
            PhysicalType::FLOAT,
            None,
            -1,
            &[1.0f32, 2.0f32, 3.0f32],
            Some(ColumnTypeTag::Float.into_type()),
        )?;
        let d_buf = gen_typed_parquet::<DoubleType>(
            PhysicalType::DOUBLE,
            None,
            -1,
            &[1.0f64, 2.0f64, 3.0f64],
            Some(ColumnTypeTag::Double.into_type()),
        )?;

        let f_bound = 100.0f32.to_le_bytes();
        let d_bound = 100.0f64.to_le_bytes();

        for (buf, tag, bound) in [
            (&f_buf, ColumnTypeTag::Float, &f_bound[..]),
            (&d_buf, ColumnTypeTag::Double, &d_bound[..]),
        ] {
            let end = bound.as_ptr_range().end as u64;
            let gt = [make_filter_with_op_and_type(
                0,
                1,
                bound.as_ptr() as u64,
                FILTER_OP_GT,
                tag as i32,
            )];
            let eq = [make_filter_with_op_and_type(
                0,
                1,
                bound.as_ptr() as u64,
                FILTER_OP_EQ,
                tag as i32,
            )];

            // Control: current min_value/max_value prunes normally.
            let decoder = read_decoder(buf)?;
            assert!(decoder.can_skip_row_group(0, buf, &gt, end)?, "{tag:?} GT");
            assert!(decoder.can_skip_row_group(0, buf, &eq, end)?, "{tag:?} EQ");

            // Strip min_value/max_value leaving only deprecated min/max (PARQUET-1222):
            // must NOT prune.
            let mut legacy = read_decoder(buf)?;
            override_statistics(&mut legacy, |s| {
                if s.min.is_none() {
                    s.min = s.min_value.clone();
                }
                if s.max.is_none() {
                    s.max = s.max_value.clone();
                }
                s.min_value = None;
                s.max_value = None;
            });
            assert!(
                !legacy.can_skip_row_group(0, buf, &gt, end)?,
                "{tag:?} deprecated min/max must not prune GT"
            );
            assert!(
                !legacy.can_skip_row_group(0, buf, &eq, end)?,
                "{tag:?} deprecated min/max must not prune EQ"
            );
        }
        Ok(())
    }

    #[test]
    fn questdb_written_def_level_null_types_prune_is_null_without_bounds() -> ParquetResult<()> {
        // QuestDB writes every INT / LONG / IPv4 SQL NULL at def-level 0, so `null_count == 0`
        // suffices to skip IS NULL even when min/max bounds are absent.
        let ints: Vec<u8> = [1i32, 2, 3].iter().flat_map(|v| v.to_le_bytes()).collect();
        let buf = gen_questdb_parquet(ColumnTypeTag::Int.into_type(), &ints, 3)?;
        let mut decoder = read_decoder(&buf)?;
        override_statistics(&mut decoder, |s| {
            s.min = None;
            s.max = None;
            s.min_value = None;
            s.max_value = None;
        });
        let is_null = [make_filter_with_op_and_type(
            0,
            0,
            0,
            FILTER_OP_IS_NULL,
            ColumnTypeTag::Int as i32,
        )];
        assert!(decoder.can_skip_row_group(0, &buf, &is_null, 0)?);

        // Once created_by is cleared (external file), missing bounds must decline.
        decoder.metadata.created_by = None;
        assert!(!decoder.can_skip_row_group(0, &buf, &is_null, 0)?);
        Ok(())
    }

    #[test]
    fn bloom_probe_declines_structurally_invalid_bitset() -> ParquetResult<()> {
        use crate::parquet_read::ColumnFilterValues;
        use parquet2::schema::types::PhysicalType;

        // `is_in_set` indexes a whole 32-byte block without bounds checks, so anything that is
        // not a whole number of blocks either panics - aborting the JVM through JNI - or probes a
        // set the writer never filled that way. Both callers are supposed to have rejected such a
        // bitset before this point; the probe declines it as well rather than trust them.
        let value: i64 = 42;
        let filter_desc = ColumnFilterValues {
            count: 1,
            ptr: &value as *const i64 as u64,
            buf_end: unsafe { (&value as *const i64).add(1) } as u64,
        };
        for len in [0usize, 1, 31, 33, 63] {
            let bitset = vec![0u8; len];
            assert!(
                !ParquetDecoder::all_values_absent_from_bloom(
                    &bitset,
                    &PhysicalType::Int64,
                    &filter_desc,
                    false,
                    false,
                    ColumnTypeTag::Long as i32,
                )?,
                "a bitset of {len} bytes must not answer 'absent'"
            );
        }
        // Control: an all-zero WHOLE block really does answer "absent", so the guard above is
        // rejecting the invalid lengths rather than the probe having no teeth.
        let bitset = vec![0u8; 32];
        assert!(ParquetDecoder::all_values_absent_from_bloom(
            &bitset,
            &PhysicalType::Int64,
            &filter_desc,
            false,
            false,
            ColumnTypeTag::Long as i32,
        )?);
        Ok(())
    }

    #[test]
    fn bloom_at_offset_truncated_data() {
        use parquet2::bloom_filter::read_from_slice_at_offset;
        // A valid bloom filter header but truncated data (only 10 bytes total,
        // not enough for header + bitset).
        let data = vec![0u8; 10];
        let result = read_from_slice_at_offset(0, &data);
        // Should error or return empty because the data is too short to parse
        // a valid bloom filter header + bitset.
        assert!(
            result.is_err() || result.unwrap().is_empty(),
            "should error or return empty on truncated data"
        );
    }

    #[test]
    fn decode_context_rebind_preserves_scratch_and_resets_transient_state() {
        let mut ctx = DecodeContext::new(0x1000 as *const u8, 4096);
        ctx.decompress_buffer.reserve(8192);
        ctx.dict_decompress_buffer.reserve(4096);
        ctx.prefetch_ranges_scratch.reserve(16);
        ctx.missing.reserve(8);
        let dec_cap = ctx.decompress_buffer.capacity();
        let dict_cap = ctx.dict_decompress_buffer.capacity();
        let pref_cap = ctx.prefetch_ranges_scratch.capacity();
        let miss_cap = ctx.missing.capacity();

        ctx.copies_varchar_slices = true;
        ctx.allow_borrowed_data = true;
        ctx.allow_unaligned_borrowed_data = true;
        ctx.dict_columns_words = 3;
        ctx.aux_only_columns_words = 2;
        ctx.prefetch_last_file_ptr = 0x1000;
        ctx.prefetch_last_file_size = 4096;
        ctx.prefetch_last_rg = 7;
        ctx.prefetch_last_cols_hash = 99;
        ctx.prefetch_prev_ranges.push((0, 4096));

        // Rebind to another mmap file with clamped lookahead.
        ctx.rebind(
            0x2000 as *const u8,
            8192,
            std::ptr::null(),
            std::ptr::null(),
            99,
        );
        assert_eq!(ctx.file_ptr, 0x2000 as *const u8);
        assert_eq!(ctx.file_size, 8192);
        assert!(ctx.extents.is_null());
        assert!(ctx.progress.is_null());
        assert!(!ctx.copies_varchar_slices);
        assert!(!ctx.allow_borrowed_data);
        assert!(!ctx.allow_unaligned_borrowed_data);
        assert_eq!(ctx.dict_columns_words, 0);
        assert_eq!(ctx.aux_only_columns_words, 0);
        assert_eq!(
            ctx.prefetch_lookahead_rgs,
            DecodeContext::MAX_PREFETCH_LOOKAHEAD_RGS
        );
        assert_eq!(ctx.prefetch_last_file_ptr, 0);
        assert_eq!(ctx.prefetch_last_rg, u32::MAX);
        assert!(ctx.prefetch_prev_ranges.is_empty());
        assert!(ctx.decompress_buffer.capacity() >= dec_cap);
        assert!(ctx.dict_decompress_buffer.capacity() >= dict_cap);
        assert!(ctx.prefetch_ranges_scratch.capacity() >= pref_cap);
        assert!(ctx.missing.capacity() >= miss_cap);

        // Rebind with non-null extents disables mmap prefetch lookahead.
        let dummy_extents = 0x3000 as *const crate::parquet_read::column_chunk::FileExtents;
        ctx.rebind(std::ptr::null(), 0, dummy_extents, std::ptr::null(), 2);
        assert_eq!(ctx.extents, dummy_extents);
        assert_eq!(ctx.prefetch_lookahead_rgs, 0);
    }

    fn build_nested_schema_parquet_bytes(depth: usize) -> Vec<u8> {
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{
            FieldRepetitionType, FileMetaData, SchemaElement, Type as ThriftType,
        };

        let mut schema = Vec::with_capacity(depth + 1);
        for i in 0..depth {
            schema.push(SchemaElement {
                type_: None,
                type_length: None,
                repetition_type: if i == 0 {
                    None
                } else {
                    Some(FieldRepetitionType::OPTIONAL)
                },
                name: format!("g{i}"),
                num_children: Some(1),
                converted_type: None,
                scale: None,
                precision: None,
                field_id: None,
                logical_type: None,
            });
        }
        schema.push(SchemaElement {
            type_: Some(ThriftType::INT32),
            type_length: None,
            repetition_type: Some(FieldRepetitionType::OPTIONAL),
            name: "leaf".to_string(),
            num_children: None,
            converted_type: None,
            scale: None,
            precision: None,
            field_id: None,
            logical_type: None,
        });

        let meta = FileMetaData {
            version: 1,
            schema,
            num_rows: 0,
            row_groups: vec![],
            key_value_metadata: None,
            created_by: None,
            column_orders: None,
            encryption_algorithm: None,
            footer_signing_key_metadata: None,
        };

        let mut footer = Vec::new();
        {
            let mut proto = TCompactOutputProtocol::new(&mut footer);
            meta.write_to_out_protocol(&mut proto)
                .expect("serialize thrift metadata");
        }
        let footer_len = footer.len() as u32;
        let mut out = Vec::with_capacity(4 + footer.len() + 8);
        out.extend_from_slice(b"PAR1");
        out.extend_from_slice(&footer);
        out.extend_from_slice(&footer_len.to_le_bytes());
        out.extend_from_slice(b"PAR1");
        out
    }

    #[test]
    fn p0_10_deeply_nested_schema_returns_clean_error_without_stack_overflow() -> ParquetResult<()>
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Depth 128 (root + 127 nested groups + leaf): at limit, must parse cleanly.
        let ok_buf = build_nested_schema_parquet_bytes(parquet2::schema::MAX_SCHEMA_DEPTH);
        let ok_len = ok_buf.len() as u64;
        assert!(
            ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&ok_buf), ok_len).is_ok(),
            "schema at MAX_SCHEMA_DEPTH should succeed"
        );

        // Depth 129: exceeds MAX_SCHEMA_DEPTH, must fail cleanly.
        let over_buf = build_nested_schema_parquet_bytes(parquet2::schema::MAX_SCHEMA_DEPTH + 1);
        let over_len = over_buf.len() as u64;
        let err_over =
            match ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&over_buf), over_len) {
                Ok(_) => panic!("schema exceeding MAX_SCHEMA_DEPTH must fail"),
                Err(e) => e,
            };
        assert!(
            err_over.to_string().contains("nesting depth"),
            "unexpected error: {err_over}"
        );

        // Depth 2,500 (~20 KB hostile file): would stack-overflow without the depth guard.
        let hostile_buf = build_nested_schema_parquet_bytes(2_500);
        let hostile_len = hostile_buf.len() as u64;
        let err_read = match ParquetDecoder::read(
            allocator.clone(),
            &mut Cursor::new(&hostile_buf),
            hostile_len,
        ) {
            Ok(_) => panic!("2,500-deep schema must fail cleanly"),
            Err(e) => e,
        };
        assert!(
            err_read.to_string().contains("nesting depth"),
            "unexpected error: {err_read}"
        );

        let footer_len = u32::from_le_bytes(
            hostile_buf[hostile_buf.len() - 8..hostile_buf.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let footer_slice = &hostile_buf[4..4 + footer_len];
        let err_footer = match ParquetDecoder::read_from_footer(allocator, footer_slice) {
            Ok(_) => panic!("read_from_footer on 2,500-deep schema must fail cleanly"),
            Err(e) => e,
        };
        assert!(
            err_footer.to_string().contains("nesting depth"),
            "unexpected error: {err_footer}"
        );
        Ok(())
    }

    fn forge_short_row_group_parquet(
        actual_rows: usize,
        declared_rg_rows: i64,
        forge_chunk_num_values: Option<i64>,
    ) -> ParquetResult<Vec<u8>> {
        use parquet_format_safe::thrift::protocol::{
            TCompactInputProtocol, TCompactOutputProtocol,
        };
        use parquet_format_safe::FileMetaData;

        let fields = vec![
            Arc::new(
                Type::primitive_type_builder("x", PhysicalType::INT32)
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()?,
            ),
            Arc::new(
                Type::primitive_type_builder("v", PhysicalType::BYTE_ARRAY)
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .with_logical_type(Some(LogicalType::String))
                    .build()?,
            ),
        ];
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(fields)
                .build()?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut fw = SerializedFileWriter::new(&mut cursor, schema, props)?;
        let mut rg = fw.next_row_group()?;
        {
            let mut cw = rg.next_column()?.expect("col x");
            let vals: Vec<i32> = (0..actual_rows as i32).collect();
            let defs = vec![1i16; actual_rows];
            cw.typed::<parquet::data_type::Int32Type>()
                .write_batch(&vals, Some(&defs), None)?;
            cw.close()?;
        }
        {
            let mut cw = rg.next_column()?.expect("col v");
            let owned: Vec<String> = (0..actual_rows)
                .map(|i| format!("row_val_{i:04}"))
                .collect();
            let vals: Vec<ByteArray> = owned.iter().map(|s| ByteArray::from(s.as_str())).collect();
            let defs = vec![1i16; actual_rows];
            cw.typed::<ByteArrayType>()
                .write_batch(&vals, Some(&defs), None)?;
            cw.close()?;
        }
        rg.close()?;
        fw.close()?;

        let raw = cursor.into_inner();
        let footer_len =
            u32::from_le_bytes(raw[raw.len() - 8..raw.len() - 4].try_into().unwrap()) as usize;
        let data_end = raw.len() - 8 - footer_len;
        let mut footer_reader = Cursor::new(&raw[data_end..data_end + footer_len]);
        let mut in_proto = TCompactInputProtocol::new(&mut footer_reader, usize::MAX);
        let mut meta =
            FileMetaData::read_from_in_protocol(&mut in_proto).expect("read thrift FileMetaData");

        meta.num_rows = declared_rg_rows;
        meta.row_groups[0].num_rows = declared_rg_rows;
        if let Some(nv) = forge_chunk_num_values {
            for col in &mut meta.row_groups[0].columns {
                if let Some(ref mut md) = col.meta_data {
                    md.num_values = nv;
                }
            }
        }

        let mut new_footer = Vec::new();
        {
            let mut out_proto = TCompactOutputProtocol::new(&mut new_footer);
            meta.write_to_out_protocol(&mut out_proto)
                .expect("write forged FileMetaData");
        }
        let mut forged = Vec::with_capacity(data_end + new_footer.len() + 8);
        forged.extend_from_slice(&raw[..data_end]);
        forged.extend_from_slice(&new_footer);
        forged.extend_from_slice(&(new_footer.len() as u32).to_le_bytes());
        forged.extend_from_slice(b"PAR1");
        Ok(forged)
    }

    #[test]
    fn p0_11_corrupt_short_row_group_fails_cleanly_in_all_decode_paths() -> ParquetResult<()> {
        use crate::parquet_read::decode_progress::DecodeProgress;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let columns = [
            (0, ColumnTypeTag::Int.into_type()),
            (1, ColumnTypeTag::VarcharSlice.into_type()),
        ];

        // Test both variants:
        // (1) chunk.num_values = 50 while rg.num_rows = 100
        // (2) forged chunk.num_values = 100 and rg.num_rows = 100 while page payloads hold only 50 rows
        for (label, forge_nv) in [
            ("short_chunk_num_values", None),
            ("short_page_stream", Some(100)),
        ] {
            let buf = forge_short_row_group_parquet(50, 100, forge_nv)?;
            let buf_len = buf.len() as u64;
            let decoder = ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&buf), buf_len)?;
            assert_eq!(decoder.row_group_sizes[0], 100);

            // 1. Full row-group range decode (0..100)
            let mut rgb = RowGroupBuffers::new(allocator.clone());
            let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
            assert!(
                decoder
                    .decode_row_group(&mut ctx, &mut rgb, &columns, 0, 0, 100)
                    .is_err(),
                "{label}: decode_row_group(0..100) must fail"
            );

            // 2. Tail slice decode (LIMIT -3 -> 97..100)
            let mut rgb = RowGroupBuffers::new(allocator.clone());
            let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
            assert!(
                decoder
                    .decode_row_group(&mut ctx, &mut rgb, &columns, 0, 97, 100)
                    .is_err(),
                "{label}: decode_row_group(97..100) [LIMIT -3] must fail"
            );

            // 3. Filtered decode (WHERE x = 5, compacting) matching row 5
            let mut rgb = RowGroupBuffers::new(allocator.clone());
            let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
            let res_early_filter = decoder.decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                100,
                &[5],
            );
            if forge_nv.is_none() {
                assert!(
                    res_early_filter.is_err(),
                    "{label}: decode_row_group_filtered<false>(0..100, [5]) must fail when chunk.num_values < rg_row_count"
                );
            } else if let Ok(n) = res_early_filter {
                // When chunk.num_values is forged to match rg_row_count, early-exit filtering on
                // row 5 only touches page 0 (0..50) and must decode exact row 5 without OOB reads.
                assert_eq!(n, 1);
                assert_eq!(read_i32s(&rgb, 0), vec![5]);
            }

            // 4. Filtered decode matching rows past EOF (0, 5, 99)
            let mut rgb = RowGroupBuffers::new(allocator.clone());
            let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
            assert!(
                decoder
                    .decode_row_group_filtered::<false>(
                        &mut ctx,
                        &mut rgb,
                        0,
                        &columns,
                        0,
                        0,
                        100,
                        &[0, 5, 99],
                    )
                    .is_err(),
                "{label}: decode_row_group_filtered<false>(0..100, [0, 5, 99]) must fail"
            );

            // 5. Filling filtered decode matching row 99 (and row 5 for short_chunk_num_values)
            let mut rgb = RowGroupBuffers::new(allocator.clone());
            let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
            assert!(
                decoder
                    .decode_row_group_filtered::<true>(
                        &mut ctx,
                        &mut rgb,
                        0,
                        &columns,
                        0,
                        0,
                        100,
                        if forge_nv.is_none() { &[5] } else { &[5, 99] },
                    )
                    .is_err(),
                "{label}: decode_row_group_filtered<true> must fail"
            );

            // 6. Windowed (DecodeProgress) path: LIMIT -3 (97..100) and multi-window (0..50 then 50..100)
            let mut progress = DecodeProgress::default();
            let mut rgb = RowGroupBuffers::new(allocator.clone());
            let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
            ctx.progress = &mut progress;
            assert!(
                decoder
                    .decode_row_group(&mut ctx, &mut rgb, &columns, 0, 97, 100)
                    .is_err(),
                "{label}: windowed decode_row_group(97..100) must fail"
            );
            ctx.progress = std::ptr::null_mut();

            let mut progress = DecodeProgress::default();
            let mut rgb = RowGroupBuffers::new(allocator.clone());
            let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
            ctx.progress = &mut progress;
            let w1 = decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 0, 50);
            let w2 = decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 50, 100);
            assert!(
                w1.is_err() || w2.is_err(),
                "{label}: windowed scan across 0..50 and 50..100 must fail"
            );
            ctx.progress = std::ptr::null_mut();

            // 7. Windowed filtered decode matching row 99 (and row 5)
            let mut progress = DecodeProgress::default();
            let mut rgb = RowGroupBuffers::new(allocator.clone());
            let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
            ctx.progress = &mut progress;
            assert!(
                decoder
                    .decode_row_group_filtered::<false>(
                        &mut ctx,
                        &mut rgb,
                        0,
                        &columns,
                        0,
                        0,
                        100,
                        &[0, 5, 99],
                    )
                    .is_err(),
                "{label}: windowed filtered decode(0..100, [0, 5, 99]) must fail"
            );
            ctx.progress = std::ptr::null_mut();
        }

        // Control: valid 50-row file succeeds on all paths.
        let valid_buf = forge_short_row_group_parquet(50, 50, None)?;
        let valid_len = valid_buf.len() as u64;
        let valid_decoder =
            ParquetDecoder::read(allocator.clone(), &mut Cursor::new(&valid_buf), valid_len)?;
        let mut rgb = RowGroupBuffers::new(allocator.clone());
        let mut ctx = DecodeContext::new(valid_buf.as_ptr(), valid_len);
        assert_eq!(
            valid_decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 47, 50)?,
            50
        );
        assert_eq!(read_i32s(&rgb, 0), vec![47, 48, 49]);
        assert_eq!(
            valid_decoder.decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                50,
                &[5, 49],
            )?,
            2
        );
        assert_eq!(read_i32s(&rgb, 0), vec![5, 49]);

        // H1: valid empty-range decode (row_group_lo == row_group_hi) on a non-empty row group
        // must succeed returning 0 and resetting column buffers (both non-windowed and windowed).
        assert_eq!(
            valid_decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 0, 0)?,
            0
        );
        assert!(read_i32s(&rgb, 0).is_empty());
        assert_eq!(
            valid_decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 25, 25)?,
            0
        );
        assert!(read_i32s(&rgb, 0).is_empty());
        assert_eq!(
            valid_decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 50, 50)?,
            0
        );
        assert!(read_i32s(&rgb, 0).is_empty());

        let mut progress = DecodeProgress::default();
        ctx.progress = &mut progress;
        assert_eq!(
            valid_decoder.decode_row_group(&mut ctx, &mut rgb, &columns, 0, 10, 10)?,
            0
        );
        assert!(read_i32s(&rgb, 0).is_empty());
        ctx.progress = std::ptr::null_mut();

        // Out-of-bounds empty range still fails cleanly.
        assert!(valid_decoder
            .decode_row_group(&mut ctx, &mut rgb, &columns, 0, 51, 51)
            .is_err());
        Ok(())
    }
}
