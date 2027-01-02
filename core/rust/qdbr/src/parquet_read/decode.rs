use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet::qdb_metadata::{QdbMetaCol, QdbMetaColFormat};
use crate::parquet_read::array_levels::LevelRuns;
use crate::parquet_read::column_sink::rows::{
    Binary, RawArray, Utf16, Varchar, VarcharSlice, VarcharSliceAuxOnly,
};
use crate::parquet_read::column_sink::var::VarColumnSink;
use crate::parquet_read::column_sink::{Pushable, SparseRows, Values};
use crate::parquet_read::decode::decimal::{
    decode_byte_array_decimal_dict_mode, decode_byte_array_decimal_mode,
    decode_fixed_decimal_dict_mode, decode_fixed_decimal_mode,
};
use crate::parquet_read::decode_progress::SharedPage;
use crate::parquet_read::decoders::int128::Int128ToUuidConverter;
use crate::parquet_read::decoders::int96::{Int96Timestamp, Int96ToTimestampConverter};
use crate::parquet_read::decoders::{
    int32::DayToMillisConverter, int32::Int32ToDoubleConverter, BasePrimitiveDictDecoder,
    BaseVarDictDecoder, ByteStreamSplitDecoder, CachedVarDict, ConvertablePrimitiveDictDecoder,
    DeltaBinaryPackedDecoder, DeltaLAAuxOnlyDecoder, DeltaLAVarcharSliceDecoder, DeltaPacks,
    FixedDictDecoder, FloatToIntRangeCheckConverter, MiniblockIterator, PlainBooleanDecoder,
    PlainPrimitiveDecoder, PrimitiveConverter, RleBooleanDecoder, RleDictCodesDecoder,
    RleDictVarcharSliceDecoder, RleDictionaryDecoder, RleLocalIsGlobalSymbolDictDecoder,
    F32_MAX_SAFE_FOR_I32, F32_MAX_SAFE_FOR_I64, F64_MAX_SAFE_FOR_I64,
};
use crate::parquet_read::decompress::{
    lz4_decompress_page, lz4_decompress_partial, record_partial_decompress, snappy_decompress_page,
    snappy_decompress_partial, zstd_decompress_page, ZstdPartialStream,
};
use crate::parquet_read::page::{
    split_buffer, DataPage, DictPage, LevelPosition, StoredPage, ValuePosition,
};
use crate::parquet_read::slicer::rle::RleDictionarySlicer;
use crate::parquet_read::slicer::{
    DataPageFixedSlicer, DeltaByteArrayAuxOnlyDecoder, DeltaByteArrayVarcharSliceDecoder,
    DeltaBytesArraySlicer, DeltaLengthArraySlicer, PlainVarSlicer,
};
use crate::parquet_read::{ColumnChunkBuffers, ExternalColumnView, PageBufferPool};
use parquet2::compression::Compression;
use parquet2::deserialize::HybridEncoded;
use std::sync::Arc;

use parquet2::encoding::{uleb128, Encoding};
use parquet2::page::{DataPageHeader, DataPageHeaderV2};
use parquet2::read::{SlicedDataPage, SlicedDictPage};
use parquet2::schema::types::{PhysicalType, PrimitiveConvertedType, PrimitiveLogicalType};
use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag, Long128, Long256};
use std::mem::MaybeUninit;
use std::ptr;

mod array;
mod decimal;

use self::array::decode_array_page;

/// Makes room in `vec` for `count` more entries of `width` bytes. A vector that holds rows grows as
/// a `Vec` does: it moves with its rows, to twice its memory at least. An empty one holds nothing but
/// the bytes of an earlier decode, so it lets go of them and takes what the entries need.
#[inline]
pub(crate) fn make_room(vec: &mut AcVec<u8>, count: usize, width: usize) -> ParquetResult<()> {
    match count.checked_mul(width) {
        Some(bytes) if bytes <= vec.capacity() - vec.len() => Ok(()),
        bytes => grow(vec, bytes),
    }
}

#[cold]
#[inline(never)]
fn grow(vec: &mut AcVec<u8>, additional: Option<usize>) -> ParquetResult<()> {
    let additional = additional
        .filter(|&bytes| bytes <= isize::MAX as usize - vec.len())
        .ok_or_else(|| fmt_err!(Layout, "column buffer size exceeds isize::MAX"))?;
    if vec.is_empty() {
        let allocator = vec.allocator().clone();
        *vec = AcVec::new_in(allocator.clone());
        *vec = AcVec::with_capacity_in(additional, allocator)?;
    } else {
        vec.reserve(additional)?;
    }
    Ok(())
}

impl ColumnChunkBuffers {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            data_vec: AcVec::new_in(allocator.clone()),
            data_ptr: ptr::null_mut(),
            data_size: 0,
            aux_vec: AcVec::new_in(allocator.clone()),
            aux_ptr: ptr::null_mut(),
            aux_size: 0,
            page_buffers_size: 0,
            page_buffers: Vec::new(),
            top_rows_ptr: ptr::null(),
            top_rows_count: 0,
            top_rows: AcVec::new_in(allocator.clone()),
            page_buffers_capacity: 0,
            page_buffers_charged: 0,
            page_buffers_counted: 0,
            borrowed_data: false,
            borrowed_file_data: false,
            dict_id: 0,
            dict_aux: None,
            dict_aux_owned: false,
            borrowed_dict_bytes: false,
            borrowed_varchar_bytes: false,
            is_aux_only: 0,
            slice_pages_ptr: ptr::null(),
            slice_pages_count: 0,
            slice_pages: Vec::new(),
            slice_pages_incomplete: false,
        }
    }

    /// Installs a `LAYOUT_DICT` dictionary aux table (`[u64; 2]` `VarcharSlice` entries)
    /// and its monotonic non-zero `dict_id`. `owned_in_chunk` is true when `dict_aux` is not
    /// shared via `WindowPages` so `retained_capacity` accounts for it exactly once.
    pub(crate) fn install_dict_aux(
        &mut self,
        dict_id: u64,
        dict_aux: Arc<SharedPage>,
        owned_in_chunk: bool,
    ) {
        let bytes = dict_aux.bytes();
        self.aux_vec.clear();
        self.aux_ptr = bytes.as_ptr() as *mut u8;
        self.aux_size = bytes.len();
        self.dict_id = dict_id;
        self.dict_aux = Some(dict_aux);
        self.dict_aux_owned = owned_in_chunk;
    }

    /// Installs a zero-copy borrowed fixed-width PLAIN slice without allocating
    /// `data_vec`. The caller must keep the backing storage pinned until `reset` / `Drop`
    /// or the next decode: the mmap or `FileExtents` when `is_in_file`, or else a decompressed
    /// page, in the `WindowPages` of the chunk.
    pub(crate) fn install_borrowed_data(&mut self, values: &[u8], is_in_file: bool) {
        self.data_vec.clear();
        self.data_ptr = values.as_ptr() as *mut u8;
        self.data_size = values.len();
        self.borrowed_data = true;
        self.borrowed_file_data = is_in_file;
    }

    /// Whether the decoded values lie in or point into the backing mmap or explicit-read
    /// extents, which have to stay pinned as long as the values do.
    pub(crate) fn refers_to_file(&self) -> bool {
        self.borrowed_file_data || self.borrowed_dict_bytes || self.borrowed_varchar_bytes
    }

    /// Replace the exposed addresses with a borrowed view. `reset` and `Drop`
    /// still touch only this chunk's owned vectors/page buffers, so neither can
    /// free the external allocation.
    pub fn install_external(&mut self, view: ExternalColumnView) {
        self.reset();
        self.data_ptr = view.data_ptr;
        self.data_size = view.data_size;
        self.aux_ptr = view.aux_ptr;
        self.aux_size = view.aux_size;
    }

    // Unconditional re-read so a hypothetical second call between resets cannot keep
    // a stale ptr after a Vec reallocation. Production VarcharSlice decode paths
    // reserve retained page bytes before allocating them; reconciliation remains a
    // safety net for buffers installed by other callers.
    pub fn refresh_ptrs(&mut self) -> ParquetResult<()> {
        // Always recompute the exposed pointer/size from the backing vectors.
        // Appending additional column chunks into the same buffer (see
        // decode_row_group_range, which decodes a run of row groups without
        // resetting between them) can reallocate data_vec/aux_vec, moving the
        // allocation and invalidating any pointer cached by an earlier refresh.
        // The vectors are the single source of truth, so recomputing every time
        // is correct and yields identical results for the single-chunk callers.
        if self.is_aux_only != 0 {
            self.data_size = 0;
            self.data_ptr = ptr::null_mut();
        } else if !self.borrowed_data {
            self.data_size = self.data_vec.len();
            self.data_ptr = self.data_vec.as_mut_ptr();
        }
        if self.dict_id != 0 {
            if let Some(dict_aux) = self.dict_aux.as_ref() {
                let bytes = dict_aux.bytes();
                self.aux_size = bytes.len();
                self.aux_ptr = bytes.as_ptr() as *mut u8;
            } else {
                self.aux_size = 0;
                self.aux_ptr = ptr::null_mut();
            }
        } else {
            self.aux_size = self.aux_vec.len();
            self.aux_ptr = self.aux_vec.as_mut_ptr();
        }
        self.refresh_top_rows_ptr();
        self.refresh_slice_pages_ptr();

        // Sum of decompressed page/dict buffer bytes referenced by VarcharSlice aux entries.
        // Appends only grow page_buffers (a multi-row-group decode concatenates into the same
        // buffers without resetting), and already-counted entries are immutable, so add only
        // the buffers appended since the last refresh instead of re-summing the whole vector
        // -- otherwise a run of N row groups costs O(N^2). A shrink (truncate/partial drain)
        // falls back to a full recompute; reset() zeroes both fields.
        let (mut page_buffers_size, mut page_buffers_capacity, first_uncounted) =
            if self.page_buffers.len() < self.page_buffers_counted {
                (0usize, 0usize, 0usize)
            } else {
                (
                    self.page_buffers_size,
                    self.page_buffers_capacity,
                    self.page_buffers_counted,
                )
            };
        for buf in &self.page_buffers[first_uncounted..] {
            page_buffers_size = page_buffers_size.checked_add(buf.len()).ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "retained VarcharSlice page-buffer size overflow"
                )
            })?;
            page_buffers_capacity = page_buffers_capacity
                .checked_add(buf.capacity())
                .ok_or_else(|| {
                    fmt_err!(
                        InvalidLayout,
                        "retained VarcharSlice page-buffer capacity overflow"
                    )
                })?;
        }
        self.page_buffers_size = page_buffers_size;
        self.page_buffers_capacity = page_buffers_capacity;
        self.page_buffers_counted = self.page_buffers.len();

        // Reconcile the per-query tracker charge to the retained payload. Normal
        // decode has already reserved growth before allocation, so this is usually
        // just an equality check. A net growth from a non-decode caller is still
        // checked, and a net shrink is always credited.
        self.reconcile_page_buffers_charge()
    }

    // Cancels bytes synchronously reserved for a retained VarcharSlice page when
    // sizing or decompression fails before the page can be published. The caller
    // must first drop the corresponding system-allocated Vec so the tracker never
    // understates live native memory after the credit.
    pub(crate) fn cancel_page_buffer_reservation(&mut self, bytes: usize) {
        debug_assert!(self.page_buffers_charged >= bytes);
        let released = bytes.min(self.page_buffers_charged);
        self.data_vec.allocator().credit_tracked(released);
        self.page_buffers_charged -= released;
    }

    // Charges or credits the per-query tracker so that exactly the allocated
    // capacity of this chunk's retained payload stays reserved.
    // The growth path can breach the limit and return an error; the shrink path
    // never fails. On a breach `page_buffers_charged` is left at the prior value
    // so `reset`/`Drop` later credit only what was actually charged.
    fn reconcile_page_buffers_charge(&mut self) -> ParquetResult<()> {
        let target = self.page_buffers_capacity;
        if target > self.page_buffers_charged {
            let delta = target - self.page_buffers_charged;
            self.data_vec.allocator().charge_tracked(delta)?;
            self.page_buffers_charged = target;
        } else if target < self.page_buffers_charged {
            let delta = self.page_buffers_charged - target;
            self.data_vec.allocator().credit_tracked(delta);
            self.page_buffers_charged = target;
        }
        Ok(())
    }

    // Releases the whole per-query tracker charge held for `page_buffers`. Used
    // by `reset` and `Drop`, both of which empty (or hand off to the reuse pool)
    // the retained payload.
    fn release_page_buffers_charge(&mut self) {
        if self.page_buffers_charged > 0 {
            self.data_vec
                .allocator()
                .credit_tracked(self.page_buffers_charged);
            self.page_buffers_charged = 0;
        }
    }

    // Reserves a retained VarcharSlice page against the query -> group -> process
    // hierarchy before its system Vec is allowed to grow. This closes the gap that
    // a post-allocation refresh cannot close: a rejected page never materializes
    // outside the hard ceiling. The counter update is committed only after the
    // hierarchy accepts the reservation.
    pub(crate) fn reserve_page_buffer(&mut self, bytes: usize) -> ParquetResult<()> {
        let new_charge = self
            .page_buffers_charged
            .checked_add(bytes)
            .ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "retained VarcharSlice page-buffer charge overflow: {} + {}",
                    self.page_buffers_charged,
                    bytes
                )
            })?;
        self.data_vec.allocator().charge_tracked(bytes)?;
        self.page_buffers_charged = new_charge;
        Ok(())
    }

    // Fully charged page buffers move to the pool with their charge; buffers a failed decode
    // left partially charged are dropped and credited by `reset`.
    pub(crate) fn reset_for_decode(&mut self, page_buffer_pool: &mut PageBufferPool) {
        if self.page_buffers_counted == self.page_buffers.len()
            && self.page_buffers_charged == self.page_buffers_capacity
        {
            page_buffer_pool.park_all(self.data_vec.allocator(), &mut self.page_buffers);
            self.page_buffers_charged = 0;
        }
        self.reset();
    }

    // The inner tracker-aware data/aux vectors keep their capacity, so the next decode allocates
    // only when the new chunk exceeds the historical peak, see `make_room`.
    pub fn reset(&mut self) {
        self.borrowed_data = false;
        self.borrowed_file_data = false;
        self.borrowed_dict_bytes = false;
        self.borrowed_varchar_bytes = false;
        self.is_aux_only = 0;
        self.dict_id = 0;
        self.dict_aux = None;
        self.dict_aux_owned = false;
        self.data_vec.clear();
        self.data_size = 0;
        self.data_ptr = ptr::null_mut();

        self.aux_vec.clear();
        self.aux_size = 0;
        self.aux_ptr = ptr::null_mut();

        self.release_page_buffers_charge();
        self.page_buffers_size = 0;
        self.page_buffers_capacity = 0;
        self.page_buffers.clear();
        self.page_buffers_counted = 0;
        self.top_rows.clear();
        self.refresh_top_rows_ptr();
        self.clear_slice_pages();
    }

    /// Records a backing page `[ptr, len]` that decoded `VarcharSlice` aux entries point into so
    /// downstream SIMD substring/regex scans can sweep contiguous byte runs within each page.
    /// Pure performance hint: capped at `MAX_SLICE_PAGES` and drops cleanly on cap or allocation
    /// failure, leaving SIMD to fall back to per-row evaluation without affecting correctness or
    /// `QdbAllocator` buffer budgets.
    #[inline]
    pub(crate) fn record_slice_page(&mut self, bytes: &[u8]) {
        const MAX_SLICE_PAGES: usize = 1024;
        if self.slice_pages_incomplete || bytes.is_empty() {
            return;
        }
        let span = [bytes.as_ptr() as u64, bytes.len() as u64];
        if self.slice_pages.last() == Some(&span) {
            return;
        }
        if self.slice_pages.len() >= MAX_SLICE_PAGES || self.slice_pages.try_reserve(1).is_err() {
            self.slice_pages.clear();
            self.slice_pages_incomplete = true;
            self.refresh_slice_pages_ptr();
            return;
        }
        self.slice_pages.push(span);
    }

    /// Clears recorded `VarcharSlice` backing page spans (for example after copying slices into
    /// `data_vec` or resetting the chunk).
    #[inline]
    pub(crate) fn clear_slice_pages(&mut self) {
        self.slice_pages.clear();
        self.slice_pages_incomplete = false;
        self.refresh_slice_pages_ptr();
    }

    #[inline]
    fn refresh_slice_pages_ptr(&mut self) {
        if self.slice_pages_incomplete
            || self.slice_pages.is_empty()
            || self.is_aux_only != 0
            || self.dict_id != 0
        {
            self.slice_pages_ptr = ptr::null();
            self.slice_pages_count = 0;
        } else {
            self.slice_pages_ptr = self.slice_pages.as_ptr();
            self.slice_pages_count = self.slice_pages.len();
        }
    }

    /// The column-top rows of the decoded chunk, see the `top_rows` field.
    pub fn top_rows(&self) -> &[[u64; 2]] {
        &self.top_rows
    }

    /// Appends the column-top rows `[lo, hi)` of the buffer, joining them to the last run when
    /// it ends at `lo`. Callers append in ascending row order.
    pub(crate) fn add_top_rows(&mut self, lo: usize, hi: usize) -> ParquetResult<()> {
        push_top_rows(&mut self.top_rows, lo, hi)?;
        self.refresh_top_rows_ptr();
        Ok(())
    }

    /// Moves the column-top rows out for a page decode to append to while the page decoder
    /// holds the buffers; [`Self::restore_top_rows`] puts them back. Takes no allocation.
    pub(crate) fn take_top_rows(&mut self) -> AcVec<[u64; 2]> {
        let empty = AcVec::new_in(self.top_rows.allocator().clone());
        std::mem::replace(&mut self.top_rows, empty)
    }

    pub(crate) fn restore_top_rows(&mut self, top_rows: AcVec<[u64; 2]>) {
        self.top_rows = top_rows;
        self.refresh_top_rows_ptr();
    }

    fn refresh_top_rows_ptr(&mut self) {
        self.top_rows_ptr = self.top_rows.as_ptr();
        self.top_rows_count = self.top_rows.len();
    }
}

/// Appends the rows `[lo, hi)` to ascending, disjoint runs, joining them to the last run when
/// it ends at `lo`.
fn push_top_rows(top_rows: &mut AcVec<[u64; 2]>, lo: usize, hi: usize) -> ParquetResult<()> {
    debug_assert!(lo <= hi);
    if lo == hi {
        return Ok(());
    }
    let (lo, hi) = (lo as u64, hi as u64);
    if let Some(last) = top_rows.last_mut() {
        debug_assert!(
            last[1] <= lo,
            "top rows must be appended in ascending order"
        );
        if last[1] == lo {
            last[1] = hi;
            return Ok(());
        }
    }
    top_rows.push([lo, hi])?;
    Ok(())
}

impl Drop for ColumnChunkBuffers {
    // The `data_vec` / `aux_vec` `AcVec`s credit the per-query tracker through
    // their own allocator on drop; `page_buffers` is a system-allocated `Vec`,
    // so its charge must be credited explicitly here to keep the tracker
    // balanced when a cursor closes without a final `reset`.
    fn drop(&mut self) {
        self.release_page_buffers_charge();
    }
}

#[derive(Clone, Copy)]
struct FilterDecodeContext<'a> {
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    rows_filter: &'a [i64],
}

#[derive(Clone, Copy)]
struct DecodeModeContext<'a> {
    row_lo: usize,
    row_hi: usize,
    filter: Option<FilterDecodeContext<'a>>,
}

impl<'a> DecodeModeContext<'a> {
    #[inline]
    fn unfiltered(row_lo: usize, row_hi: usize) -> Self {
        Self { row_lo, row_hi, filter: None }
    }

    #[inline]
    fn filtered(row_lo: usize, row_hi: usize, filter: FilterDecodeContext<'a>) -> Self {
        Self { row_lo, row_hi, filter: Some(filter) }
    }

    #[inline]
    fn output_row_count(self) -> usize {
        self.row_hi - self.row_lo
    }

    #[inline]
    fn source_row_count(self) -> usize {
        match self.filter {
            Some(filter) => filter.page_row_count,
            None => self.row_hi,
        }
    }

    #[inline]
    fn sliced_row_count(self) -> usize {
        match self.filter {
            Some(filter) => filter.page_row_count,
            None => self.output_row_count(),
        }
    }

    #[inline]
    fn filtered_context(self) -> FilterDecodeContext<'a> {
        self.filter
            .expect("filtered decode context missing for filtered mode")
    }
}

#[inline(always)]
fn clear_aux_buffers(bufs: &mut ColumnChunkBuffers) {
    bufs.aux_vec.clear();
    bufs.aux_ptr = ptr::null_mut();
}

#[inline(always)]
fn decode_page0_mode<T: Pushable, const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    mode: DecodeModeContext<'_>,
    sink: &mut T,
) -> ParquetResult<()> {
    if FILTERED {
        let filter = mode.filtered_context();
        decode_page0_filtered::<_, FILL_NULLS>(
            page,
            filter.page_row_start,
            filter.page_row_count,
            filter.row_group_lo,
            mode.row_lo,
            mode.row_hi,
            filter.rows_filter,
            sink,
        )
    } else {
        decode_page0(page, mode.row_lo, mode.row_hi, sink)
    }
}

/// The column-top rows a page decode appends to, see `ColumnChunkBuffers::top_rows`. `None`
/// when the decode records none.
pub(super) type TopRowsSink<'a> = Option<&'a mut AcVec<[u64; 2]>>;

/// Decodes a page of a type without a NULL sentinel (BOOLEAN, BYTE, SHORT, CHAR) at its own
/// width, appending the rows it decodes from definition level 0 to `top_rows`. `first_row`
/// is the buffer row the page decodes to first.
#[inline(always)]
fn decode_page0_top_rows<T: Pushable, const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    mode: DecodeModeContext<'_>,
    sink: &mut T,
    top_rows: TopRowsSink<'_>,
    first_row: usize,
) -> ParquetResult<()> {
    match top_rows {
        Some(top_rows) => decode_page0_mode::<_, FILTERED, FILL_NULLS>(
            page,
            mode,
            &mut TopRowRecorder::<_, FILL_NULLS> { sink, top_rows, row: first_row },
        ),
        None => decode_page0_mode::<_, FILTERED, FILL_NULLS>(page, mode, sink),
    }
}

/// Forwards to a page decoder of a type without a NULL sentinel and appends the buffer rows
/// it writes for definition level 0 - which it writes as 0 or false - to `top_rows`. `row` is
/// the buffer row of the next push.
///
/// A filling filtered decode (FILL_NULLS) pushes a NULL one at a time for each definition
/// level 0 row of the filter, and NULLs in bulk for the rows between filter rows, which no
/// reader reads. A bulk run extends the last run when it starts where that run ends, so the
/// column top under a sparse filter stays one run, and starts none on its own, so the rows
/// between the filter rows of stored values add none.
struct TopRowRecorder<'a, 'b, T: Pushable, const FILL_NULLS: bool> {
    sink: &'a mut T,
    top_rows: &'b mut AcVec<[u64; 2]>,
    row: usize,
}

impl<T: Pushable, const FILL_NULLS: bool> Pushable for TopRowRecorder<'_, '_, T, FILL_NULLS> {
    #[inline]
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        self.sink.reserve(count)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        self.row += 1;
        self.sink.push()
    }

    #[inline]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        self.row += count;
        self.sink.push_slice(count)
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        push_top_rows(self.top_rows, self.row, self.row + 1)?;
        self.row += 1;
        self.sink.push_null()
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        let lo = self.row;
        self.row += count;
        if !FILL_NULLS || self.top_rows.last().is_some_and(|run| run[1] == lo as u64) {
            push_top_rows(self.top_rows, lo, self.row)?;
        }
        self.sink.push_nulls(count)
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.sink.skip(count)
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.sink.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.sink.resume(at)
    }
}

/// Decode a filtered data page.
/// Pre-parsed row-group dictionary lookup table reused across data pages of a row group.
#[derive(Clone, Copy)]
pub(crate) enum CachedDict<'a> {
    /// Pre-built 16-byte `VarcharSlice` aux entries (`[header_with_len_and_flags, ptr]`).
    VarcharSliceAux(&'a [[u64; 2]]),
    /// Pre-parsed `(offset, len)` byte spans into `dict_page.buffer` for `VARCHAR`/`STRING`/`BINARY`.
    VarDict {
        spans: &'a [(u32, u32)],
        avg_key_len: f32,
    },
}

/// - `FILL_NULLS = false`: skip rows not in filter
/// - `FILL_NULLS = true`: fill nulls for rows not in filter
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn decode_page_filtered<const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    top_rows: TopRowsSink<'_>,
) -> ParquetResult<()> {
    decode_page_filtered_with_cache::<FILL_NULLS>(
        page,
        dict,
        None,
        bufs,
        col_info,
        page_row_start,
        page_row_count,
        row_group_lo,
        row_lo,
        row_hi,
        rows_filter,
        top_rows,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn decode_page_filtered_with_cache<const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    cached_dict: Option<CachedDict<'_>>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    top_rows: TopRowsSink<'_>,
) -> ParquetResult<()> {
    if !FILL_NULLS && rows_filter.is_empty() {
        return Ok(());
    }

    let mode = DecodeModeContext::filtered(
        row_lo,
        row_hi,
        FilterDecodeContext {
            page_row_start,
            page_row_count,
            row_group_lo,
            rows_filter,
        },
    );
    decode_page_dispatch::<true, FILL_NULLS>(
        page,
        dict,
        cached_dict,
        bufs,
        col_info,
        mode,
        top_rows,
    )
}

/// Decodes rows `[row_lo, row_hi)` of a data page. `top_rows`, when set, takes the column-top
/// rows of a page of a type without a NULL sentinel decoded at its own width, see
/// `ColumnChunkBuffers::top_rows`; every other decode ignores it.
pub fn decode_page(
    page: &DataPage,
    dict: Option<&DictPage>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
    top_rows: TopRowsSink<'_>,
) -> ParquetResult<()> {
    decode_page_with_cache(page, dict, None, bufs, col_info, row_lo, row_hi, top_rows)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn decode_page_with_cache(
    page: &DataPage,
    dict: Option<&DictPage>,
    cached_dict: Option<CachedDict<'_>>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
    top_rows: TopRowsSink<'_>,
) -> ParquetResult<()> {
    let mode = DecodeModeContext::unfiltered(row_lo, row_hi);
    decode_page_dispatch::<false, false>(page, dict, cached_dict, bufs, col_info, mode, top_rows)
}

/// Decodes `[row_lo, row_hi)` of a `VARCHAR_SLICE` page in aux-only mode: emits
/// `[header_with_len_and_flags, 0]` into `bufs.aux_vec` without copying or referencing UTF-8
/// string bytes. `full_uncompressed_size` is the full uncompressed byte length of the page
/// (which exceeds `page.buffer.len()` when `DELTA_LENGTH_BYTE_ARRAY` used partial decompression).
#[allow(clippy::too_many_arguments)]
pub(super) fn decode_aux_only_page(
    page: &DataPage,
    full_uncompressed_size: usize,
    dict: Option<&DictPage>,
    cached_dict_aux: Option<&[[u64; 2]]>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<()> {
    let mode = DecodeModeContext::unfiltered(row_lo, row_hi);
    decode_aux_only_page_mode::<false, false>(
        page,
        full_uncompressed_size,
        dict,
        cached_dict_aux,
        bufs,
        col_info,
        mode,
    )
}

/// Decodes filtered rows of a `VARCHAR_SLICE` page in aux-only mode.
#[allow(clippy::too_many_arguments)]
pub(super) fn decode_aux_only_page_filtered<const FILL_NULLS: bool>(
    page: &DataPage,
    full_uncompressed_size: usize,
    dict: Option<&DictPage>,
    cached_dict_aux: Option<&[[u64; 2]]>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
) -> ParquetResult<()> {
    let mode = DecodeModeContext::filtered(
        row_lo,
        row_hi,
        FilterDecodeContext {
            page_row_start,
            page_row_count,
            row_group_lo,
            rows_filter,
        },
    );
    decode_aux_only_page_mode::<true, FILL_NULLS>(
        page,
        full_uncompressed_size,
        dict,
        cached_dict_aux,
        bufs,
        col_info,
        mode,
    )
}

fn decode_aux_only_page_mode<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    full_uncompressed_size: usize,
    dict: Option<&DictPage>,
    cached_dict_aux: Option<&[[u64; 2]]>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    mode: DecodeModeContext<'_>,
) -> ParquetResult<()> {
    let (_rep_levels, _, values_buffer) = split_buffer(page)?;
    let values_offset = page.buffer.len() - values_buffer.len();
    let full_values_len = full_uncompressed_size
        .checked_sub(values_offset)
        .ok_or_else(|| {
            fmt_err!(
                Layout,
                "aux-only values offset {} exceeds uncompressed page size {}",
                values_offset,
                full_uncompressed_size
            )
        })?;
    let is_ascii = col_info.ascii.unwrap_or(false);
    let row_count = mode.sliced_row_count();
    match (page.encoding(), dict) {
        (Encoding::DeltaLengthByteArray, _) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaLAAuxOnlyDecoder::try_new(
                    values_buffer,
                    full_values_len,
                    bufs,
                    is_ascii,
                )?,
            )?;
            Ok(())
        }
        (Encoding::RleDictionary | Encoding::PlainDictionary, Some(dict_page)) => {
            let mut decoder = match cached_dict_aux {
                Some(aux) => {
                    RleDictVarcharSliceDecoder::try_new_with_cached_aux(values_buffer, aux, bufs)?
                }
                None => RleDictVarcharSliceDecoder::try_new_aux_only(
                    values_buffer,
                    dict_page,
                    bufs,
                    is_ascii,
                )?,
            };
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(page, mode, &mut decoder)?;
            Ok(())
        }
        (Encoding::Plain, _) => {
            let mut slicer = PlainVarSlicer::new(values_buffer, row_count);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut VarColumnSink::new(&mut slicer, bufs, VarcharSliceAuxOnly { is_ascii }),
            )?;
            Ok(())
        }
        (Encoding::DeltaByteArray, _) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaByteArrayAuxOnlyDecoder::try_new(
                    values_buffer,
                    bufs,
                    is_ascii,
                    page.delta_resume,
                )?,
            )?;
            Ok(())
        }
        (encoding, _) => Err(fmt_err!(
            Unsupported,
            "encoding {:?} is not supported for aux-only VARCHAR_SLICE decode",
            encoding
        )),
    }
}

/// Decodes `[row_lo, row_hi)` of an `RLE_DICTIONARY` / `PLAIN_DICTIONARY` `VARCHAR_SLICE`
/// page straight into `i32` codes in `bufs.data_vec` (`-1` for NULL).
pub(super) fn decode_dict_codes_page(
    page: &DataPage,
    dict_len: u32,
    bufs: &mut ColumnChunkBuffers,
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<()> {
    let (_rep_levels, _, values_buffer) = split_buffer(page)?;
    let mut decoder = RleDictCodesDecoder::try_new(values_buffer, dict_len, bufs)?;
    decode_page0(page, row_lo, row_hi, &mut decoder)
}

/// Decodes filtered rows of an `RLE_DICTIONARY` / `PLAIN_DICTIONARY` `VARCHAR_SLICE`
/// page straight into `i32` codes in `bufs.data_vec` (`-1` for NULL).
#[allow(clippy::too_many_arguments)]
pub(super) fn decode_dict_codes_page_filtered<const FILL_NULLS: bool>(
    page: &DataPage,
    dict_len: u32,
    bufs: &mut ColumnChunkBuffers,
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
) -> ParquetResult<()> {
    let (_rep_levels, _, values_buffer) = split_buffer(page)?;
    let mut decoder = RleDictCodesDecoder::try_new(values_buffer, dict_len, bufs)?;
    decode_page0_filtered::<_, FILL_NULLS>(
        page,
        page_row_start,
        page_row_count,
        row_group_lo,
        row_lo,
        row_hi,
        rows_filter,
        &mut decoder,
    )
}

fn decode_page_dispatch<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    cached_dict: Option<CachedDict<'_>>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    mode: DecodeModeContext<'_>,
    top_rows: TopRowsSink<'_>,
) -> ParquetResult<()> {
    let (_rep_levels, _, values_buffer) = split_buffer(page)?;
    let column_type = col_info.column_type;

    let primitive_type = &page.descriptor.primitive_type;
    let supported = match primitive_type.physical_type {
        PhysicalType::Int32 => decode_int32_dispatch::<FILTERED, FILL_NULLS>(
            page,
            dict,
            values_buffer,
            bufs,
            column_type,
            mode,
            top_rows,
        ),
        PhysicalType::Int64 => decode_int64_dispatch::<FILTERED, FILL_NULLS>(
            page,
            dict,
            values_buffer,
            bufs,
            column_type,
            mode,
        ),
        PhysicalType::FixedLenByteArray(len) => decode_fixed_len_dispatch::<FILTERED, FILL_NULLS>(
            page,
            dict,
            values_buffer,
            bufs,
            column_type,
            len,
            mode,
        ),
        PhysicalType::ByteArray => decode_byte_array_dispatch::<FILTERED, FILL_NULLS>(
            page,
            dict,
            cached_dict,
            values_buffer,
            bufs,
            col_info,
            column_type,
            mode,
        ),
        PhysicalType::Int96 => decode_int96_dispatch::<FILTERED, FILL_NULLS>(
            page,
            dict,
            values_buffer,
            bufs,
            column_type,
            mode,
        ),
        PhysicalType::Double => decode_double_dispatch::<FILTERED, FILL_NULLS>(
            page,
            dict,
            values_buffer,
            bufs,
            column_type,
            mode,
        ),
        typ => decode_other_fixed_dispatch::<FILTERED, FILL_NULLS>(
            page,
            dict,
            values_buffer,
            bufs,
            column_type,
            typ,
            mode,
            top_rows,
        ),
    }?;

    if supported {
        Ok(())
    } else if FILTERED {
        Err(fmt_err!(
            Unsupported,
            "encoding not supported for filtered decode, physical type: {:?}, \
                encoding {:?}, \
                logical type {:?}, \
                converted type: {:?}, \
                column type {:?}",
            page.descriptor.primitive_type.physical_type,
            page.encoding(),
            page.descriptor.primitive_type.logical_type,
            page.descriptor.primitive_type.converted_type,
            column_type,
        ))
    } else {
        Err(fmt_err!(
            Unsupported,
            "encoding not supported, physical type: {:?}, \
                encoding {:?}, \
                logical type {:?}, \
                converted type: {:?}, \
                column type {:?}",
            page.descriptor.primitive_type.physical_type,
            page.encoding(),
            page.descriptor.primitive_type.logical_type,
            page.descriptor.primitive_type.converted_type,
            column_type,
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_int32_dispatch<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    values_buffer: &[u8],
    bufs: &mut ColumnChunkBuffers,
    column_type: ColumnType,
    mode: DecodeModeContext<'_>,
    top_rows: TopRowsSink<'_>,
) -> ParquetResult<bool> {
    let row_hi = mode.source_row_count();
    let logical_type = page.descriptor.primitive_type.logical_type;
    let converted_type = page.descriptor.primitive_type.converted_type;
    match (page.encoding(), dict, column_type.tag()) {
        (Encoding::Plain, _, ColumnTypeTag::Byte) => {
            let first_row = bufs.data_vec.len();
            decode_page0_top_rows::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i8>::try_new(values_buffer, bufs, nulls::BYTE)?,
                top_rows,
                first_row,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::GeoByte) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i8>::try_new(
                    values_buffer,
                    bufs,
                    nulls::GEOHASH_BYTE,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Decimal8) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i8>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DECIMAL8,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Byte) => {
            let first_row = bufs.data_vec.len();
            decode_page0_top_rows::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i8, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::BYTE,
                )?,
                top_rows,
                first_row,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::GeoByte) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i8, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::GEOHASH_BYTE,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Decimal8) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i8, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DECIMAL8,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Byte,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i8>::try_new(dict_page)?;
            let first_row = bufs.data_vec.len();
            decode_page0_top_rows::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::BYTE,
                    bufs,
                )?,
                top_rows,
                first_row,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::GeoByte,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i8>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::GEOHASH_BYTE,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Decimal8,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i8>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::DECIMAL8,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Short | ColumnTypeTag::Char) => {
            let first_row = bufs.data_vec.len() / size_of::<i16>();
            decode_page0_top_rows::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i16>::try_new(values_buffer, bufs, nulls::SHORT)?,
                top_rows,
                first_row,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::GeoShort) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i16>::try_new(
                    values_buffer,
                    bufs,
                    nulls::GEOHASH_SHORT,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Decimal16) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i16>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DECIMAL16,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Short | ColumnTypeTag::Char) => {
            let first_row = bufs.data_vec.len() / size_of::<i16>();
            decode_page0_top_rows::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i16, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::SHORT,
                )?,
                top_rows,
                first_row,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::GeoShort) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i16, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::GEOHASH_SHORT,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Decimal16) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i16, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DECIMAL16,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Short | ColumnTypeTag::Char,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i16>::try_new(dict_page)?;
            let first_row = bufs.data_vec.len() / size_of::<i16>();
            decode_page0_top_rows::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::SHORT,
                    bufs,
                )?,
                top_rows,
                first_row,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::GeoShort,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i16>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::GEOHASH_SHORT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Decimal16,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i16>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::DECIMAL16,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Int) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32>::try_new(values_buffer, bufs, nulls::INT)?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::IPv4) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32>::try_new(values_buffer, bufs, nulls::IPV4)?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::GeoInt) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::GEOHASH_INT,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Decimal32) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32>::try_new(values_buffer, bufs, nulls::DECIMAL32)?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Int) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i32, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::INT,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::IPv4) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i32, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::IPV4,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::GeoInt) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i32, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::GEOHASH_INT,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Decimal32) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i32, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DECIMAL32,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Int,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i32>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::INT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::IPv4,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i32>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::IPV4,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::GeoInt,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i32>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::GEOHASH_INT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Decimal32,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i32>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::DECIMAL32,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Date)
            if matches!(logical_type, Some(PrimitiveLogicalType::Date))
                || matches!(converted_type, Some(PrimitiveConvertedType::Date)) =>
        {
            // Parquet-native DATE column: Int32 stores days since epoch, convert to millis.
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i64, DayToMillisConverter>::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::TIMESTAMP,
                    DayToMillisConverter::new(),
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Date) => {
            // Type conversion (e.g. INT to DATE): plain i32 to i64 widening.
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::TIMESTAMP,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Date)
            if matches!(logical_type, Some(PrimitiveLogicalType::Date))
                || matches!(converted_type, Some(PrimitiveConvertedType::Date)) =>
        {
            // Parquet-native DATE column encoded with DELTA_BINARY_PACKED: Int32 days -> millis.
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i64, i32, DayToMillisConverter>::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::TIMESTAMP,
                    DayToMillisConverter::new(),
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Date) => {
            // Type conversion (e.g. INT to DATE) with DELTA_BINARY_PACKED: plain i32->i64 widening.
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i64, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::TIMESTAMP,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::RleDictionary | Encoding::PlainDictionary, Some(_), ColumnTypeTag::Date)
            if matches!(logical_type, Some(PrimitiveLogicalType::Date))
                || matches!(converted_type, Some(PrimitiveConvertedType::Date)) =>
        {
            let dict_page = dict.unwrap();
            // Parquet-native DATE column with dictionary encoding.
            let dict_decoder =
                ConvertablePrimitiveDictDecoder::try_new(dict_page, DayToMillisConverter::new())?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::TIMESTAMP,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Date,
        ) => {
            // Type conversion with dictionary encoding: plain i32→i64 widening.
            let dict_decoder = ConvertablePrimitiveDictDecoder::<i32, i64, _>::try_new(
                dict_page,
                PrimitiveConverter::new(),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::TIMESTAMP,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (encoding, dict, ColumnTypeTag::Double) => {
            let scale = match logical_type {
                Some(PrimitiveLogicalType::Decimal(_, scale)) => scale,
                _ => match converted_type {
                    Some(PrimitiveConvertedType::Decimal(_, scale)) => scale,
                    _ => 0,
                },
            };

            match (encoding, dict) {
                (Encoding::RleDictionary | Encoding::PlainDictionary, Some(dict_page)) => {
                    let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                        dict_page,
                        Int32ToDoubleConverter::try_new(scale)?,
                    )?;
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut RleDictionaryDecoder::try_new(
                            values_buffer,
                            dict_decoder,
                            row_hi,
                            nulls::DOUBLE,
                            bufs,
                        )?,
                    )?;
                    Ok(true)
                }
                (Encoding::Plain, _) => {
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut PlainPrimitiveDecoder::try_new_with(
                            values_buffer,
                            bufs,
                            nulls::DOUBLE,
                            Int32ToDoubleConverter::try_new(scale)?,
                        )?,
                    )?;
                    Ok(true)
                }
                (Encoding::DeltaBinaryPacked, _) => {
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut DeltaBinaryPackedDecoder::<f64, i32, _>::try_new_with(
                            values_buffer,
                            bufs,
                            nulls::DOUBLE,
                            Int32ToDoubleConverter::try_new(scale)?,
                        )?,
                    )?;
                    Ok(true)
                }
                _ => Ok(false),
            }
        }
        // -- Type conversion arms: Int32 physical to wider/different QDB type --
        (Encoding::Plain, _, ColumnTypeTag::Long | ColumnTypeTag::Timestamp) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i64>::try_new(values_buffer, bufs, nulls::LONG)?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Long | ColumnTypeTag::Timestamp) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i64, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::LONG,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Long | ColumnTypeTag::Timestamp,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::<i32, i64, _>::try_new(
                dict_page,
                PrimitiveConverter::new(),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::LONG,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Float) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, f32>::try_new(values_buffer, bufs, nulls::FLOAT)?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Float) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<f32, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::FLOAT,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Float,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::<i32, f32, _>::try_new(
                dict_page,
                PrimitiveConverter::new(),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::FLOAT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion: Int32 to Boolean (truncate to i8) --
        (Encoding::Plain, _, ColumnTypeTag::Boolean) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i32, i8>::try_new(values_buffer, bufs, nulls::BYTE)?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Boolean) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i8, i32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::BYTE,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Boolean,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i32, i8>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::BYTE,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn decode_int64_dispatch<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    values_buffer: &[u8],
    bufs: &mut ColumnChunkBuffers,
    column_type: ColumnType,
    mode: DecodeModeContext<'_>,
) -> ParquetResult<bool> {
    let row_hi = mode.source_row_count();
    match (page.encoding(), dict, column_type.tag()) {
        (Encoding::Plain, _, ColumnTypeTag::Decimal64) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i64>::try_new(values_buffer, bufs, nulls::DECIMAL64)?,
            )?;
            Ok(true)
        }
        (
            Encoding::Plain,
            _,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i64>::try_new(values_buffer, bufs, nulls::LONG)?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::GeoLong) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::GEOHASH_LONG,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Decimal64) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i64, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DECIMAL64,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::DeltaBinaryPacked,
            _,
            ColumnTypeTag::Long | ColumnTypeTag::Timestamp | ColumnTypeTag::Date,
        ) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i64, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::LONG,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::GeoLong) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i64, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::GEOHASH_LONG,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Decimal64,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i64, i64>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::DECIMAL64,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Long | ColumnTypeTag::Timestamp | ColumnTypeTag::Date,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i64, i64>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::LONG,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::GeoLong,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i64, i64>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::GEOHASH_LONG,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion arms: Int64 physical to narrower/different QDB type --
        (Encoding::Plain, _, ColumnTypeTag::Int) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i64, i32>::try_new(values_buffer, bufs, nulls::INT)?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Int) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i32, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::INT,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Int,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i64, i32>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::INT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Short) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i64, i16>::try_new(values_buffer, bufs, nulls::SHORT)?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Short) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i16, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::SHORT,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Short,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i64, i16>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::SHORT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Byte | ColumnTypeTag::Boolean) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i64, i8>::try_new(values_buffer, bufs, nulls::BYTE)?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Byte | ColumnTypeTag::Boolean) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<i8, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::BYTE,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Byte | ColumnTypeTag::Boolean,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<i64, i8>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::BYTE,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Double) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i64, f64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DOUBLE,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Double) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<f64, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DOUBLE,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Double,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::<i64, f64, _>::try_new(
                dict_page,
                PrimitiveConverter::new(),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::DOUBLE,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion: Int64 to Float (lossy widening) --
        (Encoding::Plain, _, ColumnTypeTag::Float) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<i64, f32>::try_new(values_buffer, bufs, nulls::FLOAT)?,
            )?;
            Ok(true)
        }
        (Encoding::DeltaBinaryPacked, _, ColumnTypeTag::Float) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut DeltaBinaryPackedDecoder::<f32, i64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::FLOAT,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Float,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::<i64, f32, _>::try_new(
                dict_page,
                PrimitiveConverter::new(),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::FLOAT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn decode_fixed_len_dispatch<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    values_buffer: &[u8],
    bufs: &mut ColumnChunkBuffers,
    column_type: ColumnType,
    len: usize,
    mode: DecodeModeContext<'_>,
) -> ParquetResult<bool> {
    match (len, column_type.tag()) {
        (16, ColumnTypeTag::Uuid) => match page.encoding() {
            Encoding::Plain => {
                decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                    page,
                    mode,
                    &mut PlainPrimitiveDecoder::<u128, u128, Int128ToUuidConverter>::try_new_with(
                        values_buffer,
                        bufs,
                        nulls::UUID,
                        Int128ToUuidConverter::new(),
                    )?,
                )?;
                Ok(true)
            }
            Encoding::RleDictionary | Encoding::PlainDictionary => {
                let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                    dict.ok_or_else(|| {
                        fmt_err!(
                            Unsupported,
                            "dictionary page required for dictionary encoding"
                        )
                    })?,
                    Int128ToUuidConverter::new(),
                )?;
                decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                    page,
                    mode,
                    &mut RleDictionaryDecoder::try_new(
                        values_buffer,
                        dict_decoder,
                        mode.source_row_count(),
                        nulls::UUID,
                        bufs,
                    )?,
                )?;
                Ok(true)
            }
            _ => Ok(false),
        },
        (
            src_len,
            ColumnTypeTag::Decimal8
            | ColumnTypeTag::Decimal16
            | ColumnTypeTag::Decimal32
            | ColumnTypeTag::Decimal64
            | ColumnTypeTag::Decimal128
            | ColumnTypeTag::Decimal256,
        ) => {
            match (page.encoding(), dict) {
                (Encoding::Plain, _) => decode_fixed_decimal_mode::<FILTERED, FILL_NULLS>(
                    page,
                    bufs,
                    values_buffer,
                    mode,
                    src_len,
                    column_type.tag(),
                )?,
                (Encoding::RleDictionary | Encoding::PlainDictionary, Some(dict_page)) => {
                    decode_fixed_decimal_dict_mode::<FILTERED, FILL_NULLS>(
                        page,
                        dict_page,
                        bufs,
                        values_buffer,
                        mode,
                        src_len,
                        column_type.tag(),
                    )?
                }
                _ => {
                    return Err(fmt_err!(
                        Unsupported,
                        "only Plain and dictionary encodings supported for FixedLenByteArray decimals, got {:?}",
                        page.encoding()
                    ))
                }
            }
            Ok(true)
        }
        _ => match (page.encoding(), len, column_type.tag()) {
            (Encoding::Plain, 16, ColumnTypeTag::Long128) => {
                decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                    page,
                    mode,
                    &mut PlainPrimitiveDecoder::<Long128, Long128>::try_new(
                        values_buffer,
                        bufs,
                        Long128::NULL,
                    )?,
                )?;
                Ok(true)
            }
            (Encoding::RleDictionary | Encoding::PlainDictionary, 16, ColumnTypeTag::Long128) => {
                let dict_decoder = BasePrimitiveDictDecoder::<Long128, Long128>::try_new(
                    dict.ok_or_else(|| {
                        fmt_err!(
                            Unsupported,
                            "dictionary page required for dictionary encoding"
                        )
                    })?,
                )?;
                decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                    page,
                    mode,
                    &mut RleDictionaryDecoder::try_new(
                        values_buffer,
                        dict_decoder,
                        mode.source_row_count(),
                        Long128::NULL,
                        bufs,
                    )?,
                )?;
                Ok(true)
            }
            (Encoding::Plain, 32, ColumnTypeTag::Long256) => {
                decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                    page,
                    mode,
                    &mut PlainPrimitiveDecoder::<Long256, Long256>::try_new(
                        values_buffer,
                        bufs,
                        Long256::NULL,
                    )?,
                )?;
                Ok(true)
            }
            (Encoding::RleDictionary | Encoding::PlainDictionary, 32, ColumnTypeTag::Long256) => {
                let dict_decoder = BasePrimitiveDictDecoder::<Long256, Long256>::try_new(
                    dict.ok_or_else(|| {
                        fmt_err!(
                            Unsupported,
                            "dictionary page required for dictionary encoding"
                        )
                    })?,
                )?;
                decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                    page,
                    mode,
                    &mut RleDictionaryDecoder::try_new(
                        values_buffer,
                        dict_decoder,
                        mode.source_row_count(),
                        Long256::NULL,
                        bufs,
                    )?,
                )?;
                Ok(true)
            }
            _ => Ok(false),
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_byte_array_dispatch<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    cached_dict: Option<CachedDict<'_>>,
    values_buffer: &[u8],
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    column_type: ColumnType,
    mode: DecodeModeContext<'_>,
) -> ParquetResult<bool> {
    let row_hi = mode.source_row_count();
    let row_count = mode.sliced_row_count();

    match column_type.tag() {
        ColumnTypeTag::Decimal8
        | ColumnTypeTag::Decimal16
        | ColumnTypeTag::Decimal32
        | ColumnTypeTag::Decimal64
        | ColumnTypeTag::Decimal128
        | ColumnTypeTag::Decimal256 => {
            match (page.encoding(), dict) {
                (Encoding::Plain, _) => decode_byte_array_decimal_mode::<FILTERED, FILL_NULLS>(
                    page,
                    bufs,
                    values_buffer,
                    mode,
                    column_type.tag(),
                )?,
                (Encoding::RleDictionary | Encoding::PlainDictionary, Some(dict_page)) => {
                    decode_byte_array_decimal_dict_mode::<FILTERED, FILL_NULLS>(
                        page,
                        dict_page,
                        bufs,
                        values_buffer,
                        mode,
                        column_type.tag(),
                    )?
                }
                _ => {
                    return Err(fmt_err!(
            Unsupported,
            "only Plain and dictionary encodings supported for ByteArray decimals, got {:?}",
            page.encoding()
        ))
                }
            }
            Ok(true)
        }
        ColumnTypeTag::String
        | ColumnTypeTag::Varchar
        | ColumnTypeTag::VarcharSlice
        | ColumnTypeTag::Symbol => {
            let encoding = page.encoding();
            let is_ascii = col_info.ascii.unwrap_or(false);
            match (encoding, dict, column_type.tag()) {
                (Encoding::DeltaLengthByteArray, _, ColumnTypeTag::String) => {
                    let mut slicer = DeltaLengthArraySlicer::try_new(values_buffer, row_count)?;
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, Utf16),
                    )?;
                    Ok(true)
                }
                (Encoding::DeltaLengthByteArray, _, ColumnTypeTag::Varchar) => {
                    let mut slicer = DeltaLengthArraySlicer::try_new(values_buffer, row_count)?;
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, Varchar),
                    )?;
                    Ok(true)
                }
                (
                    Encoding::RleDictionary | Encoding::PlainDictionary,
                    Some(dict_page),
                    ColumnTypeTag::Varchar,
                ) => {
                    if let Some(CachedDict::VarDict { spans, avg_key_len }) = cached_dict {
                        let dict_decoder =
                            CachedVarDict { buffer: dict_page.buffer, spans, avg_key_len };
                        let mut slicer = RleDictionarySlicer::try_new(
                            values_buffer,
                            dict_decoder,
                            row_hi,
                            row_count,
                        )?;
                        decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                            page,
                            mode,
                            &mut VarColumnSink::new(&mut slicer, bufs, Varchar),
                        )?;
                    } else {
                        let dict_decoder = BaseVarDictDecoder::try_new(dict_page)?;
                        let mut slicer = RleDictionarySlicer::try_new(
                            values_buffer,
                            dict_decoder,
                            row_hi,
                            row_count,
                        )?;
                        decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                            page,
                            mode,
                            &mut VarColumnSink::new(&mut slicer, bufs, Varchar),
                        )?;
                    }
                    Ok(true)
                }
                (
                    Encoding::RleDictionary | Encoding::PlainDictionary,
                    dict_page,
                    ColumnTypeTag::String,
                ) => {
                    let dict_page = dict_page.ok_or_else(|| {
                        fmt_err!(
                            Unsupported,
                            "dictionary page required for dictionary encoding"
                        )
                    })?;
                    if let Some(CachedDict::VarDict { spans, avg_key_len }) = cached_dict {
                        let dict_decoder =
                            CachedVarDict { buffer: dict_page.buffer, spans, avg_key_len };
                        let mut slicer = RleDictionarySlicer::try_new(
                            values_buffer,
                            dict_decoder,
                            row_hi,
                            row_count,
                        )?;
                        decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                            page,
                            mode,
                            &mut VarColumnSink::new(&mut slicer, bufs, Utf16),
                        )?;
                    } else {
                        let dict_decoder = BaseVarDictDecoder::try_new(dict_page)?;
                        let mut slicer = RleDictionarySlicer::try_new(
                            values_buffer,
                            dict_decoder,
                            row_hi,
                            row_count,
                        )?;
                        decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                            page,
                            mode,
                            &mut VarColumnSink::new(&mut slicer, bufs, Utf16),
                        )?;
                    }
                    Ok(true)
                }
                (Encoding::Plain, _, ColumnTypeTag::String) => {
                    let mut slicer = PlainVarSlicer::new(values_buffer, row_count);
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, Utf16),
                    )?;
                    Ok(true)
                }
                (Encoding::Plain, _, ColumnTypeTag::Varchar) => {
                    let mut slicer = PlainVarSlicer::new(values_buffer, row_count);
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, Varchar),
                    )?;
                    Ok(true)
                }
                (Encoding::DeltaByteArray, _, ColumnTypeTag::Varchar) => {
                    let mut slicer = DeltaBytesArraySlicer::try_new_with_resume(
                        values_buffer,
                        row_count,
                        page.delta_resume,
                    )?;
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, Varchar),
                    )?;
                    Ok(true)
                }
                (Encoding::DeltaLengthByteArray, _, ColumnTypeTag::VarcharSlice) => {
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut DeltaLAVarcharSliceDecoder::try_new(values_buffer, bufs, is_ascii)?,
                    )?;
                    Ok(true)
                }
                (
                    Encoding::RleDictionary | Encoding::PlainDictionary,
                    Some(dict_page),
                    ColumnTypeTag::VarcharSlice,
                ) => {
                    let mut decoder = match cached_dict {
                        Some(CachedDict::VarcharSliceAux(aux)) => {
                            RleDictVarcharSliceDecoder::try_new_with_cached_aux(
                                values_buffer,
                                aux,
                                bufs,
                            )?
                        }
                        _ => RleDictVarcharSliceDecoder::try_new(
                            values_buffer,
                            dict_page,
                            bufs,
                            is_ascii,
                        )?,
                    };
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(page, mode, &mut decoder)?;
                    Ok(true)
                }
                (Encoding::Plain, _, ColumnTypeTag::VarcharSlice) => {
                    let mut slicer = PlainVarSlicer::new(values_buffer, row_count);
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, VarcharSlice { is_ascii }),
                    )?;
                    Ok(true)
                }
                (Encoding::DeltaByteArray, _, ColumnTypeTag::VarcharSlice) => {
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut DeltaByteArrayVarcharSliceDecoder::try_new(
                            values_buffer,
                            bufs,
                            is_ascii,
                            page.delta_resume,
                        )?,
                    )?;
                    // the end of the chunk turns the places into addresses, see
                    // `fixup_varchar_slice_spill_pointers`
                    Ok(true)
                }
                (Encoding::RleDictionary, Some(dict_page), ColumnTypeTag::Symbol) => {
                    if col_info.format != Some(QdbMetaColFormat::LocalKeyIsGlobal) {
                        return Err(fmt_err!(
                            Unsupported,
                            "only special LocalKeyIsGlobal-encoded symbol columns are supported",
                        ));
                    }
                    let dict_decoder = RleLocalIsGlobalSymbolDictDecoder::new(dict_page);
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut RleDictionaryDecoder::try_new(
                            values_buffer,
                            dict_decoder,
                            row_hi,
                            nulls::SYMBOL,
                            bufs,
                        )?,
                    )?;
                    Ok(true)
                }
                _ => Ok(false),
            }
        }
        ColumnTypeTag::Binary | ColumnTypeTag::Array => {
            let encoding = page.encoding();
            match (encoding, dict, column_type.tag()) {
                (Encoding::Plain, _, ColumnTypeTag::Binary) => {
                    let mut slicer = PlainVarSlicer::new(values_buffer, row_count);
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, Binary),
                    )?;
                    Ok(true)
                }
                (Encoding::DeltaLengthByteArray, _, ColumnTypeTag::Binary) => {
                    let mut slicer = DeltaLengthArraySlicer::try_new(values_buffer, row_count)?;
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, Binary),
                    )?;
                    Ok(true)
                }
                (
                    Encoding::RleDictionary | Encoding::PlainDictionary,
                    Some(dict_page),
                    ColumnTypeTag::Binary,
                ) => {
                    if let Some(CachedDict::VarDict { spans, avg_key_len }) = cached_dict {
                        let dict_decoder =
                            CachedVarDict { buffer: dict_page.buffer, spans, avg_key_len };
                        let mut slicer = RleDictionarySlicer::try_new(
                            values_buffer,
                            dict_decoder,
                            row_hi,
                            row_count,
                        )?;
                        decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                            page,
                            mode,
                            &mut VarColumnSink::new(&mut slicer, bufs, Binary),
                        )?;
                    } else {
                        let dict_decoder = BaseVarDictDecoder::try_new(dict_page)?;
                        let mut slicer = RleDictionarySlicer::try_new(
                            values_buffer,
                            dict_decoder,
                            row_hi,
                            row_count,
                        )?;
                        decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                            page,
                            mode,
                            &mut VarColumnSink::new(&mut slicer, bufs, Binary),
                        )?;
                    }
                    Ok(true)
                }
                (Encoding::Plain, _, ColumnTypeTag::Array) => {
                    // raw array encoding
                    let mut slicer = PlainVarSlicer::new(values_buffer, row_count);
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, RawArray),
                    )?;
                    Ok(true)
                }
                (Encoding::DeltaLengthByteArray, _, ColumnTypeTag::Array) => {
                    let mut slicer = DeltaLengthArraySlicer::try_new(values_buffer, row_count)?;
                    decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                        page,
                        mode,
                        &mut VarColumnSink::new(&mut slicer, bufs, RawArray),
                    )?;
                    Ok(true)
                }
                _ => Ok(false),
            }
        }
        _ => Ok(false),
    }
}

fn decode_int96_dispatch<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    values_buffer: &[u8],
    bufs: &mut ColumnChunkBuffers,
    column_type: ColumnType,
    mode: DecodeModeContext<'_>,
) -> ParquetResult<bool> {
    let row_hi = mode.source_row_count();
    match (page.encoding(), dict, column_type.tag()) {
        (Encoding::Plain, _, ColumnTypeTag::Timestamp) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::TIMESTAMP,
                    Int96ToTimestampConverter::new(),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::PlainDictionary | Encoding::RleDictionary,
            Some(dict_page),
            ColumnTypeTag::Timestamp,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::<
                Int96Timestamp,
                i64,
                Int96ToTimestampConverter,
            >::try_new(dict_page, Int96ToTimestampConverter::new())?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::TIMESTAMP,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn decode_double_dispatch<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    values_buffer: &[u8],
    bufs: &mut ColumnChunkBuffers,
    column_type: ColumnType,
    mode: DecodeModeContext<'_>,
) -> ParquetResult<bool> {
    let row_hi = mode.source_row_count();
    let row_count = mode.sliced_row_count();

    match (page.encoding(), dict, column_type.tag()) {
        (Encoding::Plain, _, ColumnTypeTag::Double) => {
            clear_aux_buffers(bufs);

            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<f64>::try_new(values_buffer, bufs, f64::NAN)?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, ColumnTypeTag::Double) => {
            clear_aux_buffers(bufs);

            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::<f64>::try_new(values_buffer, bufs, f64::NAN)?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Double,
        ) => {
            clear_aux_buffers(bufs);

            let dict_decoder = BasePrimitiveDictDecoder::<f64, f64>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    f64::NAN,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Array) => {
            let mut slicer = DataPageFixedSlicer::<8>::new(values_buffer, row_count);
            decode_array_page::<_, FILL_NULLS>(page, mode, &mut slicer, bufs)?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Array,
        ) => {
            let dict_decoder = FixedDictDecoder::<8>::try_new(dict_page)?;
            // Zero-bit dictionaries repeat index 0 for each present element.
            // A single LIST row can consume up to num_values indices.
            let mut slicer = RleDictionarySlicer::try_new(
                values_buffer,
                dict_decoder,
                page.num_values(),
                row_count,
            )?;
            decode_array_page::<_, FILL_NULLS>(page, mode, &mut slicer, bufs)?;
            Ok(true)
        }
        // -- Type conversion arms: Double physical → narrower QDB type --
        (Encoding::Plain, _, ColumnTypeTag::Float) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<f64, f32>::try_new(values_buffer, bufs, nulls::FLOAT)?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, ColumnTypeTag::Float) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::<f64, f32>::try_new(
                    values_buffer,
                    bufs,
                    nulls::FLOAT,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Float,
        ) => {
            clear_aux_buffers(bufs);
            let dict_decoder = ConvertablePrimitiveDictDecoder::<f64, f32, _>::try_new(
                dict_page,
                PrimitiveConverter::new(),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::FLOAT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::Plain,
            _,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::LONG,
                    FloatToIntRangeCheckConverter::<f64, i64, true>::new(
                        nulls::LONG,
                        F64_MAX_SAFE_FOR_I64,
                        i64::MIN as f64,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            clear_aux_buffers(bufs);
            let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                dict_page,
                FloatToIntRangeCheckConverter::<f64, i64, true>::new(
                    nulls::LONG,
                    F64_MAX_SAFE_FOR_I64,
                    i64::MIN as f64,
                ),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::LONG,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, ColumnTypeTag::Int) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::INT,
                    FloatToIntRangeCheckConverter::<f64, i32, true>::new(
                        nulls::INT,
                        i32::MAX as f64,
                        i32::MIN as f64,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Int,
        ) => {
            clear_aux_buffers(bufs);
            let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                dict_page,
                FloatToIntRangeCheckConverter::<f64, i32, true>::new(
                    nulls::INT,
                    i32::MAX as f64,
                    i32::MIN as f64,
                ),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::INT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion: Double → Short (range-checked) --
        (Encoding::Plain, _, ColumnTypeTag::Short) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::SHORT,
                    FloatToIntRangeCheckConverter::<f64, i16>::new(
                        nulls::SHORT,
                        i16::MAX as f64,
                        i16::MIN as f64,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Short,
        ) => {
            clear_aux_buffers(bufs);
            let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                dict_page,
                FloatToIntRangeCheckConverter::<f64, i16>::new(
                    nulls::SHORT,
                    i16::MAX as f64,
                    i16::MIN as f64,
                ),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::SHORT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion: Double → Byte/Boolean (range-checked) --
        (Encoding::Plain, _, ColumnTypeTag::Byte | ColumnTypeTag::Boolean) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::BYTE,
                    FloatToIntRangeCheckConverter::<f64, i8>::new(
                        nulls::BYTE,
                        i8::MAX as f64,
                        i8::MIN as f64,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            ColumnTypeTag::Byte | ColumnTypeTag::Boolean,
        ) => {
            clear_aux_buffers(bufs);
            let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                dict_page,
                FloatToIntRangeCheckConverter::<f64, i8>::new(
                    nulls::BYTE,
                    i8::MAX as f64,
                    i8::MIN as f64,
                ),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::BYTE,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::ByteStreamSplit,
            _,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::LONG,
                    FloatToIntRangeCheckConverter::<f64, i64, true>::new(
                        nulls::LONG,
                        F64_MAX_SAFE_FOR_I64,
                        i64::MIN as f64,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, ColumnTypeTag::Int) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::INT,
                    FloatToIntRangeCheckConverter::<f64, i32, true>::new(
                        nulls::INT,
                        i32::MAX as f64,
                        i32::MIN as f64,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, ColumnTypeTag::Short) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::SHORT,
                    FloatToIntRangeCheckConverter::<f64, i16>::new(
                        nulls::SHORT,
                        i16::MAX as f64,
                        i16::MIN as f64,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, ColumnTypeTag::Byte | ColumnTypeTag::Boolean) => {
            clear_aux_buffers(bufs);
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::BYTE,
                    FloatToIntRangeCheckConverter::<f64, i8>::new(
                        nulls::BYTE,
                        i8::MAX as f64,
                        i8::MIN as f64,
                    ),
                )?,
            )?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_other_fixed_dispatch<const FILTERED: bool, const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    values_buffer: &[u8],
    bufs: &mut ColumnChunkBuffers,
    column_type: ColumnType,
    typ: PhysicalType,
    mode: DecodeModeContext<'_>,
    top_rows: TopRowsSink<'_>,
) -> ParquetResult<bool> {
    let row_hi = mode.source_row_count();
    clear_aux_buffers(bufs);
    match (page.encoding(), dict, typ, column_type.tag()) {
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            PhysicalType::Float,
            ColumnTypeTag::Float,
        ) => {
            let dict_decoder = BasePrimitiveDictDecoder::<f32, f32>::try_new(dict_page)?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    f32::NAN,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, PhysicalType::Float, ColumnTypeTag::Float) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<f32>::try_new(values_buffer, bufs, f32::NAN)?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, PhysicalType::Float, ColumnTypeTag::Float) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::<f32>::try_new(values_buffer, bufs, f32::NAN)?,
            )?;
            Ok(true)
        }
        (Encoding::Plain, _, PhysicalType::Boolean, ColumnTypeTag::Boolean) => {
            let first_row = bufs.data_vec.len();
            decode_page0_top_rows::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainBooleanDecoder::new(values_buffer, bufs, 0),
                top_rows,
                first_row,
            )?;
            Ok(true)
        }
        (Encoding::Rle, _, PhysicalType::Boolean, ColumnTypeTag::Boolean) => {
            let first_row = bufs.data_vec.len();
            decode_page0_top_rows::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleBooleanDecoder::try_new(values_buffer, row_hi, bufs, 0)?,
                top_rows,
                first_row,
            )?;
            Ok(true)
        }
        // -- Type conversion arms: Float physical → wider/different QDB type --
        (Encoding::Plain, _, PhysicalType::Float, ColumnTypeTag::Double) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::<f32, f64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DOUBLE,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, PhysicalType::Float, ColumnTypeTag::Double) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::<f32, f64>::try_new(
                    values_buffer,
                    bufs,
                    nulls::DOUBLE,
                )?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, PhysicalType::Float, ColumnTypeTag::Int) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::INT,
                    FloatToIntRangeCheckConverter::<f32, i32, true>::new(
                        nulls::INT,
                        F32_MAX_SAFE_FOR_I32,
                        i32::MIN as f32,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::ByteStreamSplit,
            _,
            PhysicalType::Float,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::LONG,
                    FloatToIntRangeCheckConverter::<f32, i64, true>::new(
                        nulls::LONG,
                        F32_MAX_SAFE_FOR_I64,
                        i64::MIN as f32,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (Encoding::ByteStreamSplit, _, PhysicalType::Float, ColumnTypeTag::Short) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::SHORT,
                    FloatToIntRangeCheckConverter::<f32, i16>::new(
                        nulls::SHORT,
                        i16::MAX as f32,
                        i16::MIN as f32,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::ByteStreamSplit,
            _,
            PhysicalType::Float,
            ColumnTypeTag::Byte | ColumnTypeTag::Boolean,
        ) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut ByteStreamSplitDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::BYTE,
                    FloatToIntRangeCheckConverter::<f32, i8>::new(
                        nulls::BYTE,
                        i8::MAX as f32,
                        i8::MIN as f32,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            PhysicalType::Float,
            ColumnTypeTag::Double,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::<f32, f64, _>::try_new(
                dict_page,
                PrimitiveConverter::new(),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::DOUBLE,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion: Float → Int (range-checked) --
        (Encoding::Plain, _, PhysicalType::Float, ColumnTypeTag::Int) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::INT,
                    FloatToIntRangeCheckConverter::<f32, i32, true>::new(
                        nulls::INT,
                        F32_MAX_SAFE_FOR_I32,
                        i32::MIN as f32,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            PhysicalType::Float,
            ColumnTypeTag::Int,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                dict_page,
                FloatToIntRangeCheckConverter::<f32, i32, true>::new(
                    nulls::INT,
                    F32_MAX_SAFE_FOR_I32,
                    i32::MIN as f32,
                ),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::INT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion: Float → Long/Date/Timestamp (range-checked) --
        (
            Encoding::Plain,
            _,
            PhysicalType::Float,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::LONG,
                    FloatToIntRangeCheckConverter::<f32, i64, true>::new(
                        nulls::LONG,
                        F32_MAX_SAFE_FOR_I64,
                        i64::MIN as f32,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            PhysicalType::Float,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                dict_page,
                FloatToIntRangeCheckConverter::<f32, i64, true>::new(
                    nulls::LONG,
                    F32_MAX_SAFE_FOR_I64,
                    i64::MIN as f32,
                ),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::LONG,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion: Float → Short (range-checked) --
        (Encoding::Plain, _, PhysicalType::Float, ColumnTypeTag::Short) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::SHORT,
                    FloatToIntRangeCheckConverter::<f32, i16>::new(
                        nulls::SHORT,
                        i16::MAX as f32,
                        i16::MIN as f32,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            PhysicalType::Float,
            ColumnTypeTag::Short,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                dict_page,
                FloatToIntRangeCheckConverter::<f32, i16>::new(
                    nulls::SHORT,
                    i16::MAX as f32,
                    i16::MIN as f32,
                ),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::SHORT,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        // -- Type conversion: Float → Byte/Boolean (range-checked) --
        (Encoding::Plain, _, PhysicalType::Float, ColumnTypeTag::Byte | ColumnTypeTag::Boolean) => {
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut PlainPrimitiveDecoder::try_new_with(
                    values_buffer,
                    bufs,
                    nulls::BYTE,
                    FloatToIntRangeCheckConverter::<f32, i8>::new(
                        nulls::BYTE,
                        i8::MAX as f32,
                        i8::MIN as f32,
                    ),
                )?,
            )?;
            Ok(true)
        }
        (
            Encoding::RleDictionary | Encoding::PlainDictionary,
            Some(dict_page),
            PhysicalType::Float,
            ColumnTypeTag::Byte | ColumnTypeTag::Boolean,
        ) => {
            let dict_decoder = ConvertablePrimitiveDictDecoder::try_new(
                dict_page,
                FloatToIntRangeCheckConverter::<f32, i8>::new(
                    nulls::BYTE,
                    i8::MAX as f32,
                    i8::MIN as f32,
                ),
            )?;
            decode_page0_mode::<_, FILTERED, FILL_NULLS>(
                page,
                mode,
                &mut RleDictionaryDecoder::try_new(
                    values_buffer,
                    dict_decoder,
                    row_hi,
                    nulls::BYTE,
                    bufs,
                )?,
            )?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Decodes the rows `[row_lo, row_hi)` of a page.
pub(super) fn decode_page0<T: Pushable>(
    page: &DataPage,
    row_lo: usize,
    row_hi: usize,
    sink: &mut T,
) -> ParquetResult<()> {
    let start = page.start(row_lo);
    sink.resume(start.values)?;
    let out_rows = row_hi - row_lo;
    sink.reserve_partial(
        out_rows,
        out_rows,
        page.num_values().saturating_sub(start.levels.rows),
    )?;
    // the values that the sink is behind
    let mut read = start.values.values;
    let Some(levels) = definition_levels(page)? else {
        sink.skip(row_lo - read)?;
        sink.push_slice(row_hi - row_lo)?;
        page.stop(row_hi, || (LevelPosition::default(), sink.position(row_hi)));
        return Ok(());
    };
    let mut runs = NullRuns::new(levels, start.levels)?;
    let mut merged = None;
    // the values of the rows before the run
    let mut values = start.levels.values;
    loop {
        // a sink that does not spread the values gets the runs one by one anyway
        let run = match T::SPREADS {
            true => runs.next_merged(row_hi, &mut merged)?,
            false => runs.next(row_hi)?,
        };
        let Some((run_row, run)) = run else {
            break;
        };
        let passed = row_lo.saturating_sub(run_row).min(run.len());
        match run {
            HybridEncoded::Bitmap(bits, length) => {
                values += count_ones_in_bitmap(bits, 0, passed);
                if passed < length {
                    sink.skip(values - read)?;
                    values += decode_bitmap_runs(bits, passed, length - passed, sink)?;
                    read = values;
                }
            }
            HybridEncoded::Repeated(true, length) => {
                values += length;
                if passed < length {
                    sink.skip(values - (length - passed) - read)?;
                    sink.push_slice(length - passed)?;
                    read = values;
                }
            }
            HybridEncoded::Repeated(false, length) => {
                if passed < length {
                    sink.push_nulls(length - passed)?;
                }
            }
        }
    }
    page.stop(row_hi, || (runs.stop(row_hi, values), sink.position(read)));
    Ok(())
}

/// The runs of the definition levels of a page, from a position on.
struct NullRuns<'a> {
    levels: &'a [u8],
    /// The first row of the last run read, and its rows.
    row: usize,
    rows: usize,
    /// The level of each of its rows, unless it is bit-packed.
    level: Option<bool>,
    /// Where it starts in `levels`, and where it ends. The bits of a bit-packed run lie before `end`.
    offset: usize,
    end: usize,
    /// Whether it was read and is still to be returned.
    is_ahead: bool,
}

/// The rows of a run of one level that is worth a call of the sink of its own. Shorter ones that follow
/// each other are merged into one bitmap.
const LONG_RUN: usize = 256;

/// [`LONG_RUN`] for a bit-packed run. Those of other writers hold up to 504 rows, as many as a header of
/// one byte can tell, and a page of them is one bitmap after the other.
const LONG_BITMAP: usize = 512;

impl<'a> NullRuns<'a> {
    fn new(levels: &'a [u8], start: LevelPosition) -> ParquetResult<Self> {
        let bytes = start.bits / 8;
        if levels
            .get(start.offset..)
            .is_none_or(|rest| rest.len() < bytes)
        {
            return Err(fmt_err!(
                Layout,
                "position {} is outside the {} bytes of the definition levels",
                start.offset,
                levels.len()
            ));
        }
        // the levels left of a bit-packed run are the first run
        Ok(Self {
            levels,
            row: start.rows,
            rows: 8 * bytes,
            level: None,
            offset: start.offset,
            end: start.offset + bytes,
            is_ahead: bytes > 0,
        })
    }

    /// Reads the run behind the last one, which ends before row `row_hi`.
    #[inline(always)]
    fn read(&mut self, row_hi: usize) -> ParquetResult<()> {
        self.row += self.rows;
        self.offset = self.end;
        let bytes = self.levels.get(self.end..).unwrap_or_default();
        let (header, header_bytes) = match bytes.first() {
            Some(&byte) if byte < 0x80 => (byte as usize, 1),
            _ => {
                let (header, header_bytes) = uleb128::decode(bytes)?;
                (header as usize, header_bytes)
            }
        };
        let left = bytes.len() - header_bytes;
        let Some(&level) = bytes.get(header_bytes) else {
            return Err(fmt_err!(
                Layout,
                "the definition levels of the page end at row {}, before row {row_hi}",
                self.row
            ));
        };
        let count = header >> 1;
        let run_bytes = if header & 1 != 0 {
            let run_bytes = count.min(left);
            (self.level, self.rows) = (None, 8 * run_bytes);
            run_bytes
        } else {
            (self.level, self.rows) = (Some(level == 1), count);
            1
        };
        self.end += header_bytes + run_bytes;
        Ok(())
    }

    /// The next run, cut at row `row_hi`, and its first row, if that is before `row_hi`.
    #[inline(always)]
    fn next(&mut self, row_hi: usize) -> ParquetResult<Option<(usize, HybridEncoded<'a>)>> {
        if !self.is_ahead {
            if self.rows >= row_hi - self.row {
                return Ok(None);
            }
            self.read(row_hi)?;
        }
        self.is_ahead = false;
        let rows = self.rows.min(row_hi - self.row);
        let run = match self.level {
            Some(level) => HybridEncoded::Repeated(level, rows),
            None => HybridEncoded::Bitmap(&self.levels[self.end - self.rows / 8..self.end], rows),
        };
        Ok(Some((self.row, run)))
    }

    /// Whether the last run read is worth a call of the sink of its own.
    #[inline(always)]
    fn is_long(&self) -> bool {
        self.rows
            >= if self.level.is_some() {
                LONG_RUN
            } else {
                LONG_BITMAP
            }
    }

    /// [`NullRuns::next`], but for short runs that follow each other: they come as one bitmap, which
    /// lies in `merged`.
    #[inline(always)]
    fn next_merged<'b>(
        &mut self,
        row_hi: usize,
        merged: &'b mut Option<LevelBits>,
    ) -> ParquetResult<Option<(usize, HybridEncoded<'b>)>>
    where
        'a: 'b,
    {
        let run = self.next(row_hi)?;
        if self.is_long() || self.rows >= row_hi - self.row {
            return Ok(run);
        }
        let row = self.row;
        let merged = merged.get_or_insert_with(LevelBits::new);
        self.merge(row_hi, merged)?;
        Ok(Some((
            row,
            HybridEncoded::Bitmap(merged.bytes(), merged.len),
        )))
    }

    /// Makes `merged` the levels of the last run and of the short ones behind it, up to row `row_hi`.
    #[inline(never)]
    fn merge(&mut self, row_hi: usize, merged: &mut LevelBits) -> ParquetResult<()> {
        merged.clear();
        loop {
            let rows = self.rows.min(row_hi - self.row);
            for row in (0..rows).step_by(64) {
                let levels = match self.level {
                    Some(true) => u64::MAX,
                    Some(false) => 0,
                    // of the bytes behind the run no level is taken
                    None => bits_from(self.levels, self.end - self.rows / 8 + row / 8),
                };
                merged.push(levels, (rows - row).min(64));
            }
            if self.rows >= row_hi - self.row {
                return Ok(());
            }
            self.merge_short(row_hi, merged);
            if merged.len > LevelBits::ROWS - LONG_BITMAP {
                return Ok(());
            }
            self.read(row_hi)?;
            if self.is_long() {
                self.is_ahead = true;
                return Ok(());
            }
        }
    }

    /// Adds the runs behind the last one to `merged` up to one that [`NullRuns::merge`] has to look at:
    /// one that is long, reaches row `row_hi`, or lies in the last bytes.
    #[inline(always)]
    fn merge_short(&mut self, row_hi: usize, merged: &mut LevelBits) {
        let (mut row, mut offset) = (self.row + self.rows, self.end);
        // no run may end behind this row, so that there is room for its levels
        let end = row_hi.min(row + LevelBits::ROWS - merged.len);
        while let Some(bytes) = self.levels.get(offset..offset + size_of::<u64>()) {
            // the header and the first bytes of the levels
            let word = bits_from(bytes, 0);
            let header = word as usize & 0xff;
            let count = header >> 1;
            let is_packed = header & 1 != 0;
            let (levels, rows, run_bytes) = if is_packed {
                (word >> 8, 8 * count, count)
            } else {
                let is_set = word >> 8 & 0xff == 1;
                (if is_set { u64::MAX } else { 0 }, count, 1)
            };
            // a header of more bytes, or of no row, or more levels than the word holds
            if header.wrapping_sub(2) >= 0x7e || run_bytes >= size_of::<u64>() || row + rows >= end
            {
                break;
            }
            merged.push(levels, rows);
            row += rows;
            offset += 1 + run_bytes;
        }
        // the next run is still to be read
        (self.row, self.rows, self.level) = (row, 0, None);
        (self.offset, self.end) = (offset, offset);
    }

    /// Where the runs of the rows from `row_hi` on start, once all before it are returned. `values`
    /// rows before it have a value.
    fn stop(&self, row_hi: usize, values: usize) -> LevelPosition {
        let passed = row_hi - self.row;
        match self.level {
            // the header of a repeated level tells how many of its rows are left
            Some(level) => LevelPosition {
                rows: self.row,
                values: values - if level { passed } else { 0 },
                offset: self.offset,
                bits: 0,
            },
            None => {
                let bits = self.rows - passed / 8 * 8;
                let offset = self.end - bits / 8;
                let last = passed % 8;
                LevelPosition {
                    rows: row_hi - last,
                    values: values - count_ones_in_bitmap(&self.levels[offset..], 0, last),
                    offset,
                    bits,
                }
            }
        }
    }
}

/// The definition levels of some rows, a bit for each.
struct LevelBits {
    /// The bits behind `len` are clear in the word of the first of them.
    words: [u64; Self::ROWS / 64 + 1],
    len: usize,
}

impl LevelBits {
    const ROWS: usize = 2048;

    fn new() -> Self {
        Self { words: [0; Self::ROWS / 64 + 1], len: 0 }
    }

    fn clear(&mut self) {
        self.words[0] = 0;
        self.len = 0;
    }

    /// Adds the first `rows` of `levels`: from 1 to 64, and no more than there is room for.
    #[inline(always)]
    fn push(&mut self, levels: u64, rows: usize) {
        let levels = levels & (u64::MAX >> (64 - rows));
        let (word, bit) = (self.len / 64, self.len % 64);
        let words = &mut self.words[word..word + 2];
        words[0] |= levels << bit;
        words[1] = levels >> 1 >> (63 - bit);
        self.len += rows;
    }

    /// The bits, up to the end of the last word.
    fn bytes(&self) -> &[u8] {
        bytes_of(&self.words[..self.len.div_ceil(64)])
    }
}

/// The bytes of the words of a bitmap.
fn bytes_of(words: &[u64]) -> &[u8] {
    // SAFETY: the memory of the words, which are little-endian on every target of the kernels.
    unsafe { std::slice::from_raw_parts(words.as_ptr().cast(), size_of_val(words)) }
}

/// Pushes `count` rows, which have a value where their bits are set, from bit `offset` of `bits` on: run
/// by run, or, where short runs follow each other and the sink has a way to, all of them at once.
/// Returns how many of the rows have a value.
#[inline]
fn decode_bitmap_runs<T: Pushable>(
    bits: &[u8],
    offset: usize,
    count: usize,
    sink: &mut T,
) -> ParquetResult<usize> {
    let end = offset + count;
    let mut values = 0;
    let mut pos = offset;
    // the rows before `pos` that are not pushed yet: some with a value, or some without one
    let (mut set, mut clear) = (0, 0);
    while pos < end {
        // the whole words that continue the run; `pos` is at a byte once there is one
        if set + clear > 0 {
            let (run, solid) = if set > 0 {
                (&mut set, u64::MAX)
            } else {
                (&mut clear, 0)
            };
            while end - pos >= 64 && bits_from(bits, pos / 8) == solid {
                *run += 64;
                pos += 64;
            }
            if pos == end {
                break;
            }
        }
        let (word, rows) = rows_at(bits, pos, end);
        if T::SPREADS && has_many_runs(word) {
            if set > 0 {
                sink.push_slice(set)?;
            } else if clear > 0 {
                sink.push_nulls(clear)?;
            }
            let rows = sparse_rows_at(bits, pos, end);
            sink.push_sparse(rows, Values::Next(rows.values))?;
            values += set + rows.values;
            (set, clear) = (0, 0);
            pos += rows.len;
            continue;
        }
        pos += rows;
        let (mut word, mut left) = (word, rows);
        while left > 0 {
            // the bits behind the rows are clear
            let length = if word & 1 != 0 {
                if clear > 0 {
                    sink.push_nulls(clear)?;
                    clear = 0;
                }
                let length = word.trailing_ones() as usize;
                set += length;
                length
            } else {
                if set > 0 {
                    sink.push_slice(set)?;
                    values += set;
                    set = 0;
                }
                let length = (word.trailing_zeros() as usize).min(left);
                clear += length;
                length
            };
            left -= length;
            word = word.unbounded_shr(length as u32);
        }
    }
    if set > 0 {
        sink.push_slice(set)?;
    } else if clear > 0 {
        sink.push_nulls(clear)?;
    }
    Ok(values + set)
}

/// How many rows between two words with many runs are not worth an end of the rows pushed at once.
const SPARSE_GAP: usize = 128;

/// The rows from bit `pos` on, up to the last word with many runs before a gap or before `end`. The
/// first word has many runs.
fn sparse_rows_at(bits: &[u8], pos: usize, end: usize) -> SparseRows<'_> {
    let mut sparse = SparseRows { bits, offset: pos, len: 0, values: 0 };
    let (mut at, mut values) = (pos, 0);
    while at < end && at - (pos + sparse.len) <= SPARSE_GAP {
        let (word, rows) = rows_at(bits, at, end);
        at += rows;
        values += word.count_ones() as usize;
        if has_many_runs(word) {
            (sparse.len, sparse.values) = (at - pos, values);
        }
    }
    sparse
}

/// The bits of the rows from bit `pos` on, up to `end` and to the end of the 64 bits from the byte of
/// `pos` on, and how many rows they are. The other bits are clear.
#[inline(always)]
pub(crate) fn rows_at(bits: &[u8], pos: usize, end: usize) -> (u64, usize) {
    let rows = (64 - pos % 8).min(end - pos);
    let word = bits_from(bits, pos / 8) >> (pos % 8);
    (word & (u64::MAX >> (64 - rows)), rows)
}

/// Whether more than two runs start in the rows of a word. To push the runs one by one then costs more
/// than to push all the values and spread them.
#[inline(always)]
fn has_many_runs(word: u64) -> bool {
    let starts = word ^ word << 1;
    let others = starts & starts.wrapping_sub(1);
    others & others.wrapping_sub(1) != 0
}

#[allow(clippy::too_many_arguments)]
pub(super) fn decode_page0_filtered<T: Pushable, const FILL_NULLS: bool>(
    page: &DataPage,
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    sink: &mut T,
) -> ParquetResult<()> {
    if FILL_NULLS {
        fill_page_rows(
            page,
            page_row_start,
            page_row_count,
            row_group_lo,
            row_lo,
            row_hi,
            rows_filter,
            sink,
        )
    } else {
        // the row that the filter names when it means the first row of the page
        let first_row = page_row_start as i64 - row_group_lo as i64;
        pack_page_rows(page, page_row_count, first_row, rows_filter, sink)
    }
}

/// Pushes rows `[row_lo, row_hi)` of a page: the value of each row that `rows_filter` names,
/// ascending, and a NULL for the others. `page_row_start` is the first row of the page.
#[allow(clippy::too_many_arguments)]
fn fill_page_rows<T: Pushable>(
    page: &DataPage,
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    sink: &mut T,
) -> ParquetResult<()> {
    let output_count = row_hi - row_lo;
    sink.reserve_partial(output_count, rows_filter.len(), page_row_count)?;
    if rows_filter.is_empty() {
        sink.push_nulls(output_count)?;
        return Ok(());
    }
    let first_row = page_row_start as i64 - row_group_lo as i64;
    let page_end = first_row.saturating_add(page_row_count as i64);
    validate_page_filter_rows(rows_filter, first_row, page_end)?;

    let mut filter_idx = 0usize;
    let filter_len = rows_filter.len();
    let mut output_row = row_lo;

    if let Some(levels) = definition_levels(page)? {
        let mut current_row = 0usize;
        let mut runs = NullRuns::new(levels, LevelPosition::default())?;

        while let Some((_, run)) = runs.next(row_hi)? {
            match run {
                HybridEncoded::Bitmap(values, length) => {
                    let run_end_in_page = current_row + length;
                    if run_end_in_page <= row_lo {
                        sink.skip(count_ones_in_bitmap(values, 0, length))?;
                        current_row += length;
                        continue;
                    }
                    let mut bit_offset = row_lo.saturating_sub(current_row);
                    sink.skip(count_ones_in_bitmap(values, 0, bit_offset))?;

                    while output_row < row_hi && (current_row + bit_offset) < run_end_in_page {
                        let abs_row = page_row_start + current_row + bit_offset;
                        while filter_idx < filter_len
                            && (rows_filter[filter_idx] as usize + row_group_lo) < abs_row
                        {
                            filter_idx += 1;
                        }
                        let gap = if filter_idx < filter_len {
                            (rows_filter[filter_idx] as usize + row_group_lo) - abs_row
                        } else {
                            row_hi - output_row
                        };
                        let bulk = gap
                            .min(row_hi - output_row)
                            .min(run_end_in_page - (current_row + bit_offset));
                        if bulk > 0 {
                            sink.skip(count_ones_in_bitmap(values, bit_offset, bulk))?;
                            sink.push_nulls(bulk)?;
                            bit_offset += bulk;
                            output_row += bulk;
                            continue;
                        }
                        if get_bit_at(values, bit_offset) {
                            sink.push()?;
                        } else {
                            sink.push_null()?;
                        }
                        filter_idx += 1;
                        bit_offset += 1;
                        output_row += 1;
                    }

                    if bit_offset < length {
                        sink.skip(count_ones_in_bitmap(
                            values,
                            bit_offset,
                            length - bit_offset,
                        ))?;
                    }
                    current_row += length;
                }
                HybridEncoded::Repeated(is_set, length) => {
                    let run_end_in_page = current_row + length;
                    if run_end_in_page <= row_lo {
                        if is_set {
                            sink.skip(length)?;
                        }
                        current_row += length;
                        continue;
                    }
                    let mut row_offset = row_lo.saturating_sub(current_row);
                    if is_set {
                        sink.skip(row_offset)?;
                    }

                    while output_row < row_hi && (current_row + row_offset) < run_end_in_page {
                        let abs_row = page_row_start + current_row + row_offset;
                        while filter_idx < filter_len
                            && (rows_filter[filter_idx] as usize + row_group_lo) < abs_row
                        {
                            filter_idx += 1;
                        }
                        let gap = if filter_idx < filter_len {
                            (rows_filter[filter_idx] as usize + row_group_lo) - abs_row
                        } else {
                            row_hi - output_row
                        };
                        let bulk = gap
                            .min(row_hi - output_row)
                            .min(run_end_in_page - (current_row + row_offset));
                        if bulk > 0 {
                            if is_set {
                                sink.skip(bulk)?;
                            }
                            sink.push_nulls(bulk)?;
                            row_offset += bulk;
                            output_row += bulk;
                            continue;
                        }
                        if is_set {
                            sink.push()?;
                        } else {
                            sink.push_null()?;
                        }
                        filter_idx += 1;
                        row_offset += 1;
                        output_row += 1;
                    }

                    if is_set && row_offset < length {
                        sink.skip(length - row_offset)?;
                    }
                    current_row += length;
                }
            };
        }
    } else {
        // No null bitmap - all values are non-null
        let mut page_row = row_lo;
        sink.skip(row_lo)?;

        while output_row < row_hi {
            let abs_row = page_row_start + page_row;
            while filter_idx < filter_len
                && (rows_filter[filter_idx] as usize + row_group_lo) < abs_row
            {
                filter_idx += 1;
            }
            let gap = if filter_idx < filter_len {
                (rows_filter[filter_idx] as usize + row_group_lo) - abs_row
            } else {
                row_hi - output_row
            };
            let bulk = gap.min(row_hi - output_row);
            if bulk > 0 {
                sink.skip(bulk)?;
                sink.push_nulls(bulk)?;
                page_row += bulk;
                output_row += bulk;
                continue;
            }
            sink.push()?;
            filter_idx += 1;
            page_row += 1;
            output_row += 1;
        }

        if page_row < page_row_count {
            sink.skip(page_row_count - page_row)?;
        }
    }
    Ok(())
}

/// Pushes the rows of a page that `rows` names, ascending, and nothing for the others. `first_row`
/// is the first row of the page.
fn pack_page_rows<T: Pushable>(
    page: &DataPage,
    page_row_count: usize,
    first_row: i64,
    rows: &[i64],
    sink: &mut T,
) -> ParquetResult<()> {
    let page_end = first_row.saturating_add(page_row_count as i64);
    let (Some(&first), Some(&last)) = (rows.first(), rows.last()) else {
        return Ok(());
    };
    validate_page_filter_rows(rows, first_row, page_end)?;
    let row_hi = (last - first_row) as usize + 1;
    let start = page.start((first - first_row) as usize);
    sink.resume(start.values)?;
    sink.reserve_partial(
        rows.len(),
        rows.len(),
        page_row_count.saturating_sub(start.levels.rows),
    )?;
    // the values that the sink is behind
    let mut read = start.values.values;
    let Some(levels) = definition_levels(page)? else {
        push_run_rows(rows, first_row, row_hi, 0, &mut read, sink)?;
        page.stop(row_hi, || (LevelPosition::default(), sink.position(read)));
        return Ok(());
    };
    let mut runs = NullRuns::new(levels, start.levels)?;
    let mut merged = None;
    let mut rows = rows;
    // the values of the rows before the run
    let mut values = start.levels.values;
    // the values behind the last row stay encoded
    while let Some((run_row, run)) = runs.next_merged(row_hi, &mut merged)? {
        let run_row = first_row + run_row as i64;
        let pushed = match run {
            HybridEncoded::Bitmap(bits, length) => {
                let (pushed, run_values) =
                    push_bitmap_rows(rows, run_row, bits, length, values, &mut read, sink)?;
                values += run_values;
                pushed
            }
            HybridEncoded::Repeated(true, length) => {
                let pushed = push_run_rows(rows, run_row, length, values, &mut read, sink)?;
                values += length;
                pushed
            }
            HybridEncoded::Repeated(false, length) => {
                let nulls = rows_of_run(rows, run_row, length).len();
                if nulls > 0 {
                    sink.push_nulls(nulls)?;
                }
                nulls
            }
        };
        rows = &rows[pushed..];
    }
    page.stop(row_hi, || (runs.stop(row_hi, values), sink.position(read)));
    Ok(())
}

/// Validates that `rows` are non-negative, strictly ascending, and within `[first_row, page_end)`.
#[inline]
fn validate_page_filter_rows(rows: &[i64], first_row: i64, page_end: i64) -> ParquetResult<()> {
    let (Some(&first), Some(&last)) = (rows.first(), rows.last()) else {
        return Ok(());
    };
    let min_row = first_row.max(0);
    // negative where a row is, or does not follow the one before it: only with a negative row can
    // the difference wrap
    let mut sign = first;
    for pair in rows.array_windows::<2>() {
        sign |= pair[1].wrapping_sub(pair[0]).wrapping_sub(1) | pair[1];
    }
    if sign < 0 || first < min_row || last >= page_end {
        check_rows(rows, min_row, page_end)?;
    }
    Ok(())
}

/// An error unless the rows ascend within `[first_row, page_end)`.
#[cold]
fn check_rows(rows: &[i64], first_row: i64, page_end: i64) -> ParquetResult<()> {
    let mut min_row = first_row;
    for &row in rows {
        if row < min_row || row >= page_end {
            return Err(fmt_err!(
                InvalidLayout,
                "row filter index {} is out of ascending page bounds [{}..{})",
                row,
                min_row,
                page_end
            ));
        }
        min_row = row + 1;
    }
    Ok(())
}

/// Pushes the values of the first of `rows` that lie in a run of `length` rows without a NULL,
/// whose first one is `run_row` and has value `run_value` of the page, and returns how many of the
/// rows do. The sink is behind `read` values.
#[inline(always)]
fn push_run_rows<T: Pushable>(
    rows: &[i64],
    run_row: i64,
    length: usize,
    run_value: usize,
    read: &mut usize,
    sink: &mut T,
) -> ParquetResult<usize> {
    let rows = rows_of_run(rows, run_row, length);
    let Some(&last) = rows.last() else {
        return Ok(0);
    };
    // the rows number the values: the one that the sink reads next has the number of this row
    let next = run_row + *read as i64 - run_value as i64;
    sink.push_values(Values::Numbers { numbers: rows, next })?;
    *read = run_value + (last - run_row) as usize + 1;
    Ok(rows.len())
}

/// The first of `rows` that lie in a run of `length` rows whose first one is `run_row`.
#[inline(always)]
fn rows_of_run(rows: &[i64], run_row: i64, length: usize) -> &[i64] {
    let end = run_row + length as i64;
    match rows.last() {
        Some(&last) if last >= end => &rows[..rows.partition_point(|&row| row < end)],
        _ => rows,
    }
}

/// How many rows of a filter [`push_bitmap_rows`] pushes at once.
const FILTER_ROWS: usize = 256;

/// [`push_run_rows`] for a run whose rows have a value where their bit is set, and NULL elsewhere.
/// Returns the values of the run too.
fn push_bitmap_rows<T: Pushable>(
    rows: &[i64],
    run_row: i64,
    bits: &[u8],
    length: usize,
    run_value: usize,
    read: &mut usize,
    sink: &mut T,
) -> ParquetResult<(usize, usize)> {
    let rows = rows_of_run(rows, run_row, length);
    let tier = Tier::detect();
    let mut numbers = [MaybeUninit::uninit(); FILTER_ROWS];
    let mut is_set = [0u64; FILTER_ROWS / 64];
    let mut rank = BitRank::new(bits);
    for rows in rows.chunks(FILTER_ROWS) {
        let task = NumberValues {
            rows,
            run_row,
            run_value,
            rank: &mut rank,
            numbers: &mut numbers,
            is_set: &mut is_set,
        };
        let values = dispatch(tier, task);
        let sparse = SparseRows {
            bits: bytes_of(&is_set),
            offset: 0,
            len: rows.len(),
            values,
        };
        // SAFETY: the task wrote as many.
        let numbers = unsafe { numbers[..values].assume_init_ref() };
        sink.push_sparse(sparse, Values::Numbers { numbers, next: *read as i64 })?;
        if let Some(&last) = numbers.last() {
            *read = last as usize + 1;
        }
    }
    let run_values = rank.values + count_ones_in_bitmap(bits, rank.row, length - rank.row);
    Ok((rows.len(), run_values))
}

/// A word of a bitmap, the first row of its bits, and the set bits before it.
#[derive(Clone, Copy)]
struct BitRank<'a> {
    word: u64,
    row: usize,
    values: usize,
    /// The bitmap behind the word.
    rest: &'a [u8],
}

impl<'a> BitRank<'a> {
    fn new(bits: &'a [u8]) -> Self {
        let mut rank = Self { word: 0, row: 0, values: 0, rest: bits };
        rank.read();
        rank
    }

    /// Reads the next word, the bits behind the end of the bitmap clear.
    #[inline(always)]
    fn read(&mut self) {
        (self.word, self.rest) = match self.rest.split_first_chunk::<8>() {
            Some((word, rest)) => (u64::from_le_bytes(*word), rest),
            None => (last_bits(self.rest), &[][..]),
        };
    }

    /// Goes on to the next word.
    #[inline(always)]
    fn advance(&mut self) {
        self.values += self.word.count_ones() as usize;
        self.row += 64;
        self.read();
    }
}

/// Finds the values of up to [`FILTER_ROWS`] rows of a bit-packed run of definition levels: sets the
/// bits of the rows that have one, writes their numbers in the page, and returns how many they are. A
/// task of a tier, since x86-64 counts bits in one instruction only with AVX2.
struct NumberValues<'a, 'b> {
    rows: &'a [i64],
    run_row: i64,
    run_value: usize,
    rank: &'a mut BitRank<'b>,
    numbers: &'a mut [MaybeUninit<i64>; FILTER_ROWS],
    is_set: &'a mut [u64; FILTER_ROWS / 64],
}

impl SimdTask for NumberValues<'_, '_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let Self { rows, run_row, run_value, rank, numbers, is_set } = self;
        let numbers = numbers.as_mut_ptr() as *mut i64;
        // a copy, which stays in registers
        let mut at_word = *rank;
        let mut count = 0;
        for (rows, bits) in rows.chunks(64).zip(is_set) {
            let last = rows[rows.len() - 1];
            let mut at = 0;
            // the levels of the rows, that of the last one lowest
            let mut levels = 0;
            loop {
                // the rows of a word of the bitmap: its last one, and the value before its first one
                let word = at_word.word;
                let word_last = run_row + at_word.row as i64 + 63;
                let before = (run_value + at_word.values) as i64 - 1;
                let mut take = |row: i64| {
                    // the levels of the word up to this row, which has the highest one
                    let word = word << ((word_last - row) as u32 % 64);
                    // SAFETY: `count` is less than the rows, which are no more than there are numbers.
                    unsafe { *numbers.add(count) = before + word.count_ones() as i64 };
                    count += (word >> 63) as usize;
                    levels = levels << 1 | word >> 63;
                };
                if last <= word_last {
                    rows[at..].iter().for_each(|&row| take(row));
                    break;
                }
                loop {
                    // SAFETY: the last of the rows, at the latest, ends the loop.
                    let row = unsafe { *rows.get_unchecked(at) };
                    if row > word_last {
                        break;
                    }
                    take(row);
                    at += 1;
                }
                at_word.advance();
            }
            *bits = (levels << (64 - rows.len())).reverse_bits();
        }
        *rank = at_word;
        count
    }
}

/// The 64 bits of a bitmap from byte `at` on, those behind its end clear.
#[inline(always)]
fn bits_from(bits: &[u8], at: usize) -> u64 {
    match bits.get(at..).and_then(|bytes| bytes.first_chunk::<8>()) {
        Some(word) => u64::from_le_bytes(*word),
        None => last_bits(bits.get(at..).unwrap_or_default()),
    }
}

/// The bits of fewer than 8 bytes, and clear ones behind them.
#[cold]
fn last_bits(bytes: &[u8]) -> u64 {
    let mut word = [0; 8];
    word[..bytes.len()].copy_from_slice(bytes);
    u64::from_le_bytes(word)
}

/// How many of the `count` bits from bit `offset` on are set.
#[inline]
fn count_ones_in_bitmap(bits: &[u8], offset: usize, count: usize) -> usize {
    let end = offset + count;
    let ones = |pos| match pos < end {
        true => rows_at(bits, pos, end).0.count_ones() as usize,
        false => 0,
    };
    let first = ones(offset);
    // the end, or a byte 57 to 64 bits on
    let pos = offset + 64 - offset % 8;
    if pos >= end {
        return first;
    }
    let (words, _) = bits[pos / 8..end / 8].as_chunks::<8>();
    let whole: u64 = words
        .iter()
        .map(|word| u64::from_le_bytes(*word).count_ones() as u64)
        .sum();
    first + whole as usize + ones(pos + 64 * words.len())
}

#[inline]
fn get_bit_at(values: &[u8], bit_offset: usize) -> bool {
    let byte_idx = bit_offset >> 3;
    let bit_idx = bit_offset & 7;
    debug_assert!(byte_idx < values.len());
    values
        .get(byte_idx)
        .is_some_and(|byte| (byte >> bit_idx) & 1 == 1)
}

/// The definition levels of a page that may hold NULLs, or None when all its rows have a value.
fn definition_levels<'a>(page: &DataPage<'a>) -> ParquetResult<Option<&'a [u8]>> {
    if page.header.null_count() == Some(0) {
        return Ok(None);
    }
    let levels = split_buffer(page)?.1;
    Ok((!levels.is_empty()).then_some(levels))
}

/// Makes room in `buffer` for a page of `size` bytes, or fails with a clean error where the
/// allocation would abort the process.
///
/// `size` comes from the page header, which may claim up to `i32::MAX`: the bytes that a page has in
/// the file do not bound it, since a page of equal values compresses to almost nothing. A failure is
/// therefore a shortage of memory, which a caller may retry, and not a malformed page.
///
/// A buffer that is too small goes before the new one comes: it holds nothing but an earlier page.
fn make_page_room(buffer: &mut Vec<u8>, size: usize) -> ParquetResult<()> {
    if size > buffer.capacity() {
        *buffer = Vec::new();
        buffer.try_reserve_exact(size).map_err(|_| {
            fmt_err!(
                OutOfMemory(None),
                "cannot allocate {} bytes for a decompressed page",
                size
            )
        })?;
    }
    Ok(())
}

/// Makes `buffer` a copy of `page`.
pub(super) fn copy_page(page: &[u8], buffer: &mut Vec<u8>) -> ParquetResult<()> {
    make_page_room(buffer, page.len())?;
    buffer.clear();
    buffer.extend_from_slice(page);
    Ok(())
}

/// Makes `buffer` the `size` bytes of a page: `levels`, which a page may store uncompressed before
/// its values, and `values` decompressed. A page that has fewer or more bytes is an error, which
/// leaves the buffer empty.
pub(super) fn decompress_page(
    compression: Compression,
    levels: &[u8],
    values: &[u8],
    size: usize,
    buffer: &mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<()> {
    make_page_room(buffer, size)?;
    if compression == Compression::Lz4Raw && size > levels.len() {
        return lz4_decompress_page(levels, values, size, buffer);
    }
    if compression == Compression::Zstd && size > levels.len() {
        return zstd_decompress_page(levels, values, size, buffer, zstd_dctx);
    }
    if compression == Compression::Snappy && size > levels.len() {
        return snappy_decompress_page(levels, values, size, buffer);
    }
    parquet2::compression::decompress_page_with_zstd_dctx(
        compression,
        levels,
        values,
        size,
        buffer,
        None,
    )?;
    Ok(())
}

pub(crate) fn decompress_sliced_dict<'a>(
    page: SlicedDictPage<'a>,
    buffer: &'a mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<DictPage<'a>> {
    let buf = if page.compression != Compression::Uncompressed {
        decompress_page(
            page.compression,
            &[],
            page.buffer,
            page.uncompressed_size,
            buffer,
            zstd_dctx,
        )?;
        buffer
    } else {
        page.buffer
    };
    Ok(DictPage {
        buffer: buf,
        num_values: page.num_values,
        is_sorted: page.is_sorted,
    })
}

pub(crate) fn decompress_sliced_data<'a>(
    page: &'a SlicedDataPage<'a>,
    decompress_buffer: &'a mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<DataPage<'a>> {
    decompress_stored(&page.into(), decompress_buffer, zstd_dctx)
}

pub(crate) fn decompress_sliced_data_aux_only<'a>(
    page: &'a SlicedDataPage<'a>,
    decompress_buffer: &'a mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<(DataPage<'a>, usize)> {
    decompress_stored_aux_only(&page.into(), decompress_buffer, zstd_dctx)
}

enum DeltaLengthPrefixStatus {
    Complete,
    NeedAtLeast(usize),
}

fn check_delta_length_prefix(
    header: &DataPageHeader,
    descriptor: &parquet2::metadata::Descriptor,
    prefix: &[u8],
    expected_values: usize,
    num_values: usize,
    levels_size: usize,
) -> DeltaLengthPrefixStatus {
    let values = match header {
        DataPageHeader::V1(_) => {
            if descriptor.max_def_level > 0 {
                if prefix.len() < 4 {
                    return DeltaLengthPrefixStatus::NeedAtLeast(4096);
                }
                let def_len = u32::from_le_bytes(prefix[..4].try_into().unwrap()) as usize;
                let values_start = 4usize.saturating_add(def_len);
                if values_start > expected_values {
                    // Corrupt def_len exceeds page size; grow to full page so standard decode reports the error.
                    return DeltaLengthPrefixStatus::NeedAtLeast(expected_values);
                }
                if values_start > prefix.len() {
                    return DeltaLengthPrefixStatus::NeedAtLeast(
                        values_start.saturating_add(num_values).saturating_add(4096),
                    );
                }
                &prefix[values_start..]
            } else {
                prefix
            }
        }
        DataPageHeader::V2(_) => &prefix[levels_size..],
    };
    if values.is_empty() {
        // Still inside the prefix before the end of the page: grow so empty vs truncated is exact.
        return DeltaLengthPrefixStatus::NeedAtLeast(
            (prefix.len() - levels_size).saturating_mul(2).max(4096),
        );
    }
    match MiniblockIterator::<u32>::try_new(values) {
        Ok((miniblocks, _)) => match DeltaPacks::new(miniblocks).end_offset() {
            Ok(_) => DeltaLengthPrefixStatus::Complete,
            Err(_) => DeltaLengthPrefixStatus::NeedAtLeast(
                (prefix.len() - levels_size).saturating_mul(2).max(4096),
            ),
        },
        Err(_) => DeltaLengthPrefixStatus::NeedAtLeast(
            (prefix.len() - levels_size).saturating_mul(2).max(4096),
        ),
    }
}

/// Decompresses a stored page for aux-only `VarcharSlice` decoding.
///
/// - Uncompressed pages are sliced directly with zero copy and zero touch of trailing string bytes.
/// - `LZ4_RAW` and `ZSTD` `DELTA_LENGTH_BYTE_ARRAY` pages progressively decompress only the
///   leading `[def_levels + DELTA_BINARY_PACKED lengths block]` prefix, skipping 95-98% of UTF-8
///   payload bytes and falling back cleanly to full decompression if the lengths block exceeds
///   75% of the page.
/// - Other codecs and encodings decompress into `decompress_buffer` normally (without retaining
///   page buffers).
pub(super) fn decompress_stored_aux_only<'a>(
    page: &StoredPage<'a>,
    decompress_buffer: &'a mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<(DataPage<'a>, usize)> {
    if !page.is_compressed() {
        if page.compression != Compression::Uncompressed
            && page.uncompressed_size != page.page.buffer.len()
        {
            return Err(fmt_err!(
                Layout,
                "V2 Page Header reported incorrect decompressed size"
            ));
        }
        return Ok((
            DataPage { buffer: page.page.buffer, ..page.page },
            page.page.buffer.len(),
        ));
    }
    if page.page.encoding() != Encoding::DeltaLengthByteArray
        || !matches!(
            page.compression,
            Compression::Lz4Raw | Compression::Zstd | Compression::Snappy
        )
        || page.page.descriptor.max_rep_level != 0
    {
        return Ok((
            decompress_stored(page, decompress_buffer, zstd_dctx)?,
            page.uncompressed_size,
        ));
    }
    let (levels_size, num_values) = match page.page.header {
        DataPageHeader::V1(header) => (0usize, usize::try_from(header.num_values).unwrap_or(0)),
        DataPageHeader::V2(header) => (
            v2_levels_offset(header, page.uncompressed_size, page.page.buffer.len())?,
            usize::try_from(header.num_values).unwrap_or(0),
        ),
    };
    let (levels, compressed_values) = page.page.buffer.split_at(levels_size);
    let expected_values = page.uncompressed_size - levels_size;
    let initial_est = num_values
        .saturating_add(num_values / 2)
        .saturating_add(4096);
    let full_threshold = expected_values.saturating_mul(3) / 4;
    if expected_values <= 8192 || initial_est >= full_threshold {
        decompress_page(
            page.compression,
            levels,
            compressed_values,
            page.uncompressed_size,
            decompress_buffer,
            zstd_dctx,
        )?;
        return Ok((
            DataPage { buffer: decompress_buffer.as_slice(), ..page.page },
            page.uncompressed_size,
        ));
    }
    let mut target = initial_est.min(expected_values);
    if page.compression == Compression::Zstd {
        let mut zstd_stream = ZstdPartialStream::new(
            levels,
            compressed_values,
            page.uncompressed_size,
            decompress_buffer,
            zstd_dctx,
        )?;
        loop {
            let escalating_full = target >= full_threshold;
            let step_target = if escalating_full {
                expected_values
            } else {
                target
            };
            let total_len = zstd_stream.decompress_to(step_target, decompress_buffer)?;
            if escalating_full {
                return Ok((
                    DataPage {
                        buffer: &decompress_buffer[..total_len],
                        ..page.page
                    },
                    page.uncompressed_size,
                ));
            }
            let prefix = &decompress_buffer[..total_len];
            match check_delta_length_prefix(
                page.page.header,
                page.page.descriptor,
                prefix,
                expected_values,
                num_values,
                levels_size,
            ) {
                DeltaLengthPrefixStatus::Complete => {
                    let values_decompressed = total_len - levels_size;
                    let skipped = expected_values.saturating_sub(values_decompressed);
                    record_partial_decompress(values_decompressed, skipped);
                    return Ok((
                        DataPage {
                            buffer: &decompress_buffer[..total_len],
                            ..page.page
                        },
                        page.uncompressed_size,
                    ));
                }
                DeltaLengthPrefixStatus::NeedAtLeast(min_needed) => {
                    let doubled = target.saturating_mul(2);
                    target = doubled.max(min_needed).min(expected_values);
                }
            }
        }
    }
    loop {
        if target >= full_threshold {
            decompress_page(
                page.compression,
                levels,
                compressed_values,
                page.uncompressed_size,
                decompress_buffer,
                zstd_dctx,
            )?;
            return Ok((
                DataPage { buffer: decompress_buffer.as_slice(), ..page.page },
                page.uncompressed_size,
            ));
        }
        let total_len = match page.compression {
            Compression::Lz4Raw => lz4_decompress_partial(
                levels,
                compressed_values,
                page.uncompressed_size,
                target,
                decompress_buffer,
            )?,
            Compression::Snappy => snappy_decompress_partial(
                levels,
                compressed_values,
                page.uncompressed_size,
                target,
                decompress_buffer,
            )?,
            _ => unreachable!(),
        };
        let prefix = &decompress_buffer[..total_len];
        match check_delta_length_prefix(
            page.page.header,
            page.page.descriptor,
            prefix,
            expected_values,
            num_values,
            levels_size,
        ) {
            DeltaLengthPrefixStatus::Complete => {
                let values_decompressed = total_len - levels_size;
                let skipped = expected_values.saturating_sub(values_decompressed);
                record_partial_decompress(values_decompressed, skipped);
                return Ok((
                    DataPage {
                        buffer: &decompress_buffer[..total_len],
                        ..page.page
                    },
                    page.uncompressed_size,
                ));
            }
            DeltaLengthPrefixStatus::NeedAtLeast(min_needed) => {
                let doubled = target.saturating_mul(2);
                target = doubled.max(min_needed).min(expected_values);
            }
        }
    }
}

/// The page that a chunk stores as `page`: where it lies, or decompressed into `buffer`.
pub(super) fn decompress_stored<'a>(
    page: &StoredPage<'a>,
    decompress_buffer: &'a mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<DataPage<'a>> {
    let buffer = if page.is_compressed() {
        decompress_stored_into(page, decompress_buffer, zstd_dctx)?;
        decompress_buffer
    } else {
        // A V2 page with is_compressed=false is already uncompressed even when
        // the column codec is not `Uncompressed`. Validate the header without
        // sizing a throwaway buffer. An `Uncompressed` column follows the prior
        // fast path and trusts the slice reader's size validation.
        if page.compression != Compression::Uncompressed
            && page.uncompressed_size != page.page.buffer.len()
        {
            return Err(fmt_err!(
                Layout,
                "V2 Page Header reported incorrect decompressed size"
            ));
        }
        page.page.buffer
    };
    Ok(DataPage { buffer, ..page.page })
}

fn v2_levels_offset(
    header: &DataPageHeaderV2,
    uncompressed_size: usize,
    compressed_len: usize,
) -> ParquetResult<usize> {
    let err = || {
        fmt_err!(
            Layout,
            "V2 Page Header reported incorrect offset to compressed data"
        )
    };
    let def_len = usize::try_from(header.definition_levels_byte_length).map_err(|_| err())?;
    let rep_len = usize::try_from(header.repetition_levels_byte_length).map_err(|_| err())?;
    let offset = def_len.checked_add(rep_len).ok_or_else(err)?;
    if offset > uncompressed_size || offset > compressed_len {
        return Err(err());
    }
    Ok(offset)
}

pub(super) fn decompress_sliced_data_into(
    page: &SlicedDataPage<'_>,
    decompress_buffer: &mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<()> {
    decompress_stored_into(&page.into(), decompress_buffer, zstd_dctx)
}

pub(super) fn decompress_stored_into(
    page: &StoredPage<'_>,
    decompress_buffer: &mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<()> {
    debug_assert!(page.is_compressed());
    let levels_size = match page.page.header {
        DataPageHeader::V1(_) => 0,
        DataPageHeader::V2(header) => {
            v2_levels_offset(header, page.uncompressed_size, page.page.buffer.len())?
        }
    };
    let (levels, values) = page.page.buffer.split_at(levels_size);
    decompress_page(
        page.compression,
        levels,
        values,
        page.uncompressed_size,
        decompress_buffer,
        zstd_dctx,
    )
}

pub(super) fn sliced_data_requires_decompression(page: &SlicedDataPage<'_>) -> bool {
    StoredPage::from(page).is_compressed()
}

pub(super) fn sliced_page_row_count(
    page: &SlicedDataPage,
    column_type: ColumnType,
) -> Option<usize> {
    match &page.header {
        DataPageHeader::V2(header) => Some(header.num_rows as usize),
        DataPageHeader::V1(header) => match column_type.tag() {
            ColumnTypeTag::Array => {
                if page.descriptor.primitive_type.physical_type == PhysicalType::ByteArray {
                    Some(header.num_values as usize)
                } else {
                    None
                }
            }
            _ => Some(header.num_values as usize),
        },
    }
}

pub(super) fn page_row_count(page: &DataPage, column_type: ColumnType) -> ParquetResult<usize> {
    match &page.header {
        // V2 has explicit number of rows in the header.
        DataPageHeader::V2(header) => Ok(header.num_rows as usize),
        // V1 is more tricky in case of group types.
        DataPageHeader::V1(header) => {
            match column_type.tag() {
                ColumnTypeTag::Array => {
                    if page.descriptor.primitive_type.physical_type == PhysicalType::ByteArray {
                        // It's native array encoding, so we can just use the number of values.
                        Ok(header.num_values as usize)
                    } else {
                        let (rep_levels, _, _) = split_buffer(page)?;
                        LevelRuns::count_rows(
                            rep_levels,
                            page.descriptor.max_rep_level,
                            header.num_values as usize,
                        )
                    }
                }
                // For primitive types number of rows matches the number of values.
                _ => Ok(header.num_values as usize),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        decode_dict_codes_page, decode_dict_codes_page_filtered, decode_page, decode_page_filtered,
        decompress_page, decompress_sliced_data, decompress_sliced_data_into,
        decompress_sliced_dict, make_page_room,
    };
    use crate::allocator::{AcVec, TestAllocatorState};
    use crate::parquet::error::{ParquetErrorReason, ParquetResult};
    use crate::parquet::qdb_metadata::{QdbMetaCol, QdbMetaColFormat};
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_read::column_sink::rows::tests::Reference;
    use crate::parquet_read::column_sink::rows::Varchar;
    use crate::parquet_read::page::{DataPage, DictPage, PagePosition};
    use crate::parquet_read::room_tests::values;
    use crate::parquet_read::{
        ColumnChunkBuffers, DecodeContext, PageBufferPool, ParquetDecoder, RowGroupBuffers,
    };
    use crate::parquet_write::array::{append_array_null, append_raw_array};
    use crate::parquet_write::decimal::{
        DECIMAL16_NULL, DECIMAL32_NULL, DECIMAL64_NULL, DECIMAL8_NULL,
    };
    use crate::parquet_write::file::ParquetWriter;
    use crate::parquet_write::schema::{Column, Partition};
    use arrow::datatypes::ToByteSlice;
    use parquet2::compression::{compress, Compression, CompressionOptions};
    use parquet2::encoding::hybrid_rle::encode_u32;
    use parquet2::encoding::{uleb128, Encoding};
    use parquet2::metadata::Descriptor;
    use parquet2::page::{DataPageHeader, DataPageHeaderV1, DataPageHeaderV2};
    use parquet2::read::levels::get_bit_width;
    use parquet2::read::{SlicedDataPage, SlicedDictPage};
    use parquet2::schema::types::{FieldInfo, PhysicalType, PrimitiveLogicalType, PrimitiveType};
    use parquet2::schema::Repetition;
    use parquet2::write::Version;
    use qdb_core::col_type::{encode_array_type, ColumnType, ColumnTypeTag};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::cell::Cell;
    use std::io::Cursor;
    use std::mem::size_of;
    use std::ops::Range;
    use std::ptr::null;

    const INT_NULL: [u8; 4] = i32::MIN.to_le_bytes();
    const LONG_NULL: [u8; 8] = i64::MIN.to_le_bytes();
    const UUID_NULL: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 128];

    #[test]
    fn page_buffers_size_tracks_retained_page_bytes() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut bufs = ColumnChunkBuffers::new(allocator);

        // Fresh buffer: nothing retained.
        bufs.refresh_ptrs().unwrap();
        assert_eq!(bufs.page_buffers_size, 0);

        // A VarcharSlice decode retains decompressed page/dict buffers here, with the
        // aux pointers referencing them. refresh_ptrs must sum their lengths so the
        // Java decode-cache budget counts the string bytes.
        bufs.page_buffers.push(vec![0u8; 100]);
        bufs.page_buffers.push(vec![0u8; 56]);
        bufs.refresh_ptrs().unwrap();
        assert_eq!(bufs.page_buffers_size, 156);

        // reset() must zero it so a reused buffer does not carry stale bytes.
        bufs.reset();
        assert_eq!(bufs.page_buffers_size, 0);
        assert!(bufs.page_buffers.is_empty());
    }

    #[test]
    fn page_buffers_charge_tracks_per_query_memory() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        let mut bufs = ColumnChunkBuffers::new(allocator);

        // The system-allocated page_buffers are otherwise invisible to the
        // per-query tracker; refresh_ptrs charges their retained bytes so a wide
        // VarcharSlice payload still counts against the limit.
        let mut first = Vec::with_capacity(1200);
        first.resize(1000, 0);
        bufs.page_buffers.push(first);
        bufs.page_buffers.push(vec![0u8; 24]);
        bufs.refresh_ptrs().unwrap();
        assert_eq!(bufs.page_buffers_size, 1024);
        assert_eq!(bufs.page_buffers_capacity, 1224);
        assert_eq!(tas.tracker_used(), 1224);

        // A subsequent decode that retains fewer bytes credits the difference.
        bufs.page_buffers.truncate(1);
        bufs.refresh_ptrs().unwrap();
        assert_eq!(bufs.page_buffers_size, 1000);
        assert_eq!(bufs.page_buffers_capacity, 1200);
        assert_eq!(tas.tracker_used(), 1200);

        // A reset parks the buffer with its charge; the pool credits it on release.
        let mut pool = PageBufferPool::default();
        bufs.reset_for_decode(&mut pool);
        assert_eq!(pool.len(), 1);
        assert_eq!(tas.tracker_used(), 1200);
        pool.release();
        assert_eq!(tas.tracker_used(), 0);

        // A retained charge still outstanding at drop is credited too.
        bufs.page_buffers.push(vec![0u8; 512]);
        bufs.refresh_ptrs().unwrap();
        assert_eq!(tas.tracker_used(), 512);
        drop(bufs);
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn page_buffers_charge_breaches_per_query_limit() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        let mut bufs = ColumnChunkBuffers::new(allocator);
        tas.set_tracker_limit(4096);

        // Under the limit: charged and accepted.
        bufs.page_buffers.push(vec![0u8; 2048]);
        bufs.refresh_ptrs().unwrap();
        assert_eq!(tas.tracker_used(), 2048);

        // A wide payload pushes the retained bytes over the limit: refresh_ptrs
        // breaches at the per-query scope and leaves the charge at its prior value.
        // The "query" scope label in the message distinguishes a per-query breach
        // from a global-RSS one.
        bufs.page_buffers.push(vec![0u8; 8192]);
        let err = bufs.refresh_ptrs().unwrap_err();
        assert!(
            err.to_string().contains("query memory limit exceeded"),
            "unexpected error: {err}"
        );
        assert_eq!(bufs.page_buffers_charged, 2048);

        // The uncharged excess never reached the tracker; drop credits only the
        // 2048 bytes that were charged, returning the counter to zero.
        drop(bufs);
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn decode_row_group_clears_varchar_slice_reuse_pool() {
        // The VarcharSlice page-buffer reuse pool lives on the DecodeContext, which outlives
        // individual decode-cache entries. Spare buffers left in it are uncounted by the Java
        // byte budget and would otherwise survive cache eviction and releaseDecodedFrameBuffers(),
        // letting the budget read zero while RSS still held varchar page allocations. A
        // row-group decode must drop the pool at the end. The live buffers a decode produces
        // are held in ColumnChunkBuffers::page_buffers (counted), not the pool.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 10;
        let row_group_size = 50;
        let data_page_size = 50;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator.clone());
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);

        // Simulate spare page buffers retained from a prior column-chunk decode.
        ctx.varchar_slice_buf_pool.park(vec![0u8; 4096]);
        ctx.varchar_slice_buf_pool.park(vec![0u8; 4096]);

        let column_type = decoder.columns[0].column_type.unwrap();
        decoder
            .decode_row_group(
                &mut ctx,
                &mut rgb,
                &[(0, column_type)],
                0,
                0,
                row_count as u32,
            )
            .unwrap();

        assert!(
            ctx.varchar_slice_buf_pool.is_empty(),
            "row-group decode must release the varchar-slice reuse pool"
        );
        assert!(
            ctx.varchar_slice_page_bufs_scratch.is_empty(),
            "row-group decode must leave the page-buffer scratch empty"
        );
        assert!(
            ctx.varchar_slice_dict_bufs_scratch.is_empty(),
            "row-group decode must leave the dict-buffer scratch empty"
        );
    }

    #[test]
    fn test_decode_int_column_v2_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 10;
        let row_group_size = 50;
        let data_page_size = 50;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let column_count = 1;
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        assert_eq!(decoder.columns.len(), column_count);
        assert_eq!(decoder.row_count, row_count);
        let row_group_count = decoder.row_group_count as usize;
        let bufs = &mut ColumnChunkBuffers::new(allocator.clone());
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);

        for column_index in 0..column_count {
            let column_type = decoder.columns[column_index].column_type.unwrap();
            let col_info = QdbMetaCol {
                column_type,
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            for row_group_index in 0..row_group_count {
                decoder
                    .decode_column_chunk(
                        &mut ctx,
                        bufs,
                        row_group_index,
                        0,
                        row_group_size,
                        column_index,
                        col_info,
                        false,
                        None,
                    )
                    .unwrap();

                assert_eq!(bufs.data_size, expected_buff.data_vec.len());
                assert_eq!(bufs.aux_size, 0);
                assert_eq!(bufs.data_vec, expected_buff.data_vec);
            }
        }
    }

    #[test]
    fn test_decode_int_column_v2_partial_decode() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        #[cfg(miri)]
        let (row_count, row_group_size, data_page_size) = (30, 6, 3);
        #[cfg(not(miri))]
        let (row_count, row_group_size, data_page_size) = (100, 10, 5);
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let column_count = 1;
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        assert_eq!(decoder.columns.len(), column_count);
        assert_eq!(decoder.row_count, row_count);
        let row_group_count = decoder.row_group_count as usize;
        let bufs = &mut ColumnChunkBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);

        for row_lo in 0..row_group_size - 1 {
            for row_hi in row_lo + 1..row_group_size {
                for column_index in 0..column_count {
                    let column_type = decoder.columns[column_index].column_type.unwrap();
                    let col_info = QdbMetaCol {
                        column_type,
                        column_top: 0,
                        format: None,
                        ascii: None,
                        id: None,
                    };
                    for row_group_index in 0..row_group_count {
                        decoder
                            .decode_column_chunk(
                                &mut ctx,
                                bufs,
                                row_group_index,
                                row_lo,
                                row_hi,
                                column_index,
                                col_info,
                                false,
                                None,
                            )
                            .unwrap();

                        assert_eq!(bufs.data_size, 4 * (row_hi - row_lo));
                        assert_eq!(bufs.aux_size, 0);
                        let row_group_offset = 4 * row_group_index * row_group_size;
                        assert_eq!(
                            bufs.data_vec,
                            expected_buff.data_vec
                                [row_group_offset + 4 * row_lo..row_group_offset + 4 * row_hi]
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_decode_boolean_column_v2_partial_decode() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        #[cfg(miri)]
        let (row_count, row_group_size, data_page_size) = (30, 6, 3);
        #[cfg(not(miri))]
        let (row_count, row_group_size, data_page_size) = (100, 10, 5);
        let version = Version::V2;
        let expected_buff = create_col_data_buff_bool(row_count);
        let columns = vec![create_fix_column(
            0,
            row_count,
            "bool_col",
            expected_buff.data_vec.as_ref(),
            ColumnTypeTag::Boolean.into_type(),
        )];
        let file = write_cols_to_parquet_file(row_group_size, data_page_size, version, columns);

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        assert_eq!(decoder.columns.len(), 1);
        assert_eq!(decoder.row_count, row_count);
        let row_group_count = decoder.row_group_count as usize;
        let bufs = &mut ColumnChunkBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);

        for row_lo in 0..row_group_size - 1 {
            for row_hi in row_lo + 1..row_group_size {
                for row_group_index in 0..row_group_count {
                    decoder
                        .decode_column_chunk(
                            &mut ctx,
                            bufs,
                            row_group_index,
                            row_lo,
                            row_hi,
                            0,
                            QdbMetaCol {
                                column_type: ColumnTypeTag::Boolean.into_type(),
                                column_top: 0,
                                format: None,
                                ascii: None,
                                id: None,
                            },
                            false,
                            None,
                        )
                        .unwrap();

                    assert_eq!(bufs.data_size, row_hi - row_lo);
                    assert_eq!(bufs.aux_size, 0);
                    let row_group_offset = row_group_index * row_group_size;
                    assert_eq!(
                        bufs.data_vec,
                        expected_buff.data_vec
                            [row_group_offset + row_lo..row_group_offset + row_hi]
                    );
                }
            }
        }
    }

    #[test]
    fn test_decode_int_long_column_v2_nulls_multi_groups() {
        #[cfg(miri)]
        let (row_count, row_group_size, data_page_size) = (100, 10, 10);
        #[cfg(not(miri))]
        let (row_count, row_group_size, data_page_size) = (10000, 1000, 1000);
        let version = Version::V1;
        let array_type = encode_array_type(ColumnTypeTag::Double, 1).unwrap();

        let expected_buffs: Vec<(ColumnBuffers, ColumnType)> = vec![
            (
                create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes()),
                ColumnTypeTag::Int.into_type(),
            ),
            (
                create_col_data_buff::<i64, 8, _>(row_count, LONG_NULL, |int| int.to_le_bytes()),
                ColumnTypeTag::Long.into_type(),
            ),
            (
                create_col_data_buff_string(row_count, 3),
                ColumnTypeTag::String.into_type(),
            ),
            (
                create_col_data_buff_varchar(row_count, 3),
                ColumnTypeTag::Varchar.into_type(),
            ),
            (
                create_col_data_buff_symbol(row_count, 10),
                ColumnTypeTag::Varchar.into_type(),
            ),
            (create_col_data_buff_array(row_count, 3), array_type),
        ];

        let columns = vec![
            create_fix_column(
                0,
                row_count,
                "int_col",
                expected_buffs[0].0.data_vec.as_ref(),
                ColumnTypeTag::Int.into_type(),
            ),
            create_fix_column(
                1,
                row_count,
                "long_col",
                expected_buffs[1].0.data_vec.as_ref(),
                ColumnTypeTag::Long.into_type(),
            ),
            create_var_column(
                2,
                row_count,
                "string_col",
                expected_buffs[2].0.data_vec.as_ref(),
                expected_buffs[2].0.aux_vec.as_ref().unwrap(),
                ColumnTypeTag::String.into_type(),
            ),
            create_var_column(
                3,
                row_count,
                "varchar_col",
                expected_buffs[3].0.data_vec.as_ref(),
                expected_buffs[3].0.aux_vec.as_ref().unwrap(),
                ColumnTypeTag::Varchar.into_type(),
            ),
            create_symbol_column(
                4,
                row_count,
                "symbol_col",
                expected_buffs[4].0.data_vec.as_ref(),
                expected_buffs[4].0.sym_chars.as_ref().unwrap(),
                expected_buffs[4].0.sym_offsets.as_ref().unwrap(),
                ColumnTypeTag::Symbol.into_type(),
            ),
            create_var_column(
                5,
                row_count,
                "array_col",
                expected_buffs[5].0.data_vec.as_ref(),
                expected_buffs[5].0.aux_vec.as_ref().unwrap(),
                array_type,
            ),
        ];

        assert_columns(
            row_count,
            row_group_size,
            data_page_size,
            version,
            columns,
            &expected_buffs,
        );
    }

    #[test]
    fn test_decode_column_type2() {
        #[cfg(miri)]
        let (row_count, row_group_size, data_page_size) = (100, 10, 10);
        #[cfg(not(miri))]
        let (row_count, row_group_size, data_page_size) = (10000, 1000, 1000);
        let version = Version::V2;

        let expected_buffs: Vec<(ColumnBuffers, ColumnType)> = vec![
            (
                create_col_data_buff_bool(row_count),
                ColumnTypeTag::Boolean.into_type(),
            ),
            (
                create_col_data_buff::<i16, 2, _>(row_count, i16::MIN.to_le_bytes(), |short| {
                    short.to_le_bytes()
                }),
                ColumnTypeTag::Short.into_type(),
            ),
            (
                create_col_data_buff::<i16, 2, _>(row_count, i16::MIN.to_le_bytes(), |short| {
                    short.to_le_bytes()
                }),
                ColumnTypeTag::Char.into_type(),
            ),
            (
                create_col_data_buff::<i128, 16, _>(row_count, UUID_NULL, |uuid| {
                    uuid.to_le_bytes()
                }),
                ColumnTypeTag::Uuid.into_type(),
            ),
        ];

        let columns = vec![
            create_fix_column(
                0,
                row_count,
                "bool_col",
                expected_buffs[0].0.data_vec.as_ref(),
                ColumnTypeTag::Boolean.into_type(),
            ),
            create_fix_column(
                1,
                row_count,
                "short_col",
                expected_buffs[1].0.data_vec.as_ref(),
                ColumnTypeTag::Short.into_type(),
            ),
            create_fix_column(
                2,
                row_count,
                "char_col",
                expected_buffs[2].0.data_vec.as_ref(),
                ColumnTypeTag::Char.into_type(),
            ),
            create_fix_column(
                3,
                row_count,
                "uuid_col",
                expected_buffs[3].0.data_vec.as_ref(),
                ColumnTypeTag::Uuid.into_type(),
            ),
        ];

        assert_columns(
            row_count,
            row_group_size,
            data_page_size,
            version,
            columns,
            &expected_buffs,
        );
    }

    fn assert_columns(
        row_count: usize,
        row_group_size: usize,
        data_page_size: usize,
        version: Version,
        columns: Vec<Column>,
        expected_buffs: &[(ColumnBuffers, ColumnType)],
    ) {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let column_count = columns.len();
        let file = write_cols_to_parquet_file(row_group_size, data_page_size, version, columns);

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        assert_eq!(decoder.columns.len(), column_count);
        assert_eq!(decoder.row_count, row_count);
        let row_group_count = decoder.row_group_count as usize;
        let bufs = &mut ColumnChunkBuffers::new(allocator.clone());
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);

        for (column_index, (column_buffs, column_type)) in expected_buffs.iter().enumerate() {
            let column_type = *column_type;
            let format = if column_type.tag() == ColumnTypeTag::Symbol {
                Some(QdbMetaColFormat::LocalKeyIsGlobal)
            } else {
                None
            };
            let mut data_offset = 0usize;
            let mut col_row_count = 0usize;
            let expected = column_buffs
                .expected_data_buff
                .as_ref()
                .unwrap_or(column_buffs.data_vec.as_ref());
            let expected_aux = column_buffs
                .expected_aux_buff
                .as_ref()
                .or(column_buffs.aux_vec.as_ref());

            for row_group_index in 0..row_group_count {
                let row_count = decoder
                    .decode_column_chunk(
                        &mut ctx,
                        bufs,
                        row_group_index,
                        0,
                        row_group_size,
                        column_index,
                        QdbMetaCol {
                            column_type,
                            column_top: 0,
                            format,
                            ascii: None,
                            id: None,
                        },
                        false,
                        None,
                    )
                    .unwrap();

                assert_eq!(bufs.data_vec.len(), bufs.data_size);

                assert!(
                    data_offset + bufs.data_size <= expected.len(),
                    "Assertion failed: {} + {} < {}, where read_row_offset = {}, bufs.data_size = {}, expected.len() = {}",
                    data_offset, bufs.data_size, expected.len(), data_offset, bufs.data_size, expected.len()
                );

                assert_eq!(
                    expected[data_offset..data_offset + bufs.data_size],
                    bufs.data_vec
                );

                if let Some(expected_aux_data) = expected_aux {
                    if col_row_count == 0 {
                        assert_eq!(&expected_aux_data[0..bufs.aux_size], bufs.aux_vec);
                    } else if column_type.tag() == ColumnTypeTag::String {
                        let mut expected_aux_data_slice = AcVec::new_in(allocator.clone());
                        assert_eq!(expected_aux_data.len() % size_of::<i64>(), 0);
                        let read_i64 = |index: usize| {
                            let start = index * size_of::<i64>();
                            let end = start + size_of::<i64>();
                            i64::from_le_bytes(expected_aux_data[start..end].try_into().unwrap())
                        };
                        expected_aux_data_slice
                            .extend_from_slice(&0u64.to_le_bytes())
                            .unwrap();
                        for i in 0..row_count {
                            let row_data_offset = read_i64(col_row_count + 1 + i);
                            expected_aux_data_slice
                                .extend_from_slice(
                                    &(row_data_offset - data_offset as i64).to_le_bytes(),
                                )
                                .unwrap();
                        }
                        assert_eq!(expected_aux_data_slice, bufs.aux_vec);
                    }
                } else {
                    assert_eq!(bufs.aux_size, 0);
                }
                col_row_count += row_count;
                data_offset += bufs.data_vec.len();
            }

            assert_eq!(expected.len(), data_offset);
            assert_eq!(row_count, col_row_count);
        }
    }

    fn write_parquet_file(
        row_count: usize,
        row_group_size: usize,
        data_page_size: usize,
        version: Version,
        expected_buff: &[u8],
    ) -> Vec<u8> {
        let columns = vec![create_fix_column(
            0,
            row_count,
            "int_col",
            expected_buff,
            ColumnTypeTag::Int.into_type(),
        )];

        write_cols_to_parquet_file(row_group_size, data_page_size, version, columns)
    }

    fn write_cols_to_parquet_file(
        row_group_size: usize,
        data_page_size: usize,
        version: Version,
        columns: Vec<Column>,
    ) -> Vec<u8> {
        let mut buf: Cursor<Vec<u8>> = Cursor::new(Vec::new());
        let partition = Partition { table: "test_table".to_string(), columns };
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_raw_array_encoding(true)
            .with_row_group_size(Some(row_group_size))
            .with_data_page_size(Some(data_page_size))
            .with_version(version)
            .finish(partition)
            .expect("parquet writer");

        buf.into_inner()
    }

    fn create_col_data_buff_bool(row_count: usize) -> ColumnBuffers {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let value_size = 1;
        let mut buff = AcVec::new_in(allocator);
        buff.extend_with(row_count * value_size, 0u8).unwrap();
        for i in 0..row_count {
            let value = i % 3 == 0;
            let offset = i * value_size;
            let bval = if value { 1u8 } else { 0u8 };
            buff[offset] = bval;
        }
        ColumnBuffers {
            data_vec: buff,
            aux_vec: None,
            sym_offsets: None,
            sym_chars: None,
            expected_data_buff: None,
            expected_aux_buff: None,
        }
    }

    fn create_col_data_buff<T, const N: usize, F>(
        row_count: usize,
        null_value: [u8; N],
        to_le_bytes: F,
    ) -> ColumnBuffers
    where
        T: From<i16> + Copy,
        F: Fn(T) -> [u8; N],
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let value_size = N;
        let mut buff = AcVec::new_in(allocator);
        buff.extend_with(row_count * value_size, 0u8).unwrap();
        for i in 0..row_count.div_ceil(2) {
            let value = T::from(i as i16);
            let offset = 2 * i * value_size;
            buff[offset..offset + value_size].copy_from_slice(&to_le_bytes(value));

            if offset + 2 * value_size <= buff.len() {
                buff[offset + value_size..offset + 2 * value_size].copy_from_slice(&null_value);
            }
        }
        ColumnBuffers {
            data_vec: buff,
            aux_vec: None,
            sym_offsets: None,
            sym_chars: None,
            expected_data_buff: None,
            expected_aux_buff: None,
        }
    }

    fn generate_random_unicode_string(len: usize) -> String {
        let mut rng = rand::rng();

        let len = 1 + rng.random_range(0..len - 1);

        // 0x00A0..0xD7FF generates a random Unicode scalar value in a range that includes non-ASCII characters
        let range = if rng.random_bool(0.5) {
            0x00A0..0xD7FF
        } else {
            33..126
        };

        let random_string: String = (0..len)
            .map(|_| {
                let c = rng.random_range(range.start..range.end);
                char::from_u32(c).unwrap_or('�') // Use a replacement character for invalid values
            })
            .collect();

        random_string
    }

    fn generate_random_binary(len: usize) -> Vec<u8> {
        let mut rng = rand::rng();

        let len = 1 + rng.random_range(0..len - 1);

        let random_bin: Vec<u8> = (0..len)
            .map(|_| {
                let u: u8 = rng.random();
                u
            })
            .collect();

        random_bin
    }

    struct TestDataPage {
        header: DataPageHeader,
        descriptor: Descriptor,
        buffer: Vec<u8>,
    }

    impl TestDataPage {
        fn as_page(&self) -> DataPage<'_> {
            DataPage {
                header: &self.header,
                descriptor: &self.descriptor,
                buffer: &self.buffer,
                position: None,
                delta_resume: None,
            }
        }
    }

    struct TestDictPage {
        buffer: Vec<u8>,
        num_values: usize,
        is_sorted: bool,
    }

    impl TestDictPage {
        fn as_page(&self) -> DictPage<'_> {
            DictPage {
                buffer: &self.buffer,
                num_values: self.num_values,
                is_sorted: self.is_sorted,
            }
        }
    }

    fn make_required_page(
        primitive_type: PrimitiveType,
        encoding: Encoding,
        values: Vec<u8>,
        num_values: usize,
    ) -> TestDataPage {
        TestDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: num_values as i32,
                encoding: encoding.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            descriptor: Descriptor { primitive_type, max_def_level: 0, max_rep_level: 0 },
            buffer: values,
        }
    }

    fn make_decimal_flba_type(len: usize, precision: usize, scale: usize) -> PrimitiveType {
        PrimitiveType {
            field_info: FieldInfo {
                name: "dec_col".to_string(),
                repetition: Repetition::Required,
                id: None,
            },
            logical_type: Some(PrimitiveLogicalType::Decimal(precision, scale)),
            converted_type: None,
            physical_type: PhysicalType::FixedLenByteArray(len),
        }
    }

    fn make_decimal_ba_type(precision: usize, scale: usize) -> PrimitiveType {
        PrimitiveType {
            field_info: FieldInfo {
                name: "dec_col".to_string(),
                repetition: Repetition::Required,
                id: None,
            },
            logical_type: Some(PrimitiveLogicalType::Decimal(precision, scale)),
            converted_type: None,
            physical_type: PhysicalType::ByteArray,
        }
    }

    fn make_byte_array_type() -> PrimitiveType {
        PrimitiveType {
            field_info: FieldInfo {
                name: "str_col".to_string(),
                repetition: Repetition::Required,
                id: None,
            },
            logical_type: None,
            converted_type: None,
            physical_type: PhysicalType::ByteArray,
        }
    }

    fn make_int32_type() -> PrimitiveType {
        PrimitiveType {
            field_info: FieldInfo {
                name: "int_col".to_string(),
                repetition: Repetition::Required,
                id: None,
            },
            logical_type: None,
            converted_type: None,
            physical_type: PhysicalType::Int32,
        }
    }

    fn make_dict_page_i32(values: &[i32]) -> TestDictPage {
        let mut buf = Vec::with_capacity(values.len() * 4);
        for v in values {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        TestDictPage {
            buffer: buf,
            num_values: values.len(),
            is_sorted: false,
        }
    }

    fn make_dict_page_fixed<const N: usize>(values: &[[u8; N]]) -> TestDictPage {
        let mut buf = Vec::with_capacity(values.len() * N);
        for value in values {
            buf.extend_from_slice(value);
        }
        TestDictPage {
            buffer: buf,
            num_values: values.len(),
            is_sorted: false,
        }
    }

    fn make_dict_page_var(values: &[Vec<u8>]) -> TestDictPage {
        TestDictPage {
            buffer: encode_plain_byte_array(values),
            num_values: values.len(),
            is_sorted: false,
        }
    }

    fn make_dict_data_page(
        primitive_type: PrimitiveType,
        encoding: Encoding,
        indices: &[u32],
    ) -> TestDataPage {
        let mut buf = Vec::new();
        let max_index = indices.iter().copied().max().unwrap_or(0);
        let bit_width = get_bit_width(max_index as i16);
        buf.push(bit_width as u8);
        encode_u32(&mut buf, indices.iter().copied(), indices.len(), bit_width).unwrap();
        make_required_page(primitive_type, encoding, buf, indices.len())
    }

    fn encode_plain_byte_array(values: &[Vec<u8>]) -> Vec<u8> {
        let total_len: usize = values.iter().map(|v| 4 + v.len()).sum();
        let mut out = Vec::with_capacity(total_len);
        for value in values {
            out.extend_from_slice(&(value.len() as u32).to_le_bytes());
            out.extend_from_slice(value);
        }
        out
    }

    fn decimal_target_cases() -> [(ColumnTypeTag, usize); 6] {
        [
            (ColumnTypeTag::Decimal8, 1),
            (ColumnTypeTag::Decimal16, 2),
            (ColumnTypeTag::Decimal32, 4),
            (ColumnTypeTag::Decimal64, 8),
            (ColumnTypeTag::Decimal128, 16),
            (ColumnTypeTag::Decimal256, 32),
        ]
    }

    fn be_to_le_truncate(src: &[u8], target: usize) -> Vec<u8> {
        let mut src = src;
        let mut src_len = src.len();
        if src_len > target {
            let trunc = src_len - target;
            src = &src[trunc..];
            src_len = target;
        }
        let sign_byte = if src[0] & 0x80 != 0 { 0xFF } else { 0x00 };
        let mut out = vec![0u8; target];
        for i in 0..src_len {
            out[i] = src[src_len - 1 - i];
        }
        for byte in out.iter_mut().take(target).skip(src_len) {
            *byte = sign_byte;
        }
        out
    }

    fn be_to_qdb_decimal(src: &[u8], target: usize) -> Vec<u8> {
        let mut src = src;
        let mut src_len = src.len();
        if src_len > target {
            let sign_byte = if src[0] & 0x80 != 0 { 0xFF } else { 0x00 };
            let trunc = src_len - target;
            assert!(src[..trunc].iter().all(|b| *b == sign_byte));
            src = &src[trunc..];
            src_len = target;
        }

        let sign_byte = if src[0] & 0x80 != 0 { 0xFF } else { 0x00 };
        if target <= 8 {
            let mut out = vec![sign_byte; target];
            for i in 0..src_len {
                out[i] = src[src_len - 1 - i];
            }
            return out;
        }

        let mut out = vec![0u8; target];
        let words = target / 8;
        let sign_prefix = target - src_len;
        for w in 0..words {
            for i in 0..8 {
                let extended_pos = w * 8 + 7 - i;
                out[w * 8 + i] = if extended_pos < sign_prefix {
                    sign_byte
                } else {
                    src[extended_pos - sign_prefix]
                };
            }
        }
        out
    }

    fn expected_from_i32<const N: usize>(values: &[i32]) -> Vec<u8> {
        let mut out = Vec::with_capacity(values.len() * N);
        for v in values {
            let bytes = v.to_le_bytes();
            out.extend_from_slice(&bytes[..N]);
        }
        out
    }

    struct ColumnBuffers {
        data_vec: AcVec<u8>,
        aux_vec: Option<AcVec<u8>>,
        sym_offsets: Option<AcVec<u64>>,
        sym_chars: Option<AcVec<u8>>,
        expected_data_buff: Option<AcVec<u8>>,
        expected_aux_buff: Option<AcVec<u8>>,
    }

    fn create_col_data_buff_symbol(row_count: usize, distinct_values: usize) -> ColumnBuffers {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut symbol_data_buff = AcVec::new_in(allocator.clone());
        let mut expected_aux_buff = AcVec::new_in(allocator.clone());
        let mut expected_data_buff = AcVec::new_in(allocator);

        let str_values: Vec<String> = (0..distinct_values)
            .map(|_| generate_random_unicode_string(10))
            .collect();

        let (symbol_chars_buff, symbol_offsets_buff) = serialize_as_symbols(&str_values);

        let mut i = 0;
        let null_sym_value = i32::MIN.to_le_bytes();
        while i < row_count {
            let symbol_value = i % distinct_values;
            symbol_data_buff
                .extend_from_slice(&(symbol_value as i32).to_le_bytes())
                .unwrap();

            let str_value = &str_values[i % distinct_values];
            Varchar.append(
                &mut expected_aux_buff,
                &mut expected_data_buff,
                Some(str_value.as_bytes()),
            );
            i += 1;

            if i < row_count {
                symbol_data_buff.extend_from_slice(&null_sym_value).unwrap();
                Varchar.append(&mut expected_aux_buff, &mut expected_data_buff, None);
                i += 1;
            }
        }

        ColumnBuffers {
            data_vec: symbol_data_buff,
            aux_vec: None,
            sym_offsets: Some(symbol_offsets_buff),
            sym_chars: Some(symbol_chars_buff),
            expected_data_buff: Some(expected_data_buff),
            expected_aux_buff: Some(expected_aux_buff),
        }
    }

    fn serialize_as_symbols(symbol_chars: &[String]) -> (AcVec<u8>, AcVec<u64>) {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut chars = AcVec::new_in(allocator.clone());
        let mut offsets = AcVec::new_in(allocator);

        for s in symbol_chars {
            let sym_chars: Vec<_> = s.encode_utf16().collect();
            let len = sym_chars.len();
            offsets.push(chars.len() as u64).unwrap();
            chars
                .extend_from_slice(&(len as u32).to_le_bytes())
                .unwrap();
            let encoded: &[u8] = unsafe {
                std::slice::from_raw_parts(
                    sym_chars.as_ptr() as *const u8,
                    sym_chars.len() * size_of::<u16>(),
                )
            };
            chars.extend_from_slice(encoded).unwrap();
        }

        (chars, offsets)
    }

    fn create_col_data_buff_varchar(row_count: usize, distinct_values: usize) -> ColumnBuffers {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut aux_buff = AcVec::new_in(allocator.clone());
        let mut data_buff = AcVec::new_in(allocator);

        let str_values: Vec<String> = (0..distinct_values)
            .map(|_| generate_random_unicode_string(10))
            .collect();

        let mut i = 0;
        while i < row_count {
            let str_value = &str_values[i % distinct_values];
            Varchar.append(&mut aux_buff, &mut data_buff, Some(str_value.as_bytes()));
            i += 1;

            if i < row_count {
                Varchar.append(&mut aux_buff, &mut data_buff, None);
                i += 1;
            }
        }
        ColumnBuffers {
            data_vec: data_buff,
            aux_vec: Some(aux_buff),
            sym_offsets: None,
            sym_chars: None,
            expected_data_buff: None,
            expected_aux_buff: None,
        }
    }

    fn create_col_data_buff_string(row_count: usize, distinct_values: usize) -> ColumnBuffers {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let value_size = size_of::<i64>();
        let mut aux_buff = AcVec::new_in(allocator.clone());
        aux_buff.extend_with(value_size, 0u8).unwrap();
        let mut data_buff = AcVec::new_in(allocator);

        let str_values: Vec<Vec<u16>> = (0..distinct_values)
            .map(|_| generate_random_unicode_string(10).encode_utf16().collect())
            .collect();

        let mut i = 0;
        while i < row_count {
            let str_value = &str_values[i % distinct_values];
            data_buff
                .extend_from_slice(&(str_value.len() as i32).to_le_bytes())
                .unwrap();
            data_buff
                .extend_from_slice(str_value.to_byte_slice())
                .unwrap();
            aux_buff
                .extend_from_slice(&data_buff.len().to_le_bytes())
                .unwrap();
            i += 1;

            if i < row_count {
                data_buff.extend_from_slice(&(-1i32).to_le_bytes()).unwrap();
                aux_buff
                    .extend_from_slice(&data_buff.len().to_le_bytes())
                    .unwrap();
                i += 1;
            }
        }
        ColumnBuffers {
            data_vec: data_buff,
            aux_vec: Some(aux_buff),
            sym_offsets: None,
            sym_chars: None,
            expected_data_buff: None,
            expected_aux_buff: None,
        }
    }

    fn create_col_data_buff_array(row_count: usize, distinct_values: usize) -> ColumnBuffers {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let mut aux_buff = AcVec::new_in(allocator.clone());
        let mut data_buff = AcVec::new_in(allocator);

        let arr_values: Vec<Vec<u8>> = (0..distinct_values)
            .map(|_| generate_random_binary(10))
            .collect();

        let mut i = 0;
        while i < row_count {
            let arr_value = &arr_values[i % distinct_values];
            append_raw_array(&mut aux_buff, &mut data_buff, arr_value).unwrap();
            i += 1;

            if i < row_count {
                append_array_null(&mut aux_buff, &data_buff).unwrap();
                i += 1;
            }
        }
        ColumnBuffers {
            data_vec: data_buff,
            aux_vec: Some(aux_buff),
            sym_offsets: None,
            sym_chars: None,
            expected_data_buff: None,
            expected_aux_buff: None,
        }
    }

    fn create_fix_column(
        id: i32,
        row_count: usize,
        name: &'static str,
        primary_data: &[u8],
        col_type: ColumnType,
    ) -> Column {
        Column::from_raw_data(
            id,
            name,
            col_type.code(),
            0,
            row_count,
            primary_data.as_ptr(),
            primary_data.len(),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap()
    }

    fn create_var_column(
        id: i32,
        row_count: usize,
        name: &'static str,
        primary_data: &[u8],
        aux_data: &[u8],
        col_type: ColumnType,
    ) -> Column {
        Column::from_raw_data(
            id,
            name,
            col_type.code(),
            0,
            row_count,
            primary_data.as_ptr(),
            primary_data.len(),
            aux_data.as_ptr(),
            aux_data.len(),
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap()
    }

    fn create_symbol_column(
        id: i32,
        row_count: usize,
        name: &'static str,
        primary_data: &[u8],
        chars_data: &[u8],
        offsets: &[u64],
        col_type: ColumnType,
    ) -> Column {
        Column::from_raw_data(
            id,
            name,
            col_type.code(),
            0,
            row_count,
            primary_data.as_ptr(),
            primary_data.len(),
            chars_data.as_ptr(),
            chars_data.len(),
            offsets.as_ptr(),
            offsets.len(),
            false,
            false,
            0,
        )
        .unwrap()
    }

    #[test]
    fn test_decode_row_group_filtered_empty_filter() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 10;
        let row_group_size = 10;
        let data_page_size = 5;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        let columns = vec![(0i32, ColumnTypeTag::Int.into_type())];
        let rows_filter: Vec<i64> = vec![];

        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                row_group_size as u32,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, 0);
        assert_eq!(rgb.column_bufs[0].data_vec.len(), 0);
    }

    #[test]
    fn test_decode_row_group_filtered_single_row() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 10;
        let row_group_size = 10;
        let data_page_size = 5;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        let columns = vec![(0i32, ColumnTypeTag::Int.into_type())];
        let rows_filter: Vec<i64> = vec![3];

        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                row_group_size as u32,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, 1);
        assert_eq!(rgb.column_bufs[0].data_vec.len(), 4);
        assert_eq!(
            rgb.column_bufs[0].data_vec.as_slice(),
            &expected_buff.data_vec[12..16]
        );
    }

    #[test]
    fn test_decode_row_group_filtered_consecutive_rows() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 20;
        let row_group_size = 20;
        let data_page_size = 5;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);

        let columns = vec![(0i32, ColumnTypeTag::Int.into_type())];
        let rows_filter: Vec<i64> = vec![5, 6, 7, 8];

        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                row_group_size as u32,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, 4);
        assert_eq!(rgb.column_bufs[0].data_vec.len(), 16);
        assert_eq!(
            rgb.column_bufs[0].data_vec.as_slice(),
            &expected_buff.data_vec[20..36]
        );
    }

    #[test]
    fn test_decode_row_group_filtered_non_consecutive_rows() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 20;
        let row_group_size = 20;
        let data_page_size = 5;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        let columns = vec![(0i32, ColumnTypeTag::Int.into_type())];
        let rows_filter: Vec<i64> = vec![2, 5, 10, 15];

        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                row_group_size as u32,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, 4);
        assert_eq!(rgb.column_bufs[0].data_vec.len(), 16);

        let result: Vec<i32> = rgb.column_bufs[0]
            .data_vec
            .chunks(4)
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
            .collect();
        let expected: Vec<i32> = [2, 5, 10, 15]
            .iter()
            .map(|&i| {
                i32::from_le_bytes(
                    expected_buff.data_vec[i * 4..(i + 1) * 4]
                        .try_into()
                        .unwrap(),
                )
            })
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_decode_row_group_filtered_fill_nulls_true() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 10;
        let row_group_size = 10;
        let data_page_size = 5;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        let columns = vec![(0i32, ColumnTypeTag::Int.into_type())];
        let rows_filter: Vec<i64> = vec![1, 3, 5];

        let count = decoder
            .decode_row_group_filtered::<true>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                row_group_size as u32,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, 10);
        assert_eq!(rgb.column_bufs[0].data_vec.len(), 40);
        let result: Vec<i32> = rgb.column_bufs[0]
            .data_vec
            .chunks(4)
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
            .collect();

        for (i, &val) in result.iter().enumerate() {
            if rows_filter.contains(&(i as i64)) {
                let expected_val = i32::from_le_bytes(
                    expected_buff.data_vec[i * 4..(i + 1) * 4]
                        .try_into()
                        .unwrap(),
                );
                assert_eq!(val, expected_val, "Row {} should have value", i);
            } else {
                assert_eq!(val, i32::MIN, "Row {} should be NULL", i);
            }
        }
    }

    #[test]
    fn test_decode_row_group_filtered_across_pages() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 100;
        let row_group_size = 100;
        let data_page_size = 10; // 10 pages of 10 rows each
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        let columns = vec![(0i32, ColumnTypeTag::Int.into_type())];
        let rows_filter: Vec<i64> = vec![5, 25, 55, 95];

        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                row_group_size as u32,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, 4);
        let result: Vec<i32> = rgb.column_bufs[0]
            .data_vec
            .chunks(4)
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
            .collect();
        let expected: Vec<i32> = [5, 25, 55, 95]
            .iter()
            .map(|&i| {
                i32::from_le_bytes(
                    expected_buff.data_vec[i * 4..(i + 1) * 4]
                        .try_into()
                        .unwrap(),
                )
            })
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_decode_row_group_filtered_with_row_range() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 20;
        let row_group_size = 20;
        let data_page_size = 5;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i32, 4, _>(row_count, INT_NULL, |int| int.to_le_bytes());
        let file = write_parquet_file(
            row_count,
            row_group_size,
            data_page_size,
            version,
            expected_buff.data_vec.as_ref(),
        );

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);

        let columns = vec![(0i32, ColumnTypeTag::Int.into_type())];
        let rows_filter: Vec<i64> = vec![0, 2, 4, 6, 8];

        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                5,
                15,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, 5);

        let result: Vec<i32> = rgb.column_bufs[0]
            .data_vec
            .chunks(4)
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
            .collect();

        let expected: Vec<i32> = [5, 7, 9, 11, 13]
            .iter()
            .map(|&i| {
                i32::from_le_bytes(
                    expected_buff.data_vec[i * 4..(i + 1) * 4]
                        .try_into()
                        .unwrap(),
                )
            })
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_decode_row_group_filtered_symbol_column_top_with_row_range() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let column_top = 8usize;
        let symbol_count = 4usize;
        let data_row_count = 20usize;
        let total_row_count = column_top + data_row_count;
        let row_group_size = total_row_count;
        let data_page_size = 10;
        let version = Version::V2;

        let data_values: Vec<i32> = (0..data_row_count)
            .map(|i| (i % symbol_count) as i32)
            .collect();
        let symbol_values: Vec<String> = (0..symbol_count).map(|i| format!("s{i}")).collect();
        let (symbol_chars, symbol_offsets) = serialize_as_symbols(&symbol_values);

        let column = Column::from_raw_data(
            0,
            "symbol_col",
            ColumnTypeTag::Symbol.into_type().code(),
            column_top as i64,
            total_row_count,
            data_values.as_ptr() as *const u8,
            std::mem::size_of_val(data_values.as_slice()),
            symbol_chars.as_ptr(),
            symbol_chars.len(),
            symbol_offsets.as_ptr(),
            symbol_offsets.len(),
            false,
            false,
            0,
        )
        .unwrap();

        let file =
            write_cols_to_parquet_file(row_group_size, data_page_size, version, vec![column]);
        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        let columns = vec![(0i32, ColumnTypeTag::Symbol.into_type())];

        let row_group_lo = 5u32;
        let row_group_hi = 23u32;
        let rows_filter: Vec<i64> = vec![0, 1, 2, 3, 5, 8, 10, 14, 17];

        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                row_group_lo,
                row_group_hi,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, rows_filter.len());
        let result: Vec<i32> = rgb.column_bufs[0]
            .data_vec
            .chunks(std::mem::size_of::<i32>())
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
            .collect();
        let expected: Vec<i32> = rows_filter
            .iter()
            .map(|&row| {
                let abs_row = row_group_lo as usize + row as usize;
                if abs_row < column_top {
                    i32::MIN
                } else {
                    data_values[abs_row - column_top]
                }
            })
            .collect();
        assert_eq!(
            rgb.column_bufs[0].data_vec.len(),
            rows_filter.len() * std::mem::size_of::<i32>(),
            "result={result:?}, expected={expected:?}"
        );
        assert_eq!(result, expected);
    }

    // No-sentinel source (SHORT) widened to a sentinel target (LONG) on the filtered decode
    // path: column-top rows that pass the filter must materialize as the target NULL sentinel
    // (i64::MIN), not 0. Covers FILL_NULLS=false (compacted) and true (full scan order), with a
    // partial window (row_group_lo > 0). Regression for the M1 "leading_nulls = 0" follow-up.
    #[test]
    fn test_decode_row_group_filtered_short_to_long_column_top() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let column_top = 8usize;
        let data_row_count = 20usize;
        let total_row_count = column_top + data_row_count;
        let row_group_size = total_row_count;
        let data_page_size = 10;
        let version = Version::V2;

        let data_values: Vec<i16> = (0..data_row_count).map(|i| (i as i16) * 10 + 1).collect();

        let column = Column::from_raw_data(
            0,
            "short_col",
            ColumnTypeTag::Short.into_type().code(),
            column_top as i64,
            total_row_count,
            data_values.as_ptr() as *const u8,
            std::mem::size_of_val(data_values.as_slice()),
            null(),
            0,
            null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let file =
            write_cols_to_parquet_file(row_group_size, data_page_size, version, vec![column]);
        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        // Decode the SHORT parquet column as LONG (lazy widening conversion).
        let columns = vec![(0i32, ColumnTypeTag::Long.into_type())];

        let row_group_lo = 5u32;
        let row_group_hi = 23u32;
        // Window-relative, ascending. abs_row = row_group_lo + entry; null iff abs_row < column_top.
        let rows_filter: Vec<i64> = vec![0, 1, 2, 3, 5, 8, 10, 14, 17];

        // FILL_NULLS=false: compacted output, one i64 per matched row.
        let mut rgb = RowGroupBuffers::new(allocator.clone());
        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                row_group_lo,
                row_group_hi,
                &rows_filter,
            )
            .unwrap();
        assert_eq!(count, rows_filter.len());
        let result: Vec<i64> = rgb.column_bufs[0]
            .data_vec
            .chunks(std::mem::size_of::<i64>())
            .map(|c| i64::from_le_bytes(c.try_into().unwrap()))
            .collect();
        let expected: Vec<i64> = rows_filter
            .iter()
            .map(|&row| {
                let abs_row = row_group_lo as usize + row as usize;
                if abs_row < column_top {
                    i64::MIN
                } else {
                    data_values[abs_row - column_top] as i64
                }
            })
            .collect();
        assert_eq!(result, expected, "FILL_NULLS=false");

        // FILL_NULLS=true: full scan order over [row_group_lo, row_group_hi). The late-
        // materialization consumer reads ONLY matched positions (record.setRowIndex(rows.get(i))
        // in AsyncWindowJoinRecordCursorFactory), so we assert just those. Unmatched positions
        // are placeholders the consumer never reads; for a no-sentinel source they keep the
        // source-null fill (0), which is irrelevant. Matched column-top rows must be i64::MIN.
        let mut rgb_fill = RowGroupBuffers::new(allocator);
        let count_fill = decoder
            .decode_row_group_filtered::<true>(
                &mut ctx,
                &mut rgb_fill,
                0,
                &columns,
                0,
                row_group_lo,
                row_group_hi,
                &rows_filter,
            )
            .unwrap();
        assert_eq!(count_fill, (row_group_hi - row_group_lo) as usize);
        let result_fill: Vec<i64> = rgb_fill.column_bufs[0]
            .data_vec
            .chunks(std::mem::size_of::<i64>())
            .map(|c| i64::from_le_bytes(c.try_into().unwrap()))
            .collect();
        for &row in &rows_filter {
            let j = row as usize; // FILL_NULLS=true output is indexed by window-relative row
            let abs_row = row_group_lo as usize + j;
            let want = if abs_row < column_top {
                i64::MIN
            } else {
                data_values[abs_row - column_top] as i64
            };
            assert_eq!(result_fill[j], want, "FILL_NULLS=true matched row {j}");
        }
    }

    #[test]
    fn test_decode_flba_decimal_sign_extended_unfiltered() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let src_len = 16;
        let values = [
            // +123 as 16-byte BE
            [
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x7B,
            ],
            // -1 as 16-byte BE
            [0xFF; 16],
        ];
        let mut buffer = Vec::new();
        for v in values {
            buffer.extend_from_slice(&v);
        }

        let page = make_required_page(
            make_decimal_flba_type(src_len, 10, 2),
            Encoding::Plain,
            buffer,
            values.len(),
        );
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type: ColumnTypeTag::Decimal64.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        decode_page(&page, None, &mut bufs, col_info, 0, values.len(), None).unwrap();

        let mut expected = Vec::new();
        expected.extend_from_slice(&be_to_le_truncate(&values[0], 8));
        expected.extend_from_slice(&be_to_le_truncate(&values[1], 8));
        assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
    }

    // Decode an all-null V1 page whose DELTA_BINARY_PACKED values buffer is EMPTY
    // (no header) -- the shape pre-fix QuestDB and some foreign encoders produce
    // -- through the real decode_page path, asserting every row is the given
    // Int64-width null sentinel. Every all-null integration test goes through the
    // current header-emitting writer, so this is the only coverage of
    // MiniblockIterator::try_new's empty-buffer branch via decode_page. Reverting
    // just the reader fix makes this fail (try_new rejects the empty buffer)
    // while the integration round-trips still pass.
    fn assert_empty_delta_int64_page_all_null(column_type: ColumnType, null_sentinel: i64) {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let n = 10usize;

        // Definition levels: n rows, all null (level 0), RLE-encoded (bit width 1).
        let mut def_levels = Vec::new();
        encode_u32(&mut def_levels, std::iter::repeat_n(0u32, n), n, 1).unwrap();

        // V1 optional page layout: [u32 def-levels length][def-levels][values].
        // The values buffer is left empty -- the shape this branch must tolerate.
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&(def_levels.len() as u32).to_le_bytes());
        buffer.extend_from_slice(&def_levels);

        let page = TestDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: n as i32,
                encoding: Encoding::DeltaBinaryPacked.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            descriptor: Descriptor {
                primitive_type: PrimitiveType {
                    field_info: FieldInfo {
                        name: "col".to_string(),
                        repetition: Repetition::Optional,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::Int64,
                },
                max_def_level: 1,
                max_rep_level: 0,
            },
            buffer,
        };
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        decode_page(&page, None, &mut bufs, col_info, 0, n, None).unwrap();

        assert_eq!(bufs.data_vec.len(), n * size_of::<i64>());
        let out: &[i64] = unsafe { std::slice::from_raw_parts(bufs.data_vec.as_ptr().cast(), n) };
        assert_eq!(out, &[null_sentinel; 10]);
    }

    #[test]
    fn decode_page_empty_delta_buffer_decodes_all_null() {
        // LONG: the common all-null delta column type.
        assert_empty_delta_int64_page_all_null(ColumnTypeTag::Long.into_type(), i64::MIN);
    }

    #[test]
    fn decode_page_empty_delta_buffer_decimal64_all_null() {
        // Decimal64 (Int64 physical type) also dispatches DELTA pages, with its
        // own null sentinel. QuestDB's writer never emits DELTA for decimals, so
        // this reader-side path is only reachable from foreign files; covers the
        // distinct decode.rs dispatch arm.
        assert_empty_delta_int64_page_all_null(ColumnTypeTag::Decimal64.into_type(), i64::MIN);
    }

    // Decode an all-null V1 ByteArray page (n rows, every definition level 0) whose
    // values buffer is exactly `values`, through the real decode_page dispatch, and
    // return its (data_vec, aux_vec). With `values` empty this is the header-less
    // shape a foreign encoder can emit for an all-null DELTA varlen column and that
    // read_parquet() hands straight to the slicers.
    fn decode_all_null_varlen_page(
        column_type: ColumnType,
        encoding: Encoding,
        values: &[u8],
    ) -> (Vec<u8>, Vec<u8>) {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let n = 10usize;

        // Definition levels: n rows, all null (level 0), RLE-encoded (bit width 1).
        let mut def_levels = Vec::new();
        encode_u32(&mut def_levels, std::iter::repeat_n(0u32, n), n, 1).unwrap();

        // V1 optional page layout: [u32 def-levels length][def-levels][values].
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&(def_levels.len() as u32).to_le_bytes());
        buffer.extend_from_slice(&def_levels);
        buffer.extend_from_slice(values);

        let page = TestDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: n as i32,
                encoding: encoding.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            descriptor: Descriptor {
                primitive_type: PrimitiveType {
                    field_info: FieldInfo {
                        name: "col".to_string(),
                        repetition: Repetition::Optional,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::ByteArray,
                },
                max_def_level: 1,
                max_rep_level: 0,
            },
            buffer,
        };
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        decode_page(&page, None, &mut bufs, col_info, 0, n, None).unwrap();
        (
            bufs.data_vec.as_slice().to_vec(),
            bufs.aux_vec.as_slice().to_vec(),
        )
    }

    // A compliant zero-value delta header for `encoding` -- the self-describing
    // shape a spec-following encoder emits for an all-null page. It decodes cleanly
    // today (block_size/num_mini_blocks are non-zero), so it serves as the golden
    // reference for what the header-less empty-buffer page must decode to.
    fn compliant_zero_value_delta_values(encoding: Encoding) -> Vec<u8> {
        let mut values = Vec::new();
        match encoding {
            Encoding::DeltaLengthByteArray => {
                parquet2::encoding::delta_length_byte_array::encode(
                    std::iter::empty::<&[u8]>(),
                    &mut values,
                );
            }
            Encoding::DeltaByteArray => {
                parquet2::encoding::delta_byte_array::encode(
                    std::iter::empty::<&[u8]>(),
                    &mut values,
                );
            }
            other => panic!("unsupported delta encoding {other:?}"),
        }
        assert!(
            !values.is_empty(),
            "reference zero-value header must be non-empty"
        );
        values
    }

    // An all-null varlen page whose values buffer is EMPTY (no delta header) must
    // decode byte-identically to the same page carrying a compliant zero-value
    // delta header. For an all-null page the values buffer is never read, so the
    // two agree -- but before the slicer empty-buffer guard, the empty buffer drove
    // the vendored parquet2 delta decoder into a 0/0 division that panicked and
    // aborted the JVM across the JNI boundary.
    fn assert_empty_delta_varlen_page_all_null(column_type: ColumnType, encoding: Encoding) {
        let reference = compliant_zero_value_delta_values(encoding);
        let (empty_data, empty_aux) = decode_all_null_varlen_page(column_type, encoding, &[]);
        let (ref_data, ref_aux) = decode_all_null_varlen_page(column_type, encoding, &reference);
        assert_eq!(
            empty_data, ref_data,
            "data_vec from empty buffer must match the compliant zero-value page"
        );
        assert_eq!(
            empty_aux, ref_aux,
            "aux_vec from empty buffer must match the compliant zero-value page"
        );
    }

    #[test]
    fn decode_page_empty_delta_length_buffer_string_all_null() {
        assert_empty_delta_varlen_page_all_null(
            ColumnTypeTag::String.into_type(),
            Encoding::DeltaLengthByteArray,
        );
    }

    #[test]
    fn decode_page_empty_delta_length_buffer_varchar_all_null() {
        assert_empty_delta_varlen_page_all_null(
            ColumnTypeTag::Varchar.into_type(),
            Encoding::DeltaLengthByteArray,
        );
    }

    #[test]
    fn decode_page_empty_delta_length_buffer_binary_all_null() {
        assert_empty_delta_varlen_page_all_null(
            ColumnTypeTag::Binary.into_type(),
            Encoding::DeltaLengthByteArray,
        );
    }

    #[test]
    fn decode_page_empty_delta_length_buffer_array_all_null() {
        assert_empty_delta_varlen_page_all_null(
            encode_array_type(ColumnTypeTag::Double, 1).unwrap(),
            Encoding::DeltaLengthByteArray,
        );
    }

    #[test]
    fn decode_page_empty_delta_byte_array_buffer_varchar_all_null() {
        assert_empty_delta_varlen_page_all_null(
            ColumnTypeTag::Varchar.into_type(),
            Encoding::DeltaByteArray,
        );
    }

    #[test]
    fn decode_page_empty_delta_byte_array_buffer_varchar_slice_all_null() {
        assert_empty_delta_varlen_page_all_null(
            ColumnTypeTag::VarcharSlice.into_type(),
            Encoding::DeltaByteArray,
        );
    }

    #[test]
    fn decode_page_empty_delta_length_buffer_string_null_layout() {
        // Anchors the golden-reference checks above: confirm the all-null result is
        // genuine, not merely a non-panicking artifact. A QuestDB String column
        // materializes each null row as a -1 length marker (4 bytes), no payload.
        let (data, _aux) = decode_all_null_varlen_page(
            ColumnTypeTag::String.into_type(),
            Encoding::DeltaLengthByteArray,
            &[],
        );
        assert_eq!(data.len(), 10 * size_of::<i32>());
        let lengths: &[i32] = unsafe { std::slice::from_raw_parts(data.as_ptr().cast(), 10) };
        assert_eq!(lengths, &[-1i32; 10]);
    }

    #[test]
    fn decode_page_empty_delta_length_buffer_partial_null_errors_not_panics() {
        // A corrupt page that claims a non-null (definition level 1) yet provides
        // an EMPTY values buffer must surface a clean decode error, never abort the
        // JVM. The empty-buffer try_new guard alone would relocate the parquet2 0/0
        // panic into DeltaLengthArraySlicer::next()'s length-index lookup; the
        // bounds check there turns it into a Layout error instead.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let n = 10usize;

        // One non-null followed by nine nulls, RLE-encoded (bit width 1).
        let levels = [1u32, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let mut def_levels = Vec::new();
        encode_u32(&mut def_levels, levels.into_iter(), n, 1).unwrap();

        let mut buffer = Vec::new();
        buffer.extend_from_slice(&(def_levels.len() as u32).to_le_bytes());
        buffer.extend_from_slice(&def_levels);
        // values buffer intentionally empty -- contradicts the claimed non-null.

        let page = TestDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: n as i32,
                encoding: Encoding::DeltaLengthByteArray.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            descriptor: Descriptor {
                primitive_type: PrimitiveType {
                    field_info: FieldInfo {
                        name: "col".to_string(),
                        repetition: Repetition::Optional,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::ByteArray,
                },
                max_def_level: 1,
                max_rep_level: 0,
            },
            buffer,
        };
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type: ColumnTypeTag::String.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        let err = decode_page(&page, None, &mut bufs, col_info, 0, n, None)
            .expect_err("a non-null claim over an empty values buffer must be a decode error");
        assert!(
            err.to_string().contains("not enough values to iterate"),
            "unexpected error: {err}"
        );
    }

    // Decode an all-non-null V1 ByteArray page of `strings` under `encoding` through
    // the real decode_page dispatch, reading only rows [0, row_hi). Returns its
    // (data_vec, aux_vec). With row_hi < strings.len() this is the partial-range read
    // that regressed C1: decode_byte_array_dispatch hands row_hi straight to the
    // DELTA slicer, so the value-bytes offset must be computed over the whole length
    // stream, not the blocks take(row_hi) entered.
    fn decode_delta_varlen_page_partial(
        column_type: ColumnType,
        encoding: Encoding,
        strings: &[&[u8]],
        row_hi: usize,
    ) -> (Vec<u8>, Vec<u8>) {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let n = strings.len();

        let mut values = Vec::new();
        match encoding {
            Encoding::DeltaLengthByteArray => {
                parquet2::encoding::delta_length_byte_array::encode(
                    strings.iter().copied(),
                    &mut values,
                );
            }
            Encoding::DeltaByteArray => {
                parquet2::encoding::delta_byte_array::encode(strings.iter().copied(), &mut values);
            }
            other => panic!("unsupported delta encoding {other:?}"),
        }

        // Definition levels: n rows, all non-null (level 1), RLE-encoded (bit width 1).
        let mut def_levels = Vec::new();
        encode_u32(&mut def_levels, std::iter::repeat_n(1u32, n), n, 1).unwrap();

        // V1 optional page layout: [u32 def-levels length][def-levels][values].
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&(def_levels.len() as u32).to_le_bytes());
        buffer.extend_from_slice(&def_levels);
        buffer.extend_from_slice(&values);

        let page = TestDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: n as i32,
                encoding: encoding.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            descriptor: Descriptor {
                primitive_type: PrimitiveType {
                    field_info: FieldInfo {
                        name: "col".to_string(),
                        repetition: Repetition::Optional,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::ByteArray,
                },
                max_def_level: 1,
                max_rep_level: 0,
            },
            buffer,
        };
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        decode_page(&page, None, &mut bufs, col_info, 0, row_hi, None).unwrap();
        (
            bufs.data_vec.as_slice().to_vec(),
            bufs.aux_vec.as_slice().to_vec(),
        )
    }

    // Reading the first `row_hi` values of a multi-block DELTA page must yield
    // exactly what fully decoding a page of just those `row_hi` values yields -- the
    // decoded prefix cannot depend on how many more values follow it. Before the
    // offset fix the partial read of the 300-value page (length stream spanning
    // three 128-value blocks) began inside the length stream and diverged from the
    // reference. 300 distinct varying-length values exercise non-zero-bit-width
    // later blocks, whose miniblock bytes the buggy offset also dropped.
    fn assert_delta_varlen_partial_matches_prefix(column_type: ColumnType, encoding: Encoding) {
        let owned: Vec<String> = (0..300).map(|i| format!("v{i}")).collect();
        let all: Vec<&[u8]> = owned.iter().map(|s| s.as_bytes()).collect();
        let row_hi = 5;

        let (partial_data, partial_aux) =
            decode_delta_varlen_page_partial(column_type, encoding, &all, row_hi);
        let (ref_data, ref_aux) =
            decode_delta_varlen_page_partial(column_type, encoding, &all[..row_hi], row_hi);

        assert_eq!(
            partial_data, ref_data,
            "partial multi-block decode data_vec must match the prefix-only decode"
        );
        assert_eq!(
            partial_aux, ref_aux,
            "partial multi-block decode aux_vec must match the prefix-only decode"
        );
    }

    #[test]
    fn decode_page_delta_length_string_partial_range_multi_block() {
        assert_delta_varlen_partial_matches_prefix(
            ColumnTypeTag::String.into_type(),
            Encoding::DeltaLengthByteArray,
        );
    }

    #[test]
    fn decode_page_delta_length_varchar_partial_range_multi_block() {
        assert_delta_varlen_partial_matches_prefix(
            ColumnTypeTag::Varchar.into_type(),
            Encoding::DeltaLengthByteArray,
        );
    }

    #[test]
    fn decode_page_delta_byte_array_varchar_partial_range_multi_block() {
        // The DeltaByteArray path (prefix + suffix streams, DeltaBytesArraySlicer) is
        // foreign-only today, but its offset carries the same latent bug, so guard
        // its partial-range read too.
        assert_delta_varlen_partial_matches_prefix(
            ColumnTypeTag::Varchar.into_type(),
            Encoding::DeltaByteArray,
        );
    }

    // Like decode_delta_varlen_page_partial but with an explicit null pattern:
    // def_levels[i] == 1 marks a non-null row, 0 a null row, and non_null_strings
    // holds only the non-null values (its length must equal the number of 1s). The
    // DELTA_LENGTH stream encodes only the non-null lengths, so this exercises the
    // interaction between the ROW count (row_hi, which bounds the slicer's take())
    // and the smaller NON-NULL count the slicer actually yields.
    fn decode_delta_string_with_nulls_partial(
        def_levels: &[u32],
        non_null_strings: &[&[u8]],
        row_hi: usize,
    ) -> (Vec<u8>, Vec<u8>) {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let n = def_levels.len();
        assert_eq!(
            def_levels.iter().filter(|&&d| d == 1).count(),
            non_null_strings.len(),
            "non_null_strings must match the number of non-null def levels"
        );

        let mut values = Vec::new();
        parquet2::encoding::delta_length_byte_array::encode(
            non_null_strings.iter().copied(),
            &mut values,
        );

        let mut def_buf = Vec::new();
        encode_u32(&mut def_buf, def_levels.iter().copied(), n, 1).unwrap();

        // V1 optional page layout: [u32 def-levels length][def-levels][values].
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&(def_buf.len() as u32).to_le_bytes());
        buffer.extend_from_slice(&def_buf);
        buffer.extend_from_slice(&values);

        let page = TestDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: n as i32,
                encoding: Encoding::DeltaLengthByteArray.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            descriptor: Descriptor {
                primitive_type: PrimitiveType {
                    field_info: FieldInfo {
                        name: "col".to_string(),
                        repetition: Repetition::Optional,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::ByteArray,
                },
                max_def_level: 1,
                max_rep_level: 0,
            },
            buffer,
        };
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type: ColumnTypeTag::String.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        decode_page(&page, None, &mut bufs, col_info, 0, row_hi, None).unwrap();
        (
            bufs.data_vec.as_slice().to_vec(),
            bufs.aux_vec.as_slice().to_vec(),
        )
    }

    #[test]
    fn decode_page_delta_length_string_partial_range_multi_block_with_nulls() {
        // The partial-range multi-block DELTA decode, but with NULLs in the cut
        // range. row_hi is a ROW count and bounds the slicer's take(), while the
        // DELTA length stream holds only the NON-NULL lengths -- a smaller count. A
        // partial read must still locate the value bytes correctly and place
        // nulls/values in the right rows. 300 rows with a null every 7th row give
        // 258 non-null values (a 3-block length stream); cutting at row 137 lands
        // inside the stream with 19 nulls before the cut. Reading [0, 137) from the
        // full page must match decoding a page of just those first 137 rows.
        let n = 300usize;
        let row_hi = 137usize;
        let def_levels: Vec<u32> = (0..n).map(|i| if i % 7 == 6 { 0 } else { 1 }).collect();
        // Varying-length non-null values so the delta blocks carry non-zero bit
        // widths (real miniblock bytes the offset walk must skip).
        let owned: Vec<String> = (0..n)
            .filter(|i| def_levels[*i] == 1)
            .map(|i| "ab".repeat(1 + (i % 9)))
            .collect();
        let non_null: Vec<&[u8]> = owned.iter().map(|s| s.as_bytes()).collect();

        let (partial_data, partial_aux) =
            decode_delta_string_with_nulls_partial(&def_levels, &non_null, row_hi);

        // Reference: a page of just the first row_hi rows (same null pattern, same
        // non-null values among them), decoded over the same range.
        let ref_def: Vec<u32> = def_levels[..row_hi].to_vec();
        let ref_non_null_count = ref_def.iter().filter(|&&d| d == 1).count();
        let ref_non_null: Vec<&[u8]> = non_null[..ref_non_null_count].to_vec();
        let (ref_data, ref_aux) =
            decode_delta_string_with_nulls_partial(&ref_def, &ref_non_null, row_hi);

        assert_eq!(
            partial_data, ref_data,
            "partial multi-block decode with nulls must match the prefix-only decode"
        );
        assert_eq!(
            partial_aux, ref_aux,
            "partial multi-block decode with nulls must match the prefix-only decode"
        );
    }

    #[test]
    fn decode_page_dict_num_values_over_buffer_errors_not_panics() {
        // End-to-end through decode_page: a dictionary-encoded Varchar column
        // whose dictionary page header claims far more values (i32::MAX) than its
        // buffer can hold. decode_page builds BaseVarDictDecoder, whose num_values
        // guard must surface a clean Layout error before it reaches the
        // dictionary-value reservation (try_reserve_dict_values), whose
        // tens-of-gigabytes request would otherwise abort the JVM when the
        // allocator refuses it. Proves the guard propagates through the full
        // decode dispatch, not just the direct constructor. The reservation
        // allocates eagerly, but whether such a request actually aborts is
        // allocator/overcommit dependent, so this test pins propagation of the
        // guard's rejection, not the abort.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // A valid 1-entry var-width dictionary buffer, but a lying header.
        let mut dict_page = make_dict_page_var(&[b"aaa".to_vec()]);
        dict_page.num_values = i32::MAX as usize;
        let dict_page = dict_page.as_page();

        let indices = [0u32];
        let page = make_dict_data_page(make_byte_array_type(), Encoding::RleDictionary, &indices);
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type: ColumnTypeTag::Varchar.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        let err = decode_page(
            &page,
            Some(&dict_page),
            &mut bufs,
            col_info,
            0,
            indices.len(),
            None,
        )
        .expect_err("an oversized dictionary num_values must error, not abort");
        assert!(
            err.to_string().contains("too short to hold"),
            "unexpected error: {err}"
        );
        // The rejected decode must free everything it allocated on the way to the
        // error: no leak across JNI on the abort-class path it replaces.
        drop(bufs);
        assert_eq!(tas.rss_mem_used(), 0, "decode error path leaked memory");
    }

    #[test]
    fn decode_page_dict_index_bitwidth_over_32_errors_not_panics() {
        // End-to-end through decode_page: a dictionary-encoded String column whose
        // index bit width (40) exceeds the 32-bit u32 the indices unpack into. The
        // RLE_DICTIONARY index decode reaches bitpacked::Decoder::<u32>::try_new,
        // whose num_bits guard must surface a clean error rather than reaching
        // unreachable!("invalid num_bits 40") and aborting the JVM. Proves the
        // guard propagates through the full decode dispatch. Values-buffer wire
        // format: [40 = bit width, 0x03 = bitpacked indicator (1 group of 8), then
        // 40 data bytes = 8 * 40 bits].
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // A valid var-width dictionary so the only fault is the index bit width.
        let dict_page = make_dict_page_var(&[b"aaa".to_vec(), b"bbb".to_vec(), b"ccc".to_vec()]);
        let dict_page = dict_page.as_page();

        let mut values = vec![40u8, 0x03];
        values.extend(std::iter::repeat_n(0u8, 40));
        let page = make_required_page(make_byte_array_type(), Encoding::RleDictionary, values, 8);
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type: ColumnTypeTag::String.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        let err = decode_page(&page, Some(&dict_page), &mut bufs, col_info, 0, 8, None)
            .expect_err("an index bit width over 32 must error, not abort");
        assert!(
            err.to_string().contains("exceeds"),
            "unexpected error: {err}"
        );
        // The rejected decode must free everything it allocated on the way to the
        // error: no leak across JNI on the abort-class path it replaces.
        drop(bufs);
        assert_eq!(tas.rss_mem_used(), 0, "decode error path leaked memory");
    }

    #[test]
    fn make_page_room_rejects_unsatisfiable_size_instead_of_aborting() {
        // A genuine i32::MAX (~2 GiB) request may succeed on a large host, so to pin the fallible
        // path deterministically we ask for usize::MAX: try_reserve_exact fails with
        // CapacityOverflow without attempting (and aborting on) a real allocation.
        let mut buf = Vec::new();
        let err = make_page_room(&mut buf, usize::MAX)
            .expect_err("an unsatisfiable decompressed size must error, not abort");
        assert!(
            err.to_string().contains("cannot allocate"),
            "unexpected error: {err}"
        );
        // The failure must be classified OutOfMemory, not Layout: on the write
        // path (parquet merges under ApplyWal2TableJob) a Layout error suspends
        // the table, whereas OutOfMemory backs off and retries -- the correct
        // response to transient memory pressure.
        assert!(
            matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)),
            "allocation failure must be classified OutOfMemory, not Layout: {err:?}"
        );
    }

    #[test]
    fn make_page_room_takes_what_the_page_needs() {
        // One buffer goes through every page of a file. One that has the room stays as it is, and
        // one that has not takes the bytes of the page, not twice what it had.
        let mut buf = vec![0xAB_u8; 1_000];
        let ptr = buf.as_ptr();
        make_page_room(&mut buf, 1_000).unwrap();
        make_page_room(&mut buf, 10).unwrap();
        assert_eq!(
            (ptr, 1_000, 1_000),
            (buf.as_ptr(), buf.len(), buf.capacity())
        );
        make_page_room(&mut buf, 1_001).unwrap();
        assert_eq!((0, 1_001), (buf.len(), buf.capacity()));
    }

    const PAGE_CODECS: [CompressionOptions; 5] = [
        CompressionOptions::Lz4Raw,
        CompressionOptions::Zstd(None),
        CompressionOptions::Snappy,
        CompressionOptions::Gzip(None),
        CompressionOptions::Brotli(None),
    ];

    #[test]
    fn a_page_is_decompressed_without_zeroing_its_memory() {
        // The body ends early, so the codec fails with the end of the page still unwritten: those
        // bytes are what they were. The buffer is empty, so nobody reads them.
        let values: Vec<u8> = (0..1_000).map(|x| (x * x % 251) as u8).collect();
        for options in PAGE_CODECS {
            let mut body = Vec::new();
            compress(options, &values, &mut body).unwrap();
            body.truncate(body.len() / 2);
            let mut buf = vec![0xAB_u8; 2_000];
            decompress_page(
                options.into(),
                &[0xCC; 3],
                &body,
                1_003,
                &mut buf,
                &mut None,
            )
            .unwrap_err();
            assert_eq!((0, 2_000), (buf.len(), buf.capacity()), "{options:?}");
            // SAFETY: the vector was created with 2,000 bytes, none of which has become
            // uninitialized since.
            unsafe { buf.set_len(2_000) };
            assert_eq!([0xAB_u8; 100], buf[903..1_003], "{options:?}");
        }
    }

    #[test]
    fn a_page_has_the_size_that_its_header_tells() {
        let values: Vec<u8> = (0..1_000).map(|x| (x * x % 251) as u8).collect();
        for options in PAGE_CODECS {
            let mut body = Vec::new();
            compress(options, &values, &mut body).unwrap();
            let mut empty = Vec::new();
            compress(options, &[], &mut empty).unwrap();
            for levels in [&[][..], &[0xCC; 3]] {
                let size = levels.len() + values.len();
                for held in [0, 500, 2_000] {
                    let page = |body: &[u8], size: usize| {
                        let mut buf = vec![0xAB_u8; held];
                        let result = decompress_page(
                            options.into(),
                            levels,
                            body,
                            size,
                            &mut buf,
                            &mut None,
                        );
                        assert!(result.is_ok() || buf.is_empty(), "{options:?}");
                        result.map(|_| buf).map_err(|error| error.to_string())
                    };
                    assert_eq!(Ok([levels, &values].concat()), page(&body, size));
                    // a page of nulls has levels only, and some writers store nothing after them
                    assert_eq!(Ok(levels.to_vec()), page(&empty, levels.len()));
                    assert_eq!(Ok(levels.to_vec()), page(&[], levels.len()));

                    let short = page(&body, size + 1).unwrap_err();
                    assert!(
                        short.ends_with("the page has 1000 bytes instead of 1001"),
                        "{options:?}: {short}"
                    );
                    page(&body, size - 1).expect_err("a page of more bytes");
                    page(&body, levels.len()).expect_err("a page of more than no bytes");
                    page(&[], size).expect_err("a page of no bytes");
                }
            }
        }
    }

    #[test]
    fn an_lz4_page_is_an_error_when_its_block_does_not_fit() {
        let values: Vec<u8> = (0..1_000).map(|x| (x * x % 251) as u8).collect();
        let mut body = Vec::new();
        compress(CompressionOptions::Lz4Raw, &values, &mut body).unwrap();
        for (body, size) in [(&body[..], 999), (&body[..body.len() - 1], 1_000), (&[], 7)] {
            let mut buf = Vec::new();
            let error = decompress_page(Compression::Lz4Raw, &[], body, size, &mut buf, &mut None);
            assert_eq!(
                format!("lz4: the block is malformed or has more than {size} bytes"),
                error.unwrap_err().to_string()
            );
        }
    }

    #[test]
    fn decompress_sliced_data_v2_uncompressed_does_not_size_buffer() {
        fn v2_uncompressed_page(body: &[u8], uncompressed_size: usize) -> SlicedDataPage<'_> {
            SlicedDataPage {
                header: DataPageHeader::V2(DataPageHeaderV2 {
                    num_values: 1,
                    num_nulls: 0,
                    num_rows: 1,
                    encoding: Encoding::Plain.into(),
                    definition_levels_byte_length: 0,
                    repetition_levels_byte_length: 0,
                    is_compressed: Some(false),
                    statistics: None,
                }),
                buffer: body,
                compression: Compression::Snappy,
                uncompressed_size,
                descriptor: Descriptor {
                    primitive_type: PrimitiveType::from_physical(
                        "c".to_string(),
                        PhysicalType::Int32,
                    ),
                    max_def_level: 0,
                    max_rep_level: 0,
                },
            }
        }

        // A V2 page with is_compressed=false is already uncompressed: the body is
        // returned as-is and the decompress buffer is never read. It must not be
        // sized -- the pre-hoist code resized it to the attacker-controlled
        // uncompressed_size (up to i32::MAX, unbounded by max_page_size) purely to
        // compare its length, memsetting a buffer with no decompression to amortize.
        let body = [10u8, 20, 30, 40];
        let page = v2_uncompressed_page(&body, body.len());
        let mut decompress_buffer = Vec::new();
        {
            let data_page =
                decompress_sliced_data(&page, &mut decompress_buffer, &mut None).unwrap();
            assert_eq!(data_page.buffer, &body[..]);
            assert_eq!(
                data_page.buffer.as_ptr(),
                body.as_ptr(),
                "must return the page body itself, not a decompressed copy"
            );
        }
        assert_eq!(
            decompress_buffer.capacity(),
            0,
            "is_compressed=false must not allocate or size the decompress buffer"
        );

        // The length check is preserved, now compared directly against the body:
        // a header whose uncompressed_size disagrees with the body still errors.
        let bad = v2_uncompressed_page(&body, body.len() + 1);
        let mut scratch = Vec::new();
        let err = decompress_sliced_data(&bad, &mut scratch, &mut None).unwrap_err();
        assert!(
            err.to_string().contains("incorrect decompressed size"),
            "unexpected error: {err}"
        );
    }

    fn snappy_compress(bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        compress(CompressionOptions::Snappy, bytes, &mut out).unwrap();
        out
    }

    fn int32_descriptor() -> Descriptor {
        Descriptor {
            primitive_type: PrimitiveType::from_physical("c".to_string(), PhysicalType::Int32),
            max_def_level: 0,
            max_rep_level: 0,
        }
    }

    #[test]
    fn decompress_sliced_data_v1_compressed_round_trips() {
        // V1 compressed arm: the whole page body is decompressed into the buffer.
        let values: Vec<u8> = (0..64u8).collect();
        let compressed = snappy_compress(&values);
        let page = SlicedDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: values.len() as i32,
                encoding: Encoding::Plain.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            buffer: &compressed,
            compression: Compression::Snappy,
            uncompressed_size: values.len(),
            descriptor: int32_descriptor(),
        };
        let mut decompress_buffer = Vec::new();
        let data_page = decompress_sliced_data(&page, &mut decompress_buffer, &mut None).unwrap();
        assert_eq!(data_page.buffer, &values[..]);
    }

    #[test]
    fn decompress_sliced_data_v2_compressed_round_trips() {
        // V2 compressed arm (can_decompress=true): the first `offset` bytes are
        // uncompressed levels copied verbatim, and only the values after them are
        // compressed and decompressed into decompress_buffer[offset..].
        let levels = [0xAAu8, 0xBB, 0xCC];
        let values: Vec<u8> = (0..40u8).collect();
        let mut body = levels.to_vec();
        body.extend_from_slice(&snappy_compress(&values));
        let page = SlicedDataPage {
            header: DataPageHeader::V2(DataPageHeaderV2 {
                num_values: values.len() as i32,
                num_nulls: 0,
                num_rows: values.len() as i32,
                encoding: Encoding::Plain.into(),
                definition_levels_byte_length: levels.len() as i32,
                repetition_levels_byte_length: 0,
                is_compressed: Some(true),
                statistics: None,
            }),
            buffer: &body,
            compression: Compression::Snappy,
            uncompressed_size: levels.len() + values.len(),
            descriptor: int32_descriptor(),
        };
        let mut decompress_buffer = Vec::new();
        let data_page = decompress_sliced_data(&page, &mut decompress_buffer, &mut None).unwrap();
        let mut expected = levels.to_vec();
        expected.extend_from_slice(&values);
        assert_eq!(data_page.buffer, &expected[..]);
    }

    #[test]
    fn decompress_sliced_dict_compressed_round_trips() {
        // decompress_sliced_dict sizes the buffer to uncompressed_size and
        // decompresses the whole dict page body into it.
        let values: Vec<u8> = (0..48u8).collect();
        let compressed = snappy_compress(&values);
        let page = SlicedDictPage {
            buffer: &compressed,
            compression: Compression::Snappy,
            uncompressed_size: values.len(),
            num_values: 12,
            is_sorted: false,
        };
        let mut buffer = Vec::new();
        let dict = decompress_sliced_dict(page, &mut buffer, &mut None).unwrap();
        assert_eq!(dict.buffer, &values[..]);
        assert_eq!(dict.num_values, 12);
    }

    #[test]
    fn decompress_sliced_data_compressed_lying_size_errors() {
        // A compressed page whose uncompressed_size under-claims the real
        // decompressed length must surface a clean error, not panic or abort.
        let values: Vec<u8> = (0..64u8).collect();
        let compressed = snappy_compress(&values);
        let page = SlicedDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: values.len() as i32,
                encoding: Encoding::Plain.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            buffer: &compressed,
            compression: Compression::Snappy,
            uncompressed_size: values.len() - 1, // lies: one byte short of the real output
            descriptor: int32_descriptor(),
        };
        let mut decompress_buffer = Vec::new();
        assert!(
            decompress_sliced_data(&page, &mut decompress_buffer, &mut None).is_err(),
            "a compressed page whose uncompressed_size under-claims the body must error"
        );
    }

    #[test]
    fn decompress_sliced_data_v2_compressed_lying_size_errors() {
        // V2 counterpart of the V1 lying-size test: a V2 compressed page whose
        // uncompressed_size under-claims the real decompressed length (levels +
        // values) must surface a clean error, not panic or abort.
        let levels = [0xAAu8, 0xBB, 0xCC];
        let values: Vec<u8> = (0..40u8).collect();
        let mut body = levels.to_vec();
        body.extend_from_slice(&snappy_compress(&values));
        let page = SlicedDataPage {
            header: DataPageHeader::V2(DataPageHeaderV2 {
                num_values: values.len() as i32,
                num_nulls: 0,
                num_rows: values.len() as i32,
                encoding: Encoding::Plain.into(),
                definition_levels_byte_length: levels.len() as i32,
                repetition_levels_byte_length: 0,
                is_compressed: Some(true),
                statistics: None,
            }),
            buffer: &body,
            compression: Compression::Snappy,
            uncompressed_size: levels.len() + values.len() - 1, // lies: one byte short
            descriptor: int32_descriptor(),
        };
        let mut decompress_buffer = Vec::new();
        assert!(
            decompress_sliced_data(&page, &mut decompress_buffer, &mut None).is_err(),
            "a V2 compressed page whose uncompressed_size under-claims the body must error"
        );
    }

    #[test]
    fn decompress_sliced_data_v2_invalid_levels_offset_errors() {
        fn v2_page(
            body: &[u8],
            uncompressed_size: usize,
            def_len: i32,
            rep_len: i32,
        ) -> SlicedDataPage<'_> {
            SlicedDataPage {
                header: DataPageHeader::V2(DataPageHeaderV2 {
                    num_values: 16,
                    num_nulls: 0,
                    num_rows: 16,
                    encoding: Encoding::Plain.into(),
                    definition_levels_byte_length: def_len,
                    repetition_levels_byte_length: rep_len,
                    is_compressed: Some(true),
                    statistics: None,
                }),
                buffer: body,
                compression: Compression::Snappy,
                uncompressed_size,
                descriptor: int32_descriptor(),
            }
        }

        // Compressible payload so compressed.len() < values.len(), letting us
        // isolate `offset > buffer.len()` from `offset > uncompressed_size`.
        let values = vec![0x42u8; 64];
        let compressed = snappy_compress(&values);
        assert!(compressed.len() > 2 && compressed.len() < values.len());

        let cases = [
            (-1, 0, values.len(), "negative def_len"),
            (0, -1, values.len(), "negative rep_len"),
            (-1, 1, values.len(), "cancelling negative def_len + rep_len"),
            (1, -1, values.len(), "cancelling def_len + negative rep_len"),
            (i32::MIN, i32::MIN, values.len(), "i32::MIN + i32::MIN"),
            (i32::MAX, 1, values.len(), "i32::MAX + 1 overflow"),
            (1, i32::MAX, values.len(), "1 + i32::MAX overflow"),
            (i32::MAX, i32::MAX, values.len(), "i32::MAX + i32::MAX"),
            (3, 0, 2, "offset > uncompressed_size"),
            (
                compressed.len() as i32 + 1,
                0,
                values.len(),
                "offset > buffer.len()",
            ),
        ];

        for (def_len, rep_len, uncompressed_size, label) in cases {
            let page = v2_page(&compressed, uncompressed_size, def_len, rep_len);
            let mut into_buf = Vec::new();
            let mut append_buf = Vec::new();
            for (path, res) in [
                (
                    "decompress_sliced_data",
                    decompress_sliced_data(&page, &mut into_buf, &mut None).map(|_| ()),
                ),
                (
                    "decompress_sliced_data_into",
                    decompress_sliced_data_into(&page, &mut append_buf, &mut None),
                ),
            ] {
                let Err(err) = res else {
                    panic!("{path} should reject {label}");
                };
                assert!(
                    matches!(err.reason(), ParquetErrorReason::Layout),
                    "{path} ({label}): expected Layout, got {err:?}"
                );
                assert!(
                    err.to_string()
                        .contains("V2 Page Header reported incorrect offset to compressed data"),
                    "{path} ({label}): unexpected error: {err}"
                );
            }
        }

        // Valid V2 page with both def and rep levels round-trips through both paths.
        let levels = [0xAAu8, 0xBB, 0xCC, 0xDD, 0xEE];
        let mut body = levels.to_vec();
        body.extend_from_slice(&compressed);
        let valid = v2_page(&body, levels.len() + values.len(), 2, 3);
        let mut expected = levels.to_vec();
        expected.extend_from_slice(&values);

        let mut into_buf = Vec::new();
        let data_page = decompress_sliced_data(&valid, &mut into_buf, &mut None).unwrap();
        assert_eq!(data_page.buffer, &expected[..]);

        let mut append_buf = Vec::new();
        decompress_sliced_data_into(&valid, &mut append_buf, &mut None).unwrap();
        assert_eq!(append_buf, expected);
    }

    fn compress_with(c: CompressionOptions, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        compress(c, data, &mut out).unwrap();
        out
    }

    /// A data page of `compression`: V1 when `levels` is None, otherwise V2 with `levels`
    /// uncompressed level bytes ahead of the compressed values in `body`.
    fn codec_page(
        compression: Compression,
        body: &[u8],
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
            buffer: body,
            compression,
            uncompressed_size,
            descriptor: int32_descriptor(),
        }
    }

    #[test]
    fn decompress_sliced_data_reuses_its_buffer_and_zstd_context_across_pages() {
        use crate::parquet_read::decompress::ZSTD_DCTX_CREATED;

        let zstd = CompressionOptions::Zstd(None);
        let levels = [0x01u8, 0x02, 0x03];
        let pages: Vec<Vec<u8>> = [5000u32, 300, 2000]
            .iter()
            .map(|&len| (0..len).map(|x| (x * 31 % 97) as u8).collect())
            .collect();
        for c in [
            CompressionOptions::Lz4Raw,
            zstd,
            CompressionOptions::Snappy,
            CompressionOptions::Gzip(None),
            CompressionOptions::Brotli(None),
        ] {
            for is_v2 in [false, true] {
                ZSTD_DCTX_CREATED.set(0);
                // The buffer holds a previous, longer page.
                let mut buffer = vec![0xABu8; 8192];
                let mut zstd_dctx = None;
                for values in &pages {
                    let level_bytes: &[u8] = if is_v2 { &levels } else { &[] };
                    let mut body = level_bytes.to_vec();
                    body.extend_from_slice(&compress_with(c, values));
                    let mut expected = level_bytes.to_vec();
                    expected.extend_from_slice(values);
                    let page = codec_page(
                        c.into(),
                        &body,
                        expected.len(),
                        is_v2.then_some(levels.len()),
                    );
                    let data = decompress_sliced_data(&page, &mut buffer, &mut zstd_dctx).unwrap();
                    assert_eq!(
                        data.buffer,
                        expected.as_slice(),
                        "{c:?} V2 {is_v2} len {}",
                        values.len()
                    );
                }
                assert_eq!(
                    ZSTD_DCTX_CREATED.get(),
                    usize::from(c == zstd),
                    "{c:?} V2 {is_v2}"
                );
                assert_eq!(zstd_dctx.is_some(), c == zstd, "{c:?} V2 {is_v2}");
            }
        }
    }

    #[test]
    fn decompress_sliced_data_checks_zstd_and_lz4_raw_page_sizes_in_a_reused_buffer() {
        let values: Vec<u8> = (0..1000u32).map(|x| (x % 13) as u8).collect();

        // A ZSTD page whose header declares fewer bytes than its frame holds fails, even when the
        // reused buffer has room for the whole frame.
        let zstd = compress_with(CompressionOptions::Zstd(None), &values);
        let page = codec_page(Compression::Zstd, &zstd, 600, None);
        let mut buffer = vec![0xABu8; 4096];
        let err = decompress_sliced_data(&page, &mut buffer, &mut None).unwrap_err();
        assert!(
            err.to_string()
                .contains("zstd: the page has 1000 bytes instead of 600"),
            "{err}"
        );

        // So does a corrupt one.
        let corrupt = codec_page(Compression::Zstd, &zstd[..zstd.len() / 2], 1000, None);
        let err = decompress_sliced_data(&corrupt, &mut buffer, &mut None).unwrap_err();
        assert!(err.to_string().contains("zstd: "), "{err}");

        // A size no allocation can hold fails cleanly instead of aborting.
        for codec in [Compression::Zstd, Compression::Lz4Raw] {
            let huge = codec_page(codec, &zstd, usize::MAX, None);
            let err = decompress_sliced_data(&huge, &mut buffer, &mut None).unwrap_err();
            assert!(
                matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)),
                "{codec:?}: {err:?}"
            );
            assert!(
                err.to_string().contains("cannot allocate"),
                "{codec:?}: {err}"
            );
        }

        // An LZ4_RAW block shorter than its header declares fails cleanly instead of exposing
        // stale bytes from the previous page.
        let lz4 = compress_with(CompressionOptions::Lz4Raw, &values);
        let page = codec_page(Compression::Lz4Raw, &lz4, 1500, None);
        let mut buffer = vec![0xABu8; 4096];
        let err = decompress_sliced_data(&page, &mut buffer, &mut None).unwrap_err();
        assert!(
            err.to_string()
                .contains("lz4: the page has 1000 bytes instead of 1500"),
            "{err}"
        );
        assert!(buffer.is_empty());
    }

    #[test]
    fn decompress_sliced_dict_reuses_its_buffer_and_zstd_context() {
        use crate::parquet_read::decompress::ZSTD_DCTX_CREATED;

        let zstd = CompressionOptions::Zstd(None);
        for c in [CompressionOptions::Lz4Raw, zstd, CompressionOptions::Snappy] {
            ZSTD_DCTX_CREATED.set(0);
            let mut buffer = vec![0xABu8; 8192];
            let mut zstd_dctx = None;
            for len in [3000u32, 100] {
                let values: Vec<u8> = (0..len).map(|x| (x * 17 % 89) as u8).collect();
                let compressed = compress_with(c, &values);
                let page = SlicedDictPage {
                    buffer: &compressed,
                    compression: c.into(),
                    uncompressed_size: values.len(),
                    num_values: 4,
                    is_sorted: false,
                };
                let dict = decompress_sliced_dict(page, &mut buffer, &mut zstd_dctx).unwrap();
                assert_eq!(dict.buffer, values.as_slice(), "{c:?} len {len}");
            }
            assert_eq!(ZSTD_DCTX_CREATED.get(), usize::from(c == zstd), "{c:?}");
        }
    }

    // Regenerates the committed end-to-end fixture
    // core/src/test/resources/sqllogictest/data/parquet-testing/broken/rle_dict_index_bitwidth_over_32.parquet
    // read by the Java `ReadParquetFunctionTest`. Ignored by default; run with
    // `cargo test -p qdbr -- --ignored generate_rle_dict_index_bitwidth_fixture`
    // after the on-disk page layout changes. It writes a valid dictionary-encoded
    // parquet, locates the RLE_DICTIONARY index bit-width byte (the first byte of
    // a required column's data page) by pointer offset, patches it to 40 (> 32),
    // and asserts the patched bytes trip the guard with a clean "exceeds" error
    // (not a JVM abort) before committing them.
    #[test]
    #[ignore = "regenerates a committed test fixture on disk"]
    fn generate_rle_dict_index_bitwidth_fixture() {
        // Low cardinality (2 distinct values) so the writer dictionary-encodes it.
        let values: Vec<i32> = vec![7, 7, 7, 9, 9, 7, 9, 7];

        let col = std::sync::Arc::new(
            parquet::schema::types::Type::primitive_type_builder("v", parquet::basic::Type::INT32)
                .with_id(Some(0))
                .with_repetition(parquet::basic::Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let schema = std::sync::Arc::new(
            parquet::schema::types::Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()
                .unwrap(),
        );
        let props = std::sync::Arc::new(
            parquet::file::properties::WriterProperties::builder()
                .set_dictionary_enabled(true)
                .set_writer_version(parquet::file::properties::WriterVersion::PARQUET_1_0)
                .build(),
        );

        let mut cursor = Cursor::new(Vec::new());
        {
            let mut file_writer =
                parquet::file::writer::SerializedFileWriter::new(&mut cursor, schema, props)
                    .unwrap();
            let mut row_group_writer = file_writer.next_row_group().unwrap();
            let mut col_writer = row_group_writer.next_column().unwrap().unwrap();
            col_writer
                .typed::<parquet::data_type::Int32Type>()
                .write_batch(&values, None, None)
                .unwrap();
            col_writer.close().unwrap();
            row_group_writer.close().unwrap();
            file_writer.close().unwrap();
        }
        let mut file = cursor.into_inner();

        // Locate the data page's first byte (the dict-index bit width) by reading
        // the column chunk's pages as slices into `file` and taking the pointer
        // offset of the first data page (a required column carries no levels, so
        // the bit-width byte is buffer[0]).
        let bitwidth_offset = {
            let metadata =
                parquet2::read::read_metadata(&mut Cursor::new(file.as_slice())).unwrap();
            let column = &metadata.row_groups[0].columns()[0];
            let reader = parquet2::read::SlicePageReader::new(&file, column, 1 << 20).unwrap();
            let mut saw_dict = false;
            let mut offset = None;
            for page in reader {
                match page.unwrap() {
                    parquet2::read::SlicedPage::Dict(_) => saw_dict = true,
                    parquet2::read::SlicedPage::Data(data) => {
                        offset = Some((data.buffer.as_ptr() as usize) - (file.as_ptr() as usize));
                        break;
                    }
                }
            }
            assert!(
                saw_dict,
                "column was not dictionary-encoded; adjust the values"
            );
            offset.expect("expected a data page after the dictionary page")
        };

        let original = file[bitwidth_offset];
        assert!(
            original <= 32,
            "expected a small real bit width at the located offset, got {original}"
        );
        file[bitwidth_offset] = 40; // > 32: trips bitpacked::Decoder::<u32>::try_new

        // The patched bytes must trip the guard with a clean error, not abort.
        {
            let tas = TestAllocatorState::new();
            let allocator = tas.allocator();
            let buf_len = file.len() as u64;
            let mut reader = Cursor::new(&file);
            let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len).unwrap();
            let mut rgb = RowGroupBuffers::new(allocator);
            let mut ctx = DecodeContext::new(file.as_ptr(), buf_len);
            let err = decoder
                .decode_row_group(
                    &mut ctx,
                    &mut rgb,
                    &[(0, ColumnTypeTag::Int.into_type())],
                    0,
                    0,
                    values.len() as u32,
                )
                .expect_err("the patched fixture must error, not abort");
            assert!(
                err.to_string().contains("exceeds"),
                "fixture must trip the bit-width guard, got: {err}"
            );
        }

        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../src/test/resources/sqllogictest/data/parquet-testing/broken/rle_dict_index_bitwidth_over_32.parquet"
        );
        std::fs::write(path, &file).unwrap();
    }

    // Regenerates the committed end-to-end fixture
    // core/src/test/resources/sqllogictest/data/parquet-testing/broken/dict_num_values_over_buffer.parquet
    // read by the Java `ReadParquetFunctionTest`. Ignored by default; run with
    // `cargo test -p qdbr -- --ignored generate_dict_num_values_over_buffer_fixture`
    // after the on-disk page layout changes. It writes a valid dictionary-encoded
    // BYTE_ARRAY column, then patches the dictionary page header's num_values to a
    // count the dict buffer cannot hold (each value needs at least a 4-byte length
    // prefix). BaseVarDictDecoder::try_new now rejects that up front with "too short
    // to hold"; before the guard it reserved a Vec sized by the attacker-controlled
    // num_values (up to ~2.1 billion entries), and the allocator refusing that
    // multi-gigabyte request aborted the JVM over JNI. Asserts the patched bytes trip
    // the guard with a clean error before committing them. The magnitude that
    // actually drives the abort (i32::MAX) is covered by the Rust unit tests; this
    // fixture pins that the guard's rejection crosses the JNI boundary as a clean
    // CairoException rather than an abort.
    #[test]
    #[ignore = "regenerates a committed test fixture on disk"]
    fn generate_dict_num_values_over_buffer_fixture() {
        // Low cardinality (4 distinct short values) so the writer dictionary-encodes
        // it; UNCOMPRESSED so the on-disk dict page buffer is the raw dict bytes the
        // num_values guard measures against.
        let strings = ["aa", "bb", "cc", "dd", "aa", "cc", "bb", "dd"];
        let values: Vec<parquet::data_type::ByteArray> = strings
            .iter()
            .map(|s| parquet::data_type::ByteArray::from(s.as_bytes().to_vec()))
            .collect();

        let col = std::sync::Arc::new(
            parquet::schema::types::Type::primitive_type_builder(
                "v",
                parquet::basic::Type::BYTE_ARRAY,
            )
            .with_id(Some(0))
            .with_repetition(parquet::basic::Repetition::REQUIRED)
            // STRING logical type so QuestDB infers VARCHAR (the common foreign-string
            // case), whose dictionary decode routes through BaseVarDictDecoder.
            .with_logical_type(Some(parquet::basic::LogicalType::String))
            .build()
            .unwrap(),
        );
        let schema = std::sync::Arc::new(
            parquet::schema::types::Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()
                .unwrap(),
        );
        let props = std::sync::Arc::new(
            parquet::file::properties::WriterProperties::builder()
                .set_dictionary_enabled(true)
                .set_compression(parquet::basic::Compression::UNCOMPRESSED)
                .set_writer_version(parquet::file::properties::WriterVersion::PARQUET_1_0)
                .build(),
        );

        let mut cursor = Cursor::new(Vec::new());
        {
            let mut file_writer =
                parquet::file::writer::SerializedFileWriter::new(&mut cursor, schema, props)
                    .unwrap();
            let mut row_group_writer = file_writer.next_row_group().unwrap();
            let mut col_writer = row_group_writer.next_column().unwrap().unwrap();
            col_writer
                .typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&values, None, None)
                .unwrap();
            col_writer.close().unwrap();
            row_group_writer.close().unwrap();
            file_writer.close().unwrap();
        }
        let mut file = cursor.into_inner();

        // Locate the dictionary page header (from dictionary_page_offset to the dict
        // page body the reader hands back) and its real num_values.
        let (dict_offset, body_start, dict_num_values, dict_buf_len) = {
            let metadata =
                parquet2::read::read_metadata(&mut Cursor::new(file.as_slice())).unwrap();
            let column = &metadata.row_groups[0].columns()[0];
            let dict_offset = column
                .dictionary_page_offset()
                .expect("column was not dictionary-encoded; adjust the values")
                as usize;
            let reader = parquet2::read::SlicePageReader::new(&file, column, 1 << 20).unwrap();
            let mut found = None;
            for page in reader {
                if let parquet2::read::SlicedPage::Dict(dict) = page.unwrap() {
                    let body_start = (dict.buffer.as_ptr() as usize) - (file.as_ptr() as usize);
                    found = Some((body_start, dict.num_values, dict.buffer.len()));
                    break;
                }
            }
            let (body_start, num_values, buf_len) = found.expect("expected a dictionary page");
            (dict_offset, body_start, num_values, buf_len)
        };

        // The original count must fit the buffer (a valid page) and encode in a
        // single zigzag byte so the in-place patch preserves the header length: for a
        // small non-negative i32 the thrift-compact zigzag varint is one byte equal
        // to num_values * 2.
        assert!(
            dict_num_values <= dict_buf_len / 4,
            "expected a valid dict (num_values {dict_num_values} <= buffer/4 {})",
            dict_buf_len / 4
        );
        assert!(
            dict_num_values < 64,
            "num_values must be a 1-byte zigzag varint"
        );

        // A patched count that overflows the buffer guard yet still fits one zigzag
        // byte. 63 * 4 bytes per value far exceeds the few-dozen-byte dict buffer.
        const PATCHED: usize = 63;
        assert!(
            PATCHED > dict_buf_len / 4,
            "patched num_values {PATCHED} must exceed buffer/4 {}",
            dict_buf_len / 4
        );

        // Find the num_values byte: in thrift-compact the PageHeader encodes the
        // DictionaryPageHeader as a struct field (low nibble 0xC), whose first field
        // is num_values (i32 field header 0x15) followed by its zigzag byte.
        let header = &file[dict_offset..body_start];
        let expect_byte = (dict_num_values as u8) * 2;
        let mut hits = header
            .windows(3)
            .enumerate()
            .filter(|(_, w)| (w[0] & 0x0F) == 0x0C && w[1] == 0x15 && w[2] == expect_byte);
        let (rel, _) = hits
            .next()
            .expect("could not locate the dictionary num_values field in the page header");
        assert!(
            hits.next().is_none(),
            "ambiguous num_values field location; tighten the search"
        );
        let num_values_byte = dict_offset + rel + 2;
        assert_eq!(file[num_values_byte], expect_byte);
        file[num_values_byte] = (PATCHED as u8) * 2;

        // The patched bytes must trip the num_values guard with a clean error, not abort.
        {
            let tas = TestAllocatorState::new();
            let allocator = tas.allocator();
            let buf_len = file.len() as u64;
            let mut reader = Cursor::new(&file);
            let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, buf_len).unwrap();
            let mut rgb = RowGroupBuffers::new(allocator);
            let mut ctx = DecodeContext::new(file.as_ptr(), buf_len);
            let err = decoder
                .decode_row_group(
                    &mut ctx,
                    &mut rgb,
                    &[(0, ColumnTypeTag::Varchar.into_type())],
                    0,
                    0,
                    strings.len() as u32,
                )
                .expect_err("the patched fixture must error, not abort");
            assert!(
                err.to_string().contains("too short to hold"),
                "fixture must trip the num_values guard, got: {err}"
            );
        }

        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../src/test/resources/sqllogictest/data/parquet-testing/broken/dict_num_values_over_buffer.parquet"
        );
        std::fs::write(path, &file).unwrap();
    }

    #[test]
    fn test_decode_flba_decimal_sign_extended_filtered() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let src_len = 16;
        let values = [
            [
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x7B,
            ],
            [0xFF; 16],
        ];
        let mut buffer = Vec::new();
        for v in values {
            buffer.extend_from_slice(&v);
        }

        let page = make_required_page(
            make_decimal_flba_type(src_len, 10, 2),
            Encoding::Plain,
            buffer,
            values.len(),
        );
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type: ColumnTypeTag::Decimal64.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        let rows_filter = vec![1i64];
        decode_page_filtered::<true>(
            &page,
            None,
            &mut bufs,
            col_info,
            0,
            values.len(),
            0,
            0,
            values.len(),
            &rows_filter,
            None,
        )
        .unwrap();

        let mut expected = Vec::new();
        expected.extend_from_slice(&DECIMAL64_NULL);
        expected.extend_from_slice(&be_to_le_truncate(&values[1], 8));
        assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
    }

    #[test]
    fn test_decode_flba_decimal_rejects_non_sign_extended() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let src_len = 16;
        // High byte is 0x01 while retained 8 bytes are positive (0x00..0x01) -> overflow.
        let bad_value = [
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x01,
        ];
        // Dropped high bytes are 0x00, but retained MSB is 0x80 (sign flip) -> overflow.
        let sign_flip = [
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ];
        for bad in [bad_value, sign_flip] {
            let page = make_required_page(
                make_decimal_flba_type(src_len, 10, 2),
                Encoding::Plain,
                bad.to_vec(),
                1,
            );
            let page = page.as_page();

            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: ColumnTypeTag::Decimal64.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };

            let err = decode_page(&page, None, &mut bufs, col_info, 0, 1, None).unwrap_err();
            assert!(
                format!("{err}").contains("cannot be decoded"),
                "unexpected error: {err}"
            );
        }
    }

    #[test]
    fn test_decode_flba_decimal_dict_unfiltered() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let src_len = 16;
        let dict_values = [
            [
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x7B,
            ], // +123
            [0xFF; 16], // -1
            [
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x02,
            ], // +2
        ];
        let dict_page = make_dict_page_fixed(&dict_values);
        let dict_page = dict_page.as_page();
        let indices = [0u32, 1, 2, 1, 0];
        let primitive_type = make_decimal_flba_type(src_len, 10, 2);

        let mut expected = Vec::new();
        for idx in indices {
            expected.extend_from_slice(&be_to_le_truncate(&dict_values[idx as usize], 8));
        }

        for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
            let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
            let page = page.as_page();
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Decimal64, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_page(
                &page,
                Some(&dict_page),
                &mut bufs,
                col_info,
                0,
                indices.len(),
                None,
            )
            .unwrap();
            assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
        }
    }

    #[test]
    fn test_decode_flba_decimal_dict_filtered_fill_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let src_len = 16;
        let dict_values = [
            [
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x7B,
            ], // +123
            [0xFF; 16], // -1
            [
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x02,
            ], // +2
        ];
        let dict_page = make_dict_page_fixed(&dict_values);
        let dict_page = dict_page.as_page();
        let indices = [0u32, 1, 2, 1, 0];
        let primitive_type = make_decimal_flba_type(src_len, 10, 2);
        let rows_filter = vec![1i64, 3];

        let mut expected = Vec::new();
        for row in 0..indices.len() {
            if rows_filter.contains(&(row as i64)) {
                expected
                    .extend_from_slice(&be_to_le_truncate(&dict_values[indices[row] as usize], 8));
            } else {
                expected.extend_from_slice(&DECIMAL64_NULL);
            }
        }

        for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
            let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
            let page = page.as_page();
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Decimal64, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_page_filtered::<true>(
                &page,
                Some(&dict_page),
                &mut bufs,
                col_info,
                0,
                indices.len(),
                0,
                0,
                indices.len(),
                &rows_filter,
                None,
            )
            .unwrap();
            assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
        }
    }

    #[test]
    fn test_decode_ba_decimal_plain_unfiltered() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let values = vec![
            vec![0x7B],                                                 // +123
            vec![0xFF],                                                 // -1
            vec![0x00, 0x80],                                           // +128
            vec![0xFF, 0x7F],                                           // -129
            vec![0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02], // +2, sign-extended to 9 bytes
            vec![0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE], // -2, sign-extended to 9 bytes
        ];

        let page = make_required_page(
            make_decimal_ba_type(10, 2),
            Encoding::Plain,
            encode_plain_byte_array(&values),
            values.len(),
        );
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Decimal64, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        decode_page(&page, None, &mut bufs, col_info, 0, values.len(), None).unwrap();

        let mut expected = Vec::new();
        for value in &values {
            expected.extend_from_slice(&be_to_le_truncate(value, 8));
        }
        assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
    }

    #[test]
    fn test_decode_ba_decimal_dict_filtered_fill_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_values = vec![
            vec![0x7B],                                           // +123
            vec![0xFF],                                           // -1
            vec![0x00, 0x80],                                     // +128
            vec![0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xF6], // -10
        ];
        let dict_page = make_dict_page_var(&dict_values);
        let dict_page = dict_page.as_page();
        let indices = [0u32, 1, 2, 3, 0];
        let primitive_type = make_decimal_ba_type(10, 2);
        let rows_filter = vec![1i64, 3];

        let mut expected = Vec::new();
        for row in 0..indices.len() {
            if rows_filter.contains(&(row as i64)) {
                expected
                    .extend_from_slice(&be_to_le_truncate(&dict_values[indices[row] as usize], 8));
            } else {
                expected.extend_from_slice(&DECIMAL64_NULL);
            }
        }

        for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
            let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
            let page = page.as_page();
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Decimal64, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_page_filtered::<true>(
                &page,
                Some(&dict_page),
                &mut bufs,
                col_info,
                0,
                indices.len(),
                0,
                0,
                indices.len(),
                &rows_filter,
                None,
            )
            .unwrap();
            assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
        }
    }

    #[test]
    fn test_decode_ba_decimal_rejects_non_sign_extended() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let values = vec![vec![0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01]];
        let page = make_required_page(
            make_decimal_ba_type(10, 2),
            Encoding::Plain,
            encode_plain_byte_array(&values),
            values.len(),
        );
        let page = page.as_page();

        let mut bufs = ColumnChunkBuffers::new(allocator);
        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Decimal64, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        let err = decode_page(&page, None, &mut bufs, col_info, 0, values.len(), None).unwrap_err();
        assert!(
            format!("{err}").contains("cannot be decoded"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_decode_ba_decimal_plain_all_target_sizes_unfiltered() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let values = vec![
            vec![0x7B],       // +123
            vec![0xFF],       // -1
            vec![0x00, 0x7F], // +127 with sign-extension prefix
            vec![0xFF, 0x80], // -128 with sign-extension prefix
            vec![0x00, 0x00, 0x00],
            vec![0xFF, 0xFF, 0xFE], // -2
        ];
        let page = make_required_page(
            make_decimal_ba_type(10, 2),
            Encoding::Plain,
            encode_plain_byte_array(&values),
            values.len(),
        );
        let page = page.as_page();

        for (tag, target_size) in decimal_target_cases() {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: ColumnType::new(tag, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };

            decode_page(&page, None, &mut bufs, col_info, 0, values.len(), None).unwrap();

            let mut expected = Vec::new();
            for value in &values {
                expected.extend_from_slice(&be_to_qdb_decimal(value, target_size));
            }
            assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
        }
    }

    #[test]
    fn test_decode_ba_decimal_dict_all_target_sizes_filtered_no_fill_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_values = vec![
            vec![0x7B],                         // +123
            vec![0xFF],                         // -1
            vec![0x00, 0x7F],                   // +127
            vec![0xFF, 0x80],                   // -128
            vec![0x00, 0x00, 0x00, 0x00, 0x05], // +5
            vec![0xFF, 0xFF, 0xFF, 0xFF, 0xFB], // -5
            vec![0x00],                         // 0
        ];
        let dict_page = make_dict_page_var(&dict_values);
        let dict_page = dict_page.as_page();
        let indices = [0u32, 1, 2, 3, 4, 5, 6, 1];
        let rows_filter = vec![1i64, 3, 5, 6];
        let primitive_type = make_decimal_ba_type(20, 4);

        for (tag, target_size) in decimal_target_cases() {
            let mut expected = Vec::new();
            for row in rows_filter.iter().copied() {
                expected.extend_from_slice(&be_to_qdb_decimal(
                    &dict_values[indices[row as usize] as usize],
                    target_size,
                ));
            }

            for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
                let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
                let page = page.as_page();
                let mut bufs = ColumnChunkBuffers::new(allocator.clone());
                let col_info = QdbMetaCol {
                    column_type: ColumnType::new(tag, 0),
                    column_top: 0,
                    format: None,
                    ascii: None,
                    id: None,
                };

                decode_page_filtered::<false>(
                    &page,
                    Some(&dict_page),
                    &mut bufs,
                    col_info,
                    0,
                    indices.len(),
                    0,
                    0,
                    indices.len(),
                    &rows_filter,
                    None,
                )
                .unwrap();

                assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
            }
        }
    }

    #[test]
    fn test_decode_int32_decimal_dict_unfiltered() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_values = [10, -20, 30];
        let dict_page = make_dict_page_i32(&dict_values);
        let dict_page = dict_page.as_page();
        let indices = [0u32, 1, 2, 1, 0];
        let primitive_type = make_int32_type();

        let cases = [
            (ColumnTypeTag::Decimal8, 1usize),
            (ColumnTypeTag::Decimal16, 2usize),
            (ColumnTypeTag::Decimal32, 4usize),
        ];

        for (tag, size) in cases {
            let expected_all = expected_from_i32::<4>(&dict_values);
            let expected = indices
                .iter()
                .flat_map(|&idx| expected_all[(idx as usize) * 4..(idx as usize + 1) * 4].to_vec())
                .collect::<Vec<u8>>();
            let expected = expected
                .chunks(4)
                .flat_map(|c| c[..size].to_vec())
                .collect::<Vec<u8>>();

            for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
                let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
                let page = page.as_page();
                let mut bufs = ColumnChunkBuffers::new(allocator.clone());
                let col_info = QdbMetaCol {
                    column_type: ColumnType::new(tag, 0),
                    column_top: 0,
                    format: None,
                    ascii: None,
                    id: None,
                };
                decode_page(
                    &page,
                    Some(&dict_page),
                    &mut bufs,
                    col_info,
                    0,
                    indices.len(),
                    None,
                )
                .unwrap();
                assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
            }
        }
    }

    #[test]
    fn test_decode_int32_decimal_dict_filtered_fill_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_values = [10, -20, 30];
        let dict_page = make_dict_page_i32(&dict_values);
        let dict_page = dict_page.as_page();
        let indices = [0u32, 1, 2, 1, 0];
        let primitive_type = make_int32_type();
        let rows_filter = vec![1i64, 3];

        let cases = [
            (ColumnTypeTag::Decimal8, 1usize, DECIMAL8_NULL.as_slice()),
            (ColumnTypeTag::Decimal16, 2usize, DECIMAL16_NULL.as_slice()),
            (ColumnTypeTag::Decimal32, 4usize, DECIMAL32_NULL.as_slice()),
        ];

        for (tag, size, null_bytes) in cases {
            let expected_all = expected_from_i32::<4>(&dict_values);
            let mut expected = Vec::new();
            for (row, &idx_raw) in indices.iter().enumerate() {
                if rows_filter.contains(&(row as i64)) {
                    let idx = idx_raw as usize;
                    expected.extend_from_slice(&expected_all[idx * 4..idx * 4 + size]);
                } else {
                    expected.extend_from_slice(&null_bytes[..size]);
                }
            }

            for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
                let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
                let page = page.as_page();
                let mut bufs = ColumnChunkBuffers::new(allocator.clone());
                let col_info = QdbMetaCol {
                    column_type: ColumnType::new(tag, 0),
                    column_top: 0,
                    format: None,
                    ascii: None,
                    id: None,
                };
                decode_page_filtered::<true>(
                    &page,
                    Some(&dict_page),
                    &mut bufs,
                    col_info,
                    0,
                    indices.len(),
                    0,
                    0,
                    indices.len(),
                    &rows_filter,
                    None,
                )
                .unwrap();
                assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());
            }
        }
    }

    fn make_date_type() -> PrimitiveType {
        PrimitiveType {
            field_info: FieldInfo {
                name: "date_col".to_string(),
                repetition: Repetition::Optional,
                id: None,
            },
            logical_type: Some(PrimitiveLogicalType::Date),
            converted_type: None,
            physical_type: PhysicalType::Int32,
        }
    }

    const MILLIS_PER_DAY: i64 = 86_400_000;
    const DATE_NULL: [u8; 8] = i64::MIN.to_le_bytes();

    #[test]
    fn test_decode_date_dict_unfiltered() {
        // Date dictionary stores INT32 days, decoder converts to i64 millis.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_days = [100i32, 200, 365];
        let dict_page = make_dict_page_i32(&dict_days);
        let dict_page = dict_page.as_page();

        let indices = [0u32, 1, 2, 1, 0, 2];
        let primitive_type = make_date_type();

        let mut expected = Vec::new();
        for &idx in &indices {
            let day = dict_days[idx as usize];
            let millis = (day as i64) * MILLIS_PER_DAY;
            expected.extend_from_slice(&millis.to_le_bytes());
        }

        for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
            let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
            let page = page.as_page();
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: ColumnTypeTag::Date.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };

            decode_page(
                &page,
                Some(&dict_page),
                &mut bufs,
                col_info,
                0,
                indices.len(),
                None,
            )
            .unwrap();

            assert_eq!(
                bufs.data_vec.as_slice(),
                expected.as_slice(),
                "Date dict decode mismatch for encoding {:?}",
                encoding
            );
            assert_eq!(bufs.aux_size, 0, "aux_size should be 0 for Date column");
        }
    }

    #[test]
    fn test_decode_date_dict_filtered_no_fill_nulls() {
        // Filtered decode without filling nulls for non-matching rows.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_days = [10i32, 50, 100];
        let dict_page = make_dict_page_i32(&dict_days);
        let dict_page = dict_page.as_page();
        let indices = [0u32, 1, 2, 1, 0];
        let primitive_type = make_date_type();
        let rows_filter = vec![1i64, 3]; // Select rows 1 and 3

        let mut expected = Vec::new();
        for &row in &rows_filter {
            let idx = indices[row as usize];
            let millis = (dict_days[idx as usize] as i64) * MILLIS_PER_DAY;
            expected.extend_from_slice(&millis.to_le_bytes());
        }

        for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
            let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
            let page = page.as_page();
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: ColumnTypeTag::Date.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };

            decode_page_filtered::<false>(
                &page,
                Some(&dict_page),
                &mut bufs,
                col_info,
                0,
                indices.len(),
                0,
                0,
                indices.len(),
                &rows_filter,
                None,
            )
            .unwrap();

            assert_eq!(
                bufs.data_vec.as_slice(),
                expected.as_slice(),
                "Date dict filtered decode mismatch for encoding {:?}",
                encoding
            );
            assert_eq!(bufs.aux_size, 0, "aux_size should be 0 for Date column");
        }
    }

    #[test]
    fn test_decode_date_dict_filtered_fill_nulls() {
        // Filtered decode with nulls filled for non-matching rows.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_days = [7i32, 30, 365];
        let dict_page = make_dict_page_i32(&dict_days);
        let dict_page = dict_page.as_page();
        let indices = [0u32, 1, 2, 1, 0];
        let primitive_type = make_date_type();
        let rows_filter = vec![0i64, 2, 4]; // Select rows 0, 2, 4

        let mut expected = Vec::new();
        for (row, &idx) in indices.iter().enumerate() {
            if rows_filter.contains(&(row as i64)) {
                let millis = (dict_days[idx as usize] as i64) * MILLIS_PER_DAY;
                expected.extend_from_slice(&millis.to_le_bytes());
            } else {
                expected.extend_from_slice(&DATE_NULL);
            }
        }

        for encoding in [Encoding::RleDictionary, Encoding::PlainDictionary] {
            let page = make_dict_data_page(primitive_type.clone(), encoding, &indices);
            let page = page.as_page();
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_info = QdbMetaCol {
                column_type: ColumnTypeTag::Date.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };

            decode_page_filtered::<true>(
                &page,
                Some(&dict_page),
                &mut bufs,
                col_info,
                0,
                indices.len(),
                0,
                0,
                indices.len(),
                &rows_filter,
                None,
            )
            .unwrap();

            assert_eq!(
                bufs.data_vec.as_slice(),
                expected.as_slice(),
                "Date dict filtered fill_nulls decode mismatch for encoding {:?}",
                encoding
            );
            assert_eq!(bufs.aux_size, 0, "aux_size should be 0 for Date column");
        }
    }

    #[test]
    fn test_decode_row_group_filtered_long_column() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let row_count = 20;
        let row_group_size = 20;
        let data_page_size = 10;
        let version = Version::V2;
        let expected_buff =
            create_col_data_buff::<i64, 8, _>(row_count, LONG_NULL, |long| long.to_le_bytes());
        let columns = vec![create_fix_column(
            0,
            row_count,
            "long_col",
            expected_buff.data_vec.as_ref(),
            ColumnTypeTag::Long.into_type(),
        )];
        let file = write_cols_to_parquet_file(row_group_size, data_page_size, version, columns);

        let file_len = file.len() as u64;
        let mut reader = Cursor::new(&file);
        let decoder = ParquetDecoder::read(allocator.clone(), &mut reader, file_len).unwrap();
        let mut rgb = RowGroupBuffers::new(allocator);
        let mut ctx = DecodeContext::new(file.as_ptr(), file_len);
        let columns = vec![(0i32, ColumnTypeTag::Long.into_type())];
        let rows_filter: Vec<i64> = vec![1, 5, 10, 15, 19];

        let count = decoder
            .decode_row_group_filtered::<false>(
                &mut ctx,
                &mut rgb,
                0,
                &columns,
                0,
                0,
                row_group_size as u32,
                &rows_filter,
            )
            .unwrap();

        assert_eq!(count, 5);
        assert_eq!(rgb.column_bufs[0].data_vec.len(), 40);

        let result: Vec<i64> = rgb.column_bufs[0]
            .data_vec
            .chunks(8)
            .map(|c| i64::from_le_bytes(c.try_into().unwrap()))
            .collect();
        let expected: Vec<i64> = [1, 5, 10, 15, 19]
            .iter()
            .map(|&i| {
                i64::from_le_bytes(
                    expected_buff.data_vec[i * 8..(i + 1) * 8]
                        .try_into()
                        .unwrap(),
                )
            })
            .collect();
        assert_eq!(result, expected);
    }

    use super::{count_ones_in_bitmap, decode_bitmap_runs};
    use crate::parquet_read::column_sink::Pushable;

    /// Records push_slice / push_nulls calls for verification.
    struct MockPushable {
        /// Reconstructed bit pattern: true = set (push_slice), false = null.
        bits: Vec<bool>,
    }

    impl MockPushable {
        fn new() -> Self {
            Self { bits: Vec::new() }
        }
    }

    impl Pushable for MockPushable {
        fn reserve(
            &mut self,
            _count: usize,
        ) -> super::super::super::parquet::error::ParquetResult<()> {
            Ok(())
        }
        fn push(&mut self) -> super::super::super::parquet::error::ParquetResult<()> {
            self.bits.push(true);
            Ok(())
        }
        fn push_slice(
            &mut self,
            count: usize,
        ) -> super::super::super::parquet::error::ParquetResult<()> {
            self.bits.extend(std::iter::repeat_n(true, count));
            Ok(())
        }
        fn push_null(&mut self) -> super::super::super::parquet::error::ParquetResult<()> {
            self.bits.push(false);
            Ok(())
        }
        fn push_nulls(
            &mut self,
            count: usize,
        ) -> super::super::super::parquet::error::ParquetResult<()> {
            self.bits.extend(std::iter::repeat_n(false, count));
            Ok(())
        }
        fn skip(
            &mut self,
            _count: usize,
        ) -> super::super::super::parquet::error::ParquetResult<()> {
            Ok(())
        }
    }

    /// Reference implementation: read bits one at a time from a bitmap.
    fn expected_bits(values: &[u8], bit_offset: usize, count: usize) -> Vec<bool> {
        (0..count)
            .map(|i| {
                let pos = bit_offset + i;
                (values[pos >> 3] >> (pos & 7)) & 1 == 1
            })
            .collect()
    }

    fn run_bitmap_test(values: &[u8], bit_offset: usize, count: usize) {
        let mut sink = MockPushable::new();
        decode_bitmap_runs(values, bit_offset, count, &mut sink).unwrap();
        let expected = expected_bits(values, bit_offset, count);
        assert_eq!(
            sink.bits, expected,
            "mismatch at bit_offset={bit_offset}, count={count}"
        );
    }

    #[test]
    fn bitmap_runs_empty() {
        run_bitmap_test(&[0xFF], 0, 0);
    }

    #[test]
    fn bitmap_runs_all_ones_small() {
        // 5 bits, all set
        run_bitmap_test(&[0xFF], 0, 5);
    }

    #[test]
    fn bitmap_runs_all_zeros_small() {
        // 5 bits, all clear
        run_bitmap_test(&[0x00], 0, 5);
    }

    #[test]
    fn bitmap_runs_all_ones_one_byte() {
        run_bitmap_test(&[0xFF], 0, 8);
    }

    #[test]
    fn bitmap_runs_all_zeros_one_byte() {
        run_bitmap_test(&[0x00], 0, 8);
    }

    #[test]
    fn bitmap_runs_mixed_byte() {
        // 0b10101010 = alternating 0,1,0,1,0,1,0,1
        run_bitmap_test(&[0xAA], 0, 8);
    }

    #[test]
    fn bitmap_runs_unaligned_start() {
        // Start at bit 3 within 0xFF, read 5 bits → all ones
        run_bitmap_test(&[0xFF], 3, 5);
    }

    #[test]
    fn bitmap_runs_unaligned_start_mixed() {
        // 0b11001010 = bits: 0,1,0,1,0,0,1,1
        // Start at bit 2, read 4 bits → 0,1,0,0
        run_bitmap_test(&[0xCA], 2, 4);
    }

    #[test]
    fn bitmap_runs_unaligned_start_spans_bytes() {
        // Start at bit 5 of first byte, read 10 bits spanning two bytes
        run_bitmap_test(&[0xFF, 0x0F], 5, 10);
    }

    #[test]
    fn bitmap_runs_exactly_64_all_ones() {
        let values = [0xFFu8; 8];
        run_bitmap_test(&values, 0, 64);
    }

    #[test]
    fn bitmap_runs_exactly_64_all_zeros() {
        let values = [0x00u8; 8];
        run_bitmap_test(&values, 0, 64);
    }

    #[test]
    fn bitmap_runs_exactly_64_mixed() {
        // First 32 bits set, last 32 bits clear
        let mut values = [0u8; 8];
        values[0..4].fill(0xFF);
        run_bitmap_test(&values, 0, 64);
    }

    #[test]
    fn bitmap_runs_64bit_trailing_ones_zeros() {
        // Pattern: 7 ones, 3 zeros, 5 ones, 1 zero, rest ones
        // This exercises the trailing_ones/trailing_zeros inner loop
        // 0b01111111 0b11111_000 0b1_0000000 ...
        let mut values = [0u8; 8];
        // Bit 0..6: ones (7 ones)
        values[0] = 0x7F; // 0b01111111
                          // Bit 7..9: zeros (3 zeros, bit 7 already 0 from 0x7F)
                          // Pattern: bits 0..6 = 1, bits 7..9 = 0, bits 10..63 = 1.
                          // byte0 = 0x7F, byte1 = 0xFC.
        values[0] = 0x7F;
        values[1] = 0xFC;
        values[2..8].fill(0xFF);
        run_bitmap_test(&values, 0, 64);
    }

    #[test]
    fn bitmap_runs_unaligned_into_64bit_path() {
        // 3 bits unaligned, then 64 bits via word path, then 5 remaining bits
        // Total: 3 + 64 + 5 = 72 bits, starting at bit_offset=5
        let values = [0xFFu8; 10]; // 80 bits available
        run_bitmap_test(&values, 5, 72);
    }

    #[test]
    fn bitmap_runs_unaligned_into_64bit_zeros() {
        let values = [0x00u8; 10];
        run_bitmap_test(&values, 3, 72);
    }

    #[test]
    fn bitmap_runs_remaining_full_bytes_all_ones() {
        // 24 bits (3 bytes), no 64-bit word path
        let values = [0xFFu8; 3];
        run_bitmap_test(&values, 0, 24);
    }

    #[test]
    fn bitmap_runs_remaining_full_bytes_all_zeros() {
        let values = [0x00u8; 3];
        run_bitmap_test(&values, 0, 24);
    }

    #[test]
    fn bitmap_runs_remaining_full_bytes_mixed() {
        // 0xFF, 0x00, 0xAA → 8 ones, 8 zeros, alternating
        let values = [0xFF, 0x00, 0xAA];
        run_bitmap_test(&values, 0, 24);
    }

    #[test]
    fn bitmap_runs_trailing_bits() {
        // 11 bits total: 8 full + 3 remaining
        run_bitmap_test(&[0xFF, 0x05], 0, 11);
    }

    #[test]
    fn bitmap_runs_only_trailing_bits() {
        // Less than 8 bits, no full byte processing
        run_bitmap_test(&[0b00110101], 0, 6);
    }

    #[test]
    fn bitmap_runs_cross_word_run() {
        // A run of ones that spans from one 64-bit word into the next
        // 128 bits all set
        let values = [0xFFu8; 16];
        run_bitmap_test(&values, 0, 128);
    }

    #[test]
    fn bitmap_runs_cross_word_run_with_transition() {
        // 128 bits: first 60 ones, then 8 zeros, then 60 ones
        // This tests run accumulation across the word boundary
        let mut values = [0xFFu8; 16];
        // Clear bits 60-67
        // byte 7: bits 56-63 → clear bits 60-63 → byte7 = 0x0F
        values[7] = 0x0F;
        // byte 8: bits 64-71 → clear bits 64-67 → byte8 = 0xF0
        values[8] = 0xF0;
        run_bitmap_test(&values, 0, 128);
    }

    #[test]
    fn bitmap_runs_large_alternating() {
        // 256 bits of alternating 0xAA pattern
        let values = [0xAAu8; 32];
        run_bitmap_test(&values, 0, 256);
    }

    #[test]
    fn bitmap_runs_large_with_offset() {
        // 200 bits starting at offset 7 with mixed pattern
        let mut values = [0u8; 30];
        for (i, v) in values.iter_mut().enumerate() {
            *v = if i % 3 == 0 {
                0xFF
            } else if i % 3 == 1 {
                0x00
            } else {
                0xAA
            };
        }
        run_bitmap_test(&values, 7, 200);
    }

    #[test]
    fn bitmap_runs_single_bit_true() {
        run_bitmap_test(&[0x01], 0, 1);
    }

    #[test]
    fn bitmap_runs_single_bit_false() {
        run_bitmap_test(&[0x00], 0, 1);
    }

    #[test]
    fn bitmap_runs_flush_trailing_true() {
        // Ends with ones: 4 zeros then 4 ones
        run_bitmap_test(&[0xF0], 0, 8);
    }

    #[test]
    fn bitmap_runs_flush_trailing_false() {
        // Ends with zeros: 4 ones then 4 zeros
        run_bitmap_test(&[0x0F], 0, 8);
    }

    #[test]
    fn bitmap_runs_count_less_than_byte_unaligned() {
        // bit_offset=3, count=3 → only unaligned path, no full bytes or words
        run_bitmap_test(&[0b11010110], 3, 3);
    }

    #[test]
    fn bitmap_runs_64bit_word_starts_with_zeros() {
        // Mixed word starting with zeros exercises the else branch first
        let mut values = [0u8; 8];
        values[0] = 0x00; // 8 zeros
        values[1] = 0xFF; // 8 ones
        values[2..8].fill(0xAA);
        run_bitmap_test(&values, 0, 64);
    }

    #[test]
    fn bitmap_runs_64bit_word_w_becomes_zero() {
        // Pattern where w becomes 0 mid-loop (all remaining bits are zeros)
        // First 16 ones, then 48 zeros
        let mut values = [0u8; 8];
        values[0] = 0xFF;
        values[1] = 0xFF;
        // bytes 2-7 already zero
        run_bitmap_test(&values, 0, 64);
    }

    /// A page of definition levels alone, whose runs hold the rows of `runs`: a bitmap, or one
    /// level repeated.
    fn page_of_levels(runs: &[(bool, Vec<bool>)]) -> TestDataPage {
        let mut levels = Vec::new();
        for (is_bitmap, rows) in runs {
            let mut header = rows.len() << 1;
            if *is_bitmap {
                assert_eq!(0, rows.len() % 8);
                header = rows.len() / 8 * 2 + 1;
            }
            while header >= 0x80 {
                levels.push(header as u8 | 0x80);
                header >>= 7;
            }
            levels.push(header as u8);
            if *is_bitmap {
                levels.extend(rows.chunks(8).map(|rows| {
                    rows.iter()
                        .enumerate()
                        .fold(0u8, |byte, (i, &is_set)| byte | ((is_set as u8) << i))
                }));
            } else {
                levels.push(rows[0] as u8);
            }
        }
        let mut buffer = (levels.len() as u32).to_le_bytes().to_vec();
        buffer.extend(levels);
        let mut page = make_required_page(
            make_date_type(),
            Encoding::Plain,
            buffer,
            runs.iter().map(|(_, rows)| rows.len()).sum(),
        );
        page.descriptor.max_def_level = 1;
        page.descriptor.primitive_type.field_info.repetition = Repetition::Optional;
        page
    }

    /// Records the number of each value it reads, or -1 for a NULL. Takes rows with and without a
    /// value at once when `SPREADS`.
    #[derive(Default)]
    struct NumberSink<const SPREADS: bool = false> {
        next: i64,
        numbers: Vec<i64>,
    }

    impl<const SPREADS: bool> Pushable for NumberSink<SPREADS> {
        const SPREADS: bool = SPREADS;

        fn reserve(&mut self, count: usize) -> ParquetResult<()> {
            self.numbers.reserve(count);
            Ok(())
        }

        fn push(&mut self) -> ParquetResult<()> {
            self.push_slice(1)
        }

        fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
            let start = self.next;
            self.next += count as i64;
            self.numbers.extend(start..self.next);
            Ok(())
        }

        fn push_null(&mut self) -> ParquetResult<()> {
            self.push_nulls(1)
        }

        fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
            self.numbers.extend(std::iter::repeat_n(-1, count));
            Ok(())
        }

        fn skip(&mut self, count: usize) -> ParquetResult<()> {
            self.next += count as i64;
            Ok(())
        }
    }

    /// The numbers of the values of rows `lo..hi` of a page. A sink that takes rows with and without
    /// a value at once, and one that does not, have to agree.
    fn page_numbers(page: &DataPage<'_>, lo: usize, hi: usize) -> Result<Vec<i64>, String> {
        let mut runs = NumberSink::<false>::default();
        let result = super::decode_page0(page, lo, hi, &mut runs);
        let runs = result.map(|()| runs.numbers).map_err(|e| e.to_string());
        let mut sparse = NumberSink::<true>::default();
        let result = super::decode_page0(page, lo, hi, &mut sparse);
        let sparse = result.map(|()| sparse.numbers).map_err(|e| e.to_string());
        assert_eq!(runs, sparse, "rows {lo}..{hi}");
        runs
    }

    #[test]
    fn a_page_packs_the_rows_a_filter_names() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        for _ in 0..300 {
            // few runs, or more short ones than are merged at once
            let (count, bytes, repeats) = match rng.random_range(0..4) {
                0 => (rng.random_range(100..400), 12, 60),
                _ => (rng.random_range(1..7), 100, 800),
            };
            // the runs of the levels, and what each row of the page is: the number of its value or -1
            let runs: Vec<(bool, Vec<bool>)> = (0..count)
                .map(|_| {
                    let set = rng.random_range(0..=4);
                    if rng.random() {
                        let rows = 8 * rng.random_range(1..bytes);
                        (
                            true,
                            (0..rows).map(|_| rng.random_range(0..4) < set).collect(),
                        )
                    } else {
                        (false, vec![set > 1; rng.random_range(1..repeats)])
                    }
                })
                .collect();
            let mut next = 0;
            let rows: Vec<i64> = runs
                .iter()
                .flat_map(|(_, rows)| rows)
                .map(|&is_set| {
                    next += is_set as i64;
                    if is_set {
                        next - 1
                    } else {
                        -1
                    }
                })
                .collect();
            let page = page_of_levels(&runs);
            let page = page.as_page();
            assert_eq!(rows, page_numbers(&page, 0, rows.len()).unwrap());
            for _ in 0..4 {
                let lo = rng.random_range(0..rows.len());
                let hi = rng.random_range(lo + 1..=rows.len());
                assert_eq!(rows[lo..hi], page_numbers(&page, lo, hi).unwrap());
            }
            // the page starts at row 1,000 of its chunk, and the rows of the filter count from 300
            for percent in [0, 1, 10, 50, 95, 100] {
                let filter: Vec<i64> = (0..rows.len() as i64)
                    .filter(|_| rng.random_range(0..100) < percent)
                    .collect();
                let expected: Vec<i64> = filter.iter().map(|&row| rows[row as usize]).collect();
                let named: Vec<i64> = filter.iter().map(|&row| row + 700).collect();
                let count = rows.len();
                let mut sink = NumberSink::<false>::default();
                super::decode_page0_filtered::<_, false>(
                    &page, 1_000, count, 300, 0, count, &named, &mut sink,
                )
                .unwrap();
                assert_eq!(expected, sink.numbers, "{percent}% of {runs:?}");
                let mut sink = NumberSink::<true>::default();
                super::decode_page0_filtered::<_, false>(
                    &page, 1_000, count, 300, 0, count, &named, &mut sink,
                )
                .unwrap();
                assert_eq!(expected, sink.numbers, "{percent}% of {runs:?}");
            }
        }
    }

    /// Appends a run of the RLE / bit-packing hybrid encoding: the values, a multiple of 8, packed,
    /// or the first one repeated. Returns the bytes of its header.
    fn push_run(
        buffer: &mut Vec<u8>,
        width: usize,
        values: &[u32],
        is_packed: bool,
    ) -> Range<usize> {
        let start = buffer.len();
        let header = match is_packed {
            true => values.len() / 8 * 2 + 1,
            false => values.len() * 2,
        };
        let mut varint = [0; 10];
        let len = uleb128::encode(header as u64, &mut varint);
        buffer.extend_from_slice(&varint[..len]);
        let body = buffer.len();
        if is_packed {
            assert_eq!(0, values.len() % 8);
            buffer.resize(body + values.len() * width / 8, 0);
            for (i, value) in values.iter().enumerate() {
                for bit in (0..width).filter(|bit| value >> bit & 1 == 1) {
                    let bit = i * width + bit;
                    buffer[body + bit / 8] |= 1 << (bit % 8);
                }
            }
        } else {
            let value = values.first().copied().unwrap_or(0);
            buffer.extend_from_slice(&value.to_le_bytes()[..width.div_ceil(8)]);
        }
        start..body
    }

    /// The length of a random run, 0 now and then, and whether it is bit-packed.
    fn random_run(rng: &mut StdRng) -> (usize, bool) {
        let is_packed = rng.random();
        let len = match rng.random_range(0..10) {
            0 => 0,
            1..5 => rng.random_range(1..30),
            _ => rng.random_range(30..400),
        };
        (if is_packed { len / 8 * 8 } else { len }, is_packed)
    }

    /// How a page of a test holds its values.
    #[derive(Clone, Copy, Debug)]
    enum Stored {
        Plain,
        /// Indexes of this many bits.
        Dict(usize),
        /// As `Dict`, and decoded to the indexes.
        Codes(usize),
        /// Numbers, or the lengths of texts, as deltas in blocks of so many miniblocks of so many
        /// values.
        Delta(usize, usize),
    }

    /// Appends numbers as deltas, see [`Stored::Delta`]. Returns the bytes that a decode which starts
    /// behind some of the values does not need, each with how many values these are.
    fn push_deltas(
        rng: &mut StdRng,
        buffer: &mut Vec<u8>,
        (miniblocks, size): (usize, usize),
        numbers: &[i64],
    ) -> Vec<(Range<usize>, usize)> {
        fn push_varint(buffer: &mut Vec<u8>, value: u64) {
            let mut varint = [0; 10];
            let len = uleb128::encode(value, &mut varint);
            buffer.extend_from_slice(&varint[..len]);
        }
        let zigzag = |value: i64| ((value << 1) ^ (value >> 63)) as u64;
        push_varint(buffer, (miniblocks * size) as u64);
        push_varint(buffer, miniblocks as u64);
        push_varint(buffer, numbers.len() as u64);
        push_varint(buffer, zigzag(numbers.first().copied().unwrap_or(0)));
        let mut reads = Vec::new();
        let deltas: Vec<i64> = numbers
            .array_windows()
            .map(|[a, b]| b.wrapping_sub(*a))
            .collect();
        for (block, deltas) in deltas.chunks(miniblocks * size).enumerate() {
            let start = buffer.len();
            let min = *deltas.iter().min().unwrap();
            push_varint(buffer, zigzag(min));
            let widths = buffer.len();
            // the widths of miniblocks without a value may be anything
            buffer.extend((0..miniblocks).map(|_| rng.random_range(0..64)));
            let before = 1 + block * miniblocks * size;
            if block > 0 {
                // that of the first block is read with the header of the page
                reads.push((start..buffer.len(), before + miniblocks * size));
            }
            for (at, deltas) in deltas.chunks(size).enumerate() {
                let bits = |delta: i64| 64 - (delta.wrapping_sub(min) as u64).leading_zeros();
                let width = deltas.iter().copied().map(bits).max().unwrap() as usize;
                buffer[widths + at] = width as u8;
                let body = buffer.len();
                buffer.resize(body + size * width / 8, 0);
                for (i, delta) in deltas.iter().enumerate() {
                    let delta = delta.wrapping_sub(min) as u64;
                    for bit in (0..width).filter(|bit| delta >> bit & 1 == 1) {
                        let bit = i * width + bit;
                        buffer[body + bit / 8] |= 1 << (bit % 8);
                    }
                }
                let packs = (0..size / 32).map(|pack| {
                    let first = body + pack * 4 * width;
                    (
                        first..first + 4 * width,
                        before + at * size + 32 * (pack + 1),
                    )
                });
                reads.extend(packs);
            }
        }
        reads
    }

    /// A page whose runs the test lays out, so that it knows which bytes a window is done with.
    struct RunPage {
        page: TestDataPage,
        dict: Option<TestDictPage>,
        stored: Stored,
        tag: ColumnTypeTag,
        /// The value of each row by its number, none for a NULL, and the values.
        rows: Vec<Option<usize>>,
        values: Vec<Vec<u8>>,
        /// Bytes of the levels, each with the row at which a window ends that is done with them.
        levels: Vec<(Range<usize>, usize)>,
        /// Bytes of the values, each with how many values a window reads that is done with them.
        reads: Vec<(Range<usize>, usize)>,
    }

    impl RunPage {
        fn random(rng: &mut StdRng, tag: ColumnTypeTag, stored: Stored, is_optional: bool) -> Self {
            let mut buffer = Vec::new();
            let mut levels = Vec::new();
            let mut is_set = Vec::new();
            if is_optional {
                buffer.extend([0; 4]);
                let runs = rng.random_range(1..12);
                for run in 0..runs {
                    let (mut len, is_packed) = random_run(rng);
                    if run + 1 == runs {
                        len += 8;
                    }
                    let set = rng.random_range(0..=4);
                    let mut run: Vec<bool> = match is_packed {
                        true => (0..len).map(|_| rng.random_range(0..4) < set).collect(),
                        false => vec![set > 1; len],
                    };
                    let row = is_set.len();
                    let values: Vec<u32> = run.iter().map(|&is_set| is_set as u32).collect();
                    let header = push_run(&mut buffer, 1, &values, is_packed);
                    if is_packed {
                        let body = header.end;
                        levels.push((header, row + 1));
                        levels.extend(
                            (0..len / 8).map(|i| (body + i..body + i + 1, row + 8 * i + 8)),
                        );
                    } else {
                        // the header tells how many rows of the run are left, also when none are
                        levels.push((header.start..buffer.len(), row + len + 1));
                    }
                    is_set.append(&mut run);
                }
                let len = (buffer.len() - 4) as u32;
                buffer[..4].copy_from_slice(&len.to_le_bytes());
                // the last levels of a packed run belong to no row
                let padding = if rng.random() {
                    rng.random_range(0..8)
                } else {
                    0
                };
                is_set.truncate(is_set.len() - padding);
            } else {
                is_set = vec![true; rng.random_range(1..2_000)];
            }
            let count = is_set.iter().filter(|&&is_set| is_set).count();
            let mut next = 0..count;
            let rows: Vec<_> = is_set
                .iter()
                .map(|&is_set| is_set.then(|| next.next().unwrap()))
                .collect();

            let value = |number: usize| match tag {
                // they do not ascend, and are not equally far apart
                ColumnTypeTag::Long => ((number as i64 * 1_000_003) ^ (number as i64 % 5) << 33)
                    .to_le_bytes()
                    .to_vec(),
                _ => format!("value-{number:09}-{}", "x".repeat(number % 13)).into_bytes(),
            };
            let encode = |values: &[Vec<u8>]| match tag {
                ColumnTypeTag::Long => values.concat(),
                _ => encode_plain_byte_array(values),
            };
            let mut reads = Vec::new();
            let (dict, values) = match stored {
                Stored::Plain => {
                    let values: Vec<_> = (0..count).map(value).collect();
                    for (i, value) in values.iter().enumerate() {
                        let start = buffer.len();
                        buffer.extend(encode(std::slice::from_ref(value)));
                        reads.push((start..buffer.len(), i + 1));
                    }
                    (None, values)
                }
                Stored::Dict(width) | Stored::Codes(width) => {
                    let entries: Vec<_> = (0..500.min(1usize << width)).map(value).collect();
                    let mut indexes: Vec<u32> = Vec::new();
                    buffer.push(width as u8);
                    while width > 0 && indexes.len() < count {
                        let (len, is_packed) = random_run(rng);
                        let mut run: Vec<_> = (0..len)
                            .map(|_| rng.random_range(0..entries.len() as u32))
                            .collect();
                        if !is_packed {
                            let index = run.first().copied().unwrap_or(0);
                            run.fill(index);
                        }
                        let header = push_run(&mut buffer, width, &run, is_packed);
                        indexes.append(&mut run);
                        // a run is read from its header on until a value behind it is
                        reads.push((header.start..buffer.len(), indexes.len() + 1));
                    }
                    indexes.resize(count, 0);
                    let values = indexes
                        .iter()
                        .map(|&i| entries[i as usize].clone())
                        .collect();
                    let dict = TestDictPage {
                        buffer: encode(&entries),
                        num_values: entries.len(),
                        is_sorted: false,
                    };
                    (Some(dict), values)
                }
                Stored::Delta(miniblocks, size) => {
                    let values: Vec<_> = (0..count).map(value).collect();
                    let is_long = tag == ColumnTypeTag::Long;
                    let number = |value: &Vec<u8>| match is_long {
                        true => i64::from_le_bytes(value[..].try_into().unwrap()),
                        false => value.len() as i64,
                    };
                    let numbers: Vec<_> = values.iter().map(number).collect();
                    reads = push_deltas(rng, &mut buffer, (miniblocks, size), &numbers);
                    for (i, text) in values.iter().enumerate().filter(|_| !is_long) {
                        let start = buffer.len();
                        buffer.extend_from_slice(text);
                        reads.push((start..buffer.len(), i + 1));
                    }
                    (None, values)
                }
            };
            // these decoders go over the runs from the first one on
            let is_sliced = matches!(stored, Stored::Dict(_))
                && !matches!(tag, ColumnTypeTag::Long | ColumnTypeTag::VarcharSlice);
            if is_sliced {
                reads.clear();
            }
            let primitive_type = match tag {
                ColumnTypeTag::Long => {
                    let mut int64 = make_int32_type();
                    int64.physical_type = PhysicalType::Int64;
                    int64
                }
                _ => make_byte_array_type(),
            };
            let encoding = match stored {
                Stored::Plain => Encoding::Plain,
                Stored::Delta(..) if tag == ColumnTypeTag::Long => Encoding::DeltaBinaryPacked,
                Stored::Delta(..) => Encoding::DeltaLengthByteArray,
                Stored::Dict(_) | Stored::Codes(_) => Encoding::RleDictionary,
            };
            let mut page = make_required_page(primitive_type, encoding, buffer, rows.len());
            if is_optional {
                page.descriptor.max_def_level = 1;
                page.descriptor.primitive_type.field_info.repetition = Repetition::Optional;
            }
            Self {
                page,
                dict,
                stored,
                tag,
                rows,
                values,
                levels,
                reads,
            }
        }

        /// Decodes the rows of a window, or those of its rows that the filter names from the first
        /// one on, and checks them.
        fn check(&self, position: &Cell<PagePosition>, rows: Range<usize>, filter: Option<&[i64]>) {
            let page = DataPage { position: Some(position), ..self.page.as_page() };
            let dict = self.dict.as_ref().map(TestDictPage::as_page);
            let tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            let col_info = QdbMetaCol {
                column_type: self.tag.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            let (lo, hi, count) = (rows.start, rows.end, self.rows.len());
            let is_codes = matches!(self.stored, Stored::Codes(_));
            let dict_len = dict.as_ref().map_or(0, |dict| dict.num_values as u32);
            match (is_codes, filter) {
                (true, None) => decode_dict_codes_page(&page, dict_len, &mut bufs, lo, hi),
                (true, Some(filter)) => decode_dict_codes_page_filtered::<false>(
                    &page, dict_len, &mut bufs, 0, count, lo, lo, hi, filter,
                ),
                (false, None) => {
                    decode_page(&page, dict.as_ref(), &mut bufs, col_info, lo, hi, None)
                }
                (false, Some(filter)) => decode_page_filtered::<false>(
                    &page,
                    dict.as_ref(),
                    &mut bufs,
                    col_info,
                    0,
                    count,
                    lo,
                    lo,
                    hi,
                    filter,
                    None,
                ),
            }
            .unwrap();
            bufs.refresh_ptrs().unwrap();
            let decoded: Vec<Option<Vec<u8>>> = if is_codes {
                let entries = &self.dict.as_ref().unwrap().buffer;
                let mut entries = entries.as_slice();
                let mut texts = Vec::new();
                while let Some((len, rest)) = entries.split_first_chunk::<4>() {
                    let (text, rest) = rest.split_at(u32::from_le_bytes(*len) as usize);
                    texts.push(text);
                    entries = rest;
                }
                let codes = bufs.data_vec.as_chunks::<4>().0.iter();
                codes
                    .map(|code| usize::try_from(i32::from_le_bytes(*code)).ok())
                    .map(|code| code.map(|code| texts[code].to_vec()))
                    .collect()
            } else {
                values(&bufs, self.tag)
            };
            let value = |row: usize| self.rows[row].map(|number| self.values[number].clone());
            let expected: Vec<_> = match filter {
                None => rows.clone().map(value).collect(),
                Some(filter) => filter.iter().map(|&row| value(lo + row as usize)).collect(),
            };
            assert_eq!(
                expected, decoded,
                "{:?} {:?}, rows {rows:?} of {count}, filter {filter:?}",
                self.tag, self.stored
            );
        }

        /// Destroys the bytes that no window needs any more once one ended at `row` and read the
        /// first `values` values.
        fn destroy(&mut self, row: usize, values: usize) {
            let levels = self.levels.iter().filter(|(_, end)| *end <= row);
            let reads = self.reads.iter().filter(|(_, end)| *end <= values);
            for (bytes, _) in levels.chain(reads) {
                self.page.buffer[bytes.clone()].fill(0xFF);
            }
        }
    }

    /// Every other window decodes the rows that a random filter names.
    fn random_filter(rng: &mut StdRng, rows: usize) -> Option<Vec<i64>> {
        let percent = rng.random_range(1..100);
        rng.random::<bool>().then(|| {
            (0..rows as i64)
                .filter(|_| rng.random_range(0..100) < percent)
                .collect()
        })
    }

    #[test]
    fn a_window_starts_where_the_last_one_stopped_in_the_page() {
        use ColumnTypeTag::*;
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut cases = vec![(Long, Stored::Plain)];
        cases
            .extend([Varchar, VarcharSlice, String, Binary, Array].map(|tag| (tag, Stored::Plain)));
        cases.extend([Varchar, String, Binary].map(|tag| (tag, Stored::Dict(9))));
        // as QuestDB, parquet-java and DuckDB write them, and a block of two packs a miniblock
        for blocks in [(1, 128), (4, 32), (8, 256), (2, 64)] {
            cases.extend(
                [Long, Varchar, VarcharSlice, String, Binary, Array]
                    .map(|tag| (tag, Stored::Delta(blocks.0, blocks.1))),
            );
        }
        for width in [0, 1, 3, 8, 9, 16, 17, 32] {
            cases.push((Long, Stored::Dict(width)));
            cases.push((VarcharSlice, Stored::Dict(width)));
            cases.push((VarcharSlice, Stored::Codes(width)));
        }
        for (tag, stored) in cases {
            for round in 0..40 {
                let mut page = RunPage::random(&mut rng, tag, stored, round % 4 != 0);
                let bytes = page.page.buffer.clone();
                let count = page.rows.len();
                // each window finds the runs destroyed that the windows before it are done with
                let position = Cell::default();
                let (mut lo, mut read) = (0, 0);
                while lo < count {
                    let hi = count.min(lo + rng.random_range(1..300));
                    let filter = random_filter(&mut rng, hi - lo);
                    page.check(&position, lo..hi, filter.as_deref());
                    let end = match &filter {
                        None => Some(hi),
                        Some(filter) => filter.last().map(|&row| lo + row as usize + 1),
                    };
                    if let Some(end) = end {
                        // of the rows of the window, those that the decode looked at
                        let kept = |row: &usize| match &filter {
                            None => true,
                            Some(filter) => filter.contains(&((row - lo) as i64)),
                        };
                        let last = (lo..end).filter(kept).rev().find_map(|row| page.rows[row]);
                        read = last.map_or(read, |number| number + 1);
                        page.destroy(end, read);
                    }
                    lo = hi;
                    if rng.random_ratio(1, 4) {
                        lo += rng.random_range(0..300);
                    }
                }
                // windows in any order
                page.page.buffer = bytes;
                let position = Cell::default();
                for _ in 0..15 {
                    let lo = rng.random_range(0..count);
                    let hi = count.min(lo + rng.random_range(1..300));
                    let filter = random_filter(&mut rng, hi - lo);
                    page.check(&position, lo..hi, filter.as_deref());
                    if rng.random() {
                        page.check(&position, lo..hi, None);
                    }
                }
            }
        }
    }

    #[test]
    fn a_bitmap_is_pushed_from_any_bit_to_any_other() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        for _ in 0..3_000 {
            // stretches of rows that all have a value, none has, or some have
            let mut is_set: Vec<bool> = Vec::new();
            for _ in 0..rng.random_range(1..6) {
                let percent = [0, 3, 50, 97, 100][rng.random_range(0..5)];
                let rows = rng.random_range(1..200);
                is_set.extend((0..rows).map(|_| rng.random_range(0..100) < percent));
            }
            let bits: Vec<u8> = is_set
                .chunks(8)
                .map(|bits| (0..bits.len()).fold(0, |byte, i| byte | (bits[i] as u8) << i))
                .collect();
            let offset = rng.random_range(0..is_set.len());
            let count = rng.random_range(0..=is_set.len() - offset);
            let mut next = 0;
            let expected: Vec<i64> = is_set[offset..offset + count]
                .iter()
                .map(|&is_set| {
                    next += is_set as i64;
                    if is_set {
                        next - 1
                    } else {
                        -1
                    }
                })
                .collect();
            let values = expected.iter().filter(|&&number| number >= 0).count();
            assert_eq!(values, count_ones_in_bitmap(&bits, offset, count));
            let mut runs = NumberSink::<false>::default();
            decode_bitmap_runs(&bits, offset, count, &mut runs).unwrap();
            assert_eq!(
                expected, runs.numbers,
                "{count} rows from {offset} of {bits:x?}"
            );
            let mut sparse = NumberSink::<true>::default();
            decode_bitmap_runs(&bits, offset, count, &mut sparse).unwrap();
            assert_eq!(
                expected, sparse.numbers,
                "{count} rows from {offset} of {bits:x?}"
            );
        }
    }

    #[test]
    fn a_page_whose_levels_end_early_is_an_error() {
        let runs = [
            (true, [[true; 4], [false; 4]].concat()),
            (false, vec![true; 12]),
        ];
        let mut page = page_of_levels(&runs);
        page.header = make_required_page(make_date_type(), Encoding::Plain, vec![], 30).header;
        let page = page.as_page();
        let message =
            |rows| format!("the definition levels of the page end at row 20, before row {rows}");
        let expected: Vec<i64> = [3, -1, -1, -1, -1].into_iter().chain(4..16).collect();
        assert_eq!(expected, page_numbers(&page, 3, 20).unwrap());
        for (lo, hi) in [(3, 21), (20, 30), (25, 30)] {
            let error = page_numbers(&page, lo, hi).unwrap_err();
            assert!(error.contains(&message(hi)), "rows {lo}..{hi}: {error}");
        }

        let mut sink = NumberSink::<false>::default();
        super::decode_page0_filtered::<_, false>(&page, 0, 30, 0, 0, 30, &[1, 19], &mut sink)
            .unwrap();
        assert_eq!(vec![1, 15], sink.numbers);
        let mut sink = NumberSink::<false>::default();
        super::decode_page0_filtered::<_, true>(&page, 0, 30, 0, 18, 20, &[19], &mut sink).unwrap();
        assert_eq!(vec![-1, 15], sink.numbers);
        let rows = [1, 24];
        let sink = &mut NumberSink::<false>::default();
        let error = super::decode_page0_filtered::<_, false>(&page, 0, 30, 0, 0, 30, &rows, sink)
            .unwrap_err();
        assert!(error.to_string().contains(&message(25)), "{error}");
        let error = super::decode_page0_filtered::<_, true>(&page, 0, 30, 0, 0, 30, &rows, sink)
            .unwrap_err();
        assert!(error.to_string().contains(&message(30)), "{error}");

        // a bitmap that says 24 rows and holds 16
        let mut page = page_of_levels(&[(true, vec![true; 24])]);
        page.buffer.pop();
        page.buffer[0] -= 1;
        let page = page.as_page();
        let expected: Vec<i64> = (3..16).collect();
        assert_eq!(expected, page_numbers(&page, 3, 16).unwrap());
        let error = page_numbers(&page, 3, 17).unwrap_err();
        let message = "the definition levels of the page end at row 16, before row 17";
        assert!(error.contains(message), "{error}");
    }

    #[test]
    fn pack_page_rows_rejects_unsorted_or_out_of_bounds_rows() {
        let page = page_of_levels(&[(false, vec![true; 20])]);
        let page = page.as_page();
        // page_row_start = 100, row_group_lo = 10 -> first_row = 90, page_end = 110.
        // each row follows the one before it by less than half of all numbers, twice around
        let wrapped = [95, i64::MAX, i64::MIN, -1, 96];
        // the distance of the smallest number to each of the others is negative
        let smallest = [i64::MIN, 0, 95];
        for bad in [
            &[95i64, 93][..],
            &[95, 95],
            &[89],
            &[110],
            &wrapped,
            &smallest,
        ] {
            let mut sink = NumberSink::<false>::default();
            let err =
                super::decode_page0_filtered::<_, false>(&page, 100, 20, 10, 0, 20, bad, &mut sink)
                    .unwrap_err();
            assert!(
                format!("{err}").contains("out of ascending page bounds"),
                "bad={bad:?}, err={err}"
            );
            let mut fill_sink = NumberSink::<false>::default();
            let fill_err = super::decode_page0_filtered::<_, true>(
                &page,
                100,
                20,
                10,
                0,
                20,
                bad,
                &mut fill_sink,
            )
            .unwrap_err();
            assert!(
                format!("{fill_err}").contains("out of ascending page bounds"),
                "fill bad={bad:?}, err={fill_err}"
            );
        }
    }

    fn make_optional_v1_page(
        primitive_type: PrimitiveType,
        encoding: Encoding,
        def_levels: &[u32],
        values_bytes: &[u8],
    ) -> TestDataPage {
        let mut def_buf = Vec::new();
        encode_u32(
            &mut def_buf,
            def_levels.iter().copied(),
            def_levels.len(),
            1,
        )
        .unwrap();
        let mut buffer = Vec::with_capacity(4 + def_buf.len() + values_bytes.len());
        buffer.extend_from_slice(&(def_buf.len() as u32).to_le_bytes());
        buffer.extend_from_slice(&def_buf);
        buffer.extend_from_slice(values_bytes);
        TestDataPage {
            header: DataPageHeader::V1(DataPageHeaderV1 {
                num_values: def_levels.len() as i32,
                encoding: encoding.into(),
                definition_level_encoding: Encoding::Rle.into(),
                repetition_level_encoding: Encoding::Rle.into(),
                statistics: None,
            }),
            descriptor: Descriptor { primitive_type, max_def_level: 1, max_rep_level: 0 },
            buffer,
        }
    }

    fn encode_bss_bytes<const W: usize>(values: &[[u8; W]]) -> Vec<u8> {
        let n = values.len();
        let mut out = vec![0u8; n * W];
        for (i, v) in values.iter().enumerate() {
            for b in 0..W {
                out[b * n + i] = v[b];
            }
        }
        out
    }

    fn encode_delta_i64_raw(values: &[i64]) -> Vec<u8> {
        fn write_uleb(buf: &mut Vec<u8>, mut v: u64) {
            loop {
                let mut byte = (v & 0x7F) as u8;
                v >>= 7;
                if v != 0 {
                    byte |= 0x80;
                }
                buf.push(byte);
                if v == 0 {
                    break;
                }
            }
        }
        fn write_zigzag(buf: &mut Vec<u8>, v: i64) {
            write_uleb(buf, ((v << 1) ^ (v >> 63)) as u64);
        }
        let block_size = 128usize;
        let miniblocks = 4usize;
        let mb_size = block_size / miniblocks;
        let mut buf = Vec::new();
        write_uleb(&mut buf, block_size as u64);
        write_uleb(&mut buf, miniblocks as u64);
        write_uleb(&mut buf, values.len() as u64);
        if values.is_empty() {
            write_zigzag(&mut buf, 0);
            return buf;
        }
        write_zigzag(&mut buf, values[0]);
        if values.len() <= 1 {
            return buf;
        }
        let deltas: Vec<i64> = values.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
        for chunk in deltas.chunks(block_size) {
            let min_delta = *chunk.iter().min().unwrap();
            write_zigzag(&mut buf, min_delta);
            let mut rel: Vec<u64> = chunk
                .iter()
                .map(|&d| d.wrapping_sub(min_delta) as u64)
                .collect();
            rel.resize(block_size, 0);
            let mut bws = [0u8; 4];
            for (mb, bw_slot) in bws.iter_mut().enumerate() {
                let max_v = *rel[mb * mb_size..(mb + 1) * mb_size].iter().max().unwrap();
                *bw_slot = if max_v == 0 {
                    0
                } else {
                    (64 - max_v.leading_zeros()) as u8
                };
            }
            buf.extend_from_slice(&bws);
            for (mb, &bw) in bws.iter().enumerate() {
                if bw == 0 {
                    continue;
                }
                let bw_usize = bw as usize;
                let total_bits = mb_size * bw_usize;
                let mut packed = vec![0u8; total_bits.div_ceil(8)];
                let mut bit_pos = 0usize;
                for &v in &rel[mb * mb_size..(mb + 1) * mb_size] {
                    for b in 0..bw_usize {
                        if (v >> b) & 1 != 0 {
                            packed[bit_pos / 8] |= 1 << (bit_pos % 8);
                        }
                        bit_pos += 1;
                    }
                }
                buf.extend_from_slice(&packed);
            }
        }
        buf
    }

    #[test]
    fn test_decode_byte_stream_split_end_to_end() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let make_prim = |phys: PhysicalType| PrimitiveType {
            field_info: FieldInfo {
                name: "bss_col".to_string(),
                repetition: Repetition::Optional,
                id: None,
            },
            logical_type: None,
            converted_type: None,
            physical_type: phys,
        };

        // 1. FLOAT with NULLs, specials (-0.0, NaN, +/-Inf, MIN_POSITIVE, MAX), multi-page,
        //    target conversions (Float, Double, Int), and filtered push_sparse (fill/no-fill).
        let f32_page1_opts: Vec<Option<f32>> = vec![
            Some(0.0),
            None,
            Some(-0.0),
            Some(f32::INFINITY),
            Some(f32::NEG_INFINITY),
            Some(f32::NAN),
            Some(f32::MIN_POSITIVE),
            Some(42.75),
            None,
            Some(-100.25),
            Some(f32::MAX),
            Some(1e20),
        ];
        let f32_page2_opts: Vec<Option<f32>> = (0..20)
            .map(|i| (i % 4 != 0).then_some(i as f32 * 1.5 - 10.0))
            .collect();
        let make_f32_page = |opts: &[Option<f32>]| {
            let defs: Vec<u32> = opts.iter().map(|v| u32::from(v.is_some())).collect();
            let raw: Vec<[u8; 4]> = opts
                .iter()
                .filter_map(|&v| v.map(f32::to_le_bytes))
                .collect();
            make_optional_v1_page(
                make_prim(PhysicalType::Float),
                Encoding::ByteStreamSplit,
                &defs,
                &encode_bss_bytes(&raw),
            )
        };
        let p1 = make_f32_page(&f32_page1_opts);
        let p2 = make_f32_page(&f32_page2_opts);

        // Multi-page FLOAT -> Float identity
        {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col = QdbMetaCol {
                column_type: ColumnTypeTag::Float.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_page(
                &p1.as_page(),
                None,
                &mut bufs,
                col,
                0,
                f32_page1_opts.len(),
                None,
            )
            .unwrap();
            decode_page(
                &p2.as_page(),
                None,
                &mut bufs,
                col,
                0,
                f32_page2_opts.len(),
                None,
            )
            .unwrap();
            let got: Vec<f32> = bufs
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            let expected: Vec<Option<f32>> = f32_page1_opts
                .iter()
                .chain(f32_page2_opts.iter())
                .copied()
                .collect();
            assert_eq!(got.len(), expected.len());
            for (i, (&g, &e)) in got.iter().zip(expected.iter()).enumerate() {
                match e {
                    None => assert!(g.is_nan(), "f32 multi-page null at {i}"),
                    Some(v) if v.is_nan() => assert!(g.is_nan(), "f32 multi-page NaN at {i}"),
                    Some(v) => assert_eq!(g.to_bits(), v.to_bits(), "f32 multi-page row {i}"),
                }
            }
        }

        // FLOAT -> Double & FLOAT -> Int conversions (unfiltered + filtered push_sparse)
        {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col_dbl = QdbMetaCol {
                column_type: ColumnTypeTag::Double.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_page(
                &p1.as_page(),
                None,
                &mut bufs,
                col_dbl,
                0,
                f32_page1_opts.len(),
                None,
            )
            .unwrap();
            let got: Vec<f64> = bufs
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| f64::from_le_bytes(c))
                .collect();
            for (i, (&g, &e)) in got.iter().zip(f32_page1_opts.iter()).enumerate() {
                match e {
                    None => assert!(g.is_nan(), "f32->f64 null at {i}"),
                    Some(v) if v.is_nan() => assert!(g.is_nan(), "f32->f64 NaN at {i}"),
                    Some(v) => assert_eq!(g.to_bits(), (v as f64).to_bits(), "f32->f64 row {i}"),
                }
            }

            let mut bufs_int = ColumnChunkBuffers::new(allocator.clone());
            let col_int = QdbMetaCol {
                column_type: ColumnTypeTag::Int.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_page(
                &p1.as_page(),
                None,
                &mut bufs_int,
                col_int,
                0,
                f32_page1_opts.len(),
                None,
            )
            .unwrap();
            let got_int: Vec<i32> = bufs_int
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| i32::from_le_bytes(c))
                .collect();
            assert_eq!(
                got_int,
                vec![
                    0,
                    i32::MIN,
                    0,
                    i32::MIN,
                    i32::MIN,
                    i32::MIN,
                    0,
                    42,
                    i32::MIN,
                    -100,
                    i32::MIN,
                    i32::MIN,
                ]
            );

            // Filtered decode_page_filtered::<false> and <true> (push_sparse path)
            let filter = [0i64, 1, 2, 7, 9, 10];
            let mut bufs_nf = ColumnChunkBuffers::new(allocator.clone());
            let col_flt = QdbMetaCol {
                column_type: ColumnTypeTag::Float.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_page_filtered::<false>(
                &p1.as_page(),
                None,
                &mut bufs_nf,
                col_flt,
                0,
                f32_page1_opts.len(),
                0,
                0,
                f32_page1_opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_nf: Vec<f32> = bufs_nf
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            assert_eq!(got_nf.len(), filter.len());
            for (slot, &row) in filter.iter().enumerate() {
                match f32_page1_opts[row as usize] {
                    None => assert!(got_nf[slot].is_nan()),
                    Some(v) => assert_eq!(got_nf[slot].to_bits(), v.to_bits()),
                }
            }

            let mut bufs_fn = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<true>(
                &p1.as_page(),
                None,
                &mut bufs_fn,
                col_flt,
                0,
                f32_page1_opts.len(),
                0,
                0,
                f32_page1_opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_fn: Vec<f32> = bufs_fn
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            assert_eq!(got_fn.len(), f32_page1_opts.len());
            for (row, &g) in got_fn.iter().enumerate() {
                if filter.contains(&(row as i64)) {
                    match f32_page1_opts[row] {
                        None => assert!(g.is_nan()),
                        Some(v) => assert_eq!(g.to_bits(), v.to_bits()),
                    }
                } else {
                    assert!(g.is_nan(), "unfiltered row {row} must be NaN");
                }
            }
        }

        // 2. DOUBLE -> Double, Float, Long with NULLs and filtered decode_page_filtered.
        let f64_opts: Vec<Option<f64>> = vec![
            Some(-0.0),
            None,
            Some(f64::MIN_POSITIVE),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(f64::NAN),
            Some(123_456_789.5),
            Some(-987_654_321.25),
            None,
            Some(1e30),
        ];
        let defs: Vec<u32> = f64_opts.iter().map(|v| u32::from(v.is_some())).collect();
        let raw64: Vec<[u8; 8]> = f64_opts
            .iter()
            .filter_map(|&v| v.map(f64::to_le_bytes))
            .collect();
        let p64 = make_optional_v1_page(
            make_prim(PhysicalType::Double),
            Encoding::ByteStreamSplit,
            &defs,
            &encode_bss_bytes(&raw64),
        );
        for tag in [
            ColumnTypeTag::Double,
            ColumnTypeTag::Float,
            ColumnTypeTag::Long,
        ] {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let col = QdbMetaCol {
                column_type: tag.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            decode_page(
                &p64.as_page(),
                None,
                &mut bufs,
                col,
                0,
                f64_opts.len(),
                None,
            )
            .unwrap();
            match tag {
                ColumnTypeTag::Double => {
                    let got: Vec<f64> = bufs
                        .data_vec
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|&c| f64::from_le_bytes(c))
                        .collect();
                    for (i, (&g, &e)) in got.iter().zip(f64_opts.iter()).enumerate() {
                        match e {
                            None => assert!(g.is_nan(), "f64 null at {i}"),
                            Some(v) if v.is_nan() => assert!(g.is_nan(), "f64 NaN at {i}"),
                            Some(v) => assert_eq!(g.to_bits(), v.to_bits(), "f64 row {i}"),
                        }
                    }
                }
                ColumnTypeTag::Float => {
                    let got: Vec<f32> = bufs
                        .data_vec
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|&c| f32::from_le_bytes(c))
                        .collect();
                    assert_eq!(got.len(), f64_opts.len());
                    assert_eq!(got[0].to_bits(), (-0.0f32).to_bits());
                    assert!(got[1].is_nan());
                    assert!(got[3].is_infinite() && got[3].is_sign_positive());
                    assert!(got[4].is_infinite() && got[4].is_sign_negative());
                    assert!(got[5].is_nan());
                }
                ColumnTypeTag::Long => {
                    let got: Vec<i64> = bufs
                        .data_vec
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|&c| i64::from_le_bytes(c))
                        .collect();
                    assert_eq!(
                        got,
                        vec![
                            0,
                            i64::MIN,
                            0,
                            i64::MIN,
                            i64::MIN,
                            i64::MIN,
                            123_456_789,
                            -987_654_321,
                            i64::MIN,
                            i64::MIN,
                        ]
                    );
                }
                _ => unreachable!(),
            }
        }
        // Filtered DOUBLE
        let mut bufs_f64 = ColumnChunkBuffers::new(allocator);
        let col_d = QdbMetaCol {
            column_type: ColumnTypeTag::Double.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };
        let filter64 = [0i64, 1, 6, 7, 8];
        decode_page_filtered::<false>(
            &p64.as_page(),
            None,
            &mut bufs_f64,
            col_d,
            0,
            f64_opts.len(),
            0,
            0,
            f64_opts.len(),
            &filter64,
            None,
        )
        .unwrap();
        let got_f64: Vec<f64> = bufs_f64
            .data_vec
            .as_chunks::<8>()
            .0
            .iter()
            .map(|&c| f64::from_le_bytes(c))
            .collect();
        assert_eq!(got_f64[0].to_bits(), (-0.0f64).to_bits());
        assert!(got_f64[1].is_nan());
        assert_eq!(got_f64[2], 123_456_789.5);
        assert_eq!(got_f64[3], -987_654_321.25);
        assert!(got_f64[4].is_nan());
    }

    #[test]
    fn test_decode_delta_binary_packed_v2_date_decimal_and_wrapping_int32() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // 1. DATE (pre-1970 negative days, epoch, positive days, NULLs), unfiltered & filtered.
        {
            let days_opts: Vec<Option<i32>> = vec![
                Some(-719_162), // 0001-01-01
                None,
                Some(-365), // 1969-01-01
                Some(-1),   // 1969-12-31
                Some(0),    // 1970-01-01
                Some(1),
                None,
                Some(20_000),
            ];
            let defs: Vec<u32> = days_opts.iter().map(|v| u32::from(v.is_some())).collect();
            let non_null: Vec<i64> = days_opts.iter().filter_map(|&v| v.map(i64::from)).collect();
            let page = make_optional_v1_page(
                make_date_type(),
                Encoding::DeltaBinaryPacked,
                &defs,
                &encode_delta_i64_raw(&non_null),
            );
            let col = QdbMetaCol {
                column_type: ColumnTypeTag::Date.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };

            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            decode_page(
                &page.as_page(),
                None,
                &mut bufs,
                col,
                0,
                days_opts.len(),
                None,
            )
            .unwrap();
            let expected: Vec<u8> = days_opts
                .iter()
                .flat_map(|&d| match d {
                    Some(v) => ((v as i64) * MILLIS_PER_DAY).to_le_bytes(),
                    None => DATE_NULL,
                })
                .collect();
            assert_eq!(bufs.data_vec.as_slice(), expected.as_slice());

            let filter = [0i64, 1, 3, 4, 7];
            let mut bufs_f = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<false>(
                &page.as_page(),
                None,
                &mut bufs_f,
                col,
                0,
                days_opts.len(),
                0,
                0,
                days_opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let expected_f: Vec<u8> = filter
                .iter()
                .flat_map(|&r| match days_opts[r as usize] {
                    Some(v) => ((v as i64) * MILLIS_PER_DAY).to_le_bytes(),
                    None => DATE_NULL,
                })
                .collect();
            assert_eq!(bufs_f.data_vec.as_slice(), expected_f.as_slice());

            let mut bufs_fn = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<true>(
                &page.as_page(),
                None,
                &mut bufs_fn,
                col,
                0,
                days_opts.len(),
                0,
                0,
                days_opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let expected_fn: Vec<u8> = days_opts
                .iter()
                .enumerate()
                .flat_map(|(r, &d)| {
                    if filter.contains(&(r as i64)) {
                        match d {
                            Some(v) => ((v as i64) * MILLIS_PER_DAY).to_le_bytes(),
                            None => DATE_NULL,
                        }
                    } else {
                        DATE_NULL
                    }
                })
                .collect();
            assert_eq!(bufs_fn.data_vec.as_slice(), expected_fn.as_slice());
        }

        // 2. DECIMAL8 / DECIMAL16 / DECIMAL32 stored as INT32 DELTA_BINARY_PACKED, + INT32->DOUBLE with scale.
        {
            let vals_opts: Vec<Option<i32>> =
                vec![Some(-50), None, Some(0), Some(25), Some(99), None, Some(-1)];
            let defs: Vec<u32> = vals_opts.iter().map(|v| u32::from(v.is_some())).collect();
            let non_null: Vec<i64> = vals_opts.iter().filter_map(|&v| v.map(i64::from)).collect();
            let dec_prim = PrimitiveType {
                field_info: FieldInfo {
                    name: "dec_i32".to_string(),
                    repetition: Repetition::Optional,
                    id: None,
                },
                logical_type: Some(PrimitiveLogicalType::Decimal(9, 2)),
                converted_type: None,
                physical_type: PhysicalType::Int32,
            };
            let page = make_optional_v1_page(
                dec_prim,
                Encoding::DeltaBinaryPacked,
                &defs,
                &encode_delta_i64_raw(&non_null),
            );
            let filter = [0i64, 1, 3, 6];

            for (tag, width, null_bytes) in [
                (ColumnTypeTag::Decimal8, 1usize, DECIMAL8_NULL.as_slice()),
                (ColumnTypeTag::Decimal16, 2usize, DECIMAL16_NULL.as_slice()),
                (ColumnTypeTag::Decimal32, 4usize, DECIMAL32_NULL.as_slice()),
            ] {
                let col = QdbMetaCol {
                    column_type: ColumnType::new(tag, 0),
                    column_top: 0,
                    format: None,
                    ascii: None,
                    id: None,
                };
                let mut bufs = ColumnChunkBuffers::new(allocator.clone());
                decode_page(
                    &page.as_page(),
                    None,
                    &mut bufs,
                    col,
                    0,
                    vals_opts.len(),
                    None,
                )
                .unwrap();
                let mut exp = Vec::new();
                for &v in &vals_opts {
                    match v {
                        Some(x) => exp.extend_from_slice(&x.to_le_bytes()[..width]),
                        None => exp.extend_from_slice(&null_bytes[..width]),
                    }
                }
                assert_eq!(bufs.data_vec.as_slice(), exp.as_slice(), "tag={tag:?}");

                let mut bufs_f = ColumnChunkBuffers::new(allocator.clone());
                decode_page_filtered::<false>(
                    &page.as_page(),
                    None,
                    &mut bufs_f,
                    col,
                    0,
                    vals_opts.len(),
                    0,
                    0,
                    vals_opts.len(),
                    &filter,
                    None,
                )
                .unwrap();
                let mut exp_f = Vec::new();
                for &r in &filter {
                    match vals_opts[r as usize] {
                        Some(x) => exp_f.extend_from_slice(&x.to_le_bytes()[..width]),
                        None => exp_f.extend_from_slice(&null_bytes[..width]),
                    }
                }
                assert_eq!(
                    bufs_f.data_vec.as_slice(),
                    exp_f.as_slice(),
                    "filtered tag={tag:?}"
                );
            }

            // INT32 Decimal(9, 2) -> DOUBLE with scale 10^-2 (unfiltered & filtered)
            let col_dbl = QdbMetaCol {
                column_type: ColumnTypeTag::Double.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            let mut bufs_d = ColumnChunkBuffers::new(allocator.clone());
            decode_page(
                &page.as_page(),
                None,
                &mut bufs_d,
                col_dbl,
                0,
                vals_opts.len(),
                None,
            )
            .unwrap();
            let got_d: Vec<f64> = bufs_d
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| f64::from_le_bytes(c))
                .collect();
            for (i, (&g, &e)) in got_d.iter().zip(vals_opts.iter()).enumerate() {
                match e {
                    Some(v) => assert!((g - (v as f64) / 100.0).abs() < 1e-12, "row {i}: {g}"),
                    None => assert!(g.is_nan(), "expected NaN at row {i}"),
                }
            }
        }

        // 3. DuckDB Parquet v2 33-bit wrapping INT32 deltas (with NULLs, unfiltered & filtered).
        {
            let wrap_opts: Vec<Option<i32>> = vec![
                Some(i32::MAX),
                None,
                Some(i32::MIN + 1), // delta = -4_294_967_294 (33-bit signed!)
                Some(i32::MAX - 3), // delta = +4_294_967_291 (33-bit signed!)
                Some(i32::MIN + 7),
                Some(0),
                None,
                Some(i32::MAX),
                Some(i32::MIN + 1),
            ];
            let defs: Vec<u32> = wrap_opts.iter().map(|v| u32::from(v.is_some())).collect();
            // Encode exact 64-bit deltas (requiring 33-bit relative deltas, just like DuckDB v2).
            let non_null_i64: Vec<i64> =
                wrap_opts.iter().filter_map(|&v| v.map(i64::from)).collect();
            let int32_opt = PrimitiveType {
                field_info: FieldInfo {
                    name: "wrap_i32".to_string(),
                    repetition: Repetition::Optional,
                    id: None,
                },
                logical_type: None,
                converted_type: None,
                physical_type: PhysicalType::Int32,
            };
            let page = make_optional_v1_page(
                int32_opt,
                Encoding::DeltaBinaryPacked,
                &defs,
                &encode_delta_i64_raw(&non_null_i64),
            );
            let col = QdbMetaCol {
                column_type: ColumnTypeTag::Int.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            decode_page(
                &page.as_page(),
                None,
                &mut bufs,
                col,
                0,
                wrap_opts.len(),
                None,
            )
            .unwrap();
            let got: Vec<i32> = bufs
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| i32::from_le_bytes(c))
                .collect();
            let exp: Vec<i32> = wrap_opts.iter().map(|v| v.unwrap_or(i32::MIN)).collect();
            assert_eq!(got, exp);

            let filter = [0i64, 1, 2, 3, 7, 8];
            let mut bufs_f = ColumnChunkBuffers::new(allocator);
            decode_page_filtered::<false>(
                &page.as_page(),
                None,
                &mut bufs_f,
                col,
                0,
                wrap_opts.len(),
                0,
                0,
                wrap_opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_f: Vec<i32> = bufs_f
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| i32::from_le_bytes(c))
                .collect();
            let exp_f: Vec<i32> = filter
                .iter()
                .map(|&r| wrap_opts[r as usize].unwrap_or(i32::MIN))
                .collect();
            assert_eq!(got_f, exp_f);
        }
    }

    #[test]
    fn test_decode_delta_binary_packed_int_to_float_and_double_direct_arms() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let make_required_v1_page =
            |primitive_type: PrimitiveType, num_values: usize, values_bytes: &[u8]| TestDataPage {
                header: DataPageHeader::V1(DataPageHeaderV1 {
                    num_values: num_values as i32,
                    encoding: Encoding::DeltaBinaryPacked.into(),
                    definition_level_encoding: Encoding::Rle.into(),
                    repetition_level_encoding: Encoding::Rle.into(),
                    statistics: None,
                }),
                descriptor: Descriptor { primitive_type, max_def_level: 0, max_rep_level: 0 },
                buffer: values_bytes.to_vec(),
            };

        let col_float = QdbMetaCol {
            column_type: ColumnTypeTag::Float.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };
        let col_double = QdbMetaCol {
            column_type: ColumnTypeTag::Double.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        // 1. OPTIONAL INT32 -> Float (unfiltered, filtered compact, filtered fill-nulls)
        {
            let opts: Vec<Option<i32>> = vec![
                Some(i32::MIN + 1),
                None,
                Some(-1),
                Some(0),
                Some(12_345),
                None,
                Some(i32::MAX),
            ];
            let defs: Vec<u32> = opts.iter().map(|v| u32::from(v.is_some())).collect();
            let non_null: Vec<i64> = opts.iter().filter_map(|&v| v.map(i64::from)).collect();
            let page = make_optional_v1_page(
                PrimitiveType {
                    field_info: FieldInfo {
                        name: "i32_opt".to_string(),
                        repetition: Repetition::Optional,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::Int32,
                },
                Encoding::DeltaBinaryPacked,
                &defs,
                &encode_delta_i64_raw(&non_null),
            );
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            decode_page(
                &page.as_page(),
                None,
                &mut bufs,
                col_float,
                0,
                opts.len(),
                None,
            )
            .unwrap();
            let got: Vec<f32> = bufs
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            for (i, (&g, &e)) in got.iter().zip(opts.iter()).enumerate() {
                match e {
                    None => assert!(g.is_nan(), "i32->f32 row {i}"),
                    Some(v) => assert_eq!(g.to_bits(), (v as f32).to_bits(), "i32->f32 row {i}"),
                }
            }

            let filter = [0i64, 1, 4, 6];
            let mut bufs_c = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<false>(
                &page.as_page(),
                None,
                &mut bufs_c,
                col_float,
                0,
                opts.len(),
                0,
                0,
                opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_c: Vec<f32> = bufs_c
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            for (slot, &r) in filter.iter().enumerate() {
                match opts[r as usize] {
                    None => assert!(got_c[slot].is_nan()),
                    Some(v) => assert_eq!(got_c[slot].to_bits(), (v as f32).to_bits()),
                }
            }

            let mut bufs_fn = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<true>(
                &page.as_page(),
                None,
                &mut bufs_fn,
                col_float,
                0,
                opts.len(),
                0,
                0,
                opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_fn: Vec<f32> = bufs_fn
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            for (row, &g) in got_fn.iter().enumerate() {
                if filter.contains(&(row as i64)) {
                    match opts[row] {
                        None => assert!(g.is_nan()),
                        Some(v) => assert_eq!(g.to_bits(), (v as f32).to_bits()),
                    }
                } else {
                    assert!(g.is_nan());
                }
            }
        }

        // 2. OPTIONAL INT64 -> Double and Float (unfiltered, filtered compact, filtered fill-nulls)
        {
            let opts: Vec<Option<i64>> = vec![
                Some(i64::MIN + 1),
                None,
                Some(-42),
                Some(0),
                Some(1_000_000_000_000),
                None,
                Some(i64::MAX),
            ];
            let defs: Vec<u32> = opts.iter().map(|v| u32::from(v.is_some())).collect();
            let non_null: Vec<i64> = opts.iter().filter_map(|&v| v).collect();
            let page = make_optional_v1_page(
                PrimitiveType {
                    field_info: FieldInfo {
                        name: "i64_opt".to_string(),
                        repetition: Repetition::Optional,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::Int64,
                },
                Encoding::DeltaBinaryPacked,
                &defs,
                &encode_delta_i64_raw(&non_null),
            );
            let filter = [0i64, 1, 4, 6];

            // INT64 -> Double
            let mut bufs_d = ColumnChunkBuffers::new(allocator.clone());
            decode_page(
                &page.as_page(),
                None,
                &mut bufs_d,
                col_double,
                0,
                opts.len(),
                None,
            )
            .unwrap();
            let got_d: Vec<f64> = bufs_d
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| f64::from_le_bytes(c))
                .collect();
            for (i, (&g, &e)) in got_d.iter().zip(opts.iter()).enumerate() {
                match e {
                    None => assert!(g.is_nan(), "i64->f64 row {i}"),
                    Some(v) => assert_eq!(g.to_bits(), (v as f64).to_bits(), "i64->f64 row {i}"),
                }
            }

            let mut bufs_dc = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<false>(
                &page.as_page(),
                None,
                &mut bufs_dc,
                col_double,
                0,
                opts.len(),
                0,
                0,
                opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_dc: Vec<f64> = bufs_dc
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| f64::from_le_bytes(c))
                .collect();
            for (slot, &r) in filter.iter().enumerate() {
                match opts[r as usize] {
                    None => assert!(got_dc[slot].is_nan()),
                    Some(v) => assert_eq!(got_dc[slot].to_bits(), (v as f64).to_bits()),
                }
            }

            let mut bufs_dfn = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<true>(
                &page.as_page(),
                None,
                &mut bufs_dfn,
                col_double,
                0,
                opts.len(),
                0,
                0,
                opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_dfn: Vec<f64> = bufs_dfn
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| f64::from_le_bytes(c))
                .collect();
            for (row, &g) in got_dfn.iter().enumerate() {
                if filter.contains(&(row as i64)) {
                    match opts[row] {
                        None => assert!(g.is_nan()),
                        Some(v) => assert_eq!(g.to_bits(), (v as f64).to_bits()),
                    }
                } else {
                    assert!(g.is_nan());
                }
            }

            // INT64 -> Float
            let mut bufs_f = ColumnChunkBuffers::new(allocator.clone());
            decode_page(
                &page.as_page(),
                None,
                &mut bufs_f,
                col_float,
                0,
                opts.len(),
                None,
            )
            .unwrap();
            let got_f: Vec<f32> = bufs_f
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            for (i, (&g, &e)) in got_f.iter().zip(opts.iter()).enumerate() {
                match e {
                    None => assert!(g.is_nan(), "i64->f32 row {i}"),
                    Some(v) => assert_eq!(g.to_bits(), (v as f32).to_bits(), "i64->f32 row {i}"),
                }
            }

            let mut bufs_fc = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<false>(
                &page.as_page(),
                None,
                &mut bufs_fc,
                col_float,
                0,
                opts.len(),
                0,
                0,
                opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_fc: Vec<f32> = bufs_fc
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            for (slot, &r) in filter.iter().enumerate() {
                match opts[r as usize] {
                    None => assert!(got_fc[slot].is_nan()),
                    Some(v) => assert_eq!(got_fc[slot].to_bits(), (v as f32).to_bits()),
                }
            }

            let mut bufs_ffn = ColumnChunkBuffers::new(allocator.clone());
            decode_page_filtered::<true>(
                &page.as_page(),
                None,
                &mut bufs_ffn,
                col_float,
                0,
                opts.len(),
                0,
                0,
                opts.len(),
                &filter,
                None,
            )
            .unwrap();
            let got_ffn: Vec<f32> = bufs_ffn
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            for (row, &g) in got_ffn.iter().enumerate() {
                if filter.contains(&(row as i64)) {
                    match opts[row] {
                        None => assert!(g.is_nan()),
                        Some(v) => assert_eq!(g.to_bits(), (v as f32).to_bits()),
                    }
                } else {
                    assert!(g.is_nan());
                }
            }
        }

        // 3. REQUIRED INT32/INT64 containing literal i32::MIN / i64::MIN decoded via direct arms
        {
            let req32 = [i32::MIN, i32::MIN + 1, 0, i32::MAX, i32::MIN];
            let req32_i64: Vec<i64> = req32.iter().map(|&v| i64::from(v)).collect();
            let page32 = make_required_v1_page(
                PrimitiveType {
                    field_info: FieldInfo {
                        name: "i32_req".to_string(),
                        repetition: Repetition::Required,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::Int32,
                },
                req32.len(),
                &encode_delta_i64_raw(&req32_i64),
            );
            let mut bufs32 = ColumnChunkBuffers::new(allocator.clone());
            decode_page(
                &page32.as_page(),
                None,
                &mut bufs32,
                col_float,
                0,
                req32.len(),
                None,
            )
            .unwrap();
            let got32: Vec<f32> = bufs32
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            for (i, &v) in req32.iter().enumerate() {
                assert_eq!(got32[i].to_bits(), (v as f32).to_bits());
            }

            let req64 = [i64::MIN, i64::MIN + 1, 0, i64::MAX, i64::MIN];
            let page64 = make_required_v1_page(
                PrimitiveType {
                    field_info: FieldInfo {
                        name: "i64_req".to_string(),
                        repetition: Repetition::Required,
                        id: None,
                    },
                    logical_type: None,
                    converted_type: None,
                    physical_type: PhysicalType::Int64,
                },
                req64.len(),
                &encode_delta_i64_raw(&req64),
            );
            let mut bufs64_d = ColumnChunkBuffers::new(allocator.clone());
            decode_page(
                &page64.as_page(),
                None,
                &mut bufs64_d,
                col_double,
                0,
                req64.len(),
                None,
            )
            .unwrap();
            let got64_d: Vec<f64> = bufs64_d
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| f64::from_le_bytes(c))
                .collect();
            let mut bufs64_f = ColumnChunkBuffers::new(allocator);
            decode_page(
                &page64.as_page(),
                None,
                &mut bufs64_f,
                col_float,
                0,
                req64.len(),
                None,
            )
            .unwrap();
            let got64_f: Vec<f32> = bufs64_f
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| f32::from_le_bytes(c))
                .collect();
            for (i, &v) in req64.iter().enumerate() {
                assert_eq!(got64_d[i].to_bits(), (v as f64).to_bits());
                assert_eq!(got64_f[i].to_bits(), (v as f32).to_bits());
            }
        }
    }
}
