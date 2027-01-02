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

//! Standalone column chunk decode functions that accept explicit metadata
//! parameters instead of reading from a `FileMetaData` struct. These are
//! the building blocks for the `_pm` decode path where metadata comes from
//! the `_pm` sidecar file rather than the parquet footer.

use std::cmp;
use std::collections::VecDeque;
use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use parquet2::compression::Compression;
use parquet2::encoding::Encoding;
use parquet2::metadata::Descriptor;
use parquet2::page::{DataPageHeader, DataPageHeaderExt};
use parquet2::read::{SlicePageReader, SlicedDataPage, SlicedDictPage, SlicedPage};
use parquet2::schema::types::{FieldInfo, PhysicalType, PrimitiveType};
use parquet2::schema::Repetition;
use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag};

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::parquet::error::{fmt_err, ParquetErrorExt, ParquetResult};
use crate::parquet::qdb_metadata::QdbMetaCol;
use crate::parquet_read::column_chunk::ColumnChunk;
use crate::parquet_read::column_sink::rows::{push_nulls, Varchar, VarcharSlice};
use crate::parquet_read::column_sink::var::fixup_varchar_slice_spill_pointers;
use crate::parquet_read::decode::{
    copy_page, decode_aux_only_page, decode_aux_only_page_filtered, decode_dict_codes_page,
    decode_dict_codes_page_filtered, decode_page_filtered_with_cache, decode_page_with_cache,
    decompress_sliced_data, decompress_sliced_data_aux_only, decompress_sliced_dict, make_room,
    page_row_count, sliced_data_requires_decompression, sliced_page_row_count, CachedDict,
    TopRowsSink,
};
use crate::parquet_read::decode_progress::{
    keep_page, ChunkState, ProgressParts, SharedPage, WantedRows, WindowDecode, WindowPages,
};
use crate::parquet_read::decoders::{
    build_varchar_slice_dict_aux, is_eligible_dict_len, next_dict_id, parse_var_dict_spans,
};
use crate::parquet_read::page::{split_buffer_v1, split_buffer_v2, DataPage, DictPage, StoredPage};
use crate::parquet_read::page_index::{FilePageIndex, ValidatedOffsetIndex};
use crate::parquet_read::row_groups::varchar_slices_point_into;
use crate::parquet_read::row_groups::{
    decompress_varchar_slice_data_with_copy, decompress_varchar_slice_dict_with_copy,
};
use crate::parquet_read::PageBufferPool;
use crate::parquet_read::{ColumnChunkBuffers, DecodeContext};
use crate::parquet_write::decimal::{DECIMAL128_NULL, DECIMAL16_NULL, DECIMAL256_NULL};

/// Per-chunk cached dictionary lookup table for non-windowed multi-page decodes so
/// `VarcharSlice` ASCII/aux tables and `VARCHAR`/`STRING`/`BINARY` dictionary spans
/// are built once per dictionary page rather than rebuilt on every data page.
enum LocalDictCache {
    Empty,
    VarcharSliceAux(Vec<[u64; 2]>),
    VarDict {
        spans: Vec<(u32, u32)>,
        avg_key_len: f32,
    },
}

impl LocalDictCache {
    fn clear(&mut self) {
        *self = Self::Empty;
    }

    fn get_or_build_for_page(
        &mut self,
        page: &DataPage,
        dict: Option<&DictPage>,
        col_info: QdbMetaCol,
    ) -> ParquetResult<Option<CachedDict<'_>>> {
        if !is_dict_encoding(page.encoding())
            || page.descriptor.primitive_type.physical_type != PhysicalType::ByteArray
        {
            return Ok(None);
        }
        let Some(dict_page) = dict else {
            return Ok(None);
        };
        match col_info.column_type.tag() {
            ColumnTypeTag::VarcharSlice => {
                if matches!(self, Self::Empty) {
                    let mut entries = Vec::new();
                    build_varchar_slice_dict_aux(
                        dict_page,
                        col_info.ascii.unwrap_or(false),
                        false,
                        crate::kernel::simd::Tier::detect(),
                        &mut entries,
                    )?;
                    *self = Self::VarcharSliceAux(entries);
                }
                match self {
                    Self::VarcharSliceAux(entries) => {
                        Ok(Some(CachedDict::VarcharSliceAux(entries)))
                    }
                    _ => Ok(None),
                }
            }
            ColumnTypeTag::Varchar | ColumnTypeTag::String | ColumnTypeTag::Binary => {
                if matches!(self, Self::Empty) {
                    let mut spans = Vec::new();
                    let avg_key_len = parse_var_dict_spans(dict_page, &mut spans)?;
                    *self = Self::VarDict { spans, avg_key_len };
                }
                match self {
                    Self::VarDict { spans, avg_key_len } => Ok(Some(CachedDict::VarDict {
                        spans,
                        avg_key_len: *avg_key_len,
                    })),
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        }
    }

    fn get_or_build_for_aux_only(
        &mut self,
        page: &DataPage,
        dict: Option<&DictPage>,
        col_info: QdbMetaCol,
    ) -> ParquetResult<Option<&[[u64; 2]]>> {
        if !is_dict_encoding(page.encoding())
            || page.descriptor.primitive_type.physical_type != PhysicalType::ByteArray
            || col_info.column_type.tag() != ColumnTypeTag::VarcharSlice
        {
            return Ok(None);
        }
        let Some(dict_page) = dict else {
            return Ok(None);
        };
        if matches!(self, Self::Empty) {
            let mut entries = Vec::new();
            build_varchar_slice_dict_aux(
                dict_page,
                col_info.ascii.unwrap_or(false),
                true,
                crate::kernel::simd::Tier::detect(),
                &mut entries,
            )?;
            *self = Self::VarcharSliceAux(entries);
        }
        match self {
            Self::VarcharSliceAux(entries) => Ok(Some(entries.as_slice())),
            _ => Ok(None),
        }
    }
}

/// A window points into a decompressed page of a query with a memory limit when this many such pages
/// fit the limit, and copies its rows out of the page otherwise: they may wait for their consumer
/// long after the last window of the page, and hold it as long. Half of the limit then has room for
/// a page of each of 16 columns that 16 drivers read.
const PAGES_OF_LIMIT: usize = 512;

/// Options configuring a column chunk decode (both contiguous range and row-filtered).
pub(crate) struct DecodeColumnOptions<'a> {
    pub(crate) row_lo: usize,
    pub(crate) row_hi: usize,
    pub(crate) column_name: &'a str,
    pub(crate) row_group_index: usize,
    /// When false, the existing buffer contents are kept and this chunk is appended
    /// after them. Used to decode a contiguous run of row groups into one buffer
    /// (see `parquet_meta_decode::decode_row_group_range`). The var-size sinks write
    /// absolute `data_vec` offsets, so appended chunks stay internally consistent.
    pub(crate) reset_bufs: bool,
    /// Whether the decode records the column-top rows of the chunk from its definition levels,
    /// see `row_groups::decode_records_top_rows`. An appended chunk adds to those of the chunks
    /// before it, at its own rows of the buffer.
    pub(crate) records_top_rows: bool,
    pub(crate) window: Option<WindowDecode<'a>>,
    pub(crate) offset_index: Option<&'a ValidatedOffsetIndex>,
    pub(crate) page_index: Option<&'a FilePageIndex>,
    pub(crate) col_index: usize,
    /// Permit zero-copy borrowing of uncompressed fixed-width `PLAIN` pages directly from
    /// `chunk.bytes`.
    pub(crate) allow_borrowed_data: bool,
    /// Permit zero-copy borrowing of uncompressed `VarcharSlice` data and dictionary pages
    /// directly from `chunk.bytes`. Always permitted when `chunk.bytes` is backed by
    /// `FileExtents` because `chunk.bytes.refer()` pins `ChunkStorage`.
    pub(crate) allow_borrowed_varchar: bool,
    /// Permit direct `LAYOUT_DICT` `i32` code emission for eligible `RLE_DICTIONARY` /
    /// `PLAIN_DICTIONARY` `VarcharSlice` columns.
    pub(crate) want_dict_codes: bool,
    /// Permit aux-only `VarcharSlice` decode (`[header_with_len_and_flags, 0]` aux entries,
    /// partial prefix decompression on `DELTA_LENGTH_BYTE_ARRAY`, zero retained page buffers).
    pub(crate) want_aux_only: bool,
    /// Defer `fixup_varchar_slice_spill_pointers` until the final row group of a
    /// multi-row-group range decode (`decode_row_group_range*`). Running fixup on an
    /// intermediate row group converts spill offsets into raw `data_vec` pointers that
    /// would dangle if a subsequent row group appends to `data_vec` and reallocates it.
    pub(crate) defer_varchar_slice_fixup: bool,
    /// Whether `decode_column_chunk_with_options` returns the full chunk row count instead of
    /// the rows decoded in `[row_lo, row_hi)`. Callers that only need the decoded window count
    /// set this to `false`, which also stops reading trailing pages past `row_hi` for repeated
    /// (`max_rep_level > 0`) columns.
    pub(crate) is_returning_chunk_rows: bool,
}

/// Decode a single i64 timestamp value from a column chunk. Both the `_pm`
/// read path (`decode_single_ts_from_pm`) and the Mig941 backfill path
/// (`decode_single_ts_value_from_parquet`) call this after resolving their
/// own descriptors and byte ranges.
///
/// # Safety
/// `allocator` must point to a valid `QdbAllocator` that outlives this call.
#[allow(clippy::too_many_arguments, clippy::not_unsafe_ptr_arg_deref)]
pub fn decode_single_timestamp_value(
    allocator: *const QdbAllocator,
    file_data: &[u8],
    col_start: usize,
    col_len: usize,
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    column_name: &str,
    row_group_index: usize,
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<i64> {
    let col_info = QdbMetaCol {
        column_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
        column_top: 0,
        format: None,
        ascii: None,
        id: None,
    };
    let mut ctx = DecodeContext::new(file_data.as_ptr(), file_data.len() as u64);
    // Safety: caller guarantees `allocator` points to a valid QdbAllocator
    // for the duration of this call.
    let alloc = unsafe { &*allocator }.clone();
    let mut bufs = ColumnChunkBuffers::new(alloc);
    // A stale or corrupt `_pm`/footer can record a byte range past the parquet
    // mmap; surface it as Err rather than slice-panic out of the JNI boundary.
    let col_data = col_start
        .checked_add(col_len)
        .and_then(|col_end| file_data.get(col_start..col_end))
        .ok_or_else(|| {
            fmt_err!(
                InvalidType,
                "column chunk range {}..{} exceeds file data length {}",
                col_start,
                col_start.saturating_add(col_len),
                file_data.len()
            )
        })?;
    decode_column_chunk_with_params(
        &mut ctx,
        &mut bufs,
        ColumnChunk {
            bytes: col_data.into(),
            compression,
            descriptor,
            num_values,
        },
        col_info,
        row_lo,
        row_hi,
        column_name,
        row_group_index,
        true,
        false,
        None,
    )?;
    if bufs.data_vec.len() < 8 {
        return Err(fmt_err!(
            InvalidType,
            "decoded timestamp buffer too small: {}",
            bufs.data_vec.len()
        ));
    }
    Ok(i64::from_le_bytes(bufs.data_vec[..8].try_into().unwrap()))
}

/// Builds a [`Descriptor`] from `_pm` column descriptor fields.
///
/// `logical_type` and `converted_type` are set to `None` — the decode
/// dispatch (Phase 1C) no longer depends on them. `field_info.name` is left
/// empty for the same reason: the decode path never reads it (error context
/// carries the column name separately), and a non-empty name would be cloned
/// into every `SlicedDataPage` the page reader yields.
pub fn reconstruct_descriptor(
    physical_type_u8: u8,
    fixed_byte_len: i32,
    max_rep_level: u8,
    max_def_level: u8,
    repetition: Repetition,
) -> Descriptor {
    let physical_type = match physical_type_u8 {
        0 => PhysicalType::Boolean,
        1 => PhysicalType::Int32,
        2 => PhysicalType::Int64,
        3 => PhysicalType::Int96,
        4 => PhysicalType::Float,
        5 => PhysicalType::Double,
        6 => PhysicalType::ByteArray,
        7 => PhysicalType::FixedLenByteArray(fixed_byte_len.max(0) as usize),
        _ => PhysicalType::Int64, // fallback; will fail at decode dispatch
    };
    Descriptor {
        primitive_type: PrimitiveType {
            field_info: FieldInfo { name: String::new(), repetition, id: None },
            logical_type: None,
            converted_type: None,
            physical_type,
        },
        max_def_level: max_def_level as i16,
        max_rep_level: max_rep_level as i16,
    }
}

/// Decode a column chunk given explicit metadata parameters.
///
/// This is the core decode loop extracted from `ParquetDecoder::decode_column_chunk()`.
/// It iterates the pages of the chunk, all of which have to be there.
///
/// With a `window`, the decode is a window of the chunk that a row group decoded in windows
/// reads through its progress, see [`decode_window`]: each page of the row group decompresses
/// once whatever the number of windows, and those with rows of the window alone have to be there.
#[allow(clippy::too_many_arguments)]
pub fn decode_column_chunk_with_params(
    ctx: &mut DecodeContext,
    bufs: &mut ColumnChunkBuffers,
    chunk: ColumnChunk<'_>,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
    column_name: &str,
    row_group_index: usize,
    reset_bufs: bool,
    records_top_rows: bool,
    window: Option<WindowDecode<'_>>,
) -> ParquetResult<usize> {
    decode_column_chunk_with_options(
        ctx,
        bufs,
        chunk,
        col_info,
        DecodeColumnOptions {
            row_lo,
            row_hi,
            column_name,
            row_group_index,
            reset_bufs,
            records_top_rows,
            window,
            offset_index: None,
            page_index: None,
            col_index: 0,
            allow_borrowed_data: false,
            allow_borrowed_varchar: false,
            want_dict_codes: false,
            want_aux_only: false,
            defer_varchar_slice_fixup: false,
            is_returning_chunk_rows: false,
        },
    )
}

/// Returns the fixed byte width when `(physical_type, tag)` has an exact binary-identical
/// little-endian layout between Parquet `PLAIN` encoding and QuestDB's native column buffer.
const fn plain_zero_copy_width(physical_type: PhysicalType, tag: ColumnTypeTag) -> Option<usize> {
    match (physical_type, tag) {
        (
            PhysicalType::Int32,
            ColumnTypeTag::Int
            | ColumnTypeTag::IPv4
            | ColumnTypeTag::GeoInt
            | ColumnTypeTag::Decimal32,
        )
        | (PhysicalType::Float, ColumnTypeTag::Float) => Some(4),
        (
            PhysicalType::Int64,
            ColumnTypeTag::Long
            | ColumnTypeTag::Timestamp
            | ColumnTypeTag::Date
            | ColumnTypeTag::GeoLong
            | ColumnTypeTag::Decimal64,
        )
        | (PhysicalType::Double, ColumnTypeTag::Double) => Some(8),
        (PhysicalType::FixedLenByteArray(16), ColumnTypeTag::Long128) => Some(16),
        (PhysicalType::FixedLenByteArray(32), ColumnTypeTag::Long256) => Some(32),
        _ => None,
    }
}

/// Returns true iff `def_levels` (a `bit_width == 1` Parquet hybrid-RLE stream without the
/// 4-byte V1 length prefix) consists of a single RLE run of value `1` whose length covers at
/// least `min_len` values. Any malformed, truncated, overflowing, multi-run, bit-packed, or
/// zero-valued stream returns `false`.
pub(crate) fn is_single_rle_all_ones(def_levels: &[u8], min_len: usize) -> bool {
    if def_levels.len() < 2 {
        return false;
    }
    let mut header: u64 = 0;
    let mut shift: u32 = 0;
    let mut pos = 0usize;
    loop {
        let Some(&b) = def_levels.get(pos) else {
            return false;
        };
        pos += 1;
        if shift >= 64 || (shift == 63 && (b & 0x7f) > 1) {
            return false;
        }
        header |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    // Bit 0 == 0 selects an RLE run; bit 0 == 1 is bit-packed.
    if header & 1 != 0 {
        return false;
    }
    let Ok(run_len) = usize::try_from(header >> 1) else {
        return false;
    };
    pos + 1 == def_levels.len() && def_levels[pos] == 1 && run_len >= min_len
}

/// Attempts to satisfy `[row_lo, row_hi)` by borrowing an uncompressed fixed-width `PLAIN`
/// page slice directly from `chunk.bytes` with zero allocation and zero copy, see
/// [`plain_fixed_rows`]. The slice has to lie in `chunk.bytes` where the bytes are read already.
#[allow(clippy::too_many_arguments)]
fn try_borrow_plain_fixed_page(
    chunk: &ColumnChunk<'_>,
    stored: &StoredPage<'_>,
    col_info: QdbMetaCol,
    page_row_lo: usize,
    page_row_count: usize,
    row_lo: usize,
    row_hi: usize,
    bufs: &mut ColumnChunkBuffers,
    allow_unaligned: bool,
) -> bool {
    if stored.compression != Compression::Uncompressed
        || stored.uncompressed_size != stored.page.buffer.len()
    {
        return false;
    }
    let page_rows = page_row_lo..page_row_lo.saturating_add(page_row_count);
    let Some(values) = plain_fixed_rows(
        &stored.page,
        col_info,
        page_rows,
        row_lo..row_hi,
        allow_unaligned,
    ) else {
        return false;
    };
    let Some(start) = (values.as_ptr() as usize).checked_sub(chunk.bytes.address()) else {
        return false;
    };
    let Some(end) = start.checked_add(values.len()) else {
        return false;
    };
    if end > chunk.bytes.len() || !chunk.bytes.is_ready(start..end) {
        return false;
    }
    // the caller's BufferOwner pins `chunk.bytes`
    bufs.install_borrowed_data(values, true);
    chunk.bytes.refer();
    true
}

/// The values of the rows `rows` in `page`, which holds the rows `page_rows` decompressed, when they
/// are the bytes that a decode would write.
///
/// Enforces all runtime eligibility checks without relying on `assert`: exact binary-identical
/// fixed-width type, `PLAIN` encoding, `max_rep_level == 0`, zero nulls in the page, single-page
/// coverage of the non-empty requested range, and `width.min(8)` natural alignment unless
/// `allow_unaligned` is explicitly enabled by an alignment-safe BATCH scan caller.
fn plain_fixed_rows<'a>(
    page: &DataPage<'a>,
    col_info: QdbMetaCol,
    page_rows: Range<usize>,
    rows: Range<usize>,
    allow_unaligned: bool,
) -> Option<&'a [u8]> {
    let width = plain_zero_copy_width(
        page.descriptor.primitive_type.physical_type,
        col_info.column_type.tag(),
    )?;
    if page.encoding() != Encoding::Plain
        || page.descriptor.max_rep_level != 0
        || rows.is_empty()
        || rows.start < page_rows.start
        || rows.end > page_rows.end
    {
        return None;
    }
    let row_count = page_rows.len();
    let values = match &page.header {
        DataPageHeader::V1(header) => {
            if usize::try_from(header.num_values) != Ok(row_count) {
                return None;
            }
            match page.descriptor.max_def_level {
                0 => page.buffer,
                1 if header.definition_level_encoding() == Encoding::Rle => {
                    let (_, def_levels, values) = split_buffer_v1(page.buffer, false, true).ok()?;
                    if !is_single_rle_all_ones(def_levels, row_count) {
                        return None;
                    }
                    values
                }
                _ => return None,
            }
        }
        DataPageHeader::V2(header) => {
            let def_len = usize::try_from(header.definition_levels_byte_length).ok()?;
            if page.descriptor.max_def_level < 0
                || header.num_nulls != 0
                || header.repetition_levels_byte_length != 0
                || usize::try_from(header.num_values) != Ok(row_count)
                || usize::try_from(header.num_rows) != Ok(row_count)
            {
                return None;
            }
            split_buffer_v2(page.buffer, 0, def_len).ok()?.2
        }
    };
    let values = values.get(..row_count.checked_mul(width)?)?;
    let first = rows.start - page_rows.start;
    let slice = &values[first * width..(first + rows.len()) * width];
    if !allow_unaligned && !(slice.as_ptr() as usize).is_multiple_of(width.min(8)) {
        return None;
    }
    Some(slice)
}

#[inline]
fn is_dict_encoding(encoding: Encoding) -> bool {
    matches!(
        encoding,
        Encoding::RleDictionary | Encoding::PlainDictionary
    )
}

#[inline]
fn can_attempt_dict_codes(
    want_dict_codes: bool,
    reset_bufs: bool,
    records_top_rows: bool,
    col_info: QdbMetaCol,
    chunk: &ColumnChunk<'_>,
) -> bool {
    want_dict_codes
        && reset_bufs
        && !records_top_rows
        && col_info.column_type.tag() == ColumnTypeTag::VarcharSlice
        && col_info.column_top == 0
        && chunk.descriptor.primitive_type.physical_type == PhysicalType::ByteArray
        && chunk.descriptor.max_rep_level == 0
        && chunk.descriptor.max_def_level >= 0
}

#[inline]
fn can_attempt_aux_only(
    want_aux_only: bool,
    reset_bufs: bool,
    records_top_rows: bool,
    col_info: QdbMetaCol,
    chunk: &ColumnChunk<'_>,
) -> bool {
    want_aux_only
        && reset_bufs
        && !records_top_rows
        && col_info.column_type.tag() == ColumnTypeTag::VarcharSlice
        && chunk.descriptor.primitive_type.physical_type == PhysicalType::ByteArray
        && chunk.descriptor.max_rep_level == 0
        && chunk.descriptor.max_def_level >= 0
}

/// Makes room for `planned_rows` more rows in the buffer that takes a fixed size for each: the
/// values, the dictionary codes, or the auxiliary entries of values that vary in size. The pages of
/// a decode then find the room they reserve, instead of growing the buffer one after the other.
pub(crate) fn pre_reserve_output_buffers(
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    planned_rows: usize,
    is_dict_codes: bool,
) -> ParquetResult<()> {
    if planned_rows == 0 {
        return Ok(());
    }
    let tag = col_info.column_type.tag();
    if is_dict_codes {
        return make_room(&mut bufs.data_vec, planned_rows, size_of::<i32>());
    }
    if let Some(width) = tag.fixed_size() {
        return make_room(&mut bufs.data_vec, planned_rows, width);
    }
    match tag {
        ColumnTypeTag::VarcharSlice | ColumnTypeTag::Varchar | ColumnTypeTag::Array => {
            make_room(&mut bufs.aux_vec, planned_rows, 2 * size_of::<u64>())
        }
        ColumnTypeTag::String | ColumnTypeTag::Binary => {
            let first_offset = usize::from(bufs.aux_vec.is_empty());
            let entries = planned_rows.saturating_add(first_offset);
            make_room(&mut bufs.aux_vec, entries, size_of::<u64>())
        }
        _ => Ok(()),
    }
}

/// The bytes in a page of a VARCHAR value that lies in the entry of its row: 9, and 4 of its length.
const SHORT_VARCHAR_BYTES: usize = 13;

/// The most bytes of values a page counts for in `reserve_page_values`, for each byte it takes in
/// the file. The size a header claims is no reason to allocate it for the pages to come.
const MAX_RESERVED_RATIO: usize = 64;

/// The bytes that the values of a page of `size` bytes, `stored` of them in the file, take in the
/// `data_vec` of a decode to `tag`, as far as its header tells: 0 when they are of a fixed size,
/// when the page `is_dictionary` indexes, and when the entries of the rows point into the page, as
/// `is_referenced` says.
pub(crate) fn page_value_bytes(
    tag: ColumnTypeTag,
    is_dictionary: bool,
    is_referenced: bool,
    size: usize,
    stored: usize,
) -> usize {
    match tag {
        ColumnTypeTag::VarcharSlice
        | ColumnTypeTag::Varchar
        | ColumnTypeTag::String
        | ColumnTypeTag::Binary
        | ColumnTypeTag::Array
            if !is_dictionary && !is_referenced =>
        {
            size.min(stored.saturating_mul(MAX_RESERVED_RATIO))
        }
        _ => 0,
    }
}

/// Scales `page_bytes` proportionally to `kept_rows / page_rows` so filtered or partial page
/// decodes do not over-reserve `data_vec` (especially `2x` for `STRING`).
#[inline]
pub(crate) fn scaled_page_bytes(page_bytes: usize, kept_rows: usize, page_rows: usize) -> usize {
    if kept_rows == 0 || page_bytes == 0 {
        return 0;
    }
    if page_rows == 0 || kept_rows >= page_rows {
        return page_bytes;
    }
    ((page_bytes as u128 * kept_rows as u128).div_ceil(page_rows as u128)) as usize
}

/// Makes room in `data_vec` for the values of `rows` rows of several pages, `page_bytes` in all, see
/// `page_value_bytes`. It is no error when there is no memory for them: the pages then grow the
/// buffer one after the other, as far as their values need.
pub(crate) fn reserve_page_values(
    bufs: &mut ColumnChunkBuffers,
    tag: ColumnTypeTag,
    rows: usize,
    page_bytes: usize,
) {
    if page_bytes == 0 {
        return;
    }
    let bytes = match tag {
        // values that take no more than this, with their length, lie in the entries of the rows
        ColumnTypeTag::Varchar if page_bytes <= rows.saturating_mul(SHORT_VARCHAR_BYTES) => 0,
        // two bytes for a character of one, and the length
        ColumnTypeTag::String => page_bytes
            .saturating_mul(2)
            .saturating_add(rows.saturating_mul(size_of::<i32>())),
        // the length, or the shape
        ColumnTypeTag::Binary | ColumnTypeTag::Array => {
            page_bytes.saturating_add(rows.saturating_mul(size_of::<i64>()))
        }
        _ => page_bytes,
    };
    if make_room(&mut bufs.data_vec, bytes, 1).is_err() {
        let _ = take_last_alloc_error();
    }
}

/// How many of the rows `[row_lo, row_hi)` the rows `held` of some neighbouring pages are.
fn rows_inside(held: Range<usize>, row_lo: usize, row_hi: usize) -> usize {
    held.end.min(row_hi).saturating_sub(held.start.max(row_lo))
}

/// The next page of a chunk: the first of those whose headers were read `ahead`, if any.
fn next_page<'a>(
    ahead: &mut VecDeque<SlicedPage<'a>>,
    page_reader: &mut SlicePageReader<'a>,
) -> ParquetResult<Option<SlicedPage<'a>>> {
    match ahead.pop_front() {
        Some(page) => Ok(Some(page)),
        None => Ok(page_reader.next().transpose()?),
    }
}

/// Makes room for the rows `[row_lo, row_hi)` before the decode of `page`, the first page of `chunk`
/// that holds some of them but not all, whose rows start at `page_row`. Where the values take room of
/// their own, or the chunk does not tell its rows, the headers of the pages up to row `row_hi` tell
/// how much; those that are not `ahead` are read, and stay there for the decode.
#[allow(clippy::too_many_arguments)]
fn make_room_for_pages<'a>(
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    chunk: &ColumnChunk<'_>,
    page: &SlicedDataPage<'a>,
    page_row: usize,
    ahead: &mut VecDeque<SlicedPage<'a>>,
    page_reader: &mut SlicePageReader<'a>,
    row_lo: usize,
    row_hi: usize,
    use_dict_codes: bool,
) -> ParquetResult<()> {
    let tag = col_info.column_type.tag();
    if chunk.descriptor.max_rep_level == 0 && sliced_value_bytes(tag, page) == 0 {
        let chunk_rows = usize::try_from(chunk.num_values).unwrap_or(0);
        let rows = rows_inside(page_row..chunk_rows, row_lo, row_hi);
        return pre_reserve_output_buffers(bufs, col_info, rows, use_dict_codes);
    }
    let mut end = page_row;
    let mut value_bytes = 0usize;
    let mut count = |page: &SlicedDataPage| match sliced_page_row_count(page, col_info.column_type)
    {
        Some(rows) => {
            let page_start = end;
            end = checked_row_end(end, rows)?;
            let kept = rows_inside(page_start..end, row_lo, row_hi);
            value_bytes = value_bytes.saturating_add(scaled_page_bytes(
                sliced_value_bytes(tag, page),
                kept,
                rows,
            ));
            ParquetResult::Ok(end)
        }
        // the page itself has to tell its rows: the pages from it on make room for their own
        None => Ok(row_hi),
    };
    let mut is_done = count(page)? >= row_hi;
    let mut at = 0;
    while !is_done {
        if at == ahead.len() {
            match page_reader.next() {
                Some(page) => ahead.push_back(page?),
                None => break,
            }
        }
        if let SlicedPage::Data(page) = &ahead[at] {
            is_done = count(page)? >= row_hi;
        }
        at += 1;
    }
    let rows = rows_inside(page_row..end, row_lo, row_hi);
    pre_reserve_output_buffers(bufs, col_info, rows, use_dict_codes)?;
    reserve_page_values(bufs, tag, rows, value_bytes);
    Ok(())
}

/// Makes room for the `rows` rows that a decode takes from `pages`, scaling each page's value
/// bytes by its kept share (`kept_rows / page_rows`).
fn make_room_for_sliced<'p, 'a: 'p>(
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    rows: usize,
    pages: impl Iterator<Item = (&'p SlicedDataPage<'a>, usize, usize)>,
    use_dict_codes: bool,
) -> ParquetResult<()> {
    let tag = col_info.column_type.tag();
    let value_bytes = pages.fold(0usize, |bytes, (page, kept_rows, page_rows)| {
        bytes.saturating_add(scaled_page_bytes(
            sliced_value_bytes(tag, page),
            kept_rows,
            page_rows,
        ))
    });
    pre_reserve_output_buffers(bufs, col_info, rows, use_dict_codes)?;
    reserve_page_values(bufs, tag, rows, value_bytes);
    Ok(())
}

/// The bytes that the values of `page` take in `data_vec`, see `page_value_bytes`.
fn sliced_value_bytes(tag: ColumnTypeTag, page: &SlicedDataPage) -> usize {
    page_value_bytes(
        tag,
        is_dict_encoding(page.encoding()),
        tag == ColumnTypeTag::VarcharSlice && varchar_slices_point_into(page),
        page.uncompressed_size,
        page.buffer.len(),
    )
}

/// Single-pass header pre-check for contiguous range decode: pulls pages from `page_reader` into
/// `ahead` up to `row_hi` (stopping early if ineligible) so callers never parse Thrift page
/// headers twice. Returns whether `chunk` has a single eligible dictionary page
/// and every data page overlapping `[row_lo, row_hi)` uses `RLE_DICTIONARY` / `PLAIN_DICTIONARY`.
fn prefetch_for_dict_codes_range<'a>(
    page_reader: &mut SlicePageReader<'a>,
    ahead: &mut VecDeque<SlicedPage<'a>>,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<bool> {
    if row_lo >= row_hi {
        return Ok(false);
    }
    let mut has_dict = false;
    let mut has_rows = false;
    let mut page_row = 0usize;
    for maybe_page in page_reader {
        let page = maybe_page?;
        match &page {
            SlicedPage::Dict(dict_page) => {
                let ok = !has_dict && is_eligible_dict_len(dict_page.num_values);
                ahead.push_back(page);
                if !ok {
                    return Ok(false);
                }
                has_dict = true;
            }
            SlicedPage::Data(data_page) => {
                let Some(page_row_count) = sliced_page_row_count(data_page, col_info.column_type)
                else {
                    ahead.push_back(page);
                    return Ok(false);
                };
                let page_end = checked_row_end(page_row, page_row_count)?;
                let overlaps = row_lo < page_end && row_hi > page_row;
                let ok = !overlaps || (has_dict && is_dict_encoding(data_page.encoding()));
                ahead.push_back(page);
                if !ok {
                    return Ok(false);
                }
                has_rows |= overlaps;
                page_row = page_end;
                if page_row >= row_hi {
                    break;
                }
            }
        }
    }
    Ok(has_rows)
}

/// Single-pass header pre-check for filtered decode: pulls pages from `page_reader` into
/// `ahead` up to `row_hi` / filter exhaustion (stopping early if ineligible) so callers
/// never parse Thrift page headers twice. Returns whether the chunk is eligible.
fn prefetch_for_dict_codes_filtered<'a, const FILL_NULLS: bool>(
    page_reader: &mut SlicePageReader<'a>,
    ahead: &mut VecDeque<SlicedPage<'a>>,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
) -> ParquetResult<bool> {
    if row_lo >= row_hi || (!FILL_NULLS && rows_filter.is_empty()) {
        return Ok(false);
    }
    let mut has_dict = false;
    let mut has_rows = false;
    let mut page_row = 0usize;
    let mut filter_idx = 0usize;
    let filter_count = rows_filter.len();
    for maybe_page in page_reader {
        let page = maybe_page?;
        match &page {
            SlicedPage::Dict(dict_page) => {
                let ok = !has_dict && is_eligible_dict_len(dict_page.num_values);
                ahead.push_back(page);
                if !ok {
                    return Ok(false);
                }
                has_dict = true;
            }
            SlicedPage::Data(data_page) => {
                let Some(page_row_count) = sliced_page_row_count(data_page, col_info.column_type)
                else {
                    ahead.push_back(page);
                    return Ok(false);
                };
                let page_end = checked_row_end(page_row, page_row_count)?;
                if page_end <= row_lo {
                    ahead.push_back(page);
                    page_row = page_end;
                    continue;
                }
                if page_row >= row_hi {
                    ahead.push_back(page);
                    break;
                }
                let page_row_hi = page_end.min(row_hi);
                let page_filter_start = filter_idx;
                while filter_idx < filter_count
                    && (rows_filter[filter_idx] as usize).saturating_add(row_lo) < page_row_hi
                {
                    filter_idx += 1;
                }
                let touched = FILL_NULLS || page_filter_start < filter_idx;
                let ok = !touched || (has_dict && is_dict_encoding(data_page.encoding()));
                ahead.push_back(page);
                if !ok {
                    return Ok(false);
                }
                has_rows |= touched;
                page_row = page_end;
                if page_row >= row_hi || (!FILL_NULLS && filter_idx >= filter_count) {
                    break;
                }
            }
        }
    }
    Ok(has_rows)
}

/// Core contiguous-range column chunk decoder configured by [`DecodeColumnOptions`].
pub(crate) fn decode_column_chunk_with_options(
    ctx: &mut DecodeContext,
    bufs: &mut ColumnChunkBuffers,
    chunk: ColumnChunk<'_>,
    col_info: QdbMetaCol,
    opts: DecodeColumnOptions<'_>,
) -> ParquetResult<usize> {
    let DecodeColumnOptions {
        row_lo,
        row_hi,
        column_name,
        row_group_index,
        reset_bufs,
        records_top_rows,
        window,
        offset_index,
        page_index,
        col_index,
        allow_borrowed_data,
        allow_borrowed_varchar,
        want_dict_codes,
        want_aux_only,
        defer_varchar_slice_fixup,
        is_returning_chunk_rows,
    } = opts;
    if !reset_bufs && (bufs.borrowed_data || bufs.dict_id != 0 || bufs.is_aux_only != 0) {
        return Err(fmt_err!(
            InvalidLayout,
            "cannot append decoded rows into borrowed, dict-encoded, or aux-only column buffer"
        ));
    }
    let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
    let allow_aux_only = can_attempt_aux_only(
        want_aux_only,
        reset_bufs,
        records_top_rows,
        col_info,
        &chunk,
    );
    let allow_borrowed = allow_borrowed_data && reset_bufs && !records_top_rows && !allow_aux_only;
    let allow_unaligned = allow_borrowed && ctx.allow_unaligned_borrowed_data;
    let allow_borrowed_varchar = allow_borrowed_varchar || chunk.bytes.is_extents();
    let allow_dict_codes = !allow_aux_only
        && can_attempt_dict_codes(
            want_dict_codes,
            reset_bufs,
            records_top_rows,
            col_info,
            &chunk,
        );

    let DecodeContext {
        decompress_buffer,
        dict_decompress_buffer,
        varchar_slice_buf_pool,
        varchar_slice_page_bufs_scratch: varchar_slice_page_bufs,
        varchar_slice_dict_bufs_scratch: varchar_slice_dict_bufs,
        zstd_dctx,
        ..
    } = ctx;

    if reset_bufs {
        bufs.reset_for_decode(varchar_slice_buf_pool);
    }
    if window.is_none() && row_lo >= row_hi {
        bufs.refresh_ptrs()?;
        return Ok(0);
    }
    let mut top_rows = records_top_rows.then(|| bufs.take_top_rows());

    varchar_slice_page_bufs.clear();
    varchar_slice_dict_bufs.clear();

    let row_count = match window {
        Some(window) => decode_window(
            &chunk,
            window,
            WindowRows::Range,
            row_lo,
            row_hi,
            col_info,
            column_name,
            row_group_index,
            bufs,
            &mut top_rows,
            decompress_buffer,
            zstd_dctx,
            offset_index,
            page_index,
            col_index,
            allow_borrowed,
            allow_unaligned,
            allow_borrowed_varchar,
            allow_dict_codes,
            allow_aux_only,
            false,
        )?,
        None => {
            chunk.bytes.whole()?;
            // O(1) direct seek via validated OffsetIndex when decoding a sub-range of a multi-page
            // chunk: jumps straight to `page.offset` without scanning headers of skipped pages.
            let mut direct_attempted = false;
            let direct_result = if reset_bufs {
                if let Some(oi) = offset_index.filter(|oi| {
                    (chunk.descriptor.max_rep_level > 0
                        || oi.rg_row_count as i64 == chunk.num_values)
                        && oi
                            .pages
                            .last()
                            .is_some_and(|p| p.byte_range().end <= chunk.bytes.len())
                }) {
                    let from = oi.pages.partition_point(|p| p.row_end() <= row_lo);
                    let to =
                        oi.pages[from..].partition_point(|p| p.first_row_index < row_hi) + from;
                    if from > 0 || to < oi.pages.len() {
                        direct_attempted = true;
                        try_direct_seek_range(
                            &chunk,
                            oi,
                            from..to,
                            row_lo,
                            row_hi,
                            col_info,
                            is_varchar_slice,
                            column_name,
                            row_group_index,
                            bufs,
                            &mut top_rows,
                            decompress_buffer,
                            dict_decompress_buffer,
                            varchar_slice_page_bufs,
                            varchar_slice_dict_bufs,
                            varchar_slice_buf_pool,
                            zstd_dctx,
                            allow_borrowed,
                            allow_unaligned,
                            allow_borrowed_varchar,
                            allow_dict_codes,
                            allow_aux_only,
                        )?
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            };

            if let Some(rc) = direct_result {
                rc
            } else {
                if direct_attempted {
                    if let Some(pi) = page_index {
                        pi.mark_offset_index_absent(row_group_index, col_index);
                    }
                }
                if reset_bufs
                    && (bufs.borrowed_data
                        || bufs.borrowed_dict_bytes
                        || bufs.borrowed_varchar_bytes
                        || bufs.dict_id != 0
                        || !bufs.data_vec.is_empty()
                        || !bufs.aux_vec.is_empty()
                        || !varchar_slice_page_bufs.is_empty()
                        || !varchar_slice_dict_bufs.is_empty()
                        || top_rows.as_ref().is_some_and(|tr| !tr.is_empty()))
                {
                    bufs.reset_for_decode(varchar_slice_buf_pool);
                    if let Some(tr) = top_rows.as_mut() {
                        tr.clear();
                    }
                    varchar_slice_page_bufs.clear();
                    varchar_slice_dict_bufs.clear();
                }
                let mut page_reader = chunk.pages(0, 0)?;
                let mut ahead = VecDeque::new();
                let use_dict_codes = allow_dict_codes
                    && prefetch_for_dict_codes_range(
                        &mut page_reader,
                        &mut ahead,
                        col_info,
                        row_lo,
                        row_hi,
                    )?;
                let mut has_room = false;
                let mut dict = None;
                let mut local_dict_cache = LocalDictCache::Empty;
                let mut dict_len = 0u32;
                let mut row_count = 0usize;
                // Skip preceding data pages without parsing their full headers.
                if ahead.is_empty() && row_lo > 0 {
                    row_count += page_reader.skip_data_pages(row_lo)?;
                }
                while let Some(page) = next_page(&mut ahead, &mut page_reader)? {
                    match page {
                        SlicedPage::Dict(dict_page) => {
                            local_dict_cache.clear();
                            // the headers read ahead showed one dictionary
                            debug_assert!(!use_dict_codes || bufs.dict_id == 0);
                            if allow_aux_only {
                                let decoded_dict = decompress_sliced_dict(
                                    dict_page,
                                    dict_decompress_buffer,
                                    zstd_dctx,
                                )?;
                                dict = Some(decoded_dict);
                            } else {
                                let is_uncompressed = dict_page.compression
                                    == parquet2::compression::Compression::Uncompressed;
                                let copy_uncompressed_dict =
                                    is_varchar_slice && !allow_borrowed_varchar;
                                if is_varchar_slice && is_uncompressed && !copy_uncompressed_dict {
                                    chunk.bytes.refer();
                                    if !use_dict_codes {
                                        bufs.borrowed_varchar_bytes = true;
                                    }
                                }
                                let decoded_dict = if is_varchar_slice {
                                    decompress_varchar_slice_dict_with_copy(
                                        dict_page,
                                        copy_uncompressed_dict,
                                        varchar_slice_dict_bufs,
                                        varchar_slice_buf_pool,
                                        bufs,
                                        zstd_dctx,
                                    )?
                                } else {
                                    decompress_sliced_dict(
                                        dict_page,
                                        dict_decompress_buffer,
                                        zstd_dctx,
                                    )?
                                };
                                if use_dict_codes {
                                    let allocator = bufs.data_vec.allocator().clone();
                                    let (dict_aux_page, parsed_len) = SharedPage::new_dict_aux(
                                        &decoded_dict,
                                        col_info.ascii.unwrap_or(false),
                                        &allocator,
                                    )?;
                                    if is_uncompressed && !copy_uncompressed_dict {
                                        bufs.borrowed_dict_bytes = true;
                                    }
                                    bufs.install_dict_aux(next_dict_id(), dict_aux_page, true);
                                    dict_len = parsed_len;
                                }
                                dict = Some(decoded_dict);
                            }
                            if ahead.is_empty() && row_lo > row_count {
                                row_count += page_reader.skip_data_pages(row_lo - row_count)?;
                            }
                        }
                        SlicedPage::Data(page) => {
                            let page_row = row_count;
                            let page_row_count = match sliced_page_row_count(
                                &page,
                                col_info.column_type,
                            ) {
                                Some(page_row_count) => {
                                    let page_end = checked_row_end(page_row, page_row_count)?;
                                    if row_lo < page_end && row_hi > page_row {
                                        let is_borrowed = allow_borrowed
                                            && !use_dict_codes
                                            && !bufs.borrowed_data
                                            && bufs.data_vec.is_empty()
                                            && try_borrow_plain_fixed_page(
                                                &chunk,
                                                &(&page).into(),
                                                col_info,
                                                page_row,
                                                page_row_count,
                                                row_lo,
                                                row_hi,
                                                bufs,
                                                allow_unaligned,
                                            );
                                        // a page that holds all rows makes room for them itself
                                        if !has_room && page_end < row_hi {
                                            has_room = true;
                                            let reserve_res = if allow_aux_only {
                                                let chunk_rows =
                                                    usize::try_from(chunk.num_values).unwrap_or(0);
                                                let rows = rows_inside(
                                                    page_row..chunk_rows,
                                                    row_lo,
                                                    row_hi,
                                                );
                                                pre_reserve_output_buffers(
                                                    bufs, col_info, rows, false,
                                                )
                                            } else {
                                                make_room_for_pages(
                                                    bufs,
                                                    col_info,
                                                    &chunk,
                                                    &page,
                                                    page_row,
                                                    &mut ahead,
                                                    &mut page_reader,
                                                    row_lo,
                                                    row_hi,
                                                    use_dict_codes,
                                                )
                                            };
                                            reserve_res.with_context(|_| {
                                                format!(
                                                    "could not decode page for column {:?} in row group {}",
                                                    column_name, row_group_index,
                                                )
                                            })?;
                                        }
                                        if allow_aux_only {
                                            let (data_page, full_uncompressed_size) =
                                                decompress_sliced_data_aux_only(
                                                    &page,
                                                    decompress_buffer,
                                                    zstd_dctx,
                                                )?;
                                            let cached_dict_aux = local_dict_cache
                                                .get_or_build_for_aux_only(
                                                    &data_page,
                                                    dict.as_ref(),
                                                    col_info,
                                                )?;
                                            decode_aux_only_page_rows(
                                                &data_page,
                                                full_uncompressed_size,
                                                dict.as_ref(),
                                                cached_dict_aux,
                                                bufs,
                                                col_info,
                                                page_row,
                                                page_row_count,
                                                row_lo,
                                                row_hi,
                                                column_name,
                                                row_group_index,
                                            )?;
                                        } else if use_dict_codes {
                                            let page = decompress_sliced_data(
                                                &page,
                                                decompress_buffer,
                                                zstd_dctx,
                                            )?;
                                            let lo = row_lo.saturating_sub(page_row);
                                            let hi = cmp::min(page_row_count, row_hi - page_row);
                                            decode_dict_codes_page(
                                                    &page, dict_len, bufs, lo, hi,
                                                )
                                                .with_context(|_| {
                                                    format!(
                                                        "could not decode dict codes page for column {:?} in row group {}",
                                                        column_name, row_group_index,
                                                    )
                                                })?;
                                        } else if !is_borrowed {
                                            let points_into_file = is_varchar_slice
                                                && !sliced_data_requires_decompression(&page)
                                                && varchar_slices_point_into(&page);
                                            if points_into_file && allow_borrowed_varchar {
                                                chunk.bytes.refer();
                                                bufs.borrowed_varchar_bytes = true;
                                            }
                                            let page = decompress_data_page(
                                                is_varchar_slice,
                                                !allow_borrowed_varchar,
                                                &page,
                                                decompress_buffer,
                                                varchar_slice_page_bufs,
                                                varchar_slice_buf_pool,
                                                bufs,
                                                zstd_dctx,
                                            )?;
                                            let cached_dict = local_dict_cache
                                                .get_or_build_for_page(
                                                    &page,
                                                    dict.as_ref(),
                                                    col_info,
                                                )?;
                                            decode_page_rows(
                                                &page,
                                                dict.as_ref(),
                                                cached_dict,
                                                bufs,
                                                col_info,
                                                page_row,
                                                page_row_count,
                                                row_lo,
                                                row_hi,
                                                top_rows.as_mut(),
                                                column_name,
                                                row_group_index,
                                                None,
                                            )?;
                                        }
                                    }
                                    page_row_count
                                }
                                None => {
                                    if allow_aux_only {
                                        let (data_page, full_uncompressed_size) =
                                            decompress_sliced_data_aux_only(
                                                &page,
                                                decompress_buffer,
                                                zstd_dctx,
                                            )?;
                                        let page_row_count =
                                            page_row_count(&data_page, col_info.column_type)?;
                                        if row_lo < checked_row_end(page_row, page_row_count)?
                                            && row_hi > page_row
                                        {
                                            let cached_dict_aux = local_dict_cache
                                                .get_or_build_for_aux_only(
                                                    &data_page,
                                                    dict.as_ref(),
                                                    col_info,
                                                )?;
                                            decode_aux_only_page_rows(
                                                &data_page,
                                                full_uncompressed_size,
                                                dict.as_ref(),
                                                cached_dict_aux,
                                                bufs,
                                                col_info,
                                                page_row,
                                                page_row_count,
                                                row_lo,
                                                row_hi,
                                                column_name,
                                                row_group_index,
                                            )?;
                                        }
                                        page_row_count
                                    } else {
                                        let points_into_file = is_varchar_slice
                                            && !sliced_data_requires_decompression(&page)
                                            && varchar_slices_point_into(&page);
                                        let page = decompress_data_page(
                                            is_varchar_slice,
                                            !allow_borrowed_varchar,
                                            &page,
                                            decompress_buffer,
                                            varchar_slice_page_bufs,
                                            varchar_slice_buf_pool,
                                            bufs,
                                            zstd_dctx,
                                        )?;
                                        let page_row_count =
                                            page_row_count(&page, col_info.column_type)?;
                                        if row_lo < checked_row_end(page_row, page_row_count)?
                                            && row_hi > page_row
                                        {
                                            if points_into_file && allow_borrowed_varchar {
                                                chunk.bytes.refer();
                                                bufs.borrowed_varchar_bytes = true;
                                            }
                                            let cached_dict = local_dict_cache
                                                .get_or_build_for_page(
                                                    &page,
                                                    dict.as_ref(),
                                                    col_info,
                                                )?;
                                            decode_page_rows(
                                                &page,
                                                dict.as_ref(),
                                                cached_dict,
                                                bufs,
                                                col_info,
                                                page_row,
                                                page_row_count,
                                                row_lo,
                                                row_hi,
                                                top_rows.as_mut(),
                                                column_name,
                                                row_group_index,
                                                None,
                                            )?;
                                        }
                                        page_row_count
                                    }
                                }
                            };
                            row_count = checked_row_end(page_row, page_row_count)?;
                            if row_count >= row_hi {
                                if !is_returning_chunk_rows {
                                    break;
                                }
                                if chunk.descriptor.max_rep_level == 0 {
                                    if let Ok(total) = usize::try_from(chunk.num_values) {
                                        row_count = row_count.max(total);
                                    }
                                    break;
                                }
                            }
                        }
                    }
                }
                row_count
            }
        }
    };
    let decoded_rows = if is_returning_chunk_rows {
        row_count
    } else {
        row_count.min(row_hi).saturating_sub(row_lo)
    };
    finish_chunk_decode(
        is_varchar_slice,
        allow_aux_only,
        defer_varchar_slice_fixup,
        bufs,
        varchar_slice_page_bufs,
        varchar_slice_dict_bufs,
        top_rows,
        decoded_rows,
    )
}

/// Attempts an O(1) direct-seek decode of `oi.pages[page_range]` without scanning preceding
/// page headers or parsing Thrift headers twice. Returns `Ok(Some(rg_row_count))` on success,
/// or `Ok(None)` if any page location does not match a valid Parquet page header (triggering
/// a clean sequential fallback).
#[allow(clippy::too_many_arguments)]
fn try_direct_seek_range<'a>(
    chunk: &'a ColumnChunk<'a>,
    oi: &ValidatedOffsetIndex,
    page_range: Range<usize>,
    row_lo: usize,
    row_hi: usize,
    col_info: QdbMetaCol,
    is_varchar_slice: bool,
    column_name: &str,
    row_group_index: usize,
    bufs: &mut ColumnChunkBuffers,
    top_rows: &mut Option<AcVec<[u64; 2]>>,
    decompress_buffer: &mut Vec<u8>,
    dict_decompress_buffer: &'a mut Vec<u8>,
    varchar_slice_page_bufs: &mut Vec<Vec<u8>>,
    varchar_slice_dict_bufs: &'a mut Vec<Vec<u8>>,
    varchar_slice_buf_pool: &mut PageBufferPool,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
    allow_borrowed_data: bool,
    allow_unaligned_borrowed: bool,
    allow_borrowed_varchar: bool,
    allow_dict_codes: bool,
    allow_aux_only: bool,
) -> ParquetResult<Option<usize>> {
    // Pre-validate every touched page header (and row count when available) plus any
    // dictionary page header before mutating `bufs` so a corrupt OffsetIndex never leaves
    // partial decoded output behind, keeping parsed pages to avoid re-parsing Thrift headers.
    let mut needs_dict = false;
    let mut all_dict = !page_range.is_empty() && row_lo < row_hi;
    let mut parsed_pages = Vec::with_capacity(page_range.len());
    for loc in &oi.pages[page_range.clone()] {
        match chunk.read_header_at(loc.rel_offset) {
            Ok(Some((SlicedPage::Data(page), body))) if body.end == loc.byte_range().end => {
                if let Some(hdr_rows) = sliced_page_row_count(&page, col_info.column_type) {
                    if hdr_rows != loc.row_count {
                        return Ok(None);
                    }
                }
                let is_dict_page = is_dict_encoding(page.encoding());
                needs_dict |= is_dict_page;
                all_dict &= is_dict_page;
                parsed_pages.push((page, loc));
            }
            _ => return Ok(None),
        }
    }
    let parsed_dict: Option<SlicedDictPage<'a>> = if needs_dict {
        let Some(dict_range) = oi.dict_range.clone() else {
            return Ok(None);
        };
        match chunk.read_header_at(dict_range.start) {
            // another dictionary may lie between one that ends short of the first data page and it
            Ok(Some((SlicedPage::Dict(dict_page), body))) if body.end == dict_range.end => {
                Some(dict_page)
            }
            _ => return Ok(None),
        }
    } else {
        None
    };
    let mut use_dict_codes = false;
    let mut dict_len = 0u32;
    let dict = if let Some(dict_page) = parsed_dict {
        if allow_aux_only {
            Some(decompress_sliced_dict(
                dict_page,
                dict_decompress_buffer,
                zstd_dctx,
            )?)
        } else {
            let is_uncompressed =
                dict_page.compression == parquet2::compression::Compression::Uncompressed;
            let dict_num_values = dict_page.num_values;
            let want_dict_here =
                allow_dict_codes && all_dict && is_eligible_dict_len(dict_num_values);
            let copy_uncompressed_dict = is_varchar_slice && !allow_borrowed_varchar;
            if is_varchar_slice && is_uncompressed && !copy_uncompressed_dict {
                chunk.bytes.refer();
                if !want_dict_here {
                    bufs.borrowed_varchar_bytes = true;
                }
            }
            let decoded_dict = if is_varchar_slice {
                decompress_varchar_slice_dict_with_copy(
                    dict_page,
                    copy_uncompressed_dict,
                    varchar_slice_dict_bufs,
                    varchar_slice_buf_pool,
                    bufs,
                    zstd_dctx,
                )?
            } else {
                decompress_sliced_dict(dict_page, dict_decompress_buffer, zstd_dctx)?
            };
            if want_dict_here {
                let allocator = bufs.data_vec.allocator().clone();
                let (dict_aux_page, parsed_len) = SharedPage::new_dict_aux(
                    &decoded_dict,
                    col_info.ascii.unwrap_or(false),
                    &allocator,
                )?;
                if is_uncompressed && !copy_uncompressed_dict {
                    bufs.borrowed_dict_bytes = true;
                }
                bufs.install_dict_aux(next_dict_id(), dict_aux_page, true);
                dict_len = parsed_len;
                use_dict_codes = true;
            }
            Some(decoded_dict)
        }
    } else {
        None
    };

    let single_page = parsed_pages.len() == 1;
    // a page that holds all rows makes room for them itself
    if let [(_, first), .., (_, last)] = parsed_pages.as_slice() {
        let rows = rows_inside(first.first_row_index..last.row_end(), row_lo, row_hi);
        if allow_aux_only {
            pre_reserve_output_buffers(bufs, col_info, rows, false).with_context(|_| {
                format!(
                    "could not decode page for column {:?} in row group {}",
                    column_name, row_group_index,
                )
            })?;
        } else {
            let pages = parsed_pages.iter().map(|(page, loc)| {
                let kept = rows_inside(loc.first_row_index..loc.row_end(), row_lo, row_hi);
                (page, kept, loc.row_count)
            });
            make_room_for_sliced(bufs, col_info, rows, pages, use_dict_codes).with_context(
                |_| {
                    format!(
                        "could not decode page for column {:?} in row group {}",
                        column_name, row_group_index,
                    )
                },
            )?;
        }
    }
    let mut local_dict_cache = LocalDictCache::Empty;
    for (page, loc) in parsed_pages {
        let hdr_row_count = sliced_page_row_count(&page, col_info.column_type);
        if allow_aux_only {
            let (data_page, full_uncompressed_size) =
                decompress_sliced_data_aux_only(&page, decompress_buffer, zstd_dctx)?;
            if hdr_row_count.is_none()
                && page_row_count(&data_page, col_info.column_type)? != loc.row_count
            {
                return Ok(None);
            }
            let cached_dict_aux =
                local_dict_cache.get_or_build_for_aux_only(&data_page, dict.as_ref(), col_info)?;
            decode_aux_only_page_rows(
                &data_page,
                full_uncompressed_size,
                dict.as_ref(),
                cached_dict_aux,
                bufs,
                col_info,
                loc.first_row_index,
                loc.row_count,
                row_lo,
                row_hi,
                column_name,
                row_group_index,
            )?;
            continue;
        }
        if allow_borrowed_data
            && !use_dict_codes
            && single_page
            && hdr_row_count == Some(loc.row_count)
            && try_borrow_plain_fixed_page(
                chunk,
                &(&page).into(),
                col_info,
                loc.first_row_index,
                loc.row_count,
                row_lo,
                row_hi,
                bufs,
                allow_unaligned_borrowed,
            )
        {
            continue;
        }
        if use_dict_codes {
            let data_page = decompress_sliced_data(&page, decompress_buffer, zstd_dctx)?;
            if hdr_row_count.is_none()
                && page_row_count(&data_page, col_info.column_type)? != loc.row_count
            {
                return Ok(None);
            }
            let lo = row_lo.saturating_sub(loc.first_row_index);
            let hi = cmp::min(loc.row_count, row_hi - loc.first_row_index);
            decode_dict_codes_page(&data_page, dict_len, bufs, lo, hi).with_context(|_| {
                format!(
                    "could not decode dict codes page for column {:?} in row group {}",
                    column_name, row_group_index,
                )
            })?;
            continue;
        }
        let points_into_file = is_varchar_slice
            && !sliced_data_requires_decompression(&page)
            && varchar_slices_point_into(&page);
        if points_into_file && allow_borrowed_varchar {
            chunk.bytes.refer();
            bufs.borrowed_varchar_bytes = true;
        }
        let data_page = decompress_data_page(
            is_varchar_slice,
            !allow_borrowed_varchar,
            &page,
            decompress_buffer,
            varchar_slice_page_bufs,
            varchar_slice_buf_pool,
            bufs,
            zstd_dctx,
        )?;
        if hdr_row_count.is_none()
            && page_row_count(&data_page, col_info.column_type)? != loc.row_count
        {
            return Ok(None);
        }
        let cached_dict =
            local_dict_cache.get_or_build_for_page(&data_page, dict.as_ref(), col_info)?;
        decode_page_rows(
            &data_page,
            dict.as_ref(),
            cached_dict,
            bufs,
            col_info,
            loc.first_row_index,
            loc.row_count,
            row_lo,
            row_hi,
            top_rows.as_mut(),
            column_name,
            row_group_index,
            None,
        )?;
    }

    Ok(Some(oi.rg_row_count))
}

/// Attempts an O(1) direct-seek filtered decode via `oi` without scanning skipped page headers
/// or parsing Thrift headers twice. Returns `Ok(Some(output_count))` on success, or `Ok(None)` if
/// any page location does not match a valid Parquet page header (triggering sequential fallback).
#[allow(clippy::too_many_arguments)]
fn try_direct_seek_filtered<'a, const FILL_NULLS: bool>(
    chunk: &'a ColumnChunk<'a>,
    oi: &ValidatedOffsetIndex,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    col_info: QdbMetaCol,
    is_varchar_slice: bool,
    column_name: &str,
    row_group_index: usize,
    bufs: &mut ColumnChunkBuffers,
    top_rows: &mut Option<AcVec<[u64; 2]>>,
    decompress_buffer: &mut Vec<u8>,
    dict_decompress_buffer: &'a mut Vec<u8>,
    varchar_slice_page_bufs: &mut Vec<Vec<u8>>,
    varchar_slice_dict_bufs: &'a mut Vec<Vec<u8>>,
    varchar_slice_buf_pool: &mut PageBufferPool,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
    allow_borrowed_varchar: bool,
    allow_dict_codes: bool,
    allow_aux_only: bool,
) -> ParquetResult<Option<usize>> {
    let filter_count = rows_filter.len();
    if row_lo >= row_hi || (!FILL_NULLS && filter_count == 0) {
        return Ok(Some(0));
    }

    let mut needs_dict = false;
    let mut all_dict = true;
    let mut parsed_pages = Vec::new();
    let mut matched_filter_count = 0usize;

    if FILL_NULLS {
        let from = oi.pages.partition_point(|p| p.row_end() <= row_lo);
        let to = oi.pages[from..].partition_point(|p| p.first_row_index < row_hi) + from;
        if from == 0 && to == oi.pages.len() {
            return Ok(None);
        }
        parsed_pages.reserve(to - from);
        let mut filter_idx = 0usize;
        for loc in &oi.pages[from..to] {
            let page_row_hi = loc.row_end().min(row_hi);
            let pf_start = filter_idx;
            if filter_count - filter_idx <= 64 {
                while filter_idx < filter_count
                    && (rows_filter[filter_idx] as usize).saturating_add(row_lo) < page_row_hi
                {
                    filter_idx += 1;
                }
            } else {
                filter_idx += rows_filter[filter_idx..]
                    .partition_point(|&r| (r as usize).saturating_add(row_lo) < page_row_hi);
            }
            match chunk.read_header_at(loc.rel_offset) {
                Ok(Some((SlicedPage::Data(page), body))) if body.end == loc.byte_range().end => {
                    if let Some(hdr_rows) = sliced_page_row_count(&page, col_info.column_type) {
                        if hdr_rows != loc.row_count {
                            return Ok(None);
                        }
                    }
                    let is_dict_page = is_dict_encoding(page.encoding());
                    needs_dict |= is_dict_page;
                    all_dict &= is_dict_page;
                    parsed_pages.push((page, loc, pf_start..filter_idx));
                }
                _ => return Ok(None),
            }
        }
    } else {
        let pages = &oi.pages;
        let mut p = 0usize;
        let mut filter_idx = 0usize;
        while filter_idx < filter_count {
            let target = (rows_filter[filter_idx] as usize).saturating_add(row_lo);
            if target >= row_hi {
                break;
            }
            if p >= pages.len() {
                return Ok(None);
            }
            if pages[p].row_end() <= target {
                p += pages[p..].partition_point(|pg| pg.row_end() <= target);
                if p >= pages.len() {
                    return Ok(None);
                }
            }
            let loc = &pages[p];
            if target < loc.first_row_index {
                return Ok(None);
            }
            let page_row_hi = loc.row_end().min(row_hi);
            let pf_start = filter_idx;
            if filter_count - filter_idx <= 64 {
                while filter_idx < filter_count
                    && (rows_filter[filter_idx] as usize).saturating_add(row_lo) < page_row_hi
                {
                    filter_idx += 1;
                }
            } else {
                filter_idx += rows_filter[filter_idx..]
                    .partition_point(|&r| (r as usize).saturating_add(row_lo) < page_row_hi);
            }
            match chunk.read_header_at(loc.rel_offset) {
                Ok(Some((SlicedPage::Data(page), body))) if body.end == loc.byte_range().end => {
                    if let Some(hdr_rows) = sliced_page_row_count(&page, col_info.column_type) {
                        if hdr_rows != loc.row_count {
                            return Ok(None);
                        }
                    }
                    let is_dict_page = is_dict_encoding(page.encoding());
                    needs_dict |= is_dict_page;
                    all_dict &= is_dict_page;
                    parsed_pages.push((page, loc, pf_start..filter_idx));
                }
                _ => return Ok(None),
            }
            p += 1;
        }
        matched_filter_count = filter_idx;
    }

    if parsed_pages.is_empty() {
        all_dict = false;
    }

    let parsed_dict: Option<SlicedDictPage<'a>> = if needs_dict {
        let Some(dict_range) = oi.dict_range.clone() else {
            return Ok(None);
        };
        match chunk.read_header_at(dict_range.start) {
            // another dictionary may lie between one that ends short of the first data page and it
            Ok(Some((SlicedPage::Dict(dict_page), body))) if body.end == dict_range.end => {
                Some(dict_page)
            }
            _ => return Ok(None),
        }
    } else {
        None
    };

    let mut use_dict_codes = false;
    let mut dict_len = 0u32;
    let dict = if let Some(dict_page) = parsed_dict {
        if allow_aux_only {
            Some(decompress_sliced_dict(
                dict_page,
                dict_decompress_buffer,
                zstd_dctx,
            )?)
        } else {
            let is_uncompressed =
                dict_page.compression == parquet2::compression::Compression::Uncompressed;
            let dict_num_values = dict_page.num_values;
            let want_dict_here =
                allow_dict_codes && all_dict && is_eligible_dict_len(dict_num_values);
            let copy_uncompressed_dict = is_varchar_slice && !allow_borrowed_varchar;
            if is_varchar_slice && is_uncompressed && !copy_uncompressed_dict {
                chunk.bytes.refer();
                if !want_dict_here {
                    bufs.borrowed_varchar_bytes = true;
                }
            }
            let decoded_dict = if is_varchar_slice {
                decompress_varchar_slice_dict_with_copy(
                    dict_page,
                    copy_uncompressed_dict,
                    varchar_slice_dict_bufs,
                    varchar_slice_buf_pool,
                    bufs,
                    zstd_dctx,
                )?
            } else {
                decompress_sliced_dict(dict_page, dict_decompress_buffer, zstd_dctx)?
            };
            if want_dict_here {
                let allocator = bufs.data_vec.allocator().clone();
                let (dict_aux_page, parsed_len) = SharedPage::new_dict_aux(
                    &decoded_dict,
                    col_info.ascii.unwrap_or(false),
                    &allocator,
                )?;
                if is_uncompressed && !copy_uncompressed_dict {
                    bufs.borrowed_dict_bytes = true;
                }
                bufs.install_dict_aux(next_dict_id(), dict_aux_page, true);
                dict_len = parsed_len;
                use_dict_codes = true;
            }
            Some(decoded_dict)
        }
    } else {
        None
    };

    // a page that holds all rows makes room for them itself
    if let [(_, first, _), .., (_, last, last_filter)] = parsed_pages.as_slice() {
        let rows = if FILL_NULLS {
            rows_inside(first.first_row_index..last.row_end(), row_lo, row_hi)
        } else {
            last_filter.end
        };
        if allow_aux_only {
            pre_reserve_output_buffers(bufs, col_info, rows, false).with_context(|_| {
                format!(
                    "could not decode page for column {:?} in row group {}",
                    column_name, row_group_index,
                )
            })?;
        } else {
            let pages = parsed_pages
                .iter()
                .map(|(page, loc, pf_range)| (page, pf_range.len(), loc.row_count));
            make_room_for_sliced(bufs, col_info, rows, pages, use_dict_codes).with_context(
                |_| {
                    format!(
                        "could not decode page for column {:?} in row group {}",
                        column_name, row_group_index,
                    )
                },
            )?;
        }
    }

    let mut local_dict_cache = LocalDictCache::Empty;
    for (page, loc, pf_range) in parsed_pages {
        let hdr_row_count = sliced_page_row_count(&page, col_info.column_type);
        let page_filter = &rows_filter[pf_range];
        let (lo, hi) = if FILL_NULLS {
            (
                row_lo.saturating_sub(loc.first_row_index),
                (row_hi - loc.first_row_index).min(loc.row_count),
            )
        } else {
            (0, 0)
        };
        if FILL_NULLS
            && page_filter.is_empty()
            && hdr_row_count.is_some()
            && (use_dict_codes || is_varchar_slice || top_rows.is_none())
            && try_fill_empty_filter_nulls(
                bufs,
                col_info.column_type,
                use_dict_codes,
                hi.saturating_sub(lo),
            )?
        {
            continue;
        }
        if allow_aux_only {
            let (data_page, full_uncompressed_size) =
                decompress_sliced_data_aux_only(&page, decompress_buffer, zstd_dctx)?;
            if hdr_row_count.is_none()
                && page_row_count(&data_page, col_info.column_type)? != loc.row_count
            {
                return Ok(None);
            }
            let cached_dict_aux =
                local_dict_cache.get_or_build_for_aux_only(&data_page, dict.as_ref(), col_info)?;
            decode_aux_only_filtered_page_rows::<FILL_NULLS>(
                &data_page,
                full_uncompressed_size,
                dict.as_ref(),
                cached_dict_aux,
                bufs,
                col_info,
                loc.first_row_index,
                loc.row_count,
                row_lo,
                lo,
                hi,
                page_filter,
                column_name,
                row_group_index,
            )?;
        } else if use_dict_codes {
            let data_page = decompress_sliced_data(&page, decompress_buffer, zstd_dctx)?;
            if hdr_row_count.is_none()
                && page_row_count(&data_page, col_info.column_type)? != loc.row_count
            {
                return Ok(None);
            }
            decode_dict_codes_page_filtered::<FILL_NULLS>(
                &data_page,
                dict_len,
                bufs,
                loc.first_row_index,
                loc.row_count,
                row_lo,
                lo,
                hi,
                page_filter,
            )
            .with_context(|_| {
                format!(
                    "could not decode dict codes page for column {:?} in row group {}",
                    column_name, row_group_index,
                )
            })?;
        } else {
            let points_into_file = is_varchar_slice
                && !sliced_data_requires_decompression(&page)
                && varchar_slices_point_into(&page);
            if points_into_file && allow_borrowed_varchar && !page_filter.is_empty() {
                chunk.bytes.refer();
                bufs.borrowed_varchar_bytes = true;
            }
            let data_page = decompress_data_page(
                is_varchar_slice,
                !allow_borrowed_varchar,
                &page,
                decompress_buffer,
                varchar_slice_page_bufs,
                varchar_slice_buf_pool,
                bufs,
                zstd_dctx,
            )?;
            if hdr_row_count.is_none()
                && page_row_count(&data_page, col_info.column_type)? != loc.row_count
            {
                return Ok(None);
            }
            let cached_dict =
                local_dict_cache.get_or_build_for_page(&data_page, dict.as_ref(), col_info)?;
            decode_filtered_page_rows::<FILL_NULLS>(
                &data_page,
                dict.as_ref(),
                cached_dict,
                bufs,
                col_info,
                loc.first_row_index,
                loc.row_count,
                row_lo,
                lo,
                hi,
                page_filter,
                top_rows.as_mut(),
                column_name,
                row_group_index,
                None,
            )?;
        }
    }

    Ok(Some(if FILL_NULLS {
        oi.rg_row_count.min(row_hi).saturating_sub(row_lo)
    } else {
        matched_filter_count
    }))
}

/// Ends the decode of a chunk into `bufs`: hands them the page buffers their VarcharSlice values
/// point into and the column-top rows the decode recorded, and returns `row_count`.
#[allow(clippy::too_many_arguments)]
fn finish_chunk_decode(
    is_varchar_slice: bool,
    is_aux_only: bool,
    defer_varchar_slice_fixup: bool,
    bufs: &mut ColumnChunkBuffers,
    varchar_slice_page_bufs: &mut Vec<Vec<u8>>,
    varchar_slice_dict_bufs: &mut Vec<Vec<u8>>,
    top_rows: Option<AcVec<[u64; 2]>>,
    row_count: usize,
) -> ParquetResult<usize> {
    if is_aux_only {
        debug_assert!(bufs.data_vec.is_empty());
        debug_assert!(varchar_slice_page_bufs.is_empty());
        debug_assert!(varchar_slice_dict_bufs.is_empty());
        bufs.is_aux_only = u8::from(!bufs.aux_vec.is_empty());
    } else {
        finish_varchar_slice(
            is_varchar_slice,
            defer_varchar_slice_fixup,
            bufs,
            varchar_slice_page_bufs,
            varchar_slice_dict_bufs,
        );
    }
    if let Some(top_rows) = top_rows {
        bufs.restore_top_rows(top_rows);
    }
    bufs.refresh_ptrs()?;
    Ok(row_count)
}

/// The rows of `[row_lo, row_hi)` a window of a chunk decodes.
enum WindowRows<'a> {
    /// All of them.
    Range,
    /// Those at these ascending offsets from `row_lo`, packed.
    Filter(&'a [i64]),
}

/// Decodes a window of rows of `chunk` through the progress of `window`, of a row group decoded in
/// windows that ascend or descend, see `DecodeProgress::begin`, and keeps the shared pages its
/// VarcharSlice values point into in the pages of `window`. Each window decompresses the pages that
/// hold its rows, but those that the progress has decompressed, and leaves the page of its edge row
/// in the direction of the windows to the next one when the rows of that page continue past it: that
/// of its last row for ascending windows, that of its first for descending ones. The progress lets go
/// of the pages that the windows have passed. So each page of a row group decompresses once whatever
/// the number of windows, unless the progress is to keep no pages, see
/// `DecodeProgress::keep_no_pages`, but a page whose header does not count its rows, a V1 page of a
/// LIST-encoded array, which the directory decompresses to count them. A filtered window takes no
/// page without a row of its own. A window that `copies_varchars` out of its pages takes the codes of a
/// dictionary only if it has a row for each entry, so the entries cost no more than the copies would,
/// or if a window before it has read them. Returns the rows of the chunk for a range, as a decode of
/// the whole chunk does, and the rows decoded for a filter.
#[allow(clippy::too_many_arguments)]
fn decode_window(
    chunk: &ColumnChunk<'_>,
    window: WindowDecode<'_>,
    rows: WindowRows<'_>,
    row_lo: usize,
    row_hi: usize,
    col_info: QdbMetaCol,
    column_name: &str,
    row_group_index: usize,
    bufs: &mut ColumnChunkBuffers,
    top_rows: &mut Option<AcVec<[u64; 2]>>,
    decompress_buffer: &mut Vec<u8>,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
    offset_index: Option<&ValidatedOffsetIndex>,
    page_index: Option<&FilePageIndex>,
    col_index: usize,
    allow_borrowed_data: bool,
    allow_unaligned_borrowed: bool,
    allow_borrowed_varchar: bool,
    allow_dict_codes: bool,
    allow_aux_only: bool,
    copies_varchars: bool,
) -> ParquetResult<usize> {
    let WindowDecode { progress, pages: chunk_pages, pool } = window;
    let allocator = bufs.data_vec.allocator().clone();
    let ProgressParts {
        state,
        is_descending,
        is_frugal,
        decompressed_pages,
        #[cfg(test)]
        dict_aux_builds,
    } = progress.begin_with_offset_index(
        chunk,
        row_group_index,
        col_info.column_type,
        &allocator,
        decompress_buffer,
        zstd_dctx,
        offset_index,
    )?;
    let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
    // the first row the window decodes and the row past its last
    let (first_row, end_row, mut decoded) = match rows {
        WindowRows::Range => (row_lo, row_hi, state.rows(chunk)),
        WindowRows::Filter(filter) => match (filter.first(), filter.last()) {
            (Some(&first), Some(&last)) => (
                row_lo.saturating_add(first as usize),
                row_lo.saturating_add(last as usize).saturating_add(1),
                filter.len(),
            ),
            _ => return Ok(0),
        },
    };
    let wanted = match rows {
        WindowRows::Range => WantedRows::Range(row_lo..row_hi),
        WindowRows::Filter(filter) => WantedRows::List { first: row_lo, offsets: filter },
    };
    state.require_rows(chunk, end_row)?;
    if matches!(rows, WindowRows::Range) {
        decoded = state.rows(chunk);
    } else if state.is_complete(chunk) && state.rows(chunk) < end_row {
        return Err(fmt_err!(
            InvalidLayout,
            "column chunk for column {:?} in row group {} has {} rows, fewer than requested {}",
            column_name,
            row_group_index,
            state.rows(chunk),
            end_row,
        ));
    }
    let mut from = state.pages.partition_point(|p| p.rows().end <= first_row);
    let mut to = state.pages.partition_point(|p| p.row < end_row).max(from);
    if state.has_offset_index {
        let _ = state.ensure_wanted_page_headers(
            chunk,
            col_info.column_type,
            &wanted,
            decompress_buffer,
            zstd_dctx,
            decompressed_pages,
        )?;
        let mut any_touched_dict = false;
        if state.has_offset_index {
            state.visit_wanted_pages(&wanted, |p| {
                any_touched_dict |= p.is_dictionary;
            });
            if any_touched_dict {
                let _ = state.ensure_dict_header(
                    chunk,
                    col_info.column_type,
                    decompress_buffer,
                    zstd_dctx,
                    decompressed_pages,
                )?;
            }
        }
        if !state.has_offset_index {
            // Corrupt OffsetIndex silently fell back to sequential read_directory(); permanently
            // mark this column's OffsetIndex absent and recompute page indices.
            if let Some(pi) = page_index {
                pi.mark_offset_index_absent(row_group_index, col_index);
            }
            state.require_rows(chunk, end_row)?;
            if matches!(rows, WindowRows::Range) {
                decoded = state.rows(chunk);
            } else if state.is_complete(chunk) && state.rows(chunk) < end_row {
                return Err(fmt_err!(
                    InvalidLayout,
                    "column chunk for column {:?} in row group {} has {} rows, fewer than requested {}",
                    column_name,
                    row_group_index,
                    state.rows(chunk),
                    end_row,
                ));
            }
            from = state.pages.partition_point(|p| p.rows().end <= first_row);
            to = state.pages.partition_point(|p| p.row < end_row).max(from);
        }
    }
    // the dictionary that every page of the window indexes, if there is one: codes are of one
    let mut one_dict = None;
    let mut has_one_dict = true;
    let tag = col_info.column_type.tag();
    let mut touched_pages = 0usize;
    state.visit_wanted_pages(&wanted, |p| {
        has_one_dict &= p.is_dictionary && *one_dict.get_or_insert(p.dicts) == p.dicts;
        touched_pages += 1;
    });
    // the rows of several pages and the bytes of their values, to make room for them once; a page
    // that holds all rows of the window makes room for them itself
    let room = (touched_pages > 1).then(|| {
        let window_rows = match (&rows, &state.pages[from..to]) {
            (WindowRows::Range, [first, .., last]) => {
                rows_inside(first.row..last.rows().end, row_lo, row_hi)
            }
            (WindowRows::Range, _) => 0,
            (WindowRows::Filter(filter), _) => filter.len(),
        };
        (window_rows, state.value_bytes(&wanted, tag))
    });
    // whether windows to come may need a page of these rows
    let is_needed = |rows| !is_frugal && is_ahead(rows, first_row, end_row, is_descending);
    let ChunkState { dicts, pages, kept, .. } = state;
    let window_pages = &mut pages[from..to];
    if allow_dict_codes && first_row < end_row && has_one_dict {
        if let Some(dict_entry) = one_dict.and_then(|at| dicts.before(at)).filter(|d| {
            d.is_header_parsed
                && is_eligible_dict_len(d.num_values)
                && (!copies_varchars
                    || d.num_values <= decoded
                    || d.dict_aux
                        .as_ref()
                        .is_some_and(|c| !c.is_aux_only && c.dict_id != 0))
        }) {
            dict_entry.decompress_for_dict_codes(
                chunk,
                &allocator,
                decompressed_pages,
                allow_borrowed_varchar && !copies_varchars,
                zstd_dctx,
                Some(&mut *pool),
            )?;
            let (dict_aux_page, dict_id, dict_len) = dict_entry.get_or_build_dict_aux(
                chunk,
                col_info.ascii.unwrap_or(false),
                &allocator,
                #[cfg(test)]
                dict_aux_builds,
            )?;
            match dict_entry.shared.as_ref() {
                Some(shared) => chunk_pages.share(shared),
                None => {
                    chunk.bytes.refer();
                    bufs.borrowed_dict_bytes = true;
                }
            }
            chunk_pages.share(&dict_aux_page);
            bufs.install_dict_aux(dict_id, dict_aux_page, false);
            if let Some((window_rows, _)) = room {
                pre_reserve_output_buffers(bufs, col_info, window_rows, true).with_context(
                    |_| {
                        format!(
                            "could not decode page for column {:?} in row group {}",
                            column_name, row_group_index,
                        )
                    },
                )?;
            }

            let mut filter_idx = 0;
            for (entry, at) in window_pages.iter_mut().zip(from..) {
                let page_end = entry.rows().end;
                let page_filter = match rows {
                    WindowRows::Range => None,
                    WindowRows::Filter(filter) => {
                        let lo = filter_idx;
                        filter_idx += filter[lo..]
                            .partition_point(|&r| row_lo.saturating_add(r as usize) < page_end);
                        Some(&filter[lo..filter_idx])
                    }
                };
                if page_filter.is_some_and(<[i64]>::is_empty) {
                    continue;
                }
                if entry.shared.is_none() && entry.is_compressed() {
                    *decompressed_pages += 1;
                    if is_needed(entry.rows()) {
                        entry.share(chunk, &allocator, zstd_dctx, Some(&mut *pool))?;
                        keep_page(kept, at);
                    }
                }
                let data_page = entry.data(chunk, decompress_buffer, zstd_dctx)?;
                match page_filter {
                    None => {
                        let lo = row_lo.saturating_sub(entry.row);
                        let hi = cmp::min(entry.rows, row_hi - entry.row);
                        decode_dict_codes_page(&data_page, dict_len, bufs, lo, hi).with_context(
                            |_| {
                                format!(
                                    "could not decode dict codes page for column {:?} in row group {}",
                                    column_name, row_group_index,
                                )
                            },
                        )?;
                    }
                    Some(page_filter) => {
                        decode_dict_codes_page_filtered::<false>(
                            &data_page,
                            dict_len,
                            bufs,
                            entry.row,
                            entry.rows,
                            row_lo,
                            0,
                            0,
                            page_filter,
                        )
                        .with_context(|_| {
                            format!(
                                "could not decode dict codes page for column {:?} in row group {}",
                                column_name, row_group_index,
                            )
                        })?;
                    }
                }
            }
            state.release_pages_into(is_needed, (!is_frugal).then_some(&mut *pool));
            return Ok(decoded);
        }
    }
    if let Some((window_rows, value_bytes)) = room {
        pre_reserve_output_buffers(bufs, col_info, window_rows, false).with_context(|_| {
            format!(
                "could not decode page for column {:?} in row group {}",
                column_name, row_group_index,
            )
        })?;
        if !allow_aux_only {
            reserve_page_values(bufs, tag, window_rows, value_bytes);
        }
    }
    let single_page = window_pages.len() == 1;
    let is_byte_array = chunk.descriptor.primitive_type.physical_type == PhysicalType::ByteArray;
    let mut dict = None;
    let mut cached_slice_aux: Option<Arc<SharedPage>> = None;
    let mut cached_var_dict: Option<(Arc<SharedPage>, f32)> = None;
    let mut dicts_before = 0;
    let mut filter_idx = 0;
    for (entry, at) in window_pages.iter_mut().zip(from..) {
        let page_end = entry.rows().end;
        let page_filter = match rows {
            WindowRows::Range => None,
            WindowRows::Filter(filter) => {
                let lo = filter_idx;
                filter_idx +=
                    filter[lo..].partition_point(|&r| row_lo.saturating_add(r as usize) < page_end);
                Some(&filter[lo..filter_idx])
            }
        };
        if page_filter.is_some_and(<[i64]>::is_empty) {
            continue;
        }
        if entry.is_dictionary && entry.dicts != dicts_before {
            dicts_before = entry.dicts;
            cached_slice_aux = None;
            cached_var_dict = None;
            dict = match dicts.before(dicts_before) {
                Some(dict) if is_varchar_slice && !allow_aux_only => {
                    dict.decompress_for_dict_codes(
                        chunk,
                        &allocator,
                        decompressed_pages,
                        allow_borrowed_varchar,
                        zstd_dctx,
                        Some(&mut *pool),
                    )?;
                    // the values of the page point into the dictionary, which the window then holds
                    match dict.shared.as_ref() {
                        Some(shared) => chunk_pages.share(shared),
                        None => {
                            chunk.bytes.refer();
                            bufs.borrowed_varchar_bytes = true;
                        }
                    }
                    if is_byte_array {
                        let ascii = col_info.ascii.unwrap_or(false);
                        if !is_frugal {
                            cached_slice_aux = Some(dict.get_or_build_slice_aux(
                                chunk,
                                ascii,
                                false,
                                &allocator,
                                #[cfg(test)]
                                dict_aux_builds,
                            )?);
                        } else if let Some(cached) =
                            dict.get_cached_slice_aux(chunk, ascii, false)?
                        {
                            cached_slice_aux = Some(cached);
                        } else if touched_pages > 1 {
                            if let Ok((page, _)) = SharedPage::new_slice_dict_aux(
                                &dict.page(chunk)?,
                                ascii,
                                false,
                                &allocator,
                            ) {
                                cached_slice_aux = Some(page);
                            }
                        }
                    }
                    Some(dict.page(chunk)?)
                }
                Some(dict) => {
                    dict.decompress(
                        chunk,
                        &allocator,
                        decompressed_pages,
                        zstd_dctx,
                        Some(&mut *pool),
                    )?;
                    if is_byte_array {
                        if is_varchar_slice && allow_aux_only {
                            let ascii = col_info.ascii.unwrap_or(false);
                            if !is_frugal {
                                cached_slice_aux = Some(dict.get_or_build_slice_aux(
                                    chunk,
                                    ascii,
                                    true,
                                    &allocator,
                                    #[cfg(test)]
                                    dict_aux_builds,
                                )?);
                            } else if let Some(cached) =
                                dict.get_cached_slice_aux(chunk, ascii, true)?
                            {
                                cached_slice_aux = Some(cached);
                            } else if touched_pages > 1 {
                                if let Ok((page, _)) = SharedPage::new_slice_dict_aux(
                                    &dict.page(chunk)?,
                                    ascii,
                                    true,
                                    &allocator,
                                ) {
                                    cached_slice_aux = Some(page);
                                }
                            }
                        } else if matches!(
                            tag,
                            ColumnTypeTag::Varchar | ColumnTypeTag::String | ColumnTypeTag::Binary
                        ) {
                            if !is_frugal {
                                cached_var_dict =
                                    Some(dict.get_or_build_var_dict(chunk, &allocator)?);
                            } else if let Some(cached) = dict.get_cached_var_dict(chunk)? {
                                cached_var_dict = Some(cached);
                            } else if touched_pages > 1 {
                                if let Ok(built) =
                                    SharedPage::new_var_dict_spans(&dict.page(chunk)?, &allocator)
                                {
                                    cached_var_dict = Some(built);
                                }
                            }
                        }
                    }
                    Some(dict.page(chunk)?)
                }
                None => None,
            };
        }
        if allow_aux_only {
            if entry.shared.is_none() && entry.is_compressed() {
                *decompressed_pages += 1;
                if is_needed(entry.rows()) {
                    entry.share_aux_only(
                        chunk,
                        &allocator,
                        decompress_buffer,
                        zstd_dctx,
                        Some(&mut *pool),
                    )?;
                    keep_page(kept, at);
                }
            }
            let (data_page, full_uncompressed_size) =
                entry.data_aux_only(chunk, decompress_buffer, zstd_dctx)?;
            let cached_dict_aux = cached_slice_aux
                .as_deref()
                .and_then(SharedPage::dict_aux_entries);
            match page_filter {
                None => decode_aux_only_page_rows(
                    &data_page,
                    full_uncompressed_size,
                    dict.as_ref(),
                    cached_dict_aux,
                    bufs,
                    col_info,
                    entry.row,
                    entry.rows,
                    row_lo,
                    row_hi,
                    column_name,
                    row_group_index,
                )?,
                Some(page_filter) => decode_aux_only_filtered_page_rows::<false>(
                    &data_page,
                    full_uncompressed_size,
                    dict.as_ref(),
                    cached_dict_aux,
                    bufs,
                    col_info,
                    entry.row,
                    entry.rows,
                    row_lo,
                    0,
                    0,
                    page_filter,
                    column_name,
                    row_group_index,
                )?,
            }
            continue;
        }
        if entry.is_partial {
            entry.shared = None;
            entry.is_partial = false;
        }
        let can_borrow = allow_borrowed_data && single_page && page_filter.is_none();
        if entry.shared.is_none() {
            if entry.is_compressed() {
                *decompressed_pages += 1;
                // the page of the window's edge row whose rows continue past it stays for the next one
                if entry.is_referenced || is_needed(entry.rows()) {
                    entry.share(chunk, &allocator, zstd_dctx, Some(&mut *pool))?;
                    keep_page(kept, at);
                }
            } else if can_borrow {
                let page = entry.stored(chunk)?;
                if try_borrow_plain_fixed_page(
                    chunk,
                    &page,
                    col_info,
                    entry.row,
                    entry.rows,
                    row_lo,
                    row_hi,
                    bufs,
                    allow_unaligned_borrowed,
                ) {
                    continue;
                }
            }
        }
        if can_borrow {
            if let Some(shared) = entry.shared.as_ref().filter(|page| {
                let limit = allocator.query_limit();
                limit.is_none_or(|limit| page.capacity() <= limit / PAGES_OF_LIMIT)
            }) {
                let data_page = entry.with_bytes(chunk, shared.bytes())?;
                let rows = plain_fixed_rows(
                    &data_page,
                    col_info,
                    entry.rows(),
                    row_lo..row_hi,
                    allow_unaligned_borrowed,
                );
                if let Some(values) = rows {
                    // the page outlives the values in `chunk_pages`, whoever else lets go of it
                    bufs.install_borrowed_data(values, false);
                    chunk_pages.share(shared);
                    continue;
                }
            }
        }
        let mut referenced = None;
        let copied_page: Option<Arc<SharedPage>>;
        if entry.is_referenced {
            match entry.shared.as_ref() {
                Some(shared) => {
                    copied_page = None;
                    chunk_pages.share(shared);
                    referenced = Some(&mut *chunk_pages);
                }
                None if !allow_borrowed_varchar => {
                    let stored = entry.stored(chunk)?.page.buffer;
                    let owned = SharedPage::fill_reusing(
                        stored.len(),
                        &allocator,
                        Some(&mut *pool),
                        |buf| copy_page(stored, buf),
                    )?;
                    chunk_pages.share(&owned);
                    if is_needed(entry.rows()) {
                        entry.shared = Some(owned);
                        keep_page(kept, at);
                        copied_page = None;
                    } else {
                        copied_page = Some(owned);
                    }
                    referenced = Some(&mut *chunk_pages);
                }
                None => {
                    copied_page = None;
                    chunk.bytes.refer();
                    bufs.borrowed_varchar_bytes = true;
                }
            }
        } else {
            copied_page = None;
        }
        let data_page = match copied_page.as_ref() {
            Some(owned) => entry.with_bytes(chunk, owned.bytes())?,
            None => entry.data(chunk, decompress_buffer, zstd_dctx)?,
        };
        let cached_dict = if let Some(page) = cached_slice_aux.as_deref() {
            page.dict_aux_entries().map(CachedDict::VarcharSliceAux)
        } else if let Some((page, avg_key_len)) = cached_var_dict.as_ref() {
            page.var_dict_spans()
                .map(|spans| CachedDict::VarDict { spans, avg_key_len: *avg_key_len })
        } else {
            None
        };
        match page_filter {
            None => decode_page_rows(
                &data_page,
                dict.as_ref(),
                cached_dict,
                bufs,
                col_info,
                entry.row,
                entry.rows,
                row_lo,
                row_hi,
                top_rows.as_mut(),
                column_name,
                row_group_index,
                referenced,
            )?,
            Some(page_filter) => decode_filtered_page_rows::<false>(
                &data_page,
                dict.as_ref(),
                cached_dict,
                bufs,
                col_info,
                entry.row,
                entry.rows,
                row_lo,
                0,
                0,
                page_filter,
                top_rows.as_mut(),
                column_name,
                row_group_index,
                referenced,
            )?,
        }
    }
    state.release_pages_into(is_needed, (!is_frugal).then_some(&mut *pool));
    Ok(decoded)
}

/// Whether windows to come after that of the rows `[first_row, end_row)` may hold any of `rows`.
fn is_ahead(rows: Range<usize>, first_row: usize, end_row: usize, is_descending: bool) -> bool {
    if is_descending {
        rows.start < first_row
    } else {
        rows.end > end_row
    }
}

/// Decodes the rows of `[row_lo, row_hi)` that page `page`, the rows from `page_row` on, holds.
/// The VarcharSlice values of a page that a window shares with its progress point into it: the
/// window's `referenced` pages count its bytes for the share of its rows the window decodes, see
/// `WindowPages::count_rows`.
#[allow(clippy::too_many_arguments)]
fn decode_page_rows(
    page: &DataPage,
    dict: Option<&DictPage>,
    cached_dict: Option<CachedDict<'_>>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row: usize,
    page_row_count: usize,
    row_lo: usize,
    row_hi: usize,
    top_rows: TopRowsSink<'_>,
    column_name: &str,
    row_group_index: usize,
    referenced: Option<&mut WindowPages>,
) -> ParquetResult<()> {
    let lo = row_lo.saturating_sub(page_row);
    let hi = cmp::min(page_row_count, row_hi - page_row);
    if lo < hi
        && col_info.column_type.tag() == ColumnTypeTag::VarcharSlice
        && matches!(
            page.encoding(),
            Encoding::Plain | Encoding::DeltaLengthByteArray
        )
    {
        bufs.record_slice_page(page.buffer);
    }
    decode_page_with_cache(page, dict, cached_dict, bufs, col_info, lo, hi, top_rows)
        .with_context(|_| {
            format!(
                "could not decode page for column {:?} in row group {}",
                column_name, row_group_index,
            )
        })?;
    if let Some(pages) = referenced {
        pages.count_rows(page.buffer.len(), hi.saturating_sub(lo), page_row_count);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_aux_only_page_rows(
    page: &DataPage,
    full_uncompressed_size: usize,
    dict: Option<&DictPage>,
    cached_dict_aux: Option<&[[u64; 2]]>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row: usize,
    page_row_count: usize,
    row_lo: usize,
    row_hi: usize,
    column_name: &str,
    row_group_index: usize,
) -> ParquetResult<()> {
    let lo = row_lo.saturating_sub(page_row);
    let hi = cmp::min(page_row_count, row_hi - page_row);
    decode_aux_only_page(
        page,
        full_uncompressed_size,
        dict,
        cached_dict_aux,
        bufs,
        col_info,
        lo,
        hi,
    )
    .with_context(|_| {
        format!(
            "could not decode aux-only page for column {:?} in row group {}",
            column_name, row_group_index,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn decode_aux_only_filtered_page_rows<const FILL_NULLS: bool>(
    page: &DataPage,
    full_uncompressed_size: usize,
    dict: Option<&DictPage>,
    cached_dict_aux: Option<&[[u64; 2]]>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row_start: usize,
    page_row_count: usize,
    row_lo: usize,
    lo: usize,
    hi: usize,
    rows_filter: &[i64],
    column_name: &str,
    row_group_index: usize,
) -> ParquetResult<()> {
    decode_aux_only_page_filtered::<FILL_NULLS>(
        page,
        full_uncompressed_size,
        dict,
        cached_dict_aux,
        bufs,
        col_info,
        page_row_start,
        page_row_count,
        row_lo,
        lo,
        hi,
        rows_filter,
    )
    .with_context(|_| {
        format!(
            "could not decode aux-only page for column {:?} in row group {}",
            column_name, row_group_index
        )
    })
}

/// Decodes the rows `rows_filter` of page `page` like `decode_page_filtered`, counting the page in
/// the window's `referenced` pages as `decode_page_rows` does, for the rows the filter keeps.
#[allow(clippy::too_many_arguments)]
fn decode_filtered_page_rows<const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    cached_dict: Option<CachedDict<'_>>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row_start: usize,
    page_row_count: usize,
    row_lo: usize,
    lo: usize,
    hi: usize,
    rows_filter: &[i64],
    top_rows: TopRowsSink<'_>,
    column_name: &str,
    row_group_index: usize,
    referenced: Option<&mut WindowPages>,
) -> ParquetResult<()> {
    if !rows_filter.is_empty()
        && col_info.column_type.tag() == ColumnTypeTag::VarcharSlice
        && matches!(
            page.encoding(),
            Encoding::Plain | Encoding::DeltaLengthByteArray
        )
    {
        bufs.record_slice_page(page.buffer);
    }
    decode_page_filtered_with_cache::<FILL_NULLS>(
        page,
        dict,
        cached_dict,
        bufs,
        col_info,
        page_row_start,
        page_row_count,
        row_lo,
        lo,
        hi,
        rows_filter,
        top_rows,
    )
    .with_context(|_| {
        format!(
            "could not decode page for column {:?} in row group {}",
            column_name, row_group_index
        )
    })?;
    if let Some(pages) = referenced {
        pages.count_rows(page.buffer.len(), rows_filter.len(), page_row_count);
    }
    Ok(())
}

fn checked_row_end(page_row: usize, page_row_count: usize) -> ParquetResult<usize> {
    page_row.checked_add(page_row_count).ok_or_else(|| {
        fmt_err!(
            InvalidLayout,
            "row count overflow: {} + page rows {}",
            page_row,
            page_row_count
        )
    })
}

/// Decode a column chunk with row filtering given explicit metadata parameters.
///
/// With a `window`, the decode of the rows the filter keeps, packed, is a window of the chunk
/// that a row group decoded in windows reads through its progress, see [`decode_window`]; a
/// decode that fills the other rows with NULLs takes none.
#[allow(clippy::too_many_arguments)]
pub fn decode_column_chunk_filtered_with_params<const FILL_NULLS: bool>(
    ctx: &mut DecodeContext,
    bufs: &mut ColumnChunkBuffers,
    chunk: ColumnChunk<'_>,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    column_name: &str,
    row_group_index: usize,
    records_top_rows: bool,
    window: Option<WindowDecode<'_>>,
) -> ParquetResult<usize> {
    decode_column_chunk_filtered_with_options::<FILL_NULLS>(
        ctx,
        bufs,
        chunk,
        col_info,
        rows_filter,
        DecodeColumnOptions {
            row_lo,
            row_hi,
            column_name,
            row_group_index,
            reset_bufs: true,
            records_top_rows,
            window,
            offset_index: None,
            page_index: None,
            col_index: 0,
            allow_borrowed_data: false,
            allow_borrowed_varchar: false,
            want_dict_codes: false,
            want_aux_only: false,
            defer_varchar_slice_fixup: false,
            is_returning_chunk_rows: false,
        },
    )
}

pub(crate) fn decode_column_chunk_filtered_with_options<const FILL_NULLS: bool>(
    ctx: &mut DecodeContext,
    bufs: &mut ColumnChunkBuffers,
    chunk: ColumnChunk<'_>,
    col_info: QdbMetaCol,
    rows_filter: &[i64],
    opts: DecodeColumnOptions<'_>,
) -> ParquetResult<usize> {
    let DecodeColumnOptions {
        row_lo,
        row_hi,
        column_name,
        row_group_index,
        records_top_rows,
        window,
        offset_index,
        page_index,
        col_index,
        allow_borrowed_varchar,
        want_dict_codes,
        want_aux_only,
        ..
    } = opts;
    let allow_borrowed_varchar = allow_borrowed_varchar || chunk.bytes.is_extents();
    let allow_aux_only =
        can_attempt_aux_only(want_aux_only, true, records_top_rows, col_info, &chunk);
    let allow_dict_codes = !allow_aux_only
        && can_attempt_dict_codes(want_dict_codes, true, records_top_rows, col_info, &chunk);
    if let Some(window) = window {
        if FILL_NULLS {
            return Err(fmt_err!(
                InvalidLayout,
                "a decode that fills the rows a filter skips takes no progress"
            ));
        }
        let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
        let DecodeContext {
            decompress_buffer,
            varchar_slice_buf_pool,
            varchar_slice_page_bufs_scratch: varchar_slice_page_bufs,
            varchar_slice_dict_bufs_scratch: varchar_slice_dict_bufs,
            zstd_dctx,
            copies_varchar_slices,
            ..
        } = ctx;
        bufs.reset_for_decode(varchar_slice_buf_pool);
        let mut top_rows = records_top_rows.then(|| bufs.take_top_rows());
        varchar_slice_page_bufs.clear();
        varchar_slice_dict_bufs.clear();
        let decoded = decode_window(
            &chunk,
            window,
            WindowRows::Filter(rows_filter),
            row_lo,
            row_hi,
            col_info,
            column_name,
            row_group_index,
            bufs,
            &mut top_rows,
            decompress_buffer,
            zstd_dctx,
            offset_index,
            page_index,
            col_index,
            false,
            false,
            allow_borrowed_varchar,
            allow_dict_codes,
            allow_aux_only,
            *copies_varchar_slices,
        )?;
        return finish_chunk_decode(
            is_varchar_slice,
            allow_aux_only,
            false,
            bufs,
            varchar_slice_page_bufs,
            varchar_slice_dict_bufs,
            top_rows,
            decoded,
        );
    }
    let filter_count = rows_filter.len();
    let DecodeContext {
        decompress_buffer,
        dict_decompress_buffer,
        varchar_slice_buf_pool,
        varchar_slice_page_bufs_scratch: varchar_slice_page_bufs,
        varchar_slice_dict_bufs_scratch: varchar_slice_dict_bufs,
        zstd_dctx,
        copies_varchar_slices,
        ..
    } = ctx;

    bufs.reset_for_decode(varchar_slice_buf_pool);
    if row_lo >= row_hi || (!FILL_NULLS && filter_count == 0) {
        bufs.refresh_ptrs()?;
        return Ok(0);
    }
    chunk.bytes.whole()?;
    // the strings that this decode copies out of its pages come as themselves
    let allow_dict_codes = allow_dict_codes && !*copies_varchar_slices;
    let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;

    let mut top_rows = records_top_rows.then(|| bufs.take_top_rows());

    varchar_slice_page_bufs.clear();
    varchar_slice_dict_bufs.clear();

    // O(1) direct seek via validated OffsetIndex on filtered non-windowed decodes.
    let mut direct_attempted = false;
    let direct_result = if let Some(oi) = offset_index.filter(|oi| {
        (chunk.descriptor.max_rep_level > 0 || oi.rg_row_count as i64 == chunk.num_values)
            && oi
                .pages
                .last()
                .is_some_and(|p| p.byte_range().end <= chunk.bytes.len())
    }) {
        let should_seek = if FILL_NULLS {
            let from = oi.pages.partition_point(|p| p.row_end() <= row_lo);
            let to = oi.pages[from..].partition_point(|p| p.first_row_index < row_hi) + from;
            from > 0 || to < oi.pages.len()
        } else {
            !oi.pages.is_empty()
        };
        if should_seek {
            direct_attempted = true;
            try_direct_seek_filtered::<FILL_NULLS>(
                &chunk,
                oi,
                row_lo,
                row_hi,
                rows_filter,
                col_info,
                is_varchar_slice,
                column_name,
                row_group_index,
                bufs,
                &mut top_rows,
                decompress_buffer,
                dict_decompress_buffer,
                varchar_slice_page_bufs,
                varchar_slice_dict_bufs,
                varchar_slice_buf_pool,
                zstd_dctx,
                allow_borrowed_varchar,
                allow_dict_codes,
                allow_aux_only,
            )?
        } else {
            None
        }
    } else {
        None
    };

    if let Some(rc) = direct_result {
        return finish_chunk_decode(
            is_varchar_slice,
            allow_aux_only,
            false,
            bufs,
            varchar_slice_page_bufs,
            varchar_slice_dict_bufs,
            top_rows,
            rc,
        );
    }

    if direct_attempted {
        if let Some(pi) = page_index {
            pi.mark_offset_index_absent(row_group_index, col_index);
        }
        if bufs.borrowed_data
            || bufs.borrowed_dict_bytes
            || bufs.borrowed_varchar_bytes
            || bufs.dict_id != 0
            || !bufs.data_vec.is_empty()
            || !bufs.aux_vec.is_empty()
            || !varchar_slice_page_bufs.is_empty()
            || !varchar_slice_dict_bufs.is_empty()
            || top_rows.as_ref().is_some_and(|tr| !tr.is_empty())
        {
            bufs.reset_for_decode(varchar_slice_buf_pool);
            if let Some(tr) = top_rows.as_mut() {
                tr.clear();
            }
            varchar_slice_page_bufs.clear();
            varchar_slice_dict_bufs.clear();
        }
    }

    let mut page_reader = chunk.pages(0, 0)?;
    let mut ahead = VecDeque::new();
    let use_dict_codes = allow_dict_codes
        && prefetch_for_dict_codes_filtered::<FILL_NULLS>(
            &mut page_reader,
            &mut ahead,
            col_info,
            row_lo,
            row_hi,
            rows_filter,
        )?;
    let mut has_room = false;

    let mut dict = None;
    let mut local_dict_cache = LocalDictCache::Empty;
    let mut dict_len = 0u32;
    let mut page_row_start = 0usize;
    let mut filter_idx = 0usize;

    if ahead.is_empty() && row_lo > 0 {
        page_row_start += page_reader.skip_data_pages(row_lo)?;
    }

    while let Some(page) = next_page(&mut ahead, &mut page_reader)? {
        match page {
            SlicedPage::Dict(dict_page) => {
                local_dict_cache.clear();
                // the headers read ahead showed one dictionary
                debug_assert!(!use_dict_codes || bufs.dict_id == 0);
                if allow_aux_only {
                    let page =
                        decompress_sliced_dict(dict_page, dict_decompress_buffer, zstd_dctx)?;
                    dict = Some(page);
                } else {
                    let is_uncompressed =
                        dict_page.compression == parquet2::compression::Compression::Uncompressed;
                    let copy_uncompressed_dict = is_varchar_slice && !allow_borrowed_varchar;
                    if is_varchar_slice && is_uncompressed && !copy_uncompressed_dict {
                        chunk.bytes.refer();
                        if !use_dict_codes {
                            bufs.borrowed_varchar_bytes = true;
                        }
                    }
                    let page = if is_varchar_slice {
                        decompress_varchar_slice_dict_with_copy(
                            dict_page,
                            copy_uncompressed_dict,
                            varchar_slice_dict_bufs,
                            varchar_slice_buf_pool,
                            bufs,
                            zstd_dctx,
                        )?
                    } else {
                        decompress_sliced_dict(dict_page, dict_decompress_buffer, zstd_dctx)?
                    };
                    if use_dict_codes {
                        let allocator = bufs.data_vec.allocator().clone();
                        let (dict_aux_page, parsed_len) = SharedPage::new_dict_aux(
                            &page,
                            col_info.ascii.unwrap_or(false),
                            &allocator,
                        )?;
                        if is_uncompressed && !copy_uncompressed_dict {
                            bufs.borrowed_dict_bytes = true;
                        }
                        bufs.install_dict_aux(next_dict_id(), dict_aux_page, true);
                        dict_len = parsed_len;
                    }
                    dict = Some(page);
                }
                if ahead.is_empty() && row_lo > page_row_start {
                    page_row_start += page_reader.skip_data_pages(row_lo - page_row_start)?;
                }
            }
            SlicedPage::Data(page) => {
                let page_row_count_opt = sliced_page_row_count(&page, col_info.column_type);
                let points_into_file = is_varchar_slice
                    && !use_dict_codes
                    && !sliced_data_requires_decompression(&page)
                    && varchar_slices_point_into(&page);

                if let Some(page_row_count) = page_row_count_opt {
                    let page_end = page_row_start.checked_add(page_row_count).ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "page_end overflow: {} + {}",
                            page_row_start,
                            page_row_count
                        )
                    })?;
                    if page_end <= row_lo {
                        page_row_start = page_end;
                        continue;
                    }
                    if page_row_start >= row_hi {
                        break;
                    }
                    // a page that holds all rows makes room for them itself
                    if !has_room && page_end < row_hi {
                        has_room = true;
                        if FILL_NULLS {
                            if allow_aux_only {
                                let chunk_rows = usize::try_from(chunk.num_values).unwrap_or(0);
                                let rows = rows_inside(page_row_start..chunk_rows, row_lo, row_hi);
                                pre_reserve_output_buffers(bufs, col_info, rows, false)
                                    .with_context(|_| {
                                        format!(
                                            "could not decode page for column {:?} in row group {}",
                                            column_name, row_group_index,
                                        )
                                    })?;
                            } else {
                                make_room_for_pages(
                                    bufs,
                                    col_info,
                                    &chunk,
                                    &page,
                                    page_row_start,
                                    &mut ahead,
                                    &mut page_reader,
                                    row_lo,
                                    row_hi,
                                    use_dict_codes,
                                )
                                .with_context(|_| {
                                    format!(
                                        "could not decode page for column {:?} in row group {}",
                                        column_name, row_group_index,
                                    )
                                })?;
                            }
                        } else {
                            pre_reserve_output_buffers(
                                bufs,
                                col_info,
                                filter_count,
                                use_dict_codes,
                            )
                            .with_context(|_| {
                                format!(
                                    "could not decode page for column {:?} in row group {}",
                                    column_name, row_group_index,
                                )
                            })?;
                        }
                    }

                    let page_row_hi = page_end.min(row_hi);
                    let page_filter_start = filter_idx;
                    if filter_count - filter_idx <= 64 {
                        while filter_idx < filter_count
                            && (rows_filter[filter_idx] as usize).saturating_add(row_lo)
                                < page_row_hi
                        {
                            filter_idx += 1;
                        }
                    } else {
                        filter_idx += rows_filter[filter_idx..].partition_point(|&r| {
                            (r as usize).saturating_add(row_lo) < page_row_hi
                        });
                    }

                    if FILL_NULLS {
                        let lo = row_lo.saturating_sub(page_row_start);
                        let hi = (row_hi - page_row_start).min(page_row_count);
                        let page_filter = &rows_filter[page_filter_start..filter_idx];
                        if page_filter.is_empty()
                            && (use_dict_codes || is_varchar_slice || top_rows.is_none())
                            && try_fill_empty_filter_nulls(
                                bufs,
                                col_info.column_type,
                                use_dict_codes,
                                hi.saturating_sub(lo),
                            )?
                        {
                            // Skipped page decompression and retained page_buffers allocation.
                        } else if allow_aux_only {
                            let (data_page, full_uncompressed_size) =
                                decompress_sliced_data_aux_only(
                                    &page,
                                    decompress_buffer,
                                    zstd_dctx,
                                )?;
                            let cached_dict_aux = local_dict_cache.get_or_build_for_aux_only(
                                &data_page,
                                dict.as_ref(),
                                col_info,
                            )?;
                            decode_aux_only_filtered_page_rows::<true>(
                                &data_page,
                                full_uncompressed_size,
                                dict.as_ref(),
                                cached_dict_aux,
                                bufs,
                                col_info,
                                page_row_start,
                                page_row_count,
                                row_lo,
                                lo,
                                hi,
                                page_filter,
                                column_name,
                                row_group_index,
                            )?;
                        } else {
                            if points_into_file && allow_borrowed_varchar && !page_filter.is_empty()
                            {
                                chunk.bytes.refer();
                                bufs.borrowed_varchar_bytes = true;
                            }
                            if use_dict_codes {
                                let page =
                                    decompress_sliced_data(&page, decompress_buffer, zstd_dctx)?;
                                decode_dict_codes_page_filtered::<true>(
                                    &page,
                                    dict_len,
                                    bufs,
                                    page_row_start,
                                    page_row_count,
                                    row_lo,
                                    lo,
                                    hi,
                                    page_filter,
                                )
                                .with_context(|_| {
                                    format!(
                                        "could not decode dict codes page for column {:?} in row group {}",
                                        column_name, row_group_index
                                    )
                                })?;
                            } else {
                                let page = decompress_data_page(
                                    is_varchar_slice,
                                    !allow_borrowed_varchar,
                                    &page,
                                    decompress_buffer,
                                    varchar_slice_page_bufs,
                                    varchar_slice_buf_pool,
                                    bufs,
                                    zstd_dctx,
                                )?;
                                let cached_dict = local_dict_cache.get_or_build_for_page(
                                    &page,
                                    dict.as_ref(),
                                    col_info,
                                )?;
                                decode_filtered_page_rows::<true>(
                                    &page,
                                    dict.as_ref(),
                                    cached_dict,
                                    bufs,
                                    col_info,
                                    page_row_start,
                                    page_row_count,
                                    row_lo,
                                    lo,
                                    hi,
                                    page_filter,
                                    top_rows.as_mut(),
                                    column_name,
                                    row_group_index,
                                    None,
                                )?;
                            }
                        }
                    } else if page_filter_start < filter_idx {
                        if allow_aux_only {
                            let (data_page, full_uncompressed_size) =
                                decompress_sliced_data_aux_only(
                                    &page,
                                    decompress_buffer,
                                    zstd_dctx,
                                )?;
                            let cached_dict_aux = local_dict_cache.get_or_build_for_aux_only(
                                &data_page,
                                dict.as_ref(),
                                col_info,
                            )?;
                            decode_aux_only_filtered_page_rows::<false>(
                                &data_page,
                                full_uncompressed_size,
                                dict.as_ref(),
                                cached_dict_aux,
                                bufs,
                                col_info,
                                page_row_start,
                                page_row_count,
                                row_lo,
                                0,
                                0,
                                &rows_filter[page_filter_start..filter_idx],
                                column_name,
                                row_group_index,
                            )?;
                        } else {
                            if points_into_file && allow_borrowed_varchar {
                                chunk.bytes.refer();
                                bufs.borrowed_varchar_bytes = true;
                            }
                            if use_dict_codes {
                                let page =
                                    decompress_sliced_data(&page, decompress_buffer, zstd_dctx)?;
                                decode_dict_codes_page_filtered::<false>(
                                    &page,
                                    dict_len,
                                    bufs,
                                    page_row_start,
                                    page_row_count,
                                    row_lo,
                                    0,
                                    0,
                                    &rows_filter[page_filter_start..filter_idx],
                                )
                                .with_context(|_| {
                                    format!(
                                        "could not decode dict codes page for column {:?} in row group {}",
                                        column_name, row_group_index
                                    )
                                })?;
                            } else {
                                let page = decompress_data_page(
                                    is_varchar_slice,
                                    !allow_borrowed_varchar,
                                    &page,
                                    decompress_buffer,
                                    varchar_slice_page_bufs,
                                    varchar_slice_buf_pool,
                                    bufs,
                                    zstd_dctx,
                                )?;
                                let cached_dict = local_dict_cache.get_or_build_for_page(
                                    &page,
                                    dict.as_ref(),
                                    col_info,
                                )?;
                                decode_filtered_page_rows::<false>(
                                    &page,
                                    dict.as_ref(),
                                    cached_dict,
                                    bufs,
                                    col_info,
                                    page_row_start,
                                    page_row_count,
                                    row_lo,
                                    0,
                                    0,
                                    &rows_filter[page_filter_start..filter_idx],
                                    top_rows.as_mut(),
                                    column_name,
                                    row_group_index,
                                    None,
                                )?;
                            }
                        }
                    }
                    page_row_start = page_end;
                    if page_row_start >= row_hi || (!FILL_NULLS && filter_idx >= filter_count) {
                        break;
                    }
                } else {
                    if page_row_start >= row_hi || (!FILL_NULLS && filter_idx >= filter_count) {
                        break;
                    }

                    let (page, full_uncompressed_size) = if allow_aux_only {
                        decompress_sliced_data_aux_only(&page, decompress_buffer, zstd_dctx)?
                    } else {
                        (
                            decompress_data_page(
                                is_varchar_slice,
                                !allow_borrowed_varchar,
                                &page,
                                decompress_buffer,
                                varchar_slice_page_bufs,
                                varchar_slice_buf_pool,
                                bufs,
                                zstd_dctx,
                            )?,
                            page.uncompressed_size,
                        )
                    };
                    let page_row_count = page_row_count(&page, col_info.column_type)?;
                    let page_end = page_row_start.checked_add(page_row_count).ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "page_end overflow: {} + {}",
                            page_row_start,
                            page_row_count
                        )
                    })?;

                    if page_end <= row_lo {
                        page_row_start = page_end;
                        continue;
                    }

                    let page_row_hi = page_end.min(row_hi);
                    let page_filter_start = filter_idx;
                    if filter_count - filter_idx <= 64 {
                        while filter_idx < filter_count
                            && (rows_filter[filter_idx] as usize).saturating_add(row_lo)
                                < page_row_hi
                        {
                            filter_idx += 1;
                        }
                    } else {
                        filter_idx += rows_filter[filter_idx..].partition_point(|&r| {
                            (r as usize).saturating_add(row_lo) < page_row_hi
                        });
                    }

                    if FILL_NULLS {
                        let lo = row_lo.saturating_sub(page_row_start);
                        let hi = (row_hi - page_row_start).min(page_row_count);
                        if allow_aux_only {
                            let cached_dict_aux = local_dict_cache.get_or_build_for_aux_only(
                                &page,
                                dict.as_ref(),
                                col_info,
                            )?;
                            decode_aux_only_filtered_page_rows::<true>(
                                &page,
                                full_uncompressed_size,
                                dict.as_ref(),
                                cached_dict_aux,
                                bufs,
                                col_info,
                                page_row_start,
                                page_row_count,
                                row_lo,
                                lo,
                                hi,
                                &rows_filter[page_filter_start..filter_idx],
                                column_name,
                                row_group_index,
                            )?;
                        } else {
                            if points_into_file
                                && allow_borrowed_varchar
                                && page_filter_start < filter_idx
                            {
                                chunk.bytes.refer();
                                bufs.borrowed_varchar_bytes = true;
                            }
                            let cached_dict = local_dict_cache.get_or_build_for_page(
                                &page,
                                dict.as_ref(),
                                col_info,
                            )?;
                            decode_filtered_page_rows::<true>(
                                &page,
                                dict.as_ref(),
                                cached_dict,
                                bufs,
                                col_info,
                                page_row_start,
                                page_row_count,
                                row_lo,
                                lo,
                                hi,
                                &rows_filter[page_filter_start..filter_idx],
                                top_rows.as_mut(),
                                column_name,
                                row_group_index,
                                None,
                            )?;
                        }
                    } else if page_filter_start < filter_idx {
                        if allow_aux_only {
                            let cached_dict_aux = local_dict_cache.get_or_build_for_aux_only(
                                &page,
                                dict.as_ref(),
                                col_info,
                            )?;
                            decode_aux_only_filtered_page_rows::<false>(
                                &page,
                                full_uncompressed_size,
                                dict.as_ref(),
                                cached_dict_aux,
                                bufs,
                                col_info,
                                page_row_start,
                                page_row_count,
                                row_lo,
                                0,
                                0,
                                &rows_filter[page_filter_start..filter_idx],
                                column_name,
                                row_group_index,
                            )?;
                        } else {
                            if points_into_file && allow_borrowed_varchar {
                                chunk.bytes.refer();
                                bufs.borrowed_varchar_bytes = true;
                            }
                            let cached_dict = local_dict_cache.get_or_build_for_page(
                                &page,
                                dict.as_ref(),
                                col_info,
                            )?;
                            decode_filtered_page_rows::<false>(
                                &page,
                                dict.as_ref(),
                                cached_dict,
                                bufs,
                                col_info,
                                page_row_start,
                                page_row_count,
                                row_lo,
                                0,
                                0,
                                &rows_filter[page_filter_start..filter_idx],
                                top_rows.as_mut(),
                                column_name,
                                row_group_index,
                                None,
                            )?;
                        }
                    }
                    page_row_start = page_end;
                    if page_row_start >= row_hi || (!FILL_NULLS && filter_idx >= filter_count) {
                        break;
                    }
                }
            }
        };
    }

    finish_chunk_decode(
        is_varchar_slice,
        allow_aux_only,
        false,
        bufs,
        varchar_slice_page_bufs,
        varchar_slice_dict_bufs,
        top_rows,
        if FILL_NULLS {
            page_row_start.min(row_hi).saturating_sub(row_lo)
        } else {
            filter_idx
        },
    )
}

fn fill_null_pattern(vec: &mut AcVec<u8>, pattern: &[u8], count: usize) -> ParquetResult<()> {
    let width = pattern.len();
    let total = count.checked_mul(width).ok_or_else(|| {
        fmt_err!(
            InvalidLayout,
            "null fill size overflow: {} * {}",
            count,
            width
        )
    })?;
    let base = vec.len();
    make_room(vec, total, 1)?;
    // SAFETY: there is room for `total` bytes past the `base` first ones.
    unsafe {
        let mut dst = vec.as_mut_ptr().add(base);
        for _ in 0..count {
            std::ptr::copy_nonoverlapping(pattern.as_ptr(), dst, width);
            dst = dst.add(width);
        }
        vec.set_len(base + total);
    }
    Ok(())
}

/// Fills `count` NULL rows directly into `bufs` for a `FILL_NULLS = true` page whose row
/// filter slice is empty, avoiding page decompression and `VarcharSlice` `page_buffers`
/// retention. Returns `Ok(false)` for column types that need the regular decoder path.
fn try_fill_empty_filter_nulls(
    bufs: &mut ColumnChunkBuffers,
    col_type: ColumnType,
    use_dict_codes: bool,
    count: usize,
) -> ParquetResult<bool> {
    if count == 0 {
        return Ok(true);
    }
    if use_dict_codes {
        let total = count
            .checked_mul(4)
            .ok_or_else(|| fmt_err!(InvalidLayout, "dict codes null fill overflow: {}", count))?;
        let base = bufs.data_vec.len();
        bufs.data_vec.resize(base + total, 0xFF)?;
        return Ok(true);
    }
    const LONG256_NULL: [u8; 32] = [
        0, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0,
        0, 0, 0, 128,
    ];
    match col_type.tag() {
        ColumnTypeTag::VarcharSlice => {
            push_nulls(VarcharSlice { is_ascii: false }, bufs, count)?;
            Ok(true)
        }
        ColumnTypeTag::Varchar => {
            push_nulls(Varchar, bufs, count)?;
            Ok(true)
        }
        ColumnTypeTag::Boolean | ColumnTypeTag::Byte => {
            let base = bufs.data_vec.len();
            bufs.data_vec.resize(base + count, 0)?;
            Ok(true)
        }
        ColumnTypeTag::Short | ColumnTypeTag::Char => {
            let total = count
                .checked_mul(2)
                .ok_or_else(|| fmt_err!(InvalidLayout, "null fill size overflow: {} * 2", count))?;
            let base = bufs.data_vec.len();
            bufs.data_vec.resize(base + total, 0)?;
            Ok(true)
        }
        ColumnTypeTag::IPv4 => {
            let total = count
                .checked_mul(4)
                .ok_or_else(|| fmt_err!(InvalidLayout, "null fill size overflow: {} * 4", count))?;
            let base = bufs.data_vec.len();
            bufs.data_vec.resize(base + total, 0)?;
            Ok(true)
        }
        ColumnTypeTag::GeoByte => {
            let base = bufs.data_vec.len();
            bufs.data_vec.resize(base + count, 0xFF)?;
            Ok(true)
        }
        ColumnTypeTag::GeoShort => {
            let total = count
                .checked_mul(2)
                .ok_or_else(|| fmt_err!(InvalidLayout, "null fill size overflow: {} * 2", count))?;
            let base = bufs.data_vec.len();
            bufs.data_vec.resize(base + total, 0xFF)?;
            Ok(true)
        }
        ColumnTypeTag::GeoInt => {
            let total = count
                .checked_mul(4)
                .ok_or_else(|| fmt_err!(InvalidLayout, "null fill size overflow: {} * 4", count))?;
            let base = bufs.data_vec.len();
            bufs.data_vec.resize(base + total, 0xFF)?;
            Ok(true)
        }
        ColumnTypeTag::GeoLong => {
            let total = count
                .checked_mul(8)
                .ok_or_else(|| fmt_err!(InvalidLayout, "null fill size overflow: {} * 8", count))?;
            let base = bufs.data_vec.len();
            bufs.data_vec.resize(base + total, 0xFF)?;
            Ok(true)
        }
        ColumnTypeTag::Decimal8 => {
            let base = bufs.data_vec.len();
            bufs.data_vec.resize(base + count, i8::MIN as u8)?;
            Ok(true)
        }
        ColumnTypeTag::Decimal16 => {
            fill_null_pattern(&mut bufs.data_vec, &DECIMAL16_NULL, count)?;
            Ok(true)
        }
        ColumnTypeTag::Int | ColumnTypeTag::Symbol | ColumnTypeTag::Decimal32 => {
            fill_null_pattern(&mut bufs.data_vec, &i32::MIN.to_le_bytes(), count)?;
            Ok(true)
        }
        ColumnTypeTag::Long
        | ColumnTypeTag::Date
        | ColumnTypeTag::Timestamp
        | ColumnTypeTag::Decimal64 => {
            fill_null_pattern(&mut bufs.data_vec, &i64::MIN.to_le_bytes(), count)?;
            Ok(true)
        }
        ColumnTypeTag::Float => {
            fill_null_pattern(&mut bufs.data_vec, &nulls::FLOAT.to_le_bytes(), count)?;
            Ok(true)
        }
        ColumnTypeTag::Double => {
            fill_null_pattern(&mut bufs.data_vec, &nulls::DOUBLE.to_le_bytes(), count)?;
            Ok(true)
        }
        ColumnTypeTag::Uuid | ColumnTypeTag::Long128 => {
            fill_null_pattern(&mut bufs.data_vec, &nulls::UUID.to_le_bytes(), count)?;
            Ok(true)
        }
        ColumnTypeTag::Decimal128 => {
            fill_null_pattern(&mut bufs.data_vec, &DECIMAL128_NULL, count)?;
            Ok(true)
        }
        ColumnTypeTag::Decimal256 => {
            fill_null_pattern(&mut bufs.data_vec, &DECIMAL256_NULL, count)?;
            Ok(true)
        }
        ColumnTypeTag::Long256 => {
            fill_null_pattern(&mut bufs.data_vec, &LONG256_NULL, count)?;
            Ok(true)
        }
        ColumnTypeTag::String | ColumnTypeTag::Binary | ColumnTypeTag::Array => Ok(false),
    }
}

#[allow(clippy::too_many_arguments)]
fn decompress_data_page<'a>(
    is_varchar_slice: bool,
    copy_uncompressed: bool,
    page: &'a parquet2::read::SlicedDataPage<'a>,
    decompress_buffer: &'a mut Vec<u8>,
    varchar_slice_page_bufs: &'a mut Vec<Vec<u8>>,
    varchar_slice_buf_pool: &mut PageBufferPool,
    bufs: &mut ColumnChunkBuffers,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<crate::parquet_read::page::DataPage<'a>> {
    if is_varchar_slice {
        decompress_varchar_slice_data_with_copy(
            page,
            copy_uncompressed,
            decompress_buffer,
            varchar_slice_page_bufs,
            varchar_slice_buf_pool,
            bufs,
            zstd_dctx,
        )
    } else {
        decompress_sliced_data(page, decompress_buffer, zstd_dctx)
    }
}

fn finish_varchar_slice(
    is_varchar_slice: bool,
    defer_fixup: bool,
    bufs: &mut ColumnChunkBuffers,
    varchar_slice_page_bufs: &mut Vec<Vec<u8>>,
    varchar_slice_dict_bufs: &mut Vec<Vec<u8>>,
) {
    if is_varchar_slice {
        if !defer_fixup && bufs.dict_id == 0 && !bufs.data_vec.is_empty() {
            fixup_varchar_slice_spill_pointers(bufs);
        }
        // Move dict buffers in too -- aux entries from
        // RleDictVarcharSliceDecoder hold raw pointers into them and
        // require them to outlive the column chunk decode.
        bufs.page_buffers.append(varchar_slice_page_bufs);
        bufs.page_buffers.append(varchar_slice_dict_bufs);
    }
}

#[cfg(test)]
mod tests {
    use super::{reconstruct_descriptor, ColumnChunk};
    use parquet2::schema::types::PhysicalType;
    use parquet2::schema::Repetition;

    use std::io::Cursor;
    use std::sync::Arc;

    use parquet::basic::Repetition as P1Repetition;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::format::KeyValue;
    use parquet::schema::types::Type;
    use parquet2::read::read_metadata_with_size;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};

    use crate::allocator::TestAllocatorState;
    use crate::parquet::qdb_metadata::QdbMetaCol;
    use crate::parquet_read::{ColumnChunkBuffers, DecodeContext};

    /// Write a parquet file containing a single REQUIRED INT64 column
    /// with values `0, 1, 2, ..., row_count - 1`.
    fn write_i64_parquet(row_count: usize) -> Vec<u8> {
        let data: Vec<i64> = (0..row_count as i64).collect();
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(
                    Type::primitive_type_builder("col", parquet::basic::Type::INT64)
                        .with_repetition(P1Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_2_0)
                .set_dictionary_enabled(false)
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    "questdb".to_string(),
                    format!(
                        r#"{{"version":1,"schema":[{{"column_type":{},"column_top":0}}]}}"#,
                        ColumnTypeTag::Long as u8
                    ),
                )]))
                .build(),
        );

        let mut cursor = Cursor::new(Vec::new());
        let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        if let Some(mut col) = rg.next_column().unwrap() {
            col.typed::<Int64Type>()
                .write_batch(&data, None, None)
                .unwrap();
            col.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        cursor.into_inner()
    }

    /// Decode a row range `[row_lo, row_hi)` from the first (and only) column
    /// of the given parquet buffer. Returns the raw decoded data bytes.
    fn decode_row_range(buf: &[u8], row_lo: usize, row_hi: usize) -> Vec<u8> {
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf.len() as u64);
        decode_row_range_in(&mut ctx, buf, row_lo, row_hi)
    }

    /// `decode_row_range` with a decode context the caller keeps across decodes.
    fn decode_row_range_in(
        ctx: &mut DecodeContext,
        buf: &[u8],
        row_lo: usize,
        row_hi: usize,
    ) -> Vec<u8> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf_len = buf.len() as u64;

        let mut cursor = Cursor::new(buf);
        let metadata = read_metadata_with_size(&mut cursor, buf_len).unwrap();
        let schema_col = &metadata.schema_descr.columns()[0];
        let desc = &schema_col.descriptor;
        let prim = &desc.primitive_type;

        let descriptor = super::reconstruct_descriptor(
            2, // Int64
            0,
            desc.max_rep_level as u8,
            desc.max_def_level as u8,
            prim.field_info.repetition,
        );

        let rg = &metadata.row_groups[0];
        let chunk = &rg.columns()[0];
        let (col_start, col_len) = chunk.byte_range();
        let compression = chunk.compression();
        let num_values = chunk.num_values();

        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Long, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        let mut bufs = ColumnChunkBuffers::new(allocator);

        let col_start = col_start as usize;
        let col_len = col_len as usize;
        super::decode_column_chunk_with_params(
            ctx,
            &mut bufs,
            ColumnChunk {
                bytes: buf[col_start..col_start + col_len].into(),
                compression,
                descriptor,
                num_values,
            },
            col_info,
            row_lo,
            row_hi,
            "col",
            0,
            true,
            false,
            None,
        )
        .unwrap();

        bufs.data_vec.to_vec()
    }

    /// Interpret a byte slice as a sequence of little-endian i64 values.
    fn read_i64s(data: &[u8]) -> Vec<i64> {
        assert_eq!(data.len() % 8, 0, "data length must be a multiple of 8");
        data.as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect()
    }

    #[test]
    fn reconstruct_boolean() {
        let desc = reconstruct_descriptor(0, 0, 0, 1, Repetition::Optional);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Boolean);
    }

    #[test]
    fn reconstruct_int32() {
        let desc = reconstruct_descriptor(1, 0, 0, 1, Repetition::Required);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Int32);
    }

    #[test]
    fn reconstruct_int64() {
        let desc = reconstruct_descriptor(2, 0, 0, 0, Repetition::Required);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Int64);
    }

    #[test]
    fn reconstruct_int96() {
        let desc = reconstruct_descriptor(3, 0, 0, 1, Repetition::Optional);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Int96);
    }

    #[test]
    fn reconstruct_float() {
        let desc = reconstruct_descriptor(4, 0, 0, 1, Repetition::Optional);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Float);
    }

    #[test]
    fn reconstruct_double() {
        let desc = reconstruct_descriptor(5, 0, 0, 0, Repetition::Required);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Double);
    }

    #[test]
    fn reconstruct_byte_array() {
        let desc = reconstruct_descriptor(6, 0, 0, 1, Repetition::Optional);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::ByteArray);
    }

    #[test]
    fn reconstruct_flba_16() {
        let desc = reconstruct_descriptor(7, 16, 0, 1, Repetition::Optional);
        assert_eq!(
            desc.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(16)
        );
    }

    #[test]
    fn reconstruct_flba_32() {
        let desc = reconstruct_descriptor(7, 32, 0, 1, Repetition::Optional);
        assert_eq!(
            desc.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(32)
        );
    }

    #[test]
    fn reconstruct_flba_arbitrary() {
        let desc = reconstruct_descriptor(7, 5, 0, 0, Repetition::Required);
        assert_eq!(
            desc.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(5)
        );
    }

    #[test]
    fn reconstruct_invalid_phys_fallback() {
        let desc = reconstruct_descriptor(99, 0, 0, 0, Repetition::Required);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Int64);
    }

    #[test]
    fn reconstruct_logical_converted_always_none() {
        let type_ids: &[(u8, PhysicalType)] = &[
            (0, PhysicalType::Boolean),
            (1, PhysicalType::Int32),
            (2, PhysicalType::Int64),
            (3, PhysicalType::Int96),
            (4, PhysicalType::Float),
            (5, PhysicalType::Double),
            (6, PhysicalType::ByteArray),
            (7, PhysicalType::FixedLenByteArray(12)),
        ];
        for &(phys_id, ref expected_phys) in type_ids {
            let flba_len = if phys_id == 7 { 12 } else { 0 };
            let desc = reconstruct_descriptor(phys_id, flba_len, 0, 0, Repetition::Required);
            assert_eq!(&desc.primitive_type.physical_type, expected_phys);
            assert!(
                desc.primitive_type.logical_type.is_none(),
                "logical_type should be None for phys_id={}",
                phys_id
            );
            assert!(
                desc.primitive_type.converted_type.is_none(),
                "converted_type should be None for phys_id={}",
                phys_id
            );
        }
    }

    #[test]
    fn reconstruct_preserves_rep_def_leaves_name_empty() {
        // rep=2, def=3
        let desc = reconstruct_descriptor(2, 0, 2, 3, Repetition::Repeated);
        assert_eq!(desc.max_rep_level, 2);
        assert_eq!(desc.max_def_level, 3);
        // The decode path never reads the name, so it is left empty.
        assert!(desc.primitive_type.field_info.name.is_empty());
        assert_eq!(
            desc.primitive_type.field_info.repetition,
            Repetition::Repeated
        );

        // rep=0, def=0, Required
        let desc = reconstruct_descriptor(1, 0, 0, 0, Repetition::Required);
        assert_eq!(desc.max_rep_level, 0);
        assert_eq!(desc.max_def_level, 0);
        assert!(desc.primitive_type.field_info.name.is_empty());
        assert_eq!(
            desc.primitive_type.field_info.repetition,
            Repetition::Required
        );

        // rep=1, def=1, Optional
        let desc = reconstruct_descriptor(5, 0, 1, 1, Repetition::Optional);
        assert_eq!(desc.max_rep_level, 1);
        assert_eq!(desc.max_def_level, 1);
        assert!(desc.primitive_type.field_info.name.is_empty());
        assert_eq!(
            desc.primitive_type.field_info.repetition,
            Repetition::Optional
        );

        // field_info.id is always None
        assert!(desc.primitive_type.field_info.id.is_none());
    }

    #[test]
    fn reconstruct_flba_zero_and_negative_length() {
        let desc = reconstruct_descriptor(7, 0, 0, 0, Repetition::Required);
        assert_eq!(
            desc.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(0)
        );
        let neg = reconstruct_descriptor(7, -16, 0, 0, Repetition::Required);
        assert_eq!(
            neg.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(0)
        );
    }

    #[test]
    fn row_range_single_first_row() {
        let buf = write_i64_parquet(10);
        let data = decode_row_range(&buf, 0, 1);
        assert_eq!(data.len(), 8, "expected exactly 1 i64 (8 bytes)");
        let values = read_i64s(&data);
        assert_eq!(values, vec![0i64]);
    }

    #[test]
    fn row_range_single_last_row() {
        let row_count = 10usize;
        let buf = write_i64_parquet(row_count);
        let data = decode_row_range(&buf, row_count - 1, row_count);
        assert_eq!(data.len(), 8, "expected exactly 1 i64 (8 bytes)");
        let values = read_i64s(&data);
        assert_eq!(values, vec![(row_count - 1) as i64]);
    }

    #[test]
    fn row_range_middle_slice() {
        let buf = write_i64_parquet(20);
        let data = decode_row_range(&buf, 5, 10);
        assert_eq!(data.len(), 5 * 8, "expected 5 i64 values (40 bytes)");
        let values = read_i64s(&data);
        assert_eq!(values, vec![5, 6, 7, 8, 9]);
    }

    // A REQUIRED INT64 column of `0..row_count` in pages of `page_rows` rows, as `version` pages,
    // optionally with a dictionary, compressed with `compression`.
    fn write_paged_i64_parquet(
        row_count: usize,
        page_rows: usize,
        version: WriterVersion,
        is_dictionary: bool,
        compression: parquet::basic::Compression,
    ) -> Vec<u8> {
        let data: Vec<i64> = (0..row_count as i64).map(|v| v % 1000).collect();
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(
                    Type::primitive_type_builder("col", parquet::basic::Type::INT64)
                        .with_repetition(P1Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(version)
                .set_dictionary_enabled(is_dictionary)
                .set_data_page_row_count_limit(page_rows)
                .set_write_batch_size(page_rows)
                .set_compression(compression)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        if let Some(mut col) = rg.next_column().unwrap() {
            for batch in data.chunks(page_rows) {
                col.typed::<Int64Type>()
                    .write_batch(batch, None, None)
                    .unwrap();
            }
            col.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        cursor.into_inner()
    }

    fn data_page_count(buf: &[u8]) -> usize {
        let mut cursor = Cursor::new(buf);
        let metadata = read_metadata_with_size(&mut cursor, buf.len() as u64).unwrap();
        let chunk = &metadata.row_groups[0].columns()[0];
        parquet2::read::SlicePageReader::new(buf, chunk, 1 << 20)
            .unwrap()
            .filter(|p| matches!(p, Ok(parquet2::read::SlicedPage::Data(_))))
            .count()
    }

    #[test]
    fn row_ranges_of_a_paged_chunk_decode_their_rows() {
        let row_count = 100usize;
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for is_dictionary in [false, true] {
                let buf = write_paged_i64_parquet(
                    row_count,
                    8,
                    version,
                    is_dictionary,
                    parquet::basic::Compression::UNCOMPRESSED,
                );
                assert!(
                    data_page_count(&buf) >= 12,
                    "{version:?} dict {is_dictionary}"
                );
                for lo in 0..=row_count {
                    for hi in [lo, lo + 1, lo + 7, lo + 8, lo + 9, lo + 33, row_count] {
                        let hi = hi.min(row_count);
                        let values = read_i64s(&decode_row_range(&buf, lo, hi));
                        let expected: Vec<i64> = (lo as i64..hi as i64).map(|v| v % 1000).collect();
                        assert_eq!(
                            values, expected,
                            "{version:?} dict {is_dictionary} rows [{lo}, {hi})"
                        );
                    }
                }
            }
        }
    }

    fn has_compressed_page(buf: &[u8]) -> bool {
        let mut cursor = Cursor::new(buf);
        let metadata = read_metadata_with_size(&mut cursor, buf.len() as u64).unwrap();
        let chunk = &metadata.row_groups[0].columns()[0];
        parquet2::read::SlicePageReader::new(buf, chunk, 1 << 20)
            .unwrap()
            .any(|page| match page.unwrap() {
                parquet2::read::SlicedPage::Dict(dict) => {
                    dict.compression != parquet2::compression::Compression::Uncompressed
                }
                parquet2::read::SlicedPage::Data(data) => {
                    crate::parquet_read::decode::sliced_data_requires_decompression(&data)
                }
            })
    }

    #[test]
    fn compressed_chunks_decode_with_one_zstd_context_per_decode_context() {
        use crate::parquet_read::decompress::ZSTD_DCTX_CREATED;
        use parquet::basic::{Compression as P1Compression, ZstdLevel};

        let row_count = 100usize;
        let zstd = P1Compression::ZSTD(ZstdLevel::default());
        for compression in [zstd, P1Compression::LZ4_RAW, P1Compression::SNAPPY] {
            for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
                for is_dictionary in [false, true] {
                    let label = format!("{compression:?} {version:?} dict {is_dictionary}");
                    let buf =
                        write_paged_i64_parquet(row_count, 8, version, is_dictionary, compression);
                    assert!(data_page_count(&buf) >= 12, "{label}");
                    ZSTD_DCTX_CREATED.set(0);
                    let mut ctx = DecodeContext::new(buf.as_ptr(), buf.len() as u64);
                    for (lo, hi) in [(0, row_count), (37, 61), (row_count - 1, row_count)] {
                        let values = read_i64s(&decode_row_range_in(&mut ctx, &buf, lo, hi));
                        let expected: Vec<i64> = (lo as i64..hi as i64).map(|v| v % 1000).collect();
                        assert_eq!(values, expected, "{label} rows [{lo}, {hi})");
                    }
                    // The writer stores a V2 page uncompressed when compression does not shrink it.
                    let has_zstd_page = compression == zstd && has_compressed_page(&buf);
                    if compression == zstd && version == WriterVersion::PARQUET_1_0 {
                        assert!(has_zstd_page, "{label}");
                    }
                    assert_eq!(
                        ZSTD_DCTX_CREATED.get(),
                        usize::from(has_zstd_page),
                        "{label}"
                    );
                    assert_eq!(ctx.zstd_dctx.is_some(), has_zstd_page, "{label}");
                }
            }
        }
    }

    // A chunk of `page_count` uncompressed V1 INT64 data pages of `page_rows` values each,
    // optionally preceded by a PLAIN dictionary page. Data page `bad_page` declares an encoding
    // that no reader of its full header accepts.
    fn build_handmade_chunk(
        page_count: usize,
        page_rows: i32,
        bad_page: usize,
        dict_data_encoding: Option<parquet_format_safe::Encoding>,
    ) -> Vec<u8> {
        use parquet2::encoding::hybrid_rle::encode_u32;
        use parquet2::read::levels::get_bit_width;
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{
            DataPageHeader, DictionaryPageHeader, Encoding, PageHeader, PageType,
        };

        let mut out = Vec::new();
        let write_page = |out: &mut Vec<u8>, header: &PageHeader, body: &[u8]| {
            let mut protocol = TCompactOutputProtocol::new(&mut *out);
            header.write_to_out_protocol(&mut protocol).unwrap();
            out.extend_from_slice(body);
        };

        let total_rows = page_count * page_rows as usize;
        // Offset dictionary values so RLE_DICTIONARY decodes verify the dictionary was applied.
        let value_offset = if dict_data_encoding.is_some() {
            1000
        } else {
            0
        };

        if dict_data_encoding.is_some() {
            let dict_body: Vec<u8> = (0..total_rows as i64)
                .flat_map(|i| (value_offset + i).to_le_bytes())
                .collect();
            let dict_header = PageHeader {
                type_: PageType::DICTIONARY_PAGE,
                uncompressed_page_size: dict_body.len() as i32,
                compressed_page_size: dict_body.len() as i32,
                crc: None,
                data_page_header: None,
                index_page_header: None,
                dictionary_page_header: Some(DictionaryPageHeader {
                    num_values: total_rows as i32,
                    encoding: Encoding::PLAIN,
                    is_sorted: None,
                }),
                data_page_header_v2: None,
            };
            write_page(&mut out, &dict_header, &dict_body);
        }

        let data_encoding = dict_data_encoding.unwrap_or(Encoding::PLAIN);
        for page in 0..page_count {
            let base = page * page_rows as usize;
            let body: Vec<u8> = if data_encoding == Encoding::RLE_DICTIONARY {
                let indices = base as u32..(base + page_rows as usize) as u32;
                let bit_width = get_bit_width(total_rows.saturating_sub(1) as i16);
                let mut buf = vec![bit_width as u8];
                encode_u32(&mut buf, indices, page_rows as usize, bit_width).unwrap();
                buf
            } else {
                (base..base + page_rows as usize)
                    .flat_map(|i| (value_offset + i as i64).to_le_bytes())
                    .collect()
            };
            let header = PageHeader {
                type_: PageType::DATA_PAGE,
                uncompressed_page_size: body.len() as i32,
                compressed_page_size: body.len() as i32,
                crc: None,
                data_page_header: Some(DataPageHeader {
                    num_values: page_rows,
                    encoding: if page == bad_page {
                        Encoding(99)
                    } else {
                        data_encoding
                    },
                    definition_level_encoding: Encoding::RLE,
                    repetition_level_encoding: Encoding::RLE,
                    statistics: None,
                }),
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: None,
            };
            write_page(&mut out, &header, &body);
        }
        out
    }

    fn handmade_chunk(page_count: usize, page_rows: i32, bad_page: usize) -> Vec<u8> {
        build_handmade_chunk(page_count, page_rows, bad_page, None)
    }

    fn handmade_dict_chunk(
        page_count: usize,
        page_rows: i32,
        bad_page: usize,
        data_encoding: parquet_format_safe::Encoding,
    ) -> Vec<u8> {
        build_handmade_chunk(page_count, page_rows, bad_page, Some(data_encoding))
    }

    fn decode_handmade_with_count(
        chunk: &[u8],
        total: i64,
        row_lo: usize,
        row_hi: usize,
    ) -> crate::parquet::error::ParquetResult<(usize, Vec<i64>)> {
        let tas = TestAllocatorState::new();
        let mut ctx = DecodeContext::new(chunk.as_ptr(), chunk.len() as u64);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let decoded = super::decode_column_chunk_with_params(
            &mut ctx,
            &mut bufs,
            ColumnChunk {
                bytes: chunk.into(),
                compression: parquet2::compression::Compression::Uncompressed,
                descriptor: reconstruct_descriptor(2, 0, 0, 0, Repetition::Required),
                num_values: total,
            },
            QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Long, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            },
            row_lo,
            row_hi,
            "col",
            0,
            true,
            false,
            None,
        )?;
        Ok((decoded, read_i64s(&bufs.data_vec)))
    }

    fn decode_handmade(
        chunk: &[u8],
        total: i64,
        row_lo: usize,
        row_hi: usize,
    ) -> crate::parquet::error::ParquetResult<Vec<i64>> {
        decode_handmade_with_count(chunk, total, row_lo, row_hi).map(|(_, values)| values)
    }

    #[test]
    fn row_range_skips_the_pages_before_it_without_reading_their_full_headers() {
        // Page 1 has a header that a full read rejects: a range past it decodes, because the
        // decode reaches its first page through the headers' row counts alone.
        let chunk = handmade_chunk(5, 10, 1);
        assert_eq!(
            decode_handmade(&chunk, 50, 20, 30).unwrap(),
            (20..30).collect::<Vec<i64>>()
        );
        assert_eq!(
            decode_handmade(&chunk, 50, 45, 50).unwrap(),
            (45..50).collect::<Vec<i64>>()
        );
        assert!(decode_handmade(&chunk, 50, 10, 20).is_err());
        assert!(decode_handmade(&chunk, 50, 5, 15).is_err());
    }

    #[test]
    fn row_range_skips_pages_after_dictionary_page_without_reading_their_full_headers() {
        use parquet_format_safe::Encoding;

        // `skip_data_pages` before the loop stops at the dictionary page; only the skip right
        // after it bypasses page 1's corrupt header.
        for encoding in [Encoding::PLAIN, Encoding::RLE_DICTIONARY] {
            let chunk = handmade_dict_chunk(5, 10, 1, encoding);
            assert_eq!(
                decode_handmade(&chunk, 50, 20, 30).unwrap(),
                (1020..1030).collect::<Vec<i64>>(),
                "{encoding:?}"
            );
            assert_eq!(
                decode_handmade(&chunk, 50, 45, 50).unwrap(),
                (1045..1050).collect::<Vec<i64>>(),
                "{encoding:?}"
            );
            assert!(decode_handmade(&chunk, 50, 10, 20).is_err(), "{encoding:?}");
            assert!(decode_handmade(&chunk, 50, 5, 15).is_err(), "{encoding:?}");
        }
    }

    fn decode_handmade_filtered_with_count<const FILL_NULLS: bool>(
        chunk: &[u8],
        total: i64,
        row_lo: usize,
        row_hi: usize,
        rows_filter: &[i64],
    ) -> crate::parquet::error::ParquetResult<(usize, Vec<i64>)> {
        let tas = TestAllocatorState::new();
        let mut ctx = DecodeContext::new(chunk.as_ptr(), chunk.len() as u64);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let decoded = super::decode_column_chunk_filtered_with_params::<FILL_NULLS>(
            &mut ctx,
            &mut bufs,
            ColumnChunk {
                bytes: chunk.into(),
                compression: parquet2::compression::Compression::Uncompressed,
                descriptor: reconstruct_descriptor(2, 0, 0, 0, Repetition::Required),
                num_values: total,
            },
            QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Long, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            },
            row_lo,
            row_hi,
            rows_filter,
            "col",
            0,
            false,
            None,
        )?;
        Ok((decoded, read_i64s(&bufs.data_vec)))
    }

    fn expected_null_filled(len: usize, entries: &[(usize, i64)]) -> Vec<i64> {
        let mut out = vec![i64::MIN; len];
        for &(idx, val) in entries {
            out[idx] = val;
        }
        out
    }

    #[test]
    fn filtered_row_range_skips_the_pages_before_it_without_reading_their_full_headers() {
        let chunk = handmade_chunk(5, 10, 1);
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 20, 40, &[1, 5, 12, 19])
                .unwrap(),
            (4, vec![21, 25, 32, 39])
        );
        assert!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 10, 30, &[1, 15]).is_err()
        );
    }

    #[test]
    fn filtered_row_range_skips_pages_after_dictionary_page_without_reading_their_full_headers() {
        use parquet_format_safe::Encoding;

        for encoding in [Encoding::PLAIN, Encoding::RLE_DICTIONARY] {
            let chunk = handmade_dict_chunk(5, 10, 1, encoding);
            assert_eq!(
                decode_handmade_filtered_with_count::<false>(&chunk, 50, 20, 40, &[1, 5, 12, 19])
                    .unwrap(),
                (4, vec![1021, 1025, 1032, 1039]),
                "{encoding:?}"
            );
            assert_eq!(
                decode_handmade_filtered_with_count::<true>(&chunk, 50, 25, 45, &[0, 5, 19])
                    .unwrap(),
                (
                    20,
                    expected_null_filled(20, &[(0, 1025), (5, 1030), (19, 1044)]),
                ),
                "{encoding:?}"
            );
            assert!(
                decode_handmade_filtered_with_count::<false>(&chunk, 50, 10, 30, &[1, 15]).is_err(),
                "{encoding:?}"
            );
            assert!(
                decode_handmade_filtered_with_count::<true>(&chunk, 50, 10, 30, &[1, 15]).is_err(),
                "{encoding:?}"
            );
        }
    }

    #[test]
    fn row_range_stops_at_its_last_page() {
        // Page 3 has a header that a full read rejects: a range that ends before it decodes.
        let chunk = handmade_chunk(5, 10, 3);
        assert_eq!(
            decode_handmade(&chunk, 50, 0, 30).unwrap(),
            (0..30).collect::<Vec<i64>>()
        );
        assert_eq!(
            decode_handmade(&chunk, 50, 12, 18).unwrap(),
            (12..18).collect::<Vec<i64>>()
        );
        assert!(decode_handmade(&chunk, 50, 25, 31).is_err());
    }

    #[test]
    fn filtered_row_range_stops_at_row_hi() {
        // Page 3 (rows 30..40) has a corrupt header: both filtered modes stop at row_hi <= 30
        // without calling page_reader.next() on page 3.
        let chunk = handmade_chunk(5, 10, 3);

        assert_eq!(
            decode_handmade_filtered_with_count::<true>(&chunk, 50, 0, 30, &[1, 15, 29]).unwrap(),
            (30, expected_null_filled(30, &[(1, 1), (15, 15), (29, 29)]))
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<true>(&chunk, 50, 12, 28, &[0, 5]).unwrap(),
            (16, expected_null_filled(16, &[(0, 12), (5, 17)]))
        );
        assert!(decode_handmade_filtered_with_count::<true>(&chunk, 50, 25, 31, &[0]).is_err());

        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 0, 30, &[1, 15, 29]).unwrap(),
            (3, vec![1, 15, 29])
        );
        // Filter entry past row_hi leaves filter_idx < filter_count, so the page_row_start >=
        // row_hi break alone prevents reading corrupt page 3.
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 0, 30, &[1, 15, 29, 35])
                .unwrap(),
            (3, vec![1, 15, 29])
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 12, 28, &[0, 15]).unwrap(),
            (2, vec![12, 27])
        );
        assert!(decode_handmade_filtered_with_count::<false>(&chunk, 50, 25, 35, &[0, 6]).is_err());
    }

    #[test]
    fn filtered_skip_stops_after_last_matched_row() {
        // Page 2 (rows 20..30) has a corrupt header still inside [row_lo, row_hi):
        // FILL_NULLS = false stops right after page 1 once it decodes all matched rows.
        let chunk = handmade_chunk(5, 10, 2);

        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 0, 50, &[2, 15]).unwrap(),
            (2, vec![2, 15])
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 10, 50, &[0, 9]).unwrap(),
            (2, vec![10, 19])
        );
        // FILL_NULLS = true still needs pages up to row_hi = 50, so it hits corrupt page 2.
        assert!(decode_handmade_filtered_with_count::<true>(&chunk, 50, 0, 50, &[2, 15]).is_err());
        assert!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 0, 50, &[2, 15, 25]).is_err()
        );
    }

    #[test]
    fn empty_range_and_empty_filter_do_not_read_corrupt_pages() {
        let corrupt_header = handmade_chunk(3, 10, 0);
        let garbage = [0xFFu8; 16];

        for chunk in [&corrupt_header[..], &garbage[..]] {
            for (lo, hi) in [(0, 0), (10, 10), (15, 10)] {
                assert_eq!(
                    decode_handmade_with_count(chunk, 30, lo, hi).unwrap(),
                    (0, vec![])
                );
                assert_eq!(
                    decode_handmade_filtered_with_count::<true>(chunk, 30, lo, hi, &[]).unwrap(),
                    (0, vec![])
                );
                assert_eq!(
                    decode_handmade_filtered_with_count::<true>(chunk, 30, lo, hi, &[0]).unwrap(),
                    (0, vec![])
                );
                assert_eq!(
                    decode_handmade_filtered_with_count::<false>(chunk, 30, lo, hi, &[0]).unwrap(),
                    (0, vec![])
                );
            }
            assert_eq!(
                decode_handmade_filtered_with_count::<false>(chunk, 30, 10, 30, &[]).unwrap(),
                (0, vec![])
            );
        }

        // Empty range honors reset_bufs: false preserves prior data, true clears it.
        let valid = handmade_chunk(2, 5, usize::MAX);
        let tas = TestAllocatorState::new();
        let mut ctx = DecodeContext::new(valid.as_ptr(), valid.len() as u64);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Long, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };
        let mut decode = |bufs: &mut ColumnChunkBuffers, chunk: &[u8], lo, hi, reset_bufs| {
            super::decode_column_chunk_with_params(
                &mut ctx,
                bufs,
                ColumnChunk {
                    bytes: chunk.into(),
                    compression: parquet2::compression::Compression::Uncompressed,
                    descriptor: reconstruct_descriptor(2, 0, 0, 0, Repetition::Required),
                    num_values: 10,
                },
                col_info,
                lo,
                hi,
                "col",
                0,
                reset_bufs,
                false,
                None,
            )
            .unwrap()
        };

        assert_eq!(decode(&mut bufs, &valid, 0, 3, true), 3);
        assert_eq!(read_i64s(&bufs.data_vec), vec![0, 1, 2]);

        assert_eq!(decode(&mut bufs, &garbage, 5, 5, false), 0);
        assert_eq!(read_i64s(&bufs.data_vec), vec![0, 1, 2]);
        assert_eq!(bufs.data_size, 3 * 8);

        assert_eq!(decode(&mut bufs, &garbage, 5, 5, true), 0);
        assert!(bufs.data_vec.is_empty());
        assert_eq!(bufs.data_size, 0);
    }

    #[test]
    fn partial_range_returns_decoded_row_count() {
        let chunk = handmade_chunk(5, 10, usize::MAX);

        for (lo, hi, expected) in [
            (0, 50, 0..50),
            (0, 1, 0..1),
            (12, 18, 12..18),
            (12, 35, 12..35),
            (35, 100, 35..50),
            (60, 70, 0..0),
        ] {
            assert_eq!(
                decode_handmade_with_count(&chunk, 50, lo, hi).unwrap(),
                (expected.len(), expected.map(|v| v as i64).collect())
            );
        }

        assert_eq!(
            decode_handmade_filtered_with_count::<true>(&chunk, 50, 35, 100, &[0, 5]).unwrap(),
            (15, expected_null_filled(15, &[(0, 35), (5, 40)]))
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 35, 100, &[0, 5, 20]).unwrap(),
            (2, vec![35, 40])
        );
        // Filter partitioning clamps to mid-page row_hi even when the page holds the extra row.
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 35, 45, &[0, 5, 12]).unwrap(),
            (2, vec![35, 40])
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<true>(&chunk, 50, 35, 45, &[0, 5, 12]).unwrap(),
            (10, expected_null_filled(10, &[(0, 35), (5, 40)]))
        );
    }

    #[test]
    fn truncated_column_chunk_returns_error() {
        let buf = write_i64_parquet(5);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf_len = buf.len() as u64;

        let mut cursor = Cursor::new(&*buf);
        let metadata = read_metadata_with_size(&mut cursor, buf_len).unwrap();
        let schema_col = &metadata.schema_descr.columns()[0];
        let desc = &schema_col.descriptor;
        let prim = &desc.primitive_type;

        let descriptor = super::reconstruct_descriptor(
            2,
            0,
            desc.max_rep_level as u8,
            desc.max_def_level as u8,
            prim.field_info.repetition,
        );

        let rg = &metadata.row_groups[0];
        let chunk = &rg.columns()[0];
        let (col_start, col_len) = chunk.byte_range();
        let compression = chunk.compression();
        let num_values = chunk.num_values();

        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Long, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        // Truncate the column chunk so the page reader can't parse a full page.
        let full = &buf[col_start as usize..col_start as usize + col_len as usize];
        let truncated = &full[..full.len() / 2];
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let mut bufs = ColumnChunkBuffers::new(allocator);

        let result = super::decode_column_chunk_with_params(
            &mut ctx,
            &mut bufs,
            ColumnChunk {
                bytes: truncated.into(),
                compression,
                descriptor,
                num_values,
            },
            col_info,
            0,
            5,
            "col",
            0,
            true,
            false,
            None,
        );
        assert!(result.is_err(), "expected error for truncated column chunk");
    }

    #[test]
    fn invalid_byte_range_returns_error() {
        let buf = write_i64_parquet(5);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf_len = buf.len() as u64;

        let mut cursor = Cursor::new(&*buf);
        let metadata = read_metadata_with_size(&mut cursor, buf_len).unwrap();
        let schema_col = &metadata.schema_descr.columns()[0];
        let desc = &schema_col.descriptor;
        let prim = &desc.primitive_type;

        let descriptor = super::reconstruct_descriptor(
            2,
            0,
            desc.max_rep_level as u8,
            desc.max_def_level as u8,
            prim.field_info.repetition,
        );

        let rg = &metadata.row_groups[0];
        let chunk = &rg.columns()[0];
        let (col_start, _) = chunk.byte_range();
        let compression = chunk.compression();
        let num_values = chunk.num_values();
        let col_start = col_start as usize;
        let alloc_ptr = &allocator as *const _;

        // A stale or corrupt `_pm`/footer can claim a byte range past the
        // parquet mmap, or one whose start+len overflows usize. Both must
        // surface as Err, never slice-panic out of the JNI boundary.
        for (start, len) in [
            (col_start, buf.len()),  // start + len runs past end of file_data
            (buf.len() + 1, 1),      // start alone is past end of file_data
            (col_start, usize::MAX), // start + len overflows usize
        ] {
            let result = super::decode_single_timestamp_value(
                alloc_ptr,
                &buf,
                start,
                len,
                compression,
                descriptor.clone(),
                num_values,
                "ts",
                0,
                0,
                5,
            );
            assert!(
                result.is_err(),
                "expected Err for out-of-bounds range start={} len={}",
                start,
                len,
            );
        }
    }

    #[test]
    fn column_type_new_raw_tests() {
        // code 0 should return None (undefined type)
        assert!(
            ColumnType::new_raw(0).is_none(),
            "ColumnType::new_raw(0) should be None"
        );

        // valid type codes should return Some
        let long_code = ColumnTypeTag::Long as i32; // 6
        let ct = ColumnType::new_raw(long_code);
        assert!(
            ct.is_some(),
            "ColumnType::new_raw({}) should be Some",
            long_code
        );
        let ct = ct.unwrap();
        assert_eq!(ct.tag(), ColumnTypeTag::Long);
        assert_eq!(ct.code(), long_code);

        // negative codes are non-zero, so new_raw succeeds
        let neg = ColumnType::new_raw(-1);
        assert!(
            neg.is_some(),
            "ColumnType::new_raw(-1) should be Some (non-zero)"
        );
    }

    #[test]
    fn non_window_extents_varchar_slice_marks_referenced() {
        use crate::parquet_read::column_chunk::tests::ReadFile;
        use crate::parquet_read::column_chunk::ChunkBytes;
        use parquet::basic::{Compression as P1Compression, Encoding as P1Encoding};
        use parquet::data_type::{ByteArray, ByteArrayType};

        for (dict_enabled, encoding) in [(true, None), (false, Some(P1Encoding::PLAIN))] {
            let schema = Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![Arc::new(
                        Type::primitive_type_builder("v", parquet::basic::Type::BYTE_ARRAY)
                            .with_repetition(P1Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    )])
                    .build()
                    .unwrap(),
            );
            let mut props = WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_compression(P1Compression::UNCOMPRESSED)
                .set_dictionary_enabled(dict_enabled);
            if let Some(enc) = encoding {
                props = props.set_column_encoding("v".into(), enc);
            }
            let mut cursor = Cursor::new(Vec::new());
            let mut writer =
                SerializedFileWriter::new(&mut cursor, schema, Arc::new(props.build())).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let values: Vec<ByteArray> = (0..16)
                .map(|i| ByteArray::from(format!("val_{}", i % 4).as_str()))
                .collect();
            let defs = vec![1i16; 16];
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<ByteArrayType>()
                .write_batch(&values, Some(&defs), None)
                .unwrap();
            col.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
            let parquet = cursor.into_inner();
            let meta =
                read_metadata_with_size(&mut Cursor::new(&parquet), parquet.len() as u64).unwrap();
            let col_chunk = &meta.row_groups[0].columns()[0];
            let (col_start, col_len) = col_chunk.byte_range();
            let descriptor = reconstruct_descriptor(6, 0, 0, 1, Repetition::Optional);
            let col_info = QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };

            // 1) Unfiltered non-window path (window == None).
            {
                let mut read = ReadFile::new(&parquet, 0);
                let mut missing = vec![crate::parquet_read::column_chunk::ByteRange {
                    lo: col_start,
                    hi: col_start + col_len,
                }];
                read.extents().set_missing(&mut missing);
                assert!(read.read_missing());
                let tas = TestAllocatorState::new();
                let mut ctx = DecodeContext::new(std::ptr::null(), 0);
                let mut bufs = ColumnChunkBuffers::new(tas.allocator());
                let chunk = ColumnChunk {
                    bytes: ChunkBytes::read(read.extents(), col_start as usize, col_len as usize)
                        .unwrap(),
                    compression: col_chunk.compression(),
                    descriptor: descriptor.clone(),
                    num_values: col_chunk.num_values(),
                };
                super::decode_column_chunk_with_params(
                    &mut ctx, &mut bufs, chunk, col_info, 0, 16, "v", 0, false, false, None,
                )
                .unwrap();
                assert!(
                    read.is_referenced(),
                    "unfiltered non-window VarcharSlice must mark FileExtents referenced (dict={dict_enabled})"
                );
            }

            // 2) Filtered non-window path with FILL_NULLS = true and FILL_NULLS = false.
            for fill_nulls in [true, false] {
                let mut read = ReadFile::new(&parquet, 0);
                let mut missing = vec![crate::parquet_read::column_chunk::ByteRange {
                    lo: col_start,
                    hi: col_start + col_len,
                }];
                read.extents().set_missing(&mut missing);
                assert!(read.read_missing());
                let tas = TestAllocatorState::new();
                let mut ctx = DecodeContext::new(std::ptr::null(), 0);
                let mut bufs = ColumnChunkBuffers::new(tas.allocator());
                let chunk = ColumnChunk {
                    bytes: ChunkBytes::read(read.extents(), col_start as usize, col_len as usize)
                        .unwrap(),
                    compression: col_chunk.compression(),
                    descriptor: descriptor.clone(),
                    num_values: col_chunk.num_values(),
                };
                let rows_filter = [1i64, 5, 10];
                if fill_nulls {
                    super::decode_column_chunk_filtered_with_params::<true>(
                        &mut ctx,
                        &mut bufs,
                        chunk,
                        col_info,
                        0,
                        16,
                        &rows_filter,
                        "v",
                        0,
                        false,
                        None,
                    )
                    .unwrap();
                } else {
                    super::decode_column_chunk_filtered_with_params::<false>(
                        &mut ctx,
                        &mut bufs,
                        chunk,
                        col_info,
                        0,
                        16,
                        &rows_filter,
                        "v",
                        0,
                        false,
                        None,
                    )
                    .unwrap();
                }
                assert!(
                    read.is_referenced(),
                    "filtered non-window VarcharSlice must mark FileExtents referenced (dict={dict_enabled}, fill_nulls={fill_nulls})"
                );
            }
        }
    }

    #[test]
    fn pre_reserve_output_buffers_all_types_and_overflow() {
        use crate::parquet::error::ParquetErrorReason;

        let make_col = |tag: ColumnTypeTag| QdbMetaCol {
            column_type: ColumnType::new(tag, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        // planned_rows == 0 allocates nothing.
        {
            let tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            super::pre_reserve_output_buffers(&mut bufs, make_col(ColumnTypeTag::Long), 0, false)
                .unwrap();
            assert_eq!(tas.malloc_count(), 0);
            assert_eq!(bufs.data_vec.capacity(), 0);
            assert_eq!(bufs.aux_vec.capacity(), 0);
        }

        // dict_codes reserves 4 bytes per row in data_vec.
        {
            let tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            super::pre_reserve_output_buffers(
                &mut bufs,
                make_col(ColumnTypeTag::VarcharSlice),
                500,
                true,
            )
            .unwrap();
            assert_eq!(bufs.data_vec.capacity(), 500 * 4);
            assert_eq!(bufs.aux_vec.capacity(), 0);
            assert_eq!(tas.malloc_count(), 1);
            assert_eq!(tas.realloc_count(), 0);
        }

        // Fixed-width column types across all byte widths.
        for (tag, expected_width) in [
            (ColumnTypeTag::Boolean, 1),
            (ColumnTypeTag::Byte, 1),
            (ColumnTypeTag::GeoByte, 1),
            (ColumnTypeTag::Decimal8, 1),
            (ColumnTypeTag::Short, 2),
            (ColumnTypeTag::Char, 2),
            (ColumnTypeTag::GeoShort, 2),
            (ColumnTypeTag::Decimal16, 2),
            (ColumnTypeTag::Int, 4),
            (ColumnTypeTag::Float, 4),
            (ColumnTypeTag::IPv4, 4),
            (ColumnTypeTag::GeoInt, 4),
            (ColumnTypeTag::Symbol, 4),
            (ColumnTypeTag::Decimal32, 4),
            (ColumnTypeTag::Long, 8),
            (ColumnTypeTag::Date, 8),
            (ColumnTypeTag::Timestamp, 8),
            (ColumnTypeTag::Double, 8),
            (ColumnTypeTag::GeoLong, 8),
            (ColumnTypeTag::Decimal64, 8),
            (ColumnTypeTag::Long128, 16),
            (ColumnTypeTag::Uuid, 16),
            (ColumnTypeTag::Decimal128, 16),
            (ColumnTypeTag::Long256, 32),
            (ColumnTypeTag::Decimal256, 32),
        ] {
            let tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            super::pre_reserve_output_buffers(&mut bufs, make_col(tag), 123, false).unwrap();
            assert_eq!(
                bufs.data_vec.capacity(),
                123 * expected_width,
                "fixed width mismatch for {tag:?}"
            );
            assert_eq!(bufs.aux_vec.capacity(), 0);
        }

        // 16-byte aux types: VarcharSlice, Varchar, Array.
        for tag in [
            ColumnTypeTag::VarcharSlice,
            ColumnTypeTag::Varchar,
            ColumnTypeTag::Array,
        ] {
            let tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            super::pre_reserve_output_buffers(&mut bufs, make_col(tag), 200, false).unwrap();
            assert_eq!(
                bufs.aux_vec.capacity(),
                200 * 16,
                "aux mismatch for {tag:?}"
            );
            assert_eq!(bufs.data_vec.capacity(), 0);
        }

        // 8-byte offset aux types: String, Binary (+1 leading 0u64 when aux_vec is empty).
        for tag in [ColumnTypeTag::String, ColumnTypeTag::Binary] {
            let tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            super::pre_reserve_output_buffers(&mut bufs, make_col(tag), 200, false).unwrap();
            assert_eq!(
                bufs.aux_vec.capacity(),
                201 * 8,
                "empty aux mismatch for {tag:?}"
            );
            assert_eq!(bufs.data_vec.capacity(), 0);

            // Non-empty aux_vec appends `planned_rows` entries without another leading 0u64.
            bufs.aux_vec.extend_from_slice(&[0u8; 201 * 8]).unwrap();
            super::pre_reserve_output_buffers(&mut bufs, make_col(tag), 100, false).unwrap();
            assert!(bufs.aux_vec.capacity() >= 301 * 8);
        }

        // Overflow checks return Layout error without panicking.
        {
            let tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            for (tag, is_dict_codes) in [
                (ColumnTypeTag::Long, false),
                (ColumnTypeTag::VarcharSlice, true),
                (ColumnTypeTag::VarcharSlice, false),
                (ColumnTypeTag::String, false),
            ] {
                let err = super::pre_reserve_output_buffers(
                    &mut bufs,
                    make_col(tag),
                    usize::MAX,
                    is_dict_codes,
                )
                .unwrap_err();
                assert!(
                    matches!(err.reason(), ParquetErrorReason::Layout),
                    "expected Layout on overflow for {tag:?} (dict={is_dict_codes}), got {err:?}"
                );
            }
            let err = super::pre_reserve_output_buffers(
                &mut bufs,
                make_col(ColumnTypeTag::Boolean),
                (isize::MAX as usize) + 1,
                false,
            )
            .unwrap_err();
            assert!(matches!(err.reason(), ParquetErrorReason::Layout));
        }
    }

    #[test]
    fn multi_page_window_and_direct_seek_pre_reserve_zero_reallocs() {
        use crate::parquet::error::ParquetErrorReason;
        use crate::parquet_read::decode_progress::{DecodeProgress, WindowDecode, WindowPages};
        use crate::parquet_read::page_index::FilePageIndex;
        use parquet::basic::Compression as P1Compression;
        use parquet::data_type::{ByteArray, ByteArrayType};

        const ROWS: usize = 1_200;

        // Build a multi-page parquet file with 3 columns:
        // 0: RLE_DICTIONARY INT64 (ClickBench hits.parquet q08 shape)
        // 1: RLE_DICTIONARY BYTE_ARRAY (VarcharSlice dict-codes & aux, plus String/Binary)
        // 2: PLAIN UNCOMPRESSED INT64 (for testing multi-page vs single-page zero-copy borrow)
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("dict_i64", parquet::basic::Type::INT64)
                            .with_repetition(P1Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("dict_var", parquet::basic::Type::BYTE_ARRAY)
                            .with_repetition(P1Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("plain_i64", parquet::basic::Type::INT64)
                            .with_repetition(P1Repetition::REQUIRED)
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_compression(P1Compression::UNCOMPRESSED)
                .set_data_page_row_count_limit(100)
                .set_write_batch_size(100)
                .set_dictionary_enabled(true)
                .set_column_dictionary_enabled("plain_i64".into(), false)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();

        let i64_vals: Vec<i64> = (0..ROWS).map(|i| (i % 37) as i64 * 1_000 + 7).collect();
        let i64_defs = vec![1i16; ROWS];
        {
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<Int64Type>()
                .write_batch(&i64_vals, Some(&i64_defs), None)
                .unwrap();
            col.close().unwrap();
        }
        let var_strings: Vec<String> = (0..ROWS).map(|i| format!("key_{:03}", i % 29)).collect();
        let var_vals: Vec<ByteArray> = var_strings
            .iter()
            .map(|s| ByteArray::from(s.as_str()))
            .collect();
        {
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<ByteArrayType>()
                .write_batch(&var_vals, Some(&i64_defs), None)
                .unwrap();
            col.close().unwrap();
        }
        let plain_vals: Vec<i64> = (0..ROWS as i64).collect();
        {
            let mut col = rg.next_column().unwrap().unwrap();
            col.typed::<Int64Type>()
                .write_batch(&plain_vals, None, None)
                .unwrap();
            col.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        let parquet = cursor.into_inner();
        let meta =
            read_metadata_with_size(&mut Cursor::new(&parquet), parquet.len() as u64).unwrap();

        let meta_tas = TestAllocatorState::new();
        let page_index =
            FilePageIndex::from_file_metadata(&meta, meta_tas.allocator()).expect("OffsetIndex");

        let make_chunk = |col_idx: usize| -> ColumnChunk<'_> {
            let col_meta = &meta.row_groups[0].columns()[col_idx];
            let (start, len) = col_meta.byte_range();
            let desc = &meta.schema_descr.columns()[col_idx].descriptor;
            let phys = match desc.primitive_type.physical_type {
                PhysicalType::Int64 => 2,
                PhysicalType::ByteArray => 6,
                other => panic!("unexpected phys {other:?}"),
            };
            let descriptor = reconstruct_descriptor(
                phys,
                0,
                desc.max_rep_level as u8,
                desc.max_def_level as u8,
                desc.primitive_type.field_info.repetition,
            );
            ColumnChunk {
                bytes: parquet[start as usize..(start + len) as usize].into(),
                compression: col_meta.compression(),
                descriptor,
                num_values: col_meta.num_values(),
            }
        };
        let make_oi = |col_idx: usize| {
            let col_meta = &meta.row_groups[0].columns()[col_idx];
            let (start, len) = col_meta.byte_range();
            let oi = page_index
                .get_or_load_offset_index_from_file(0, col_idx, &parquet, start, len, ROWS)
                .expect("valid OffsetIndex");
            assert!(
                oi.pages.len() >= 10,
                "expected >= 10 pages for col {col_idx}, got {}",
                oi.pages.len()
            );
            oi
        };

        let oi_i64 = make_oi(0);
        let oi_var = make_oi(1);
        let oi_plain = make_oi(2);

        let col_info = |tag: ColumnTypeTag| QdbMetaCol {
            column_type: ColumnType::new(tag, 0),
            column_top: 0,
            format: None,
            ascii: Some(true),
            id: None,
        };

        // 1) Multi-page `decode_window` Range on RLE_DICTIONARY INT64 -> 0 reallocs!
        {
            let bufs_tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut pages = WindowPages::default();
            // Prime progress with the same allocator so subsequent decode measures only output buffers.
            let _ = progress
                .chunk(0)
                .begin_with_offset_index(
                    &make_chunk(0),
                    0,
                    col_info(ColumnTypeTag::Long).column_type,
                    &bufs_tas.allocator(),
                    &mut Vec::new(),
                    &mut None,
                    Some(&oi_i64),
                )
                .unwrap();
            let base_reallocs = bufs_tas.realloc_count();
            let rc = super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(0),
                col_info(ColumnTypeTag::Long),
                super::DecodeColumnOptions {
                    row_lo: 50,
                    row_hi: 1_150,
                    column_name: "dict_i64",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 0, &mut pages)),
                    offset_index: Some(&oi_i64),
                    page_index: Some(&page_index),
                    col_index: 0,
                    allow_borrowed_data: true,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: true,
                },
            )
            .unwrap();
            assert_eq!(rc, ROWS);
            assert_eq!(read_i64s(&bufs.data_vec), i64_vals[50..1_150]);
            assert_eq!(bufs.data_vec.capacity(), 1_100 * 8);
            assert_eq!(
                bufs_tas.realloc_count() - base_reallocs,
                0,
                "multi-page window decode must not realloc data_vec"
            );
        }

        // 2) Multi-page `decode_window` Filter on RLE_DICTIONARY INT64 -> 0 reallocs!
        {
            let filter: Vec<i64> = (0..1_100).step_by(3).collect();
            let bufs_tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut pages = WindowPages::default();
            let _ = progress
                .chunk(0)
                .begin_with_offset_index(
                    &make_chunk(0),
                    0,
                    col_info(ColumnTypeTag::Long).column_type,
                    &bufs_tas.allocator(),
                    &mut Vec::new(),
                    &mut None,
                    Some(&oi_i64),
                )
                .unwrap();
            let base_reallocs = bufs_tas.realloc_count();
            let rc = super::decode_column_chunk_filtered_with_options::<false>(
                &mut ctx,
                &mut bufs,
                make_chunk(0),
                col_info(ColumnTypeTag::Long),
                &filter,
                super::DecodeColumnOptions {
                    row_lo: 50,
                    row_hi: 1_150,
                    column_name: "dict_i64",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 0, &mut pages)),
                    offset_index: Some(&oi_i64),
                    page_index: Some(&page_index),
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(rc, filter.len());
            let expected: Vec<i64> = filter.iter().map(|&r| i64_vals[50 + r as usize]).collect();
            assert_eq!(read_i64s(&bufs.data_vec), expected);
            assert_eq!(bufs.data_vec.capacity(), filter.len() * 8);
            assert_eq!(bufs_tas.realloc_count() - base_reallocs, 0);
        }

        // 3) Multi-page `decode_window` on VarcharSlice (both dict-codes and aux) -> 0 reallocs!
        for want_dict_codes in [true, false] {
            let bufs_tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut pages = WindowPages::default();
            let _ = progress
                .chunk(1)
                .begin_with_offset_index(
                    &make_chunk(1),
                    0,
                    col_info(ColumnTypeTag::VarcharSlice).column_type,
                    &bufs_tas.allocator(),
                    &mut Vec::new(),
                    &mut None,
                    Some(&oi_var),
                )
                .unwrap();
            let base_reallocs = bufs_tas.realloc_count();
            super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(1),
                col_info(ColumnTypeTag::VarcharSlice),
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: ROWS,
                    column_name: "dict_var",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 1, &mut pages)),
                    offset_index: Some(&oi_var),
                    page_index: Some(&page_index),
                    col_index: 1,
                    allow_borrowed_data: true,
                    allow_borrowed_varchar: true,
                    want_dict_codes,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(
                bufs_tas.realloc_count() - base_reallocs,
                0,
                "VarcharSlice window must not realloc (want_dict_codes={want_dict_codes})"
            );
            if want_dict_codes {
                assert_ne!(bufs.dict_id, 0);
                assert_eq!(bufs.data_vec.len(), ROWS * 4);
                assert_eq!(bufs.data_vec.capacity(), ROWS * 4);
            } else {
                assert_eq!(bufs.dict_id, 0);
                assert_eq!(bufs.aux_vec.len(), ROWS * 16);
                assert_eq!(bufs.aux_vec.capacity(), ROWS * 16);
            }
        }

        // 4) Multi-page `decode_window` on String and Binary -> exact aux_vec capacity with 0 aux reallocs!
        for tag in [ColumnTypeTag::String, ColumnTypeTag::Binary] {
            let bufs_tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut pages = WindowPages::default();
            super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(1),
                col_info(tag),
                super::DecodeColumnOptions {
                    row_lo: 50,
                    row_hi: 1_150,
                    column_name: "dict_var",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 1, &mut pages)),
                    offset_index: Some(&oi_var),
                    page_index: Some(&page_index),
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(bufs.aux_vec.len(), (1_100 + 1) * 8);
            assert_eq!(
                bufs.aux_vec.capacity(),
                (1_100 + 1) * 8,
                "{tag:?} aux_vec must pre-reserve exact (rows + 1) * 8 without realloc"
            );
        }

        // 5) Direct-seek range & filtered (FILL_NULLS=false and true) -> 0 reallocs!
        {
            let bufs_tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(0),
                col_info(ColumnTypeTag::Long),
                super::DecodeColumnOptions {
                    row_lo: 150,
                    row_hi: 1_050,
                    column_name: "dict_i64",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: Some(&oi_i64),
                    page_index: Some(&page_index),
                    col_index: 0,
                    allow_borrowed_data: true,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(read_i64s(&bufs.data_vec), i64_vals[150..1_050]);
            assert_eq!(bufs.data_vec.capacity(), 900 * 8);
            assert_eq!(bufs_tas.realloc_count(), 0);
        }
        {
            let filter: Vec<i64> = (0..900).step_by(5).collect();
            for fill_nulls in [false, true] {
                let bufs_tas = TestAllocatorState::new();
                let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
                let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
                let opts = super::DecodeColumnOptions {
                    row_lo: 150,
                    row_hi: 1_050,
                    column_name: "dict_i64",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: Some(&oi_i64),
                    page_index: Some(&page_index),
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                };
                if fill_nulls {
                    super::decode_column_chunk_filtered_with_options::<true>(
                        &mut ctx,
                        &mut bufs,
                        make_chunk(0),
                        col_info(ColumnTypeTag::Long),
                        &filter,
                        opts,
                    )
                    .unwrap();
                    assert_eq!(bufs.data_vec.len(), 900 * 8);
                    assert_eq!(bufs.data_vec.capacity(), 900 * 8);
                } else {
                    super::decode_column_chunk_filtered_with_options::<false>(
                        &mut ctx,
                        &mut bufs,
                        make_chunk(0),
                        col_info(ColumnTypeTag::Long),
                        &filter,
                        opts,
                    )
                    .unwrap();
                    assert_eq!(bufs.data_vec.len(), filter.len() * 8);
                    assert_eq!(bufs.data_vec.capacity(), filter.len() * 8);
                }
                assert_eq!(
                    bufs_tas.realloc_count(),
                    0,
                    "direct-seek filtered must not realloc (fill_nulls={fill_nulls})"
                );
            }
        }

        // 6) Sequential dict_codes path (window=None, offset_index=None) -> exact data_vec capacity!
        {
            let bufs_tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(1),
                col_info(ColumnTypeTag::VarcharSlice),
                super::DecodeColumnOptions {
                    row_lo: 50,
                    row_hi: 1_150,
                    column_name: "dict_var",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: true,
                    allow_borrowed_varchar: true,
                    want_dict_codes: true,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_ne!(bufs.dict_id, 0);
            assert_eq!(bufs.data_vec.len(), 1_100 * 4);
            assert_eq!(bufs.data_vec.capacity(), 1_100 * 4);
            assert_eq!(bufs_tas.realloc_count(), 0);
        }

        // 7) Single-page uncompressed PLAIN zero-copy borrow must NOT be broken by pre-reserve.
        {
            let page0_rows = oi_plain.pages[0].row_count;
            let page0_start = oi_plain.pages[0].first_row_index;
            assert!(page0_rows > 10);
            let plain_meta = &meta.row_groups[0].columns()[2];
            let (plain_start, plain_len) = plain_meta.byte_range();
            let plain_raw = &parquet[plain_start as usize..(plain_start + plain_len) as usize];
            let plain_desc = {
                let d = &meta.schema_descr.columns()[2].descriptor;
                reconstruct_descriptor(
                    2,
                    0,
                    d.max_rep_level as u8,
                    d.max_def_level as u8,
                    d.primitive_type.field_info.repetition,
                )
            };
            let mut aligned_file = vec![0u8; plain_raw.len() + 64];
            let mut borrowed_window = false;
            let mut borrowed_direct = false;
            for shift in 0..8 {
                let slice = &mut aligned_file[shift..shift + plain_raw.len()];
                slice.copy_from_slice(plain_raw);
                let make_aligned = || ColumnChunk {
                    bytes: slice[..].into(),
                    compression: plain_meta.compression(),
                    descriptor: plain_desc.clone(),
                    num_values: plain_meta.num_values(),
                };
                let bufs_tas = TestAllocatorState::new();
                let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
                let mut ctx = DecodeContext::new(slice.as_ptr(), slice.len() as u64);
                let mut progress = DecodeProgress::default();
                progress.begin(false);
                let mut pages = WindowPages::default();
                let _ = progress
                    .chunk(2)
                    .begin_with_offset_index(
                        &make_aligned(),
                        0,
                        col_info(ColumnTypeTag::Long).column_type,
                        &bufs_tas.allocator(),
                        &mut Vec::new(),
                        &mut None,
                        Some(&oi_plain),
                    )
                    .unwrap();
                let base_mallocs = bufs_tas.malloc_count();
                let base_reallocs = bufs_tas.realloc_count();
                super::decode_column_chunk_with_options(
                    &mut ctx,
                    &mut bufs,
                    make_aligned(),
                    col_info(ColumnTypeTag::Long),
                    super::DecodeColumnOptions {
                        row_lo: page0_start,
                        row_hi: page0_start + page0_rows,
                        column_name: "plain_i64",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: Some(WindowDecode::of(&mut progress, 2, &mut pages)),
                        offset_index: Some(&oi_plain),
                        page_index: None,
                        col_index: 2,
                        allow_borrowed_data: true,
                        allow_borrowed_varchar: true,
                        want_dict_codes: false,
                        want_aux_only: false,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )
                .unwrap();
                if bufs.borrowed_data {
                    assert_eq!(bufs.data_vec.capacity(), 0);
                    assert_eq!(bufs_tas.malloc_count() - base_mallocs, 0);
                    assert_eq!(bufs_tas.realloc_count() - base_reallocs, 0);
                    borrowed_window = true;

                    // Also test direct-seek single-page borrow on the same aligned buffer.
                    let direct_tas = TestAllocatorState::new();
                    let mut direct_bufs = ColumnChunkBuffers::new(direct_tas.allocator());
                    super::decode_column_chunk_with_options(
                        &mut ctx,
                        &mut direct_bufs,
                        make_aligned(),
                        col_info(ColumnTypeTag::Long),
                        super::DecodeColumnOptions {
                            row_lo: page0_start,
                            row_hi: page0_start + page0_rows,
                            column_name: "plain_i64",
                            row_group_index: 0,
                            reset_bufs: true,
                            records_top_rows: false,
                            window: None,
                            offset_index: Some(&oi_plain),
                            page_index: None,
                            col_index: 2,
                            allow_borrowed_data: true,
                            allow_borrowed_varchar: true,
                            want_dict_codes: false,
                            want_aux_only: false,
                            defer_varchar_slice_fixup: false,
                            is_returning_chunk_rows: false,
                        },
                    )
                    .unwrap();
                    assert!(direct_bufs.borrowed_data);
                    assert_eq!(direct_bufs.data_vec.capacity(), 0);
                    assert_eq!(direct_tas.malloc_count(), 0);
                    assert_eq!(direct_tas.realloc_count(), 0);
                    borrowed_direct = true;
                    break;
                }
            }
            assert!(
                borrowed_window && borrowed_direct,
                "single-page PLAIN borrow must succeed with zero allocation"
            );
        }

        // 8) Exact MemoryTracker limit fits without Vec-doubling overshoot, and 1 byte below fails cleanly,
        // for a fresh buffer and for one whose earlier rows took a little less memory.
        for held in [0, 990 * 8] {
            let bufs_tas = TestAllocatorState::new().with_memory_tracker();
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut pages = WindowPages::default();
            let _ = progress
                .chunk(0)
                .begin_with_offset_index(
                    &make_chunk(0),
                    0,
                    col_info(ColumnTypeTag::Long).column_type,
                    &bufs_tas.allocator(),
                    &mut Vec::new(),
                    &mut None,
                    Some(&oi_i64),
                )
                .unwrap();
            let progress_used = bufs_tas.tracker_used();
            let base_reallocs = bufs_tas.realloc_count();
            // Exact bytes for 1_000 i64 rows = 8_000 bytes above primed progress state.
            bufs_tas.set_tracker_limit(progress_used + 1_000 * 8);
            {
                let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
                bufs.data_vec.reserve(held).unwrap();
                super::decode_column_chunk_with_options(
                    &mut ctx,
                    &mut bufs,
                    make_chunk(0),
                    col_info(ColumnTypeTag::Long),
                    super::DecodeColumnOptions {
                        row_lo: 100,
                        row_hi: 1_100,
                        column_name: "dict_i64",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: Some(WindowDecode::of(&mut progress, 0, &mut pages)),
                        offset_index: Some(&oi_i64),
                        page_index: None,
                        col_index: 0,
                        allow_borrowed_data: false,
                        allow_borrowed_varchar: false,
                        want_dict_codes: false,
                        want_aux_only: false,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )
                .unwrap();
                assert_eq!(bufs_tas.tracker_used(), progress_used + 1_000 * 8);
                assert_eq!(bufs_tas.realloc_count() - base_reallocs, 0);
                assert_eq!(read_i64s(&bufs.data_vec), i64_vals[100..1_100]);
            }
            assert_eq!(bufs_tas.tracker_used(), progress_used);

            // 1 byte below exact requirement -> OutOfMemory with 0 leaked bytes.
            bufs_tas.set_tracker_limit(progress_used + 1_000 * 8 - 1);
            {
                let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
                bufs.data_vec.reserve(held).unwrap();
                let err = super::decode_column_chunk_with_options(
                    &mut ctx,
                    &mut bufs,
                    make_chunk(0),
                    col_info(ColumnTypeTag::Long),
                    super::DecodeColumnOptions {
                        row_lo: 100,
                        row_hi: 1_100,
                        column_name: "dict_i64",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: Some(WindowDecode::of(&mut progress, 0, &mut pages)),
                        offset_index: Some(&oi_i64),
                        page_index: None,
                        col_index: 0,
                        allow_borrowed_data: false,
                        allow_borrowed_varchar: false,
                        want_dict_codes: false,
                        want_aux_only: false,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )
                .unwrap_err();
                assert!(matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)));
            }
            drop(progress);
            assert_eq!(bufs_tas.tracker_used(), 0);
        }

        // 9) Oversized `row_hi` beyond actual chunk pages does NOT over-allocate.
        {
            let bufs_tas = TestAllocatorState::new();
            let mut bufs = ColumnChunkBuffers::new(bufs_tas.allocator());
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut pages = WindowPages::default();
            let _ = progress
                .chunk(0)
                .begin_with_offset_index(
                    &make_chunk(0),
                    0,
                    col_info(ColumnTypeTag::Long).column_type,
                    &bufs_tas.allocator(),
                    &mut Vec::new(),
                    &mut None,
                    Some(&oi_i64),
                )
                .unwrap();
            let base_reallocs = bufs_tas.realloc_count();
            super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(0),
                col_info(ColumnTypeTag::Long),
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: 1_000_000,
                    column_name: "dict_i64",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 0, &mut pages)),
                    offset_index: Some(&oi_i64),
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(bufs.data_vec.len(), ROWS * 8);
            assert_eq!(bufs.data_vec.capacity(), ROWS * 8);
            assert_eq!(bufs_tas.realloc_count() - base_reallocs, 0);
        }
    }

    fn write_compressed_varchar_chunk(
        row_count: usize,
        page_rows: usize,
        is_dictionary: bool,
    ) -> Vec<u8> {
        use parquet::basic::Compression as P1Compression;
        use parquet::data_type::{ByteArray, ByteArrayType};

        let values: Vec<ByteArray> = (0..row_count)
            .map(|i| ByteArray::from(format!("varchar_value_{}", i % 4).as_str()))
            .collect();
        let field = Type::primitive_type_builder("s", parquet::basic::Type::BYTE_ARRAY)
            .with_repetition(P1Repetition::REQUIRED)
            .build()
            .unwrap();
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(field)])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_compression(P1Compression::SNAPPY)
                .set_dictionary_enabled(is_dictionary)
                .set_data_page_row_count_limit(page_rows)
                .set_write_batch_size(page_rows)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        for batch in values.chunks(page_rows) {
            col.typed::<ByteArrayType>()
                .write_batch(batch, None, None)
                .unwrap();
        }
        col.close().unwrap();
        rg.close().unwrap();
        writer.close().unwrap();

        let buf = cursor.into_inner();
        let meta = read_metadata_with_size(&mut Cursor::new(&*buf), buf.len() as u64).unwrap();
        let (start, len) = meta.row_groups[0].columns()[0].byte_range();
        buf[start as usize..(start + len) as usize].to_vec()
    }

    fn assert_varchar_slice_rows(aux: &[u8], expected_rows: &[usize]) {
        for (out_idx, &row) in expected_rows.iter().enumerate() {
            let base = out_idx * 16;
            let header = u32::from_le_bytes(aux[base..base + 4].try_into().unwrap());
            assert_eq!(header & 0x4, 0, "expected non-null varchar slice");
            let len = (header >> 4) as usize;
            let ptr = u64::from_le_bytes(aux[base + 8..base + 16].try_into().unwrap()) as *const u8;
            // Safety: `ptr` points into `bufs.page_buffers` or `bufs.data_vec`, which are live.
            let actual = unsafe { std::slice::from_raw_parts(ptr, len) };
            assert_eq!(actual, format!("varchar_value_{}", row % 4).as_bytes());
        }
    }

    #[test]
    fn varchar_slice_reuses_page_bufs_scratch() {
        const ROWS: usize = 24;
        let all_rows: Vec<usize> = (0..ROWS).collect();
        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
            column_top: 0,
            format: None,
            ascii: Some(true),
            id: None,
        };
        let desc = reconstruct_descriptor(6, 0, 0, 0, Repetition::Required);
        let tas = TestAllocatorState::new();
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let alloc = |v: &Vec<Vec<u8>>| (v.as_ptr(), v.capacity());
        let decode = |ctx: &mut DecodeContext, bufs: &mut ColumnChunkBuffers, chunk: &[u8]| {
            super::decode_column_chunk_with_params(
                ctx,
                bufs,
                ColumnChunk {
                    bytes: chunk.into(),
                    compression: super::Compression::Snappy,
                    descriptor: desc.clone(),
                    num_values: ROWS as i64,
                },
                col_info,
                0,
                ROWS,
                "s",
                0,
                true,
                false,
                None,
            )
            .unwrap()
        };
        let decode_filtered = |ctx: &mut DecodeContext,
                               bufs: &mut ColumnChunkBuffers,
                               chunk: &[u8],
                               filter: &[i64]| {
            super::decode_column_chunk_filtered_with_params::<false>(
                ctx,
                bufs,
                ColumnChunk {
                    bytes: chunk.into(),
                    compression: super::Compression::Snappy,
                    descriptor: desc.clone(),
                    num_values: ROWS as i64,
                },
                col_info,
                0,
                ROWS,
                filter,
                "s",
                0,
                false,
                None,
            )
            .unwrap()
        };

        let plain = write_compressed_varchar_chunk(ROWS, 8, false);
        let mut ctx = DecodeContext::new(plain.as_ptr(), plain.len() as u64);
        assert_eq!(ctx.varchar_slice_page_bufs_scratch.capacity(), 0);
        assert_eq!(decode(&mut ctx, &mut bufs, &plain), ROWS);
        assert!(ctx.varchar_slice_page_bufs_scratch.is_empty());
        let page_alloc = alloc(&ctx.varchar_slice_page_bufs_scratch);
        assert!(page_alloc.1 > 0);
        assert!(bufs.page_buffers.len() >= 3);
        assert_varchar_slice_rows(&bufs.aux_vec, &all_rows);

        ctx.varchar_slice_page_bufs_scratch
            .push(b"stale_p".to_vec());
        ctx.varchar_slice_dict_bufs_scratch
            .push(b"stale_d".to_vec());
        assert_eq!(decode(&mut ctx, &mut bufs, &plain), ROWS);
        assert!(ctx.varchar_slice_page_bufs_scratch.is_empty());
        assert!(ctx.varchar_slice_dict_bufs_scratch.is_empty());
        assert_eq!(alloc(&ctx.varchar_slice_page_bufs_scratch), page_alloc);
        assert!(bufs
            .page_buffers
            .iter()
            .all(|b| b.as_slice() != b"stale_p" && b.as_slice() != b"stale_d"));

        let mut fctx = DecodeContext::new(plain.as_ptr(), plain.len() as u64);
        assert_eq!(fctx.varchar_slice_page_bufs_scratch.capacity(), 0);
        let filter = [0i64, 9, 17, 23];
        assert_eq!(
            decode_filtered(&mut fctx, &mut bufs, &plain, &filter),
            filter.len()
        );
        assert!(fctx.varchar_slice_page_bufs_scratch.is_empty());
        let filt_alloc = alloc(&fctx.varchar_slice_page_bufs_scratch);
        assert!(filt_alloc.1 > 0);
        assert_varchar_slice_rows(&bufs.aux_vec, &[0, 9, 17, 23]);

        fctx.varchar_slice_page_bufs_scratch
            .push(b"stale_f".to_vec());
        assert_eq!(
            decode_filtered(&mut fctx, &mut bufs, &plain, &filter),
            filter.len()
        );
        assert!(fctx.varchar_slice_page_bufs_scratch.is_empty());
        assert_eq!(alloc(&fctx.varchar_slice_page_bufs_scratch), filt_alloc);
        assert!(bufs.page_buffers.iter().all(|b| b.as_slice() != b"stale_f"));

        // Dictionary pages drain `dict_bufs_scratch` directly without allocating `page_bufs_scratch`.
        let dict = write_compressed_varchar_chunk(ROWS, 8, true);
        let mut dctx = DecodeContext::new(dict.as_ptr(), dict.len() as u64);
        assert_eq!(decode(&mut dctx, &mut bufs, &dict), ROWS);
        assert!(dctx.varchar_slice_dict_bufs_scratch.is_empty());
        let dict_alloc = alloc(&dctx.varchar_slice_dict_bufs_scratch);
        assert!(dict_alloc.1 > 0);
        assert_eq!(dctx.varchar_slice_page_bufs_scratch.capacity(), 0);
        assert_eq!(bufs.page_buffers.len(), 1);
        assert_varchar_slice_rows(&bufs.aux_vec, &all_rows);

        assert_eq!(decode(&mut dctx, &mut bufs, &dict), ROWS);
        assert!(dctx.varchar_slice_dict_bufs_scratch.is_empty());
        assert_eq!(alloc(&dctx.varchar_slice_dict_bufs_scratch), dict_alloc);
        assert_eq!(dctx.varchar_slice_page_bufs_scratch.capacity(), 0);
    }

    #[test]
    fn repeated_array_chunk_stops_early_before_corrupt_trailing_page() {
        use parquet::basic::{Compression as P1Compression, Repetition as P1Repetition};
        use parquet::data_type::DoubleType;
        use parquet::file::properties::{WriterProperties, WriterVersion};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::types::Type;
        use parquet2::read::{SlicePageReader, SlicedPage};
        use qdb_core::col_type::encode_array_type;
        use std::io::Cursor;
        use std::sync::Arc;

        const ROWS: usize = 30;
        let elem = Type::primitive_type_builder("element", parquet::basic::Type::DOUBLE)
            .with_repetition(P1Repetition::OPTIONAL)
            .build()
            .unwrap();
        let list = Type::group_type_builder("list")
            .with_repetition(P1Repetition::REPEATED)
            .with_fields(vec![Arc::new(elem)])
            .build()
            .unwrap();
        let col_field = Type::group_type_builder("arr")
            .with_repetition(P1Repetition::OPTIONAL)
            .with_converted_type(parquet::basic::ConvertedType::LIST)
            .with_fields(vec![Arc::new(list)])
            .build()
            .unwrap();
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(col_field)])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_compression(P1Compression::UNCOMPRESSED)
                .set_dictionary_enabled(false)
                .set_data_page_size_limit(64)
                .set_write_batch_size(4)
                .build(),
        );

        let mut parquet_bytes = Vec::new();
        {
            let mut cursor = Cursor::new(&mut parquet_bytes);
            let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            for r in 0..ROWS {
                let base = (r * 3) as f64;
                col.typed::<DoubleType>()
                    .write_batch(
                        &[base, base + 0.5, base + 1.0],
                        Some(&[3, 3, 3]),
                        Some(&[0, 1, 1]),
                    )
                    .unwrap();
            }
            col.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
        }

        let mut cursor = Cursor::new(&parquet_bytes);
        let meta = parquet2::read::read_metadata(&mut cursor).unwrap();
        let col_meta = &meta.row_groups[0].columns()[0];
        let (start, len) = col_meta.byte_range();
        let raw_chunk = parquet_bytes[start as usize..(start + len) as usize].to_vec();
        let desc = &meta.schema_descr.columns()[0].descriptor;
        assert!(
            desc.max_rep_level > 0,
            "array column must have max_rep_level > 0"
        );
        let descriptor = reconstruct_descriptor(
            5,
            0,
            desc.max_rep_level as u8,
            desc.max_def_level as u8,
            desc.primitive_type.field_info.repetition,
        );
        let array_type = encode_array_type(ColumnTypeTag::Double, 1).unwrap();
        let col_info = QdbMetaCol {
            column_type: array_type,
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        // Measure rows in page 0 and byte offset of page 1 so we can corrupt the trailing pages.
        let mut reader = SlicePageReader::from_parts(
            &raw_chunk,
            0,
            raw_chunk.len(),
            parquet2::compression::Compression::Uncompressed,
            descriptor.clone(),
            col_meta.metadata().num_values,
            usize::MAX,
        )
        .unwrap();
        let first_page = reader.next().expect("page 0 must exist").unwrap();
        let page0_rows = match first_page {
            SlicedPage::Data(p) => {
                let mut scratch = Vec::new();
                let decompressed =
                    super::decompress_sliced_data(&p, &mut scratch, &mut None).unwrap();
                super::page_row_count(&decompressed, array_type).unwrap()
            }
            SlicedPage::Dict(_) => panic!("dictionary encoding was disabled"),
        };
        assert!(
            page0_rows > 0 && page0_rows < ROWS,
            "expected multi-page array chunk, got page0_rows={page0_rows} of {ROWS}"
        );
        let page1_offset = reader.offset();
        assert!(page1_offset < raw_chunk.len());

        // Corrupt page 1's header so reading past page 0 fails.
        let mut corrupt_chunk = raw_chunk.clone();
        for b in &mut corrupt_chunk[page1_offset..] {
            *b = 0xFF;
        }

        let make_raw_chunk = || ColumnChunk {
            bytes: raw_chunk.as_slice().into(),
            compression: parquet2::compression::Compression::Uncompressed,
            descriptor: descriptor.clone(),
            num_values: col_meta.metadata().num_values,
        };
        let make_corrupt_chunk = || ColumnChunk {
            bytes: corrupt_chunk.as_slice().into(),
            compression: parquet2::compression::Compression::Uncompressed,
            descriptor: descriptor.clone(),
            num_values: col_meta.metadata().num_values,
        };

        let tas = TestAllocatorState::new();
        let mut expected_bufs = ColumnChunkBuffers::new(tas.allocator());
        let mut expected_ctx = DecodeContext::new(raw_chunk.as_ptr(), raw_chunk.len() as u64);
        let expected_rc = super::decode_column_chunk_with_params(
            &mut expected_ctx,
            &mut expected_bufs,
            make_raw_chunk(),
            col_info,
            0,
            page0_rows,
            "arr",
            0,
            true,
            false,
            None,
        )
        .unwrap();
        assert_eq!(expected_rc, page0_rows);

        // `is_returning_chunk_rows: false` (via `decode_column_chunk_with_params`) stops at
        // `row_hi == page0_rows` without touching the corrupt trailing page.
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let mut ctx = DecodeContext::new(corrupt_chunk.as_ptr(), corrupt_chunk.len() as u64);
        let rc = super::decode_column_chunk_with_params(
            &mut ctx,
            &mut bufs,
            make_corrupt_chunk(),
            col_info,
            0,
            page0_rows,
            "arr",
            0,
            true,
            false,
            None,
        )
        .unwrap();
        assert_eq!(rc, page0_rows);
        assert_eq!(bufs.aux_vec.as_slice(), expected_bufs.aux_vec.as_slice());
        assert_eq!(bufs.data_vec.as_slice(), expected_bufs.data_vec.as_slice());

        // Non-zero `row_lo` returns only the decoded window length without touching page 1.
        if page0_rows > 1 {
            let sub_rc = super::decode_column_chunk_with_params(
                &mut ctx,
                &mut bufs,
                make_corrupt_chunk(),
                col_info,
                1,
                page0_rows,
                "arr",
                0,
                true,
                false,
                None,
            )
            .unwrap();
            assert_eq!(sub_rc, page0_rows - 1);
        }

        // Reading past `page0_rows` hits the corrupt trailing page and fails.
        assert!(super::decode_column_chunk_with_params(
            &mut ctx,
            &mut bufs,
            make_corrupt_chunk(),
            col_info,
            0,
            ROWS,
            "arr",
            0,
            true,
            false,
            None,
        )
        .is_err());

        // `is_returning_chunk_rows: true` on a repeated column must keep scanning pages to count
        // total rows, so it returns `ROWS` on the intact chunk and rejects the corrupt trailing page.
        let full_rc = super::decode_column_chunk_with_options(
            &mut expected_ctx,
            &mut expected_bufs,
            make_raw_chunk(),
            col_info,
            super::DecodeColumnOptions {
                row_lo: 0,
                row_hi: page0_rows,
                column_name: "arr",
                row_group_index: 0,
                reset_bufs: true,
                records_top_rows: false,
                window: None,
                offset_index: None,
                page_index: None,
                col_index: 0,
                allow_borrowed_data: false,
                allow_borrowed_varchar: false,
                want_dict_codes: false,
                want_aux_only: false,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: true,
            },
        )
        .unwrap();
        assert_eq!(full_rc, ROWS);
        assert!(super::decode_column_chunk_with_options(
            &mut ctx,
            &mut bufs,
            make_corrupt_chunk(),
            col_info,
            super::DecodeColumnOptions {
                row_lo: 0,
                row_hi: page0_rows,
                column_name: "arr",
                row_group_index: 0,
                reset_bufs: true,
                records_top_rows: false,
                window: None,
                offset_index: None,
                page_index: None,
                col_index: 0,
                allow_borrowed_data: false,
                allow_borrowed_varchar: false,
                want_dict_codes: false,
                want_aux_only: false,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: true,
            },
        )
        .is_err());
    }

    #[test]
    fn test_parquet_aux_only_all_codecs_encodings_windows_filters_and_savings() {
        use crate::parquet_read::decode_progress::{DecodeProgress, WindowDecode, WindowPages};
        use crate::parquet_read::decompress::{
            THREAD_PARTIAL_DECOMPRESSED_BYTES, THREAD_PARTIAL_SKIPPED_BYTES,
        };
        use parquet::basic::{
            Compression as P1Compression, Encoding as P1Encoding, Repetition as P1Repetition,
        };
        use parquet::data_type::{ByteArray, ByteArrayType};
        use parquet::file::properties::{WriterProperties, WriterVersion};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::types::Type;
        use std::io::Cursor;
        use std::sync::Arc;

        fn write_varchar_parquet(
            values: &[Option<String>],
            compression: P1Compression,
            encoding: Option<P1Encoding>,
            dict_enabled: bool,
            version: WriterVersion,
            page_size: usize,
        ) -> (Vec<u8>, parquet2::metadata::FileMetaData) {
            let field = Type::primitive_type_builder("s", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(P1Repetition::OPTIONAL)
                .build()
                .unwrap();
            let schema = Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![Arc::new(field)])
                    .build()
                    .unwrap(),
            );
            let mut builder = WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(compression)
                .set_dictionary_enabled(dict_enabled)
                .set_data_page_size_limit(page_size)
                .set_write_batch_size(512);
            if let Some(enc) = encoding {
                builder = builder.set_encoding(enc);
            }
            let props = Arc::new(builder.build());
            let mut cursor = Cursor::new(Vec::new());
            let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            let mut batch_vals = Vec::with_capacity(values.len());
            let mut def_levels = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Some(s) => {
                        def_levels.push(1i16);
                        batch_vals.push(ByteArray::from(s.as_str()));
                    }
                    None => def_levels.push(0i16),
                }
            }
            col.typed::<ByteArrayType>()
                .write_batch(&batch_vals, Some(&def_levels), None)
                .unwrap();
            col.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
            let bytes = cursor.into_inner();
            let meta =
                read_metadata_with_size(&mut Cursor::new(&*bytes), bytes.len() as u64).unwrap();
            (bytes, meta)
        }

        fn verify_aux_headers_match(
            aux: &[u8],
            expected: &[Option<String>],
            is_ascii: bool,
            label: &str,
        ) {
            assert_eq!(
                aux.len(),
                expected.len() * 16,
                "{label}: aux length mismatch"
            );
            for (i, exp) in expected.iter().enumerate() {
                let base = i * 16;
                let h = u32::from_le_bytes(aux[base..base + 4].try_into().unwrap());
                let ptr = u64::from_le_bytes(aux[base + 8..base + 16].try_into().unwrap());
                assert_eq!(ptr, 0, "{label}: row {i} ptr must be 0 in aux-only mode");
                match exp {
                    None => assert_ne!(h & 4, 0, "{label}: row {i} must be NULL"),
                    Some(s) => {
                        assert_eq!(h & 4, 0, "{label}: row {i} must be non-null");
                        assert_eq!((h >> 4) as usize, s.len(), "{label}: row {i} len mismatch");
                        if is_ascii || s.is_empty() {
                            assert_ne!(h & 2, 0, "{label}: row {i} ascii bit");
                        }
                    }
                }
            }
        }

        // 1) Large 1 MiB DELTA_LENGTH_BYTE_ARRAY pages across UNCOMPRESSED, LZ4_RAW, ZSTD, SNAPPY
        //    (both V1 and V2) + RLE_DICTIONARY + PLAIN + DELTA_BYTE_ARRAY!
        const ROWS: usize = 2_400;
        let big_values: Vec<Option<String>> = (0..ROWS)
            .map(|i| match i % 25 {
                0 => None,
                1 => Some(String::new()),
                2 => Some("short".to_string()),
                3 => Some("ééé_🚀".to_string()),
                _ => Some(format!("row_{i:06}_{}", "a".repeat(500))),
            })
            .collect();

        let cases = [
            (
                "dlba_uncompressed_v1",
                P1Compression::UNCOMPRESSED,
                Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
                false,
                WriterVersion::PARQUET_1_0,
                2 * 1024 * 1024,
                false,
            ),
            (
                "dlba_uncompressed_v2",
                P1Compression::UNCOMPRESSED,
                Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
                false,
                WriterVersion::PARQUET_2_0,
                2 * 1024 * 1024,
                false,
            ),
            (
                "dlba_lz4_v1",
                P1Compression::LZ4_RAW,
                Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
                false,
                WriterVersion::PARQUET_1_0,
                2 * 1024 * 1024,
                true,
            ),
            (
                "dlba_lz4_v2",
                P1Compression::LZ4_RAW,
                Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
                false,
                WriterVersion::PARQUET_2_0,
                2 * 1024 * 1024,
                true,
            ),
            (
                "dlba_zstd_v1",
                P1Compression::ZSTD(Default::default()),
                Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
                false,
                WriterVersion::PARQUET_1_0,
                2 * 1024 * 1024,
                true,
            ),
            (
                "dlba_zstd_v2",
                P1Compression::ZSTD(Default::default()),
                Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
                false,
                WriterVersion::PARQUET_2_0,
                2 * 1024 * 1024,
                true,
            ),
            (
                "dlba_snappy_v1",
                P1Compression::SNAPPY,
                Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
                false,
                WriterVersion::PARQUET_1_0,
                2 * 1024 * 1024,
                false,
            ),
            (
                "plain_lz4_v1",
                P1Compression::LZ4_RAW,
                Some(P1Encoding::PLAIN),
                false,
                WriterVersion::PARQUET_1_0,
                256 * 1024,
                false,
            ),
            (
                "delta_ba_zstd_v2",
                P1Compression::ZSTD(Default::default()),
                Some(P1Encoding::DELTA_BYTE_ARRAY),
                false,
                WriterVersion::PARQUET_2_0,
                256 * 1024,
                false,
            ),
        ];

        let tas = TestAllocatorState::new();
        for (name, codec, enc, dict, ver, page_sz, expect_partial_savings) in cases {
            let (parquet, meta) =
                write_varchar_parquet(&big_values, codec, enc, dict, ver, page_sz);
            let col_meta = &meta.row_groups[0].columns()[0];
            let (start, len) = col_meta.byte_range();
            let raw = &parquet[start as usize..(start + len) as usize];
            let d = &meta.schema_descr.columns()[0].descriptor;
            let desc = reconstruct_descriptor(
                6,
                0,
                d.max_rep_level as u8,
                d.max_def_level as u8,
                d.primitive_type.field_info.repetition,
            );
            let make_chunk = || ColumnChunk {
                bytes: raw.into(),
                compression: col_meta.compression(),
                descriptor: desc.clone(),
                num_values: col_meta.num_values(),
            };
            let info = QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
                column_top: 0,
                format: None,
                ascii: Some(false),
                id: None,
            };

            // Full non-windowed aux-only decode + partial-decompression savings assertion.
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            let before_decomp = THREAD_PARTIAL_DECOMPRESSED_BYTES.get();
            let before_skip = THREAD_PARTIAL_SKIPPED_BYTES.get();
            super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                info,
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: ROWS,
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            let delta_decomp = THREAD_PARTIAL_DECOMPRESSED_BYTES.get() - before_decomp;
            let delta_skip = THREAD_PARTIAL_SKIPPED_BYTES.get() - before_skip;
            assert_eq!(bufs.is_aux_only, 1, "{name}");
            assert!(bufs.data_vec.is_empty(), "{name}: data_vec must be empty");
            assert!(
                bufs.page_buffers.is_empty(),
                "{name}: page_buffers must be empty"
            );
            verify_aux_headers_match(&bufs.aux_vec, &big_values, false, name);
            if expect_partial_savings {
                assert!(
                    delta_decomp > 0 && delta_skip > 0,
                    "{name}: expected partial decompression stats, got decomp={delta_decomp}, skip={delta_skip}"
                );
                assert!(
                    delta_decomp * 10 < delta_decomp + delta_skip,
                    "{name}: expected <10% of 1 MiB page decompressed, got decomp={delta_decomp}, total={}",
                    delta_decomp + delta_skip
                );
            }

            // Filtered aux-only decode (both packed and FILL_NULLS).
            let filter: Vec<i64> = (0..ROWS as i64).step_by(11).collect();
            let expected_packed: Vec<Option<String>> = filter
                .iter()
                .map(|&r| big_values[r as usize].clone())
                .collect();
            super::decode_column_chunk_filtered_with_options::<false>(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                info,
                &filter,
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: ROWS,
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(bufs.is_aux_only, 1, "{name} filtered");
            verify_aux_headers_match(
                &bufs.aux_vec,
                &expected_packed,
                false,
                &format!("{name}_packed"),
            );

            let mut expected_filled = vec![None; ROWS];
            for &r in &filter {
                expected_filled[r as usize] = big_values[r as usize].clone();
            }
            super::decode_column_chunk_filtered_with_options::<true>(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                info,
                &filter,
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: ROWS,
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(bufs.is_aux_only, 1, "{name} fill_nulls");
            verify_aux_headers_match(
                &bufs.aux_vec,
                &expected_filled,
                false,
                &format!("{name}_filled"),
            );

            // Windowed DecodeProgress across 3 windows: verifies SharedPage partial-prefix caching
            // and exact resume without re-decompressing the full page!
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut pages = WindowPages::default();
            for (w_lo, w_hi) in [(0, 800), (800, 1_600), (1_600, ROWS)] {
                super::decode_column_chunk_with_options(
                    &mut ctx,
                    &mut bufs,
                    make_chunk(),
                    info,
                    super::DecodeColumnOptions {
                        row_lo: w_lo,
                        row_hi: w_hi,
                        column_name: "s",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: Some(WindowDecode::of(&mut progress, 0, &mut pages)),
                        offset_index: None,
                        page_index: None,
                        col_index: 0,
                        allow_borrowed_data: false,
                        allow_borrowed_varchar: true,
                        want_dict_codes: false,
                        want_aux_only: true,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )
                .unwrap();
                assert_eq!(bufs.is_aux_only, 1, "{name} win {w_lo}..{w_hi}");
                verify_aux_headers_match(
                    &bufs.aux_vec,
                    &big_values[w_lo..w_hi],
                    false,
                    &format!("{name}_win_{w_lo}_{w_hi}"),
                );
            }
        }

        // 2) RLE_DICTIONARY encoding (low-cardinality strings with leading NULL run) in aux-only mode.
        {
            let mut dict_vals: Vec<Option<String>> = vec![None; 17];
            dict_vals.extend((0..1_000).map(|i| match i % 5 {
                0 => None,
                1 => Some(String::new()),
                2 => Some("alpha".to_string()),
                3 => Some("beta_longer_dict_entry_0123456789".to_string()),
                _ => Some("γδ_🚀".to_string()),
            }));
            let (parquet, meta) = write_varchar_parquet(
                &dict_vals,
                P1Compression::LZ4_RAW,
                None,
                true,
                WriterVersion::PARQUET_2_0,
                64 * 1024,
            );
            let col_meta = &meta.row_groups[0].columns()[0];
            let (start, len) = col_meta.byte_range();
            let raw = &parquet[start as usize..(start + len) as usize];
            let d = &meta.schema_descr.columns()[0].descriptor;
            let desc = reconstruct_descriptor(
                6,
                0,
                d.max_rep_level as u8,
                d.max_def_level as u8,
                d.primitive_type.field_info.repetition,
            );
            let info = QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
                column_top: 0,
                format: None,
                ascii: Some(false),
                id: None,
            };
            let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                ColumnChunk {
                    bytes: raw.into(),
                    compression: col_meta.compression(),
                    descriptor: desc,
                    num_values: col_meta.num_values(),
                },
                info,
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: dict_vals.len(),
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(bufs.is_aux_only, 1);
            assert!(bufs.page_buffers.is_empty());
            verify_aux_headers_match(&bufs.aux_vec, &dict_vals, false, "rle_dict_coltop");

            // Truncated compressed LZ4 chunk must fail cleanly in aux-only mode.
            let trunc = &raw[..raw.len().min(32)];
            let mut err_bufs = ColumnChunkBuffers::new(tas.allocator());
            let mut err_ctx = DecodeContext::new(trunc.as_ptr(), trunc.len() as u64);
            let desc2 = reconstruct_descriptor(
                6,
                0,
                d.max_rep_level as u8,
                d.max_def_level as u8,
                d.primitive_type.field_info.repetition,
            );
            assert!(super::decode_column_chunk_with_options(
                &mut err_ctx,
                &mut err_bufs,
                ColumnChunk {
                    bytes: trunc.into(),
                    compression: col_meta.compression(),
                    descriptor: desc2,
                    num_values: col_meta.num_values(),
                },
                info,
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: dict_vals.len(),
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .is_err());
        }

        // 3) Prefix-growth fallback: alternating huge (20 KiB) and 0-byte lengths force wide delta
        //    bitwidths (~16 bits/val -> > initial 2 B/val estimate) so partial decompress grows prefix!
        {
            let wild_vals: Vec<Option<String>> = (0..1_200)
                .map(|i| {
                    if i % 2 == 0 {
                        Some("x".repeat(16_384 + (i % 17)))
                    } else {
                        Some(String::new())
                    }
                })
                .collect();
            for codec in [
                P1Compression::LZ4_RAW,
                P1Compression::ZSTD(Default::default()),
            ] {
                let (parquet, meta) = write_varchar_parquet(
                    &wild_vals,
                    codec,
                    Some(P1Encoding::DELTA_LENGTH_BYTE_ARRAY),
                    false,
                    WriterVersion::PARQUET_2_0,
                    16 * 1024 * 1024,
                );
                let col_meta = &meta.row_groups[0].columns()[0];
                let (start, len) = col_meta.byte_range();
                let raw = &parquet[start as usize..(start + len) as usize];
                let d = &meta.schema_descr.columns()[0].descriptor;
                let desc = reconstruct_descriptor(
                    6,
                    0,
                    d.max_rep_level as u8,
                    d.max_def_level as u8,
                    d.primitive_type.field_info.repetition,
                );
                let mut ctx = DecodeContext::new(parquet.as_ptr(), parquet.len() as u64);
                let mut bufs = ColumnChunkBuffers::new(tas.allocator());
                super::decode_column_chunk_with_options(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunk {
                        bytes: raw.into(),
                        compression: col_meta.compression(),
                        descriptor: desc,
                        num_values: col_meta.num_values(),
                    },
                    QdbMetaCol {
                        column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
                        column_top: 0,
                        format: None,
                        ascii: Some(true),
                        id: None,
                    },
                    super::DecodeColumnOptions {
                        row_lo: 0,
                        row_hi: wild_vals.len(),
                        column_name: "s",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: None,
                        offset_index: None,
                        page_index: None,
                        col_index: 0,
                        allow_borrowed_data: false,
                        allow_borrowed_varchar: true,
                        want_dict_codes: false,
                        want_aux_only: true,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )
                .unwrap();
                assert_eq!(bufs.is_aux_only, 1);
                verify_aux_headers_match(&bufs.aux_vec, &wild_vals, true, "prefix_growth");
            }
        }
    }

    #[test]
    fn test_parquet_aux_only_rejects_inflated_uncompressed_page_size() {
        use crate::parquet_read::decode_progress::{DecodeProgress, WindowDecode, WindowPages};
        use parquet2::compression::Compression;
        use parquet2::encoding::delta_bitpacked;
        use parquet2::schema::Repetition;
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{
            DataPageHeader as ThriftDataPageHeader, DataPageHeaderV2 as ThriftDataPageHeaderV2,
            Encoding as ThriftEncoding, PageHeader as ThriftPageHeader, PageType as ThriftPageType,
        };

        // Encode 64 lengths of 100 bytes each (6_400 bytes of string data expected),
        // but supply only 32 bytes of string payload and lie in PageHeader.uncompressed_page_size.
        let mut lengths_block = Vec::new();
        delta_bitpacked::encode((0..64).map(|_| 100i64), &mut lengths_block);
        let mut body = lengths_block.clone();
        body.extend_from_slice(&[b'x'; 32]);
        let inflated_uncompressed = (body.len() + 8_192) as i32;

        let make_v1_chunk = || {
            let mut raw = Vec::new();
            let hdr = ThriftPageHeader {
                type_: ThriftPageType::DATA_PAGE,
                uncompressed_page_size: inflated_uncompressed,
                compressed_page_size: body.len() as i32,
                crc: None,
                data_page_header: Some(ThriftDataPageHeader {
                    num_values: 64,
                    encoding: ThriftEncoding::DELTA_LENGTH_BYTE_ARRAY,
                    definition_level_encoding: ThriftEncoding::RLE,
                    repetition_level_encoding: ThriftEncoding::RLE,
                    statistics: None,
                }),
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: None,
            };
            let mut prot = TCompactOutputProtocol::new(&mut raw);
            hdr.write_to_out_protocol(&mut prot).unwrap();
            raw.extend_from_slice(&body);
            raw
        };

        let make_v2_chunk = || {
            let mut raw = Vec::new();
            let hdr = ThriftPageHeader {
                type_: ThriftPageType::DATA_PAGE_V2,
                uncompressed_page_size: inflated_uncompressed,
                compressed_page_size: body.len() as i32,
                crc: None,
                data_page_header: None,
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: Some(ThriftDataPageHeaderV2 {
                    num_values: 64,
                    num_nulls: 0,
                    num_rows: 64,
                    encoding: ThriftEncoding::DELTA_LENGTH_BYTE_ARRAY,
                    definition_levels_byte_length: 0,
                    repetition_levels_byte_length: 0,
                    is_compressed: Some(false),
                    statistics: None,
                }),
            };
            let mut prot = TCompactOutputProtocol::new(&mut raw);
            hdr.write_to_out_protocol(&mut prot).unwrap();
            raw.extend_from_slice(&body);
            raw
        };

        let tas = TestAllocatorState::new();
        let info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
            column_top: 0,
            format: None,
            ascii: Some(true),
            id: None,
        };
        for (label, raw) in [
            ("v1_inflated", make_v1_chunk()),
            ("v2_inflated", make_v2_chunk()),
        ] {
            let make_chunk = || ColumnChunk {
                bytes: raw.as_slice().into(),
                compression: Compression::Uncompressed,
                descriptor: reconstruct_descriptor(6, 0, 0, 0, Repetition::Required),
                num_values: 64,
            };

            // Direct non-windowed aux-only decode must reject the inflated header.
            let mut ctx = DecodeContext::new(raw.as_ptr(), raw.len() as u64);
            let mut bufs = ColumnChunkBuffers::new(tas.allocator());
            let err = super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                info,
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: 64,
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            );
            assert!(
                err.is_err(),
                "{label}: direct aux-only must reject inflated uncompressed_page_size"
            );

            // Windowed DecodeProgress aux-only decode must also reject the inflated header.
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut pages = WindowPages::default();
            let err_win = super::decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                info,
                super::DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: 64,
                    column_name: "s",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 0, &mut pages)),
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            );
            assert!(
                err_win.is_err(),
                "{label}: windowed aux-only must reject inflated uncompressed_page_size"
            );
        }
    }

    #[test]
    fn test_parquet_aux_only_concatenated_zstd_page() {
        use crate::parquet_read::decompress::{
            THREAD_PARTIAL_DECOMPRESSED_BYTES, THREAD_PARTIAL_SKIPPED_BYTES,
        };
        use parquet2::compression::{compress, Compression, CompressionOptions};
        use parquet2::encoding::delta_bitpacked;
        use parquet2::schema::Repetition;
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{
            DataPageHeaderV2 as ThriftDataPageHeaderV2, Encoding as ThriftEncoding,
            PageHeader as ThriftPageHeader, PageType as ThriftPageType,
        };

        const ROWS: usize = 2_000;
        let lengths: Vec<i64> = (0..ROWS)
            .map(|i| if i % 10 == 0 { 0 } else { 512 })
            .collect();
        let mut uncompressed_values = Vec::new();
        delta_bitpacked::encode(lengths.iter().copied(), &mut uncompressed_values);
        let lengths_end = uncompressed_values.len();
        let payload_bytes: usize = lengths.iter().map(|&l| l as usize).sum();
        uncompressed_values.resize(lengths_end + payload_bytes, b'z');

        // Build a valid ZSTD stream consisting of a skippable frame + two concatenated ZSTD frames
        // whose first frame splits cleanly inside the delta-lengths block.
        let split = (lengths_end / 2).max(64);
        let mut zstd_part1 = Vec::new();
        let mut zstd_part2 = Vec::new();
        compress(
            CompressionOptions::Zstd(None),
            &uncompressed_values[..split],
            &mut zstd_part1,
        )
        .unwrap();
        compress(
            CompressionOptions::Zstd(None),
            &uncompressed_values[split..],
            &mut zstd_part2,
        )
        .unwrap();

        let mut compressed_body = Vec::new();
        compressed_body.extend_from_slice(&0x184D_2A50u32.to_le_bytes());
        compressed_body.extend_from_slice(&8u32.to_le_bytes());
        compressed_body.extend_from_slice(&[0x42u8; 8]);
        compressed_body.extend_from_slice(&zstd_part1);
        compressed_body.extend_from_slice(&zstd_part2);

        let mut raw = Vec::new();
        let hdr = ThriftPageHeader {
            type_: ThriftPageType::DATA_PAGE_V2,
            uncompressed_page_size: uncompressed_values.len() as i32,
            compressed_page_size: compressed_body.len() as i32,
            crc: None,
            data_page_header: None,
            index_page_header: None,
            dictionary_page_header: None,
            data_page_header_v2: Some(ThriftDataPageHeaderV2 {
                num_values: ROWS as i32,
                num_nulls: 0,
                num_rows: ROWS as i32,
                encoding: ThriftEncoding::DELTA_LENGTH_BYTE_ARRAY,
                definition_levels_byte_length: 0,
                repetition_levels_byte_length: 0,
                is_compressed: Some(true),
                statistics: None,
            }),
        };
        let mut prot = TCompactOutputProtocol::new(&mut raw);
        hdr.write_to_out_protocol(&mut prot).unwrap();
        raw.extend_from_slice(&compressed_body);

        let tas = TestAllocatorState::new();
        let mut ctx = DecodeContext::new(raw.as_ptr(), raw.len() as u64);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let before_decomp = THREAD_PARTIAL_DECOMPRESSED_BYTES.get();
        let before_skip = THREAD_PARTIAL_SKIPPED_BYTES.get();
        super::decode_column_chunk_with_options(
            &mut ctx,
            &mut bufs,
            ColumnChunk {
                bytes: raw.as_slice().into(),
                compression: Compression::Zstd,
                descriptor: reconstruct_descriptor(6, 0, 0, 0, Repetition::Required),
                num_values: ROWS as i64,
            },
            QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
                column_top: 0,
                format: None,
                ascii: Some(true),
                id: None,
            },
            super::DecodeColumnOptions {
                row_lo: 0,
                row_hi: ROWS,
                column_name: "s",
                row_group_index: 0,
                reset_bufs: true,
                records_top_rows: false,
                window: None,
                offset_index: None,
                page_index: None,
                col_index: 0,
                allow_borrowed_data: false,
                allow_borrowed_varchar: true,
                want_dict_codes: false,
                want_aux_only: true,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: false,
            },
        )
        .unwrap();
        let delta_decomp = THREAD_PARTIAL_DECOMPRESSED_BYTES.get() - before_decomp;
        let delta_skip = THREAD_PARTIAL_SKIPPED_BYTES.get() - before_skip;
        assert_eq!(bufs.is_aux_only, 1);
        assert!(delta_decomp > 0 && delta_skip > 0);
        assert!(
            delta_decomp * 10 < delta_decomp + delta_skip,
            "expected <10% decompressed on concatenated ZSTD page: decomp={delta_decomp}, total={}",
            delta_decomp + delta_skip
        );
        assert_eq!(bufs.aux_vec.len(), ROWS * 16);
        for (i, &expected_len) in lengths.iter().enumerate() {
            let base = i * 16;
            let h = u32::from_le_bytes(bufs.aux_vec[base..base + 4].try_into().unwrap());
            let ptr = u64::from_le_bytes(bufs.aux_vec[base + 8..base + 16].try_into().unwrap());
            assert_eq!(ptr, 0);
            assert_eq!(h & 4, 0);
            assert_eq!((h >> 4) as i64, expected_len);
        }
    }
}
