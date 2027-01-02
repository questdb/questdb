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

//! Parquet Page Index (`OffsetIndex` + `ColumnIndex`) loader, strict hostile-input
//! validator, shared min/max/null pruning evaluator, and intra-row-group page-aligned
//! slicing helpers.
//!
//! Works uniformly across `mmap`, explicit `io`, and `direct_io`, and across both
//! `_pm`-backed table partitions and `read_parquet()` external files. Any missing,
//! corrupt, truncated, or out-of-memory page index degrades silently to the existing
//! sequential page-header directory and whole-row-group scan path.

use std::ops::Range;
use std::sync::{Arc, Mutex};

use parquet2::metadata::FileMetaData;
use parquet2::read::{PageIndexLocation, PageIndexSink};
use parquet2::schema::types::PhysicalType;
use parquet_format_safe::thrift::protocol::TCompactInputProtocol;
use parquet_format_safe::{ColumnIndex, OffsetIndex};
use qdb_core::col_type::ColumnTypeTag;

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
#[cfg(feature = "batch-engine")]
use crate::kernel::expr::types::{tag as sql_tag, SqlType};
#[cfg(feature = "batch-engine")]
use crate::kernel::held::Shared;
#[cfg(feature = "batch-engine")]
use crate::kernel::runtime_filter::minmax::{
    cmp_decimal256, decimal128_to_i128, i128_to_decimal128, micro_to_exact_nano,
    nano_to_exact_micro, MinMax, MAX_MICRO_FOR_NANO, MIN_MICRO_FOR_NANO,
};
#[cfg(feature = "batch-engine")]
use crate::kernel::runtime_filter::{are_key_types_compatible, FilterState, RuntimeFilter};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_chunk::ByteRange;
use crate::parquet_read::row_groups::{resize_signed_be, ParquetDecoder};
use crate::parquet_read::{
    ColumnFilterPacked, ColumnFilterValues, FILTER_OP_BETWEEN, FILTER_OP_EQ, FILTER_OP_GE,
    FILTER_OP_GT, FILTER_OP_IS_NOT_NULL, FILTER_OP_IS_NULL, FILTER_OP_LE, FILTER_OP_LT,
};

const MILLIS_PER_DAY: i64 = 86_400_000;
const MIN_MILLI_FOR_MICRO: i64 = i64::MIN / 1_000;
const MAX_MILLI_FOR_MICRO: i64 = i64::MAX / 1_000;
const MIN_MILLI_FOR_NANO: i64 = i64::MIN / 1_000_000;
const MAX_MILLI_FOR_NANO: i64 = i64::MAX / 1_000_000;

/// Single-key runtime filter descriptor passed to Parquet page-index pruning (`ColumnIndex` +
/// `OffsetIndex`), supporting min/max range disjointness, null-page elimination, small exact-set
/// checks, and constant-page `ExactBitset`/`SplitBloom` probes.
#[cfg(feature = "batch-engine")]
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct RfPageFilterDesc {
    /// Parquet column index inside the file / `_pm` sidecar.
    pub parquet_col_idx: u32,
    /// QuestDB column type code of the Parquet column.
    pub qdb_col_type: i32,
    /// Published `*const Shared<RuntimeFilter>` handle (single-key).
    pub rf: *const Shared<RuntimeFilter>,
}

#[cfg(feature = "batch-engine")]
const _: () = {
    assert!(std::mem::size_of::<RfPageFilterDesc>() == 16);
    assert!(std::mem::offset_of!(RfPageFilterDesc, parquet_col_idx) == 0);
    assert!(std::mem::offset_of!(RfPageFilterDesc, qdb_col_type) == 4);
    assert!(std::mem::offset_of!(RfPageFilterDesc, rf) == 8);
};

/// Upper bound on pages accepted from a single column chunk's `OffsetIndex`.
/// Rejects hostile/corrupt indexes claiming an implausible page count before allocation.
pub const MAX_PAGES_PER_CHUNK: usize = 1_000_000;

/// Upper bound passed to Thrift's compact protocol parser for a single index payload.
const MAX_THRIFT_INDEX_BYTES: usize = 64 * 1024 * 1024;

/// Upper bound on Thrift footer bytes accepted by the streaming index-location parser.
const MAX_THRIFT_FOOTER_BYTES: usize = 256 * 1024 * 1024;

/// Raw file byte locations of a column chunk's `OffsetIndex` and `ColumnIndex`.
/// Non-positive offset or length signals an absent index.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChunkIndexLoc {
    pub offset_index_offset: i64,
    pub offset_index_length: i32,
    pub column_index_offset: i64,
    pub column_index_length: i32,
}

impl ChunkIndexLoc {
    /// Returns the validated `[lo, hi)` file byte range of the chunk's `OffsetIndex`,
    /// or `None` when absent or out of `file_size` bounds.
    #[inline]
    pub fn offset_index_range(&self, file_size: u64) -> Option<Range<u64>> {
        checked_index_range(
            self.offset_index_offset,
            self.offset_index_length,
            file_size,
        )
    }

    /// Returns the validated `[lo, hi)` file byte range of the chunk's `ColumnIndex`,
    /// or `None` when absent or out of `file_size` bounds.
    #[inline]
    pub fn column_index_range(&self, file_size: u64) -> Option<Range<u64>> {
        checked_index_range(
            self.column_index_offset,
            self.column_index_length,
            file_size,
        )
    }
}

#[inline]
fn checked_index_range(offset: i64, length: i32, file_size: u64) -> Option<Range<u64>> {
    if offset <= 0 || length <= 0 {
        return None;
    }
    let start = offset as u64;
    let end = start.checked_add(length as u64)?;
    if end > file_size {
        return None;
    }
    Some(start..end)
}

/// Flat directory of `(OffsetIndex, ColumnIndex)` byte ranges for every `(row_group, column)`
/// of a Parquet file, tracked under `QdbAllocator`.
pub struct FooterIndexDirectory {
    row_group_count: usize,
    col_count: usize,
    locs: AcVec<ChunkIndexLoc>,
    has_any_offset_index: bool,
    has_any_column_index: bool,
}

impl FooterIndexDirectory {
    /// Builds the directory directly from an already-parsed Parquet `FileMetaData`
    /// (used by `ParquetFileDecoder` / `read_parquet()`). Returns `None` on OOM (clearing
    /// the thread-local alloc error) or when the file carries no page indexes at all.
    pub fn from_file_metadata(meta: &FileMetaData, allocator: QdbAllocator) -> Option<Self> {
        let row_group_count = meta.row_groups.len();
        let col_count = meta.schema_descr.columns().len();
        if row_group_count == 0 || col_count == 0 {
            return None;
        }
        let total = row_group_count.checked_mul(col_count)?;
        let mut locs = AcVec::new_in(allocator);
        if locs.reserve(total).is_err() {
            let _ = take_last_alloc_error();
            return None;
        }
        let mut has_any_offset_index = false;
        let mut has_any_column_index = false;
        for rg in &meta.row_groups {
            let cols = rg.columns();
            if cols.len() != col_count {
                return None;
            }
            for col in cols {
                let cc = col.column_chunk();
                let loc = ChunkIndexLoc {
                    offset_index_offset: cc.offset_index_offset.unwrap_or(0),
                    offset_index_length: cc.offset_index_length.unwrap_or(0),
                    column_index_offset: cc.column_index_offset.unwrap_or(0),
                    column_index_length: cc.column_index_length.unwrap_or(0),
                };
                has_any_offset_index |= loc.offset_index_offset > 0 && loc.offset_index_length > 0;
                has_any_column_index |= loc.column_index_offset > 0 && loc.column_index_length > 0;
                if locs.push(loc).is_err() {
                    let _ = take_last_alloc_error();
                    return None;
                }
            }
        }
        if !has_any_offset_index && !has_any_column_index {
            return None;
        }
        Some(Self {
            row_group_count,
            col_count,
            locs,
            has_any_offset_index,
            has_any_column_index,
        })
    }

    /// Streams only the `row_groups[rg].columns[col].{offset,column}_index_{offset,length}`
    /// fields out of a Parquet Thrift `FileMetaData` footer slice, skipping schema,
    /// statistics, and key-value metadata without allocating them.
    ///
    /// Returns `None` on malformed/truncated Thrift, count mismatch against `_pm`, OOM
    /// (clearing `take_last_alloc_error()`), or when no page index offsets are present.
    pub fn parse_thrift_footer(
        footer_bytes: &[u8],
        expected_rg_count: usize,
        expected_col_count: usize,
        allocator: QdbAllocator,
    ) -> Option<Self> {
        if footer_bytes.is_empty()
            || footer_bytes.len() > MAX_THRIFT_FOOTER_BYTES
            || expected_rg_count == 0
            || expected_col_count == 0
        {
            return None;
        }
        let total = expected_rg_count.checked_mul(expected_col_count)?;
        let mut locs = AcVec::new_in(allocator);
        if locs.reserve(total).is_err() {
            let _ = take_last_alloc_error();
            return None;
        }

        let mut reader = CompactSliceReader::new(footer_bytes);
        let mut found_row_groups = false;
        let mut has_any_offset_index = false;
        let mut has_any_column_index = false;
        let mut last_field_id: i16 = 0;

        loop {
            let (field_id, field_type) = reader.read_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match (field_id, field_type) {
                // FileMetaData field 4: row_groups (list<RowGroup>)
                (4, COMPACT_LIST) => {
                    if found_row_groups {
                        return None;
                    }
                    let (elem_type, rg_count) = reader.read_list_header()?;
                    if elem_type != COMPACT_STRUCT || rg_count as usize != expected_rg_count {
                        return None;
                    }
                    for _ in 0..expected_rg_count {
                        if !parse_row_group_index_locs(
                            &mut reader,
                            expected_col_count,
                            &mut locs,
                            &mut has_any_offset_index,
                            &mut has_any_column_index,
                        ) {
                            return None;
                        }
                    }
                    found_row_groups = true;
                    // All index locations live inside field 4; trailing fields (key_value_metadata,
                    // created_by, column_orders) need not be traversed.
                    break;
                }
                _ => {
                    reader.skip_field_value(field_type, MAX_THRIFT_SKIP_DEPTH)?;
                }
            }
        }

        if !found_row_groups || locs.len() != total {
            return None;
        }
        if !has_any_offset_index && !has_any_column_index {
            return None;
        }
        Some(Self {
            row_group_count: expected_rg_count,
            col_count: expected_col_count,
            locs,
            has_any_offset_index,
            has_any_column_index,
        })
    }

    #[inline]
    pub fn row_group_count(&self) -> usize {
        self.row_group_count
    }

    #[inline]
    pub fn col_count(&self) -> usize {
        self.col_count
    }

    #[inline]
    pub fn has_any_offset_index(&self) -> bool {
        self.has_any_offset_index
    }

    #[inline]
    pub fn has_any_column_index(&self) -> bool {
        self.has_any_column_index
    }

    #[inline]
    pub fn get(&self, row_group: usize, col: usize) -> Option<ChunkIndexLoc> {
        if row_group >= self.row_group_count || col >= self.col_count {
            return None;
        }
        self.locs.get(row_group * self.col_count + col).copied()
    }

    /// Computes the exact global `[min_lo, max_hi)` file byte span covering all valid
    /// `OffsetIndex` and `ColumnIndex` entries in a single lock-free, allocation-free pass.
    ///
    /// Mirrors [`FilePageIndex::plan_rg_index_ranges`]: a chunk's `ColumnIndex` is included only
    /// when its `OffsetIndex` is also valid within `file_size`, since `ColumnIndex` cannot map
    /// pages to row ranges without a valid `OffsetIndex`.
    /// Returns `None` if `file_size == 0` or no valid index ranges lie within `file_size`.
    pub fn byte_span(&self, file_size: u64) -> Option<Range<u64>> {
        if file_size == 0 || !self.has_any_offset_index {
            return None;
        }
        let mut min_lo = u64::MAX;
        let mut max_hi = 0u64;
        for loc in self.locs.as_slice() {
            let Some(off_range) = loc.offset_index_range(file_size) else {
                continue;
            };
            if off_range.start < min_lo {
                min_lo = off_range.start;
            }
            if off_range.end > max_hi {
                max_hi = off_range.end;
            }
            if let Some(col_range) = loc.column_index_range(file_size) {
                if col_range.start < min_lo {
                    min_lo = col_range.start;
                }
                if col_range.end > max_hi {
                    max_hi = col_range.end;
                }
            }
        }
        if min_lo < max_hi {
            Some(min_lo..max_hi)
        } else {
            None
        }
    }
}

/// Cap on upfront [`AcPageIndexSink`] pre-reservation before wire validation (`65_536` chunks
/// = 1.5 MiB). Covers wide real-world files (e.g. 226 RGs x 105 cols = 23,730 chunks) in a single
/// exact allocation while bounding upfront RSS on hostile padded footers.
const MAX_INITIAL_PAGE_INDEX_CAP: usize = 65_536;

/// Memory-tracked Pass-1 [`PageIndexSink`] that captures `(row_group, column)` [`ChunkIndexLoc`]s
/// while `parquet2` scans the Thrift footer, eliminating any redundant Pass-2 footer scan.
///
/// Allocates zero bytes for files without Page Indexes and degrades silently to `None` on OOM
/// (clearing `take_last_alloc_error()`), matching [`FooterIndexDirectory::parse_thrift_footer`].
pub struct AcPageIndexSink {
    allocator: QdbAllocator,
    locs: AcVec<ChunkIndexLoc>,
    total_seen: usize,
    total_hint: usize,
    offset_index_count: usize,
    column_index_count: usize,
    oom: bool,
}

impl AcPageIndexSink {
    pub fn new(allocator: QdbAllocator) -> Self {
        let locs = AcVec::new_in(allocator.clone());
        Self {
            allocator,
            locs,
            total_seen: 0,
            total_hint: 0,
            offset_index_count: 0,
            column_index_count: 0,
            oom: false,
        }
    }

    #[cold]
    fn abort_oom(&mut self) {
        let _ = take_last_alloc_error();
        self.locs = AcVec::new_in(self.allocator.clone());
        self.offset_index_count = 0;
        self.column_index_count = 0;
        self.oom = true;
    }

    /// Finalizes the collected locations into a [`FilePageIndex`] if at least one valid
    /// `OffsetIndex` or `ColumnIndex` was seen and no OOM or dimension mismatch occurred.
    pub fn into_file_page_index(
        self,
        row_group_count: usize,
        col_count: usize,
    ) -> Option<Arc<FilePageIndex>> {
        let has_any_offset_index = self.offset_index_count > 0;
        let has_any_column_index = self.column_index_count > 0;
        if self.oom
            || (!has_any_offset_index && !has_any_column_index)
            || row_group_count == 0
            || col_count == 0
        {
            return None;
        }
        let total = row_group_count.checked_mul(col_count)?;
        if self.locs.len() != total {
            return None;
        }
        let directory = FooterIndexDirectory {
            row_group_count,
            col_count,
            locs: self.locs,
            has_any_offset_index,
            has_any_column_index,
        };
        FilePageIndex::with_directory(directory, self.allocator)
    }
}

impl PageIndexSink for AcPageIndexSink {
    fn clear(&mut self) {
        self.locs.clear();
        self.total_seen = 0;
        self.total_hint = 0;
        self.offset_index_count = 0;
        self.column_index_count = 0;
        // Keep `self.oom` sticky so hostile duplicate field-4 lists cannot repeatedly trip OOM.
    }

    #[inline(always)]
    fn mark(&self) -> usize {
        self.total_seen
    }

    fn truncate(&mut self, mark: usize) {
        if mark < self.total_seen {
            self.total_seen = mark;
            if !self.locs.is_empty() {
                // Scan only the discarded tail so repeated duplicate field-1 overwrites remain
                // O(N) amortized across the entire footer. Keep the already-materialized zeroed
                // prefix `0..mark` intact so subsequent pushes at `mark` stay O(1) and never
                // re-trigger the `0..idx` backfill loop.
                if let Some(discarded) = self.locs.as_slice().get(mark..) {
                    for loc in discarded {
                        if loc.offset_index_offset > 0 && loc.offset_index_length > 0 {
                            self.offset_index_count -= 1;
                        }
                        if loc.column_index_offset > 0 && loc.column_index_length > 0 {
                            self.column_index_count -= 1;
                        }
                    }
                }
                self.locs.truncate(mark);
            }
        }
    }

    #[inline(always)]
    fn hint_total_chunks(&mut self, total: usize) {
        self.total_hint = total;
    }

    #[inline]
    fn push(&mut self, raw: PageIndexLocation) {
        let idx = self.total_seen;
        self.total_seen = self.total_seen.saturating_add(1);
        if self.oom {
            return;
        }
        let loc = ChunkIndexLoc {
            offset_index_offset: raw.offset_index_offset,
            offset_index_length: raw.offset_index_length,
            column_index_offset: raw.column_index_offset,
            column_index_length: raw.column_index_length,
        };
        let has_off = loc.offset_index_offset > 0 && loc.offset_index_length > 0;
        let has_col = loc.column_index_offset > 0 && loc.column_index_length > 0;

        if self.locs.is_empty() {
            if !has_off && !has_col {
                return;
            }
            let cap = self
                .total_hint
                .min(idx.saturating_add(MAX_INITIAL_PAGE_INDEX_CAP))
                .max(idx.saturating_add(1));
            if self.locs.reserve(cap).is_err() {
                self.abort_oom();
                return;
            }
            for _ in 0..idx {
                if self.locs.push(ChunkIndexLoc::default()).is_err() {
                    self.abort_oom();
                    return;
                }
            }
        }

        if self.locs.push(loc).is_err() {
            self.abort_oom();
            return;
        }
        if has_off {
            self.offset_index_count += 1;
        }
        if has_col {
            self.column_index_count += 1;
        }
    }
}

const COMPACT_STOP: u8 = 0x00;
const COMPACT_BOOL_TRUE: u8 = 0x01;
const COMPACT_BOOL_FALSE: u8 = 0x02;
const COMPACT_BYTE: u8 = 0x03;
const COMPACT_I16: u8 = 0x04;
const COMPACT_I32: u8 = 0x05;
const COMPACT_I64: u8 = 0x06;
const COMPACT_DOUBLE: u8 = 0x07;
const COMPACT_BINARY: u8 = 0x08;
const COMPACT_LIST: u8 = 0x09;
const COMPACT_SET: u8 = 0x0A;
const COMPACT_MAP: u8 = 0x0B;
const COMPACT_STRUCT: u8 = 0x0C;
const MAX_THRIFT_SKIP_DEPTH: u8 = 32;

/// Zero-allocation Thrift Compact Protocol slice reader for streaming `FileMetaData`
/// index locations without allocating skipped schema/statistics strings or triggering
/// UTF-8 validation on raw binary statistics.
struct CompactSliceReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> CompactSliceReader<'a> {
    #[inline]
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    fn read_u8(&mut self) -> Option<u8> {
        let b = *self.buf.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    #[inline]
    fn skip_bytes(&mut self, n: usize) -> Option<()> {
        let end = self.pos.checked_add(n)?;
        if end > self.buf.len() {
            return None;
        }
        self.pos = end;
        Some(())
    }

    #[inline]
    fn read_varint_u64(&mut self) -> Option<u64> {
        let mut result = 0u64;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            if shift == 63 && (b & 0xFE) != 0 {
                return None;
            }
            result |= ((b & 0x7F) as u64) << shift;
            if (b & 0x80) == 0 {
                return Some(result);
            }
            shift += 7;
        }
    }

    #[inline]
    fn read_varint_u32(&mut self) -> Option<u32> {
        u32::try_from(self.read_varint_u64()?).ok()
    }

    #[inline]
    fn read_zigzag_i16(&mut self) -> Option<i16> {
        let n = self.read_varint_u32()?;
        let v = ((n >> 1) as i32) ^ -((n & 1) as i32);
        i16::try_from(v).ok()
    }

    #[inline]
    fn read_zigzag_i32(&mut self) -> Option<i32> {
        let n = self.read_varint_u32()?;
        Some(((n >> 1) as i32) ^ -((n & 1) as i32))
    }

    #[inline]
    fn read_zigzag_i64(&mut self) -> Option<i64> {
        let n = self.read_varint_u64()?;
        Some(((n >> 1) as i64) ^ -((n & 1) as i64))
    }

    #[inline]
    fn read_field_header(&mut self, last_field_id: &mut i16) -> Option<(i16, u8)> {
        let b = self.read_u8()?;
        if b == COMPACT_STOP {
            return Some((0, COMPACT_STOP));
        }
        let field_type = b & 0x0F;
        if field_type == COMPACT_STOP {
            return None;
        }
        let delta = (b >> 4) as i16;
        let field_id = if delta != 0 {
            last_field_id.checked_add(delta)?
        } else {
            self.read_zigzag_i16()?
        };
        *last_field_id = field_id;
        Some((field_id, field_type))
    }

    #[inline]
    fn read_list_header(&mut self) -> Option<(u8, u32)> {
        let b = self.read_u8()?;
        let elem_type = b & 0x0F;
        let size_nibble = (b >> 4) as u32;
        let len = if size_nibble != 15 {
            size_nibble
        } else {
            self.read_varint_u32()?
        };
        Some((elem_type, len))
    }

    fn skip_field_value(&mut self, field_type: u8, depth: u8) -> Option<()> {
        if depth == 0 {
            return None;
        }
        match field_type {
            // In struct fields, BOOL is carried inline in the field header nibble (1=true, 2=false).
            COMPACT_BOOL_TRUE | COMPACT_BOOL_FALSE => Some(()),
            COMPACT_BYTE => self.skip_bytes(1),
            COMPACT_I16 => self.read_varint_u64().map(|_| ()),
            COMPACT_I32 => self.read_varint_u64().map(|_| ()),
            COMPACT_I64 => self.read_varint_u64().map(|_| ()),
            COMPACT_DOUBLE => self.skip_bytes(8),
            COMPACT_BINARY => {
                let len = self.read_varint_u32()? as usize;
                self.skip_bytes(len)
            }
            COMPACT_LIST | COMPACT_SET => {
                let (elem_type, len) = self.read_list_header()?;
                for _ in 0..len {
                    self.skip_collection_elem(elem_type, depth - 1)?;
                }
                Some(())
            }
            COMPACT_MAP => {
                let len = self.read_varint_u32()?;
                if len == 0 {
                    return Some(());
                }
                let kv = self.read_u8()?;
                let k_type = kv >> 4;
                let v_type = kv & 0x0F;
                for _ in 0..len {
                    self.skip_collection_elem(k_type, depth - 1)?;
                    self.skip_collection_elem(v_type, depth - 1)?;
                }
                Some(())
            }
            COMPACT_STRUCT => {
                let mut last_id = 0i16;
                loop {
                    let (_, ft) = self.read_field_header(&mut last_id)?;
                    if ft == COMPACT_STOP {
                        break;
                    }
                    self.skip_field_value(ft, depth - 1)?;
                }
                Some(())
            }
            _ => None,
        }
    }

    fn skip_collection_elem(&mut self, elem_type: u8, depth: u8) -> Option<()> {
        if elem_type == COMPACT_BOOL_TRUE || elem_type == COMPACT_BOOL_FALSE {
            // Inside collections (list/set/map), a BOOL occupies 1 byte on the wire.
            self.skip_bytes(1)
        } else {
            self.skip_field_value(elem_type, depth)
        }
    }
}

fn parse_row_group_index_locs(
    reader: &mut CompactSliceReader<'_>,
    expected_col_count: usize,
    locs: &mut AcVec<ChunkIndexLoc>,
    has_any_offset_index: &mut bool,
    has_any_column_index: &mut bool,
) -> bool {
    let mut found_columns = false;
    let mut last_field_id: i16 = 0;
    loop {
        let Some((field_id, field_type)) = reader.read_field_header(&mut last_field_id) else {
            return false;
        };
        if field_type == COMPACT_STOP {
            break;
        }
        match (field_id, field_type) {
            // RowGroup field 1: columns (list<ColumnChunk>)
            (1, COMPACT_LIST) => {
                if found_columns {
                    return false;
                }
                let Some((elem_type, col_count)) = reader.read_list_header() else {
                    return false;
                };
                if elem_type != COMPACT_STRUCT || col_count as usize != expected_col_count {
                    return false;
                }
                for _ in 0..expected_col_count {
                    let Some(loc) = parse_column_chunk_index_loc(reader) else {
                        return false;
                    };
                    *has_any_offset_index |=
                        loc.offset_index_offset > 0 && loc.offset_index_length > 0;
                    *has_any_column_index |=
                        loc.column_index_offset > 0 && loc.column_index_length > 0;
                    if locs.push(loc).is_err() {
                        let _ = take_last_alloc_error();
                        return false;
                    }
                }
                found_columns = true;
            }
            _ => {
                if reader
                    .skip_field_value(field_type, MAX_THRIFT_SKIP_DEPTH)
                    .is_none()
                {
                    return false;
                }
            }
        }
    }
    found_columns
}

fn parse_column_chunk_index_loc(reader: &mut CompactSliceReader<'_>) -> Option<ChunkIndexLoc> {
    let mut loc = ChunkIndexLoc::default();
    let mut last_field_id: i16 = 0;
    loop {
        let (field_id, field_type) = reader.read_field_header(&mut last_field_id)?;
        if field_type == COMPACT_STOP {
            break;
        }
        match (field_id, field_type) {
            (4, COMPACT_I64) => {
                loc.offset_index_offset = reader.read_zigzag_i64()?;
            }
            (5, COMPACT_I32) => {
                loc.offset_index_length = reader.read_zigzag_i32()?;
            }
            (6, COMPACT_I64) => {
                loc.column_index_offset = reader.read_zigzag_i64()?;
            }
            (7, COMPACT_I32) => {
                loc.column_index_length = reader.read_zigzag_i32()?;
            }
            _ => {
                reader.skip_field_value(field_type, MAX_THRIFT_SKIP_DEPTH)?;
            }
        }
    }
    Some(loc)
}

/// A strictly validated data page entry derived from a Parquet `OffsetIndex`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidatedPageLocation {
    /// Byte offset of this page (header + payload) relative to the column chunk's start.
    pub rel_offset: usize,
    /// Compressed page byte size including its Thrift `PageHeader` (`> 0`).
    pub compressed_size: usize,
    /// First row index of this page within the enclosing row group (`0 <= first_row_index < rg_row_count`).
    pub first_row_index: usize,
    /// Row count covered by this page (`> 0`).
    pub row_count: usize,
}

impl ValidatedPageLocation {
    #[inline]
    pub fn byte_range(&self) -> Range<usize> {
        self.rel_offset..self.rel_offset + self.compressed_size
    }

    #[inline]
    pub fn row_end(&self) -> usize {
        self.first_row_index + self.row_count
    }
}

/// Strictly validated `OffsetIndex` for one `(row_group, column)` chunk.
///
/// Invariants guaranteed by [`parse_and_validate_offset_index`]:
/// - `pages` is non-empty, `pages.len() <= rg_row_count`, and `pages.len() <= MAX_PAGES_PER_CHUNK`.
/// - `pages[0].first_row_index == 0`, `pages[i].first_row_index < pages[i + 1].first_row_index < rg_row_count`,
///   and the pages partition `[0, rg_row_count)` with every `row_count > 0`.
/// - Every `byte_range()` lies inside `0..chunk_len`, is non-empty (`compressed_size > 0`), and
///   starts where the preceding page ends (`pages[i].rel_offset == pages[i - 1].byte_range().end`).
/// - If `dict_range` is `Some(0..dict_end)`, `dict_end == pages[0].rel_offset` and lies strictly
///   inside `[0, pages[0].rel_offset)`.
pub struct ValidatedOffsetIndex {
    pub dict_range: Option<Range<usize>>,
    pub pages: AcVec<ValidatedPageLocation>,
    pub rg_row_count: usize,
}

/// Parses and strictly validates an `OffsetIndex` payload against the column chunk bounds
/// `[chunk_start, chunk_start + chunk_len)` and `rg_row_count`.
///
/// Returns `None` on ANY invalid, truncated, overlapping, non-contiguous, non-monotonic, out-of-bounds,
/// oversized, or OOM input (clearing `take_last_alloc_error()` on OOM) so callers silently
/// fall back to the sequential page-header directory.
pub fn parse_and_validate_offset_index(
    bytes: &[u8],
    chunk_start: u64,
    chunk_len: u64,
    rg_row_count: usize,
    allocator: &QdbAllocator,
) -> Option<ValidatedOffsetIndex> {
    if bytes.is_empty() || chunk_len == 0 || rg_row_count == 0 {
        return None;
    }
    let chunk_end = chunk_start.checked_add(chunk_len)?;
    let chunk_len_usize = usize::try_from(chunk_len).ok()?;

    let max_bytes = bytes
        .len()
        .saturating_mul(16)
        .saturating_add(4096)
        .min(MAX_THRIFT_INDEX_BYTES);
    let mut i_prot = TCompactInputProtocol::new(bytes, max_bytes);
    let raw = OffsetIndex::read_from_in_protocol(&mut i_prot).ok()?;
    let n = raw.page_locations.len();
    if n == 0 || n > rg_row_count || n > MAX_PAGES_PER_CHUNK {
        return None;
    }

    let mut pages: AcVec<ValidatedPageLocation> = AcVec::new_in(allocator.clone());
    if pages.reserve(n).is_err() {
        let _ = take_last_alloc_error();
        return None;
    }

    let mut prev_end: u64 = 0;
    let mut prev_first_row: usize = 0;
    let mut dict_range: Option<Range<usize>> = None;

    for (i, loc) in raw.page_locations.iter().enumerate() {
        if loc.offset < 0
            || loc.compressed_page_size <= 0
            || loc.first_row_index < 0
            || loc
                .offset
                .checked_add(loc.compressed_page_size as i64)
                .is_none()
        {
            return None;
        }
        let offset = loc.offset as u64;
        let size = loc.compressed_page_size as u64;
        let end = offset.checked_add(size)?;
        if offset < chunk_start || end > chunk_end {
            return None;
        }
        let rel_offset = usize::try_from(offset - chunk_start).ok()?;
        let compressed_size = usize::try_from(size).ok()?;
        let rel_end = rel_offset.checked_add(compressed_size)?;
        if rel_end > chunk_len_usize {
            return None;
        }

        let first_row = usize::try_from(loc.first_row_index).ok()?;
        if first_row >= rg_row_count {
            return None;
        }

        if i == 0 {
            // Page 0 must cover row 0 so the page directory covers the entire row group.
            if first_row != 0 {
                return None;
            }
            if offset > chunk_start {
                dict_range = Some(0..rel_offset);
            }
        } else {
            if first_row <= prev_first_row {
                return None;
            }
            // The pages of a chunk follow each other, so bytes between two data pages are a page that
            // the index does not list: another dictionary, which the pages after it index.
            if offset != prev_end {
                return None;
            }
            // Backfill the previous page's exact row count.
            pages[i - 1].row_count = first_row - prev_first_row;
        }

        if pages
            .push(ValidatedPageLocation {
                rel_offset,
                compressed_size,
                first_row_index: first_row,
                row_count: 0,
            })
            .is_err()
        {
            let _ = take_last_alloc_error();
            return None;
        }
        prev_end = end;
        prev_first_row = first_row;
    }

    pages[n - 1].row_count = rg_row_count - prev_first_row;
    Some(ValidatedOffsetIndex { dict_range, pages, rg_row_count })
}

/// Parses and structurally validates a `ColumnIndex` payload against `expected_page_count`.
/// Returns `None` on malformed Thrift or mismatched list lengths.
pub fn parse_and_validate_column_index(
    bytes: &[u8],
    expected_page_count: usize,
) -> Option<ColumnIndex> {
    if bytes.is_empty() || expected_page_count == 0 || expected_page_count > MAX_PAGES_PER_CHUNK {
        return None;
    }
    let max_bytes = bytes
        .len()
        .saturating_mul(16)
        .saturating_add(4096)
        .min(MAX_THRIFT_INDEX_BYTES);
    let mut i_prot = TCompactInputProtocol::new(bytes, max_bytes);
    let ci = ColumnIndex::read_from_in_protocol(&mut i_prot).ok()?;
    if ci.null_pages.len() != expected_page_count
        || ci.min_values.len() != expected_page_count
        || ci.max_values.len() != expected_page_count
    {
        return None;
    }
    if let Some(ref nc) = ci.null_counts {
        if nc.len() != expected_page_count {
            return None;
        }
    }
    Some(ci)
}

/// Per-column state of a row group's cached `OffsetIndex`.
#[derive(Clone, Default)]
pub enum PageIndexState {
    /// Not yet loaded/validated.
    #[default]
    Unloaded,
    /// Missing, invalid, corrupt, or failed due to OOM; fall back to `read_directory()`.
    Absent,
    /// Strictly validated and ready for O(1) directory population, seeking, and slicing.
    Loaded(Arc<ValidatedOffsetIndex>),
}

/// Per-row-group slot inside [`FilePageIndex`].
struct RgIndexSlot {
    /// Per-column `OffsetIndex` state (length `0` until first access, then `col_count`).
    columns: AcVec<PageIndexState>,
}

/// Lazily populated, thread-safe per-file cache of the Thrift index directory and
/// per-`(row_group, column)` validated `OffsetIndex`es.
///
/// Shared safely across worker threads via `Arc<FilePageIndex>` (from `ParquetDecoder`,
/// `ParquetMetaFileReader`, `ParquetPartitionDecoder`, `ParquetFile`, and `DecodeContext`).
pub struct FilePageIndex {
    allocator: QdbAllocator,
    directory: FooterIndexDirectory,
    row_groups: AcVec<Mutex<RgIndexSlot>>,
}

impl FilePageIndex {
    /// Creates a new cache from an already-parsed `FileMetaData`.
    pub fn from_file_metadata(meta: &FileMetaData, allocator: QdbAllocator) -> Option<Arc<Self>> {
        let directory = FooterIndexDirectory::from_file_metadata(meta, allocator.clone())?;
        Self::with_directory(directory, allocator)
    }

    /// Creates a new cache by streaming index offsets out of raw Parquet Thrift footer bytes.
    pub fn from_thrift_footer(
        footer_bytes: &[u8],
        expected_rg_count: usize,
        expected_col_count: usize,
        allocator: QdbAllocator,
    ) -> Option<Arc<Self>> {
        let directory = FooterIndexDirectory::parse_thrift_footer(
            footer_bytes,
            expected_rg_count,
            expected_col_count,
            allocator.clone(),
        )?;
        Self::with_directory(directory, allocator)
    }

    fn with_directory(
        directory: FooterIndexDirectory,
        allocator: QdbAllocator,
    ) -> Option<Arc<Self>> {
        let rg_count = directory.row_group_count();
        let mut row_groups = AcVec::new_in(allocator.clone());
        if row_groups.reserve(rg_count).is_err() {
            let _ = take_last_alloc_error();
            return None;
        }
        for _ in 0..rg_count {
            if row_groups
                .push(Mutex::new(RgIndexSlot {
                    columns: AcVec::new_in(allocator.clone()),
                }))
                .is_err()
            {
                let _ = take_last_alloc_error();
                return None;
            }
        }
        Some(Arc::new(Self { allocator, directory, row_groups }))
    }

    fn ensure_slot_columns(columns: &mut AcVec<PageIndexState>, col_count: usize) -> bool {
        if columns.is_empty() {
            if columns.reserve(col_count).is_err() {
                let _ = take_last_alloc_error();
                return false;
            }
            for _ in 0..col_count {
                if columns.push(PageIndexState::Unloaded).is_err() {
                    let _ = take_last_alloc_error();
                    return false;
                }
            }
        }
        true
    }

    #[inline]
    pub fn directory(&self) -> &FooterIndexDirectory {
        &self.directory
    }

    #[inline]
    pub fn allocator(&self) -> &QdbAllocator {
        &self.allocator
    }

    /// Returns an already-loaded `ValidatedOffsetIndex` for `(row_group, col)` if cached.
    pub fn get_cached_offset_index(
        &self,
        row_group: usize,
        col: usize,
    ) -> Option<Arc<ValidatedOffsetIndex>> {
        let slot = self.row_groups.get(row_group)?;
        let guard = slot.lock().ok()?;
        match guard.columns.get(col) {
            Some(PageIndexState::Loaded(idx)) => Some(idx.clone()),
            _ => None,
        }
    }

    /// Marks `(row_group, col)` as permanently `Absent` (e.g. after detecting a corrupted
    /// page header mismatch at runtime) so future calls fall back immediately.
    pub fn mark_offset_index_absent(&self, row_group: usize, col: usize) {
        let Some(slot) = self.row_groups.get(row_group) else {
            return;
        };
        let Ok(mut guard) = slot.lock() else {
            return;
        };
        if col < self.directory.col_count() {
            if !Self::ensure_slot_columns(&mut guard.columns, self.directory.col_count()) {
                return;
            }
            guard.columns[col] = PageIndexState::Absent;
        }
    }

    /// Loads (once) and returns the validated `OffsetIndex` for `(row_group, col)` from a
    /// full mapped file slice (`mmap` mode).
    pub fn get_or_load_offset_index_from_file(
        &self,
        row_group: usize,
        col: usize,
        file_data: &[u8],
        chunk_start: u64,
        chunk_len: u64,
        rg_row_count: usize,
    ) -> Option<Arc<ValidatedOffsetIndex>> {
        let slot = self.row_groups.get(row_group)?;
        let col_count = self.directory.col_count();
        if col >= col_count {
            return None;
        }
        {
            let guard = slot.lock().ok()?;
            if let Some(state) = guard.columns.get(col) {
                match state {
                    PageIndexState::Loaded(idx) => return Some(idx.clone()),
                    PageIndexState::Absent => return None,
                    PageIndexState::Unloaded => {}
                }
            }
        }

        // Parse and validate outside the mutex so parallel workers don't contend on Thrift decode.
        let parsed = self
            .directory
            .get(row_group, col)
            .and_then(|loc| loc.offset_index_range(file_data.len() as u64))
            .and_then(|range| {
                let lo = usize::try_from(range.start).ok()?;
                let hi = usize::try_from(range.end).ok()?;
                file_data.get(lo..hi)
            })
            .and_then(|bytes| {
                parse_and_validate_offset_index(
                    bytes,
                    chunk_start,
                    chunk_len,
                    rg_row_count,
                    &self.allocator,
                )
            })
            .map(Arc::new);

        let Ok(mut guard) = slot.lock() else {
            return parsed;
        };
        if !Self::ensure_slot_columns(&mut guard.columns, col_count) {
            return None;
        }
        match &guard.columns[col] {
            PageIndexState::Loaded(existing) => Some(existing.clone()),
            PageIndexState::Absent => None,
            PageIndexState::Unloaded => {
                if let Some(idx) = parsed {
                    guard.columns[col] = PageIndexState::Loaded(idx.clone());
                    Some(idx)
                } else {
                    guard.columns[col] = PageIndexState::Absent;
                    None
                }
            }
        }
    }

    /// Plans the minimal coalesced file byte ranges required to fetch `ColumnIndex`
    /// (for `filter_cols`) and unloaded `OffsetIndex` (for `filter_cols` + `offset_cols`)
    /// of `row_group` in explicit `io`/`direct_io` mode.
    ///
    /// Coalesces adjacent ranges separated by at most `gap_bytes` so a typical QuestDB
    /// row group (whose `ColumnIndex`es and `OffsetIndex`es are written contiguously)
    /// produces a single explicit IO read.
    pub fn plan_rg_index_ranges(
        &self,
        row_group: usize,
        filter_cols: &[usize],
        offset_cols: &[usize],
        file_size: u64,
        gap_bytes: u64,
        out: &mut Vec<ByteRange>,
    ) {
        out.clear();
        let Some(slot) = self.row_groups.get(row_group) else {
            return;
        };
        let Ok(guard) = slot.lock() else {
            return;
        };
        let is_offset_needed = |col: usize| -> bool {
            match guard.columns.get(col) {
                None | Some(PageIndexState::Unloaded) => true,
                Some(PageIndexState::Loaded(_) | PageIndexState::Absent) => false,
            }
        };

        for &col in filter_cols {
            let Some(loc) = self.directory.get(row_group, col) else {
                continue;
            };
            // Only fetch ColumnIndex when the column also has a valid OffsetIndex range.
            let Some(off_range) = loc.offset_index_range(file_size) else {
                continue;
            };
            if let Some(col_range) = loc.column_index_range(file_size) {
                out.push(ByteRange { lo: col_range.start, hi: col_range.end });
            }
            if is_offset_needed(col) {
                out.push(ByteRange { lo: off_range.start, hi: off_range.end });
            }
        }
        for &col in offset_cols {
            if !is_offset_needed(col) {
                continue;
            }
            if let Some(off_range) = self
                .directory
                .get(row_group, col)
                .and_then(|loc| loc.offset_index_range(file_size))
            {
                out.push(ByteRange { lo: off_range.start, hi: off_range.end });
            }
        }
        drop(guard);

        coalesce_byte_ranges(out, gap_bytes);
    }

    /// Loads and caches `ValidatedOffsetIndex`es for `cols` of `row_group` from one or
    /// more fetched file byte buffers (`buffers` is a list of `(file_offset, slice)`).
    pub fn load_offset_indexes_from_buffers(
        &self,
        row_group: usize,
        cols: &[usize],
        file_size: u64,
        rg_row_count: usize,
        buffers: &[(u64, &[u8])],
        mut chunk_bounds: impl FnMut(usize) -> Option<(u64, u64)>,
    ) {
        let Some(slot) = self.row_groups.get(row_group) else {
            return;
        };
        let col_count = self.directory.col_count();
        for &col in cols {
            if col >= col_count {
                continue;
            }
            {
                let Ok(guard) = slot.lock() else {
                    return;
                };
                if matches!(
                    guard.columns.get(col),
                    Some(PageIndexState::Loaded(_) | PageIndexState::Absent)
                ) {
                    continue;
                }
            }
            let parsed = self
                .directory
                .get(row_group, col)
                .and_then(|loc| loc.offset_index_range(file_size))
                .and_then(|range| slice_from_buffers(buffers, range))
                .and_then(|bytes| {
                    let (chunk_start, chunk_len) = chunk_bounds(col)?;
                    parse_and_validate_offset_index(
                        bytes,
                        chunk_start,
                        chunk_len,
                        rg_row_count,
                        &self.allocator,
                    )
                })
                .map(Arc::new);

            let Ok(mut guard) = slot.lock() else {
                return;
            };
            if !Self::ensure_slot_columns(&mut guard.columns, col_count) {
                return;
            }
            if matches!(guard.columns[col], PageIndexState::Unloaded) {
                guard.columns[col] = match parsed {
                    Some(idx) => PageIndexState::Loaded(idx),
                    None => PageIndexState::Absent,
                };
            }
        }
    }
}

/// Sorts `ranges` by start offset and merges overlapping or nearby ranges whose gap is
/// at most `gap_bytes`.
pub fn coalesce_byte_ranges(ranges: &mut Vec<ByteRange>, gap_bytes: u64) {
    if ranges.len() <= 1 {
        return;
    }
    ranges.sort_unstable_by_key(|r| r.lo);
    let mut write = 0usize;
    for read in 1..ranges.len() {
        let next = ranges[read];
        let cur = &mut ranges[write];
        if next.lo <= cur.hi.saturating_add(gap_bytes) {
            cur.hi = cur.hi.max(next.hi);
        } else {
            write += 1;
            ranges[write] = next;
        }
    }
    ranges.truncate(write + 1);
}

/// Locates `[range.start, range.end)` inside a set of `(file_offset, slice)` buffers.
pub fn slice_from_buffers<'a>(buffers: &[(u64, &'a [u8])], range: Range<u64>) -> Option<&'a [u8]> {
    for &(buf_offset, slice) in buffers {
        let buf_end = buf_offset.checked_add(slice.len() as u64)?;
        if range.start >= buf_offset && range.end <= buf_end {
            let lo = usize::try_from(range.start - buf_offset).ok()?;
            let hi = usize::try_from(range.end - buf_offset).ok()?;
            return slice.get(lo..hi);
        }
    }
    None
}

// ============================================================================
// Single-source-of-truth min/max/null predicate evaluator (RG + Page level)
// ============================================================================

/// Unified statistics input shared between row-group pruning (`parquet_metadata/skip.rs`,
/// `parquet_read/row_groups.rs`) and page-level pruning (`prune_row_group_pages`).
pub(crate) struct StatsInput<'a> {
    pub physical_type: &'a PhysicalType,
    pub qdb_column_type: i32,
    pub is_written_by_questdb: bool,
    pub is_unsigned_parquet_int: bool,
    /// Parquet def-level-0 null count when known and non-negative; `None` otherwise.
    pub null_count: Option<i64>,
    /// Value count in the row group / flat page when known; `None` for nested (`max_rep_level > 0`).
    pub num_values: Option<i64>,
    /// True when the page/group is explicitly marked all-null (`ColumnIndex.null_pages[p]`),
    /// in which case `min_bytes`/`max_bytes` are ignored.
    pub is_all_null_page: bool,
    pub min_bytes: Option<&'a [u8]>,
    pub max_bytes: Option<&'a [u8]>,
    /// Optional split-block bloom filter bitset (row-group level only; `&[]` at page level).
    pub bloom_bitset: &'a [u8],
}

/// Evaluates a single `ColumnFilterPacked` against row-group or page statistics.
///
/// Returns `Ok(true)` iff the statistics prove NO row in the group/page can satisfy the
/// predicate. Enforces all QuestDB null semantics (`FILTER_OP_NULL_MATCHING_FLAG`,
/// `is_null_free_type`, `has_no_sql_nulls`, `has_matchable_zero_nulls` for BYTE/SHORT/CHAR
/// column tops, IEEE-754 `NaN`/`-0.0`/`+/-Infinity`, signed/unsigned/IPv4/DATE/Decimal/UTF-8).
pub(crate) fn can_skip_by_stats(
    packed_filter: &ColumnFilterPacked,
    filter_buf_end: u64,
    stats: &StatsInput<'_>,
) -> ParquetResult<bool> {
    let count = packed_filter.count();
    let op = packed_filter.operation_type();

    if count > 0 && packed_filter.ptr == 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "invalid filter payload: null pointer with non-zero count, column index: {}",
            packed_filter.column_index()
        ));
    }

    let qdb_column_type = stats.qdb_column_type;
    let col_type_tag = qdb_column_type & 0xFF;
    let is_array = col_type_tag == ColumnTypeTag::Array as i32;
    let null_count = stats.null_count.filter(|&c| c >= 0);

    // An all-null group/page has either explicit `null_pages[p] == true` or `null_count == num_values`
    // (never inferred for nested ARRAY where leaf null counts are element-level).
    let is_all_null = !is_array
        && (stats.is_all_null_page
            || matches!((null_count, stats.num_values), (Some(nc), Some(nv)) if nv > 0 && nc == nv));

    if op == FILTER_OP_IS_NOT_NULL {
        // A row group or page wholly inside a BOOLEAN, BYTE or SHORT column top reports every
        // value null, yet those rows decode to 0/false and IS NOT NULL is a constant TRUE over them.
        // `is_all_null` also excludes nested ARRAY columns whose leaf null_count is element-level.
        if !ParquetDecoder::is_null_free_type(qdb_column_type) && is_all_null {
            return Ok(true);
        }
        return Ok(false);
    }

    // All-null page/group fast path (distinct from non-null pages because `ColumnIndex` writes
    // empty `min_values[p]`/`max_values[p]` whenever `null_pages[p] == true`).
    if is_all_null {
        if op == FILTER_OP_IS_NULL || packed_filter.is_null_matching() {
            // Every row is def-level-0 null: IS NULL / != / NOT IN / negated ranges match!
            // (For BYTE/SHORT/BOOLEAN, conservative `false` matches existing RG-level behavior.)
            return Ok(false);
        }

        let filter_desc = ColumnFilterValues {
            count,
            ptr: packed_filter.ptr,
            buf_end: filter_buf_end,
        };
        let decimal_size = ParquetDecoder::decimal_filter_size(qdb_column_type);
        let is_ipv4 = col_type_tag == ColumnTypeTag::IPv4 as i32;
        let is_date = col_type_tag == ColumnTypeTag::Date as i32;
        let is_qdb_unsigned = is_ipv4 || col_type_tag == ColumnTypeTag::Char as i32;
        let is_third_party_unsigned = !is_qdb_unsigned && stats.is_unsigned_parquet_int;

        // BYTE, SHORT and CHAR def-level-0 rows decode back to 0 (which IS matchable!).
        // Synthesize [0, 0] bounds and evaluate normally.
        if ParquetDecoder::has_matchable_zero_nulls(qdb_column_type, true) {
            let zero = 0i32.to_le_bytes();
            let has_sql_nulls = col_type_tag == ColumnTypeTag::Char as i32;
            return match op {
                FILTER_OP_EQ if !is_third_party_unsigned => {
                    ParquetDecoder::all_values_outside_min_max_with_stats(
                        stats.physical_type,
                        &filter_desc,
                        has_sql_nulls,
                        decimal_size,
                        is_ipv4,
                        is_date,
                        Some(&zero),
                        Some(&zero),
                    )
                }
                FILTER_OP_LT | FILTER_OP_LE | FILTER_OP_GT | FILTER_OP_GE | FILTER_OP_BETWEEN
                    if !is_third_party_unsigned =>
                {
                    ParquetDecoder::value_outside_range(
                        stats.physical_type,
                        &filter_desc,
                        decimal_size,
                        is_ipv4,
                        is_date,
                        op,
                        Some(&zero),
                        Some(&zero),
                    )
                }
                _ => Ok(false),
            };
        }

        // BOOLEAN has no SQL NULL (def-level-0 column top decodes to false), and no EQ/range
        // filter is pushed for BOOLEAN; keep conservatively.
        if ParquetDecoder::is_null_free_type(qdb_column_type) {
            return Ok(false);
        }

        // Every row in this page/group is a genuine SQL NULL, and the filter is NOT null-matching.
        return match op {
            FILTER_OP_EQ => {
                // Skip iff the filter list has at least one value and NONE of them is SQL NULL.
                if count == 0 {
                    return Ok(false);
                }
                let contains_null = ParquetDecoder::filter_contains_null(
                    stats.physical_type,
                    &filter_desc,
                    decimal_size,
                    qdb_column_type,
                )?;
                Ok(!contains_null)
            }
            FILTER_OP_LT | FILTER_OP_LE | FILTER_OP_GT | FILTER_OP_GE | FILTER_OP_BETWEEN => {
                // Validate filter payload count, type, and bounds: in QuestDB SQL, DOUBLE/FLOAT
                // <= / >= with NULL (NaN) evaluates TRUE, so never skip an all-null page/group
                // when any range bound is SQL NULL.
                let expected_count = if op == FILTER_OP_BETWEEN { 2 } else { 1 };
                if count as usize != expected_count {
                    return Ok(false);
                }
                if decimal_size.is_none()
                    && !matches!(
                        stats.physical_type,
                        PhysicalType::Int32
                            | PhysicalType::Int64
                            | PhysicalType::Float
                            | PhysicalType::Double
                            | PhysicalType::ByteArray
                    )
                {
                    return Ok(false);
                }
                let contains_null = ParquetDecoder::filter_contains_null(
                    stats.physical_type,
                    &filter_desc,
                    decimal_size,
                    qdb_column_type,
                )?;
                Ok(!is_third_party_unsigned && !contains_null)
            }
            _ => Ok(false),
        };
    }

    if op == FILTER_OP_IS_NULL && null_count != Some(0) {
        return Ok(false);
    }

    let has_no_sql_nulls = ParquetDecoder::has_no_sql_nulls(
        qdb_column_type,
        stats.physical_type,
        null_count,
        stats.min_bytes,
        stats.max_bytes,
        stats.is_written_by_questdb,
    );
    if op == FILTER_OP_IS_NULL {
        return Ok(has_no_sql_nulls);
    }
    if packed_filter.is_null_matching() && !has_no_sql_nulls {
        return Ok(false);
    }

    let filter_desc = ColumnFilterValues {
        count,
        ptr: packed_filter.ptr,
        buf_end: filter_buf_end,
    };
    let has_parquet_nulls = null_count.is_none_or(|c| c > 0);
    let has_sql_nulls = !has_no_sql_nulls;
    let has_implicit_zeros =
        ParquetDecoder::has_matchable_zero_nulls(qdb_column_type, has_parquet_nulls);
    let decimal_size = ParquetDecoder::decimal_filter_size(qdb_column_type);

    let mut zero_widened_min = [0u8; 4];
    let mut zero_widened_max = [0u8; 4];
    let (min_bytes, max_bytes) = if has_implicit_zeros {
        ParquetDecoder::widen_int32_stats_to_include_zero(
            stats.min_bytes,
            stats.max_bytes,
            &mut zero_widened_min,
            &mut zero_widened_max,
        )
    } else {
        (stats.min_bytes, stats.max_bytes)
    };

    let is_ipv4 = col_type_tag == ColumnTypeTag::IPv4 as i32;
    let is_date = col_type_tag == ColumnTypeTag::Date as i32;
    let is_qdb_unsigned = is_ipv4 || col_type_tag == ColumnTypeTag::Char as i32;
    let is_third_party_unsigned = !is_qdb_unsigned && stats.is_unsigned_parquet_int;

    match op {
        FILTER_OP_EQ => {
            if !stats.bloom_bitset.is_empty()
                && ParquetDecoder::all_values_absent_from_bloom(
                    stats.bloom_bitset,
                    stats.physical_type,
                    &filter_desc,
                    has_sql_nulls,
                    has_implicit_zeros,
                    qdb_column_type,
                )?
            {
                return Ok(true);
            }
            if !is_third_party_unsigned
                && ParquetDecoder::all_values_outside_min_max_with_stats(
                    stats.physical_type,
                    &filter_desc,
                    has_sql_nulls,
                    decimal_size,
                    is_ipv4,
                    is_date,
                    min_bytes,
                    max_bytes,
                )?
            {
                return Ok(true);
            }
        }
        FILTER_OP_BETWEEN
            if col_type_tag == ColumnTypeTag::Uuid as i32
                && ParquetDecoder::uuid_outside_between_range(
                    stats.physical_type,
                    &filter_desc,
                    min_bytes,
                    max_bytes,
                )? =>
        {
            return Ok(true);
        }
        FILTER_OP_LT | FILTER_OP_LE | FILTER_OP_GT | FILTER_OP_GE | FILTER_OP_BETWEEN
            if !is_third_party_unsigned
                && ParquetDecoder::value_outside_range(
                    stats.physical_type,
                    &filter_desc,
                    decimal_size,
                    is_ipv4,
                    is_date,
                    op,
                    min_bytes,
                    max_bytes,
                )? =>
        {
            return Ok(true);
        }
        _ => {}
    }

    Ok(false)
}

// ============================================================================
// Page-level pruning & O(P_total) sorted interval intersection
// ============================================================================

/// Outcome of page-level pruning over a single row group.
#[derive(Debug, PartialEq, Eq)]
pub enum RowRangeResult {
    /// Every row in `[0, rg_row_count)` survived (or no filter column had a usable page index).
    All,
    /// All pages were eliminated; skip the entire row group (0 data reads, 0 decompressions).
    Empty,
    /// Disjoint, strictly ascending surviving row intervals `[lo, hi)` within `[0, rg_row_count)`.
    Ranges(Vec<Range<usize>>),
}

/// Column metadata + validated page index pair provided to [`prune_row_group_pages`].
pub struct ColumnPagePruneContext {
    pub physical_type: PhysicalType,
    pub is_written_by_questdb: bool,
    pub is_unsigned_parquet_int: bool,
    pub is_flat: bool,
    pub offset_index: Arc<ValidatedOffsetIndex>,
    pub column_index: ColumnIndex,
}

fn column_index_matches_offset(ctx: &ColumnPagePruneContext, rg_row_count: usize) -> bool {
    let pages = &ctx.offset_index.pages;
    let ci = &ctx.column_index;
    pages.len() == ci.null_pages.len()
        && pages.len() == ci.min_values.len()
        && pages.len() == ci.max_values.len()
        && ci
            .null_counts
            .as_ref()
            .is_none_or(|nc| nc.len() == pages.len())
        && ctx.offset_index.rg_row_count == rg_row_count
}

/// Evaluates `can_skip` against each page's stats in `ctx`, appending surviving coalesced
/// `[first_row, row_end)` ranges to `col_ranges` and returning `(pruned_pages, total_pages)`.
fn collect_surviving_column_pages(
    ctx: &ColumnPagePruneContext,
    qdb_column_type: i32,
    col_ranges: &mut Vec<Range<usize>>,
    mut can_skip: impl FnMut(&StatsInput<'_>) -> ParquetResult<bool>,
) -> ParquetResult<(i64, i64)> {
    col_ranges.clear();
    let pages = &ctx.offset_index.pages;
    let ci = &ctx.column_index;
    let mut pruned_pages = 0i64;
    for (p, page) in pages.iter().enumerate() {
        let is_all_null_page = ci.null_pages[p];
        let null_count = ci
            .null_counts
            .as_ref()
            .and_then(|nc| nc.get(p).copied())
            .filter(|&c| c >= 0);
        let num_values = ctx.is_flat.then_some(page.row_count as i64);
        let (min_bytes, max_bytes) = if is_all_null_page {
            (None, None)
        } else {
            (
                Some(ci.min_values[p].as_slice()),
                Some(ci.max_values[p].as_slice()),
            )
        };
        let stats = StatsInput {
            physical_type: &ctx.physical_type,
            qdb_column_type,
            is_written_by_questdb: ctx.is_written_by_questdb,
            is_unsigned_parquet_int: ctx.is_unsigned_parquet_int,
            null_count,
            num_values,
            is_all_null_page,
            min_bytes,
            max_bytes,
            bloom_bitset: &[],
        };
        if can_skip(&stats)? {
            pruned_pages += 1;
            continue;
        }
        let lo = page.first_row_index;
        let hi = page.row_end();
        if let Some(last) = col_ranges.last_mut() {
            if last.end == lo {
                last.end = hi;
                continue;
            }
        }
        col_ranges.push(lo..hi);
    }
    Ok((pruned_pages, pages.len() as i64))
}

/// Intersects `col_ranges` into `surviving`; returns `false` if the intersection is empty.
fn intersect_surviving(
    surviving: &mut Option<Vec<Range<usize>>>,
    col_ranges: &[Range<usize>],
    scratch: &mut Vec<Range<usize>>,
    rg_row_count: usize,
) -> bool {
    if col_ranges.is_empty() {
        return false;
    }
    if col_ranges.len() == 1 && col_ranges[0] == (0..rg_row_count) {
        return true;
    }
    match surviving {
        None => {
            *surviving = Some(col_ranges.to_vec());
            true
        }
        Some(current) => {
            intersect_sorted_ranges(current, col_ranges, scratch);
            if scratch.is_empty() {
                return false;
            }
            std::mem::swap(current, scratch);
            true
        }
    }
}

fn finalize_surviving(surviving: Option<Vec<Range<usize>>>, rg_row_count: usize) -> RowRangeResult {
    match surviving {
        None => RowRangeResult::All,
        Some(ranges) if ranges.is_empty() => RowRangeResult::Empty,
        Some(ranges) if ranges.len() == 1 && ranges[0] == (0..rg_row_count) => RowRangeResult::All,
        Some(ranges) => RowRangeResult::Ranges(ranges),
    }
}

/// Evaluates all conjunctive `filters` against page-level `ColumnIndex` + `OffsetIndex`
/// metadata and intersects surviving `[first_row[p], first_row[p+1])` intervals in O(P_total).
pub fn prune_row_group_pages(
    rg_row_count: usize,
    filters: &[ColumnFilterPacked],
    filter_buf_end: u64,
    mut lookup: impl FnMut(usize) -> Option<ColumnPagePruneContext>,
) -> ParquetResult<RowRangeResult> {
    if rg_row_count == 0 {
        return Ok(RowRangeResult::Empty);
    }
    if filters.is_empty() {
        return Ok(RowRangeResult::All);
    }

    let mut surviving: Option<Vec<Range<usize>>> = None;
    let mut col_ranges: Vec<Range<usize>> = Vec::new();
    let mut scratch: Vec<Range<usize>> = Vec::new();

    for packed_filter in filters {
        if packed_filter.count() > 0 && packed_filter.ptr == 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "invalid filter payload: null pointer with non-zero count, column index: {}",
                packed_filter.column_index()
            ));
        }
        let Some(ctx) = lookup(packed_filter.column_index() as usize) else {
            continue;
        };
        if !column_index_matches_offset(&ctx, rg_row_count) {
            continue;
        }
        collect_surviving_column_pages(
            &ctx,
            packed_filter.qdb_column_type(),
            &mut col_ranges,
            |stats| can_skip_by_stats(packed_filter, filter_buf_end, stats),
        )?;
        if !intersect_surviving(&mut surviving, &col_ranges, &mut scratch, rg_row_count) {
            return Ok(RowRangeResult::Empty);
        }
    }

    Ok(finalize_surviving(surviving, rg_row_count))
}

/// Evaluates static `filters` together with dynamic single-key `rf_filters` against page-level
/// `ColumnIndex` + `OffsetIndex` metadata, intersecting surviving intervals in O(P_total) and
/// recording `(pruned_pages, total_pages)` per entry of `rf_filters` in `out_rf_page_stats`.
#[cfg(feature = "batch-engine")]
pub fn prune_row_group_pages_with_rf(
    rg_row_count: usize,
    filters: &[ColumnFilterPacked],
    filter_buf_end: u64,
    rf_filters: &[RfPageFilterDesc],
    out_rf_page_stats: &mut [i64],
    mut lookup: impl FnMut(usize) -> Option<ColumnPagePruneContext>,
) -> ParquetResult<RowRangeResult> {
    out_rf_page_stats.fill(0);
    if rg_row_count == 0 {
        return Ok(RowRangeResult::Empty);
    }
    if filters.is_empty() && rf_filters.is_empty() {
        return Ok(RowRangeResult::All);
    }

    let mut surviving: Option<Vec<Range<usize>>> = None;
    let mut col_ranges: Vec<Range<usize>> = Vec::new();
    let mut scratch: Vec<Range<usize>> = Vec::new();

    if !filters.is_empty() {
        match prune_row_group_pages(rg_row_count, filters, filter_buf_end, &mut lookup)? {
            RowRangeResult::Empty => return Ok(RowRangeResult::Empty),
            RowRangeResult::All => {}
            RowRangeResult::Ranges(ranges) => surviving = Some(ranges),
        }
    }

    for (rf_idx, rf_desc) in rf_filters.iter().enumerate() {
        if rf_desc.rf.is_null() {
            continue;
        }
        // SAFETY: caller keeps every `Shared<RuntimeFilter>` alive for the duration of the call.
        let rf = &unsafe { &*rf_desc.rf }.value;
        let state = rf.state();
        if state == FilterState::Empty {
            return Ok(RowRangeResult::Empty);
        }
        if !matches!(state, FilterState::Ready | FilterState::MinMaxOnly)
            || !rf.spec().is_single_key()
        {
            continue;
        }
        let Some(ctx) = lookup(rf_desc.parquet_col_idx as usize) else {
            continue;
        };
        if !column_index_matches_offset(&ctx, rg_row_count) {
            continue;
        }
        let (pruned_pages, total_pages) =
            collect_surviving_column_pages(&ctx, rf_desc.qdb_col_type, &mut col_ranges, |stats| {
                Ok(can_skip_stats_by_rf(rf, stats))
            })?;
        if let Some(slot) = out_rf_page_stats.get_mut(2 * rf_idx..2 * rf_idx + 2) {
            slot[0] = pruned_pages;
            slot[1] = total_pages;
        }
        if !intersect_surviving(&mut surviving, &col_ranges, &mut scratch, rg_row_count) {
            return Ok(RowRangeResult::Empty);
        }
    }

    Ok(finalize_surviving(surviving, rg_row_count))
}

#[cfg(feature = "batch-engine")]
#[inline]
fn is_date_timestamp_pair(a: SqlType, b: SqlType) -> bool {
    (a.tag() == sql_tag::DATE && b.tag() == sql_tag::TIMESTAMP)
        || (a.tag() == sql_tag::TIMESTAMP && b.tag() == sql_tag::DATE)
}

#[inline]
fn decode_signed_be_i64(bytes: &[u8]) -> i64 {
    let sign = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut buf = [sign; 8];
    buf[8 - bytes.len()..].copy_from_slice(bytes);
    i64::from_be_bytes(buf)
}

#[inline]
fn decode_signed_be_i128(bytes: &[u8]) -> i128 {
    let sign = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut buf = [sign; 16];
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    i128::from_be_bytes(buf)
}

#[inline]
fn decode_signed_be_256(bytes: &[u8]) -> [u64; 4] {
    let sign = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut buf = [sign; 32];
    buf[32 - bytes.len()..].copy_from_slice(bytes);
    [
        u64::from_be_bytes(buf[0..8].try_into().unwrap()),
        u64::from_be_bytes(buf[8..16].try_into().unwrap()),
        u64::from_be_bytes(buf[16..24].try_into().unwrap()),
        u64::from_be_bytes(buf[24..32].try_into().unwrap()),
    ]
}

/// Evaluates whether a single Parquet row group or data page can be skipped unconditionally using
/// a published single-key [`RuntimeFilter`] (null elimination, small exact-set range pruning,
/// typed min/max disjointness, constant-chunk/page `ExactBitset`/`WordBloom` lookup, and
/// row-group Parquet Bloom Filter probing). Zero false negatives.
#[cfg(feature = "batch-engine")]
pub(crate) fn can_skip_stats_by_rf(rf: &RuntimeFilter, stats: &StatsInput<'_>) -> bool {
    let state = rf.state();
    if state == FilterState::Empty {
        return true;
    }
    if !matches!(state, FilterState::Ready | FilterState::MinMaxOnly) || !rf.spec().is_single_key()
    {
        return false;
    }

    let qdb_column_type = stats.qdb_column_type;
    let filter_ty = rf.spec().primary_type();
    let probe_ty = SqlType::of(qdb_column_type);
    if !are_key_types_compatible(filter_ty, probe_ty)
        && !is_date_timestamp_pair(filter_ty, probe_ty)
    {
        return false;
    }
    let col_type_tag = qdb_column_type & 0xFF;
    if col_type_tag == ColumnTypeTag::Array as i32 || col_type_tag == ColumnTypeTag::Binary as i32 {
        return false;
    }

    let passes_null = rf.passes_null();
    let null_count = stats.null_count.filter(|&c| c >= 0);
    let is_all_null = stats.is_all_null_page
        || matches!((null_count, stats.num_values), (Some(nc), Some(nv)) if nv > 0 && nc == nv);

    let is_ipv4 = col_type_tag == ColumnTypeTag::IPv4 as i32;
    let is_char = col_type_tag == ColumnTypeTag::Char as i32;
    let is_qdb_unsigned = is_ipv4 || is_char;
    let is_third_party_unsigned = !is_qdb_unsigned && stats.is_unsigned_parquet_int;

    if is_all_null {
        if col_type_tag == ColumnTypeTag::Boolean as i32 {
            // Def-level-0 column top on BOOLEAN decodes to `false` (0).
            return !rf.has_non_null() || !rf.contains_int_word(0);
        }
        if ParquetDecoder::has_matchable_zero_nulls(qdb_column_type, true) {
            if is_char && passes_null {
                return false;
            }
            if is_third_party_unsigned {
                return false;
            }
            if !rf.has_non_null() {
                return true;
            }
            return !rf_could_contain_i64(rf, qdb_column_type, 0);
        }
        if ParquetDecoder::is_null_free_type(qdb_column_type) {
            return false;
        }
        return !passes_null;
    }

    let has_no_sql_nulls = ParquetDecoder::has_no_sql_nulls(
        qdb_column_type,
        stats.physical_type,
        null_count,
        stats.min_bytes,
        stats.max_bytes,
        stats.is_written_by_questdb,
    );
    if passes_null && !has_no_sql_nulls {
        return false;
    }
    if !rf.has_non_null() {
        // Null-only build: skip any page/group proven to hold zero SQL NULLs.
        return has_no_sql_nulls;
    }
    if is_third_party_unsigned {
        return false;
    }

    let has_parquet_nulls = null_count.is_none_or(|c| c > 0);
    let has_implicit_zeros =
        ParquetDecoder::has_matchable_zero_nulls(qdb_column_type, has_parquet_nulls);
    let mut zero_min = [0u8; 4];
    let mut zero_max = [0u8; 4];
    let (min_bytes, max_bytes) = if has_implicit_zeros {
        ParquetDecoder::widen_int32_stats_to_include_zero(
            stats.min_bytes,
            stats.max_bytes,
            &mut zero_min,
            &mut zero_max,
        )
    } else {
        (stats.min_bytes, stats.max_bytes)
    };

    if let (Some(min_b), Some(max_b)) = (min_bytes, max_bytes) {
        let is_constant = min_b == max_b && !min_b.is_empty();
        let skipped_by_minmax = match stats.physical_type {
            PhysicalType::Boolean => {
                if min_b.is_empty() || max_b.is_empty() || filter_ty.tag() != sql_tag::BOOLEAN {
                    false
                } else {
                    let raw_min = i64::from(min_b[0] != 0);
                    let raw_max = i64::from(max_b[0] != 0);
                    if raw_min > raw_max {
                        false
                    } else {
                        // Def-level-0 column top rows on BOOLEAN decode to `false` (0).
                        let p_min = if has_parquet_nulls { 0 } else { raw_min };
                        let p_max = raw_max;
                        can_skip_signed64_page(rf, probe_ty, p_min, p_max, p_min == p_max)
                    }
                }
            }
            PhysicalType::Int32 if is_ipv4 || is_char => {
                if min_b.len() < 4 || max_b.len() < 4 {
                    false
                } else {
                    let raw_min = i32::from_le_bytes(min_b[..4].try_into().unwrap());
                    let raw_max = i32::from_le_bytes(max_b[..4].try_into().unwrap());
                    if is_char
                        && !stats.is_written_by_questdb
                        && (raw_min < 0 || raw_max > u16::MAX as i32)
                    {
                        false
                    } else {
                        let p_min = raw_min as u32;
                        let p_max = raw_max as u32;
                        if p_min > p_max {
                            false
                        } else {
                            let mut skip = false;
                            if let Some((_, MinMax::Unsigned32 { min, max })) = rf.minmax() {
                                if p_max < *min || p_min > *max {
                                    skip = true;
                                }
                            }
                            if !skip {
                                if let Some(exact) = rf.exact_values() {
                                    if exact.value_width() == 4 || exact.value_width() == 2 {
                                        let mut any_in = false;
                                        for chunk in exact.data().chunks_exact(exact.value_width())
                                        {
                                            let v = if exact.value_width() == 4 {
                                                u32::from_le_bytes(chunk.try_into().unwrap())
                                            } else {
                                                u16::from_le_bytes(chunk.try_into().unwrap()) as u32
                                            };
                                            if v >= p_min && v <= p_max {
                                                any_in = true;
                                                break;
                                            }
                                        }
                                        if !any_in {
                                            skip = true;
                                        }
                                    }
                                }
                            }
                            skip || (is_constant && !rf.contains_int_word(p_min as u64))
                        }
                    }
                }
            }
            PhysicalType::Int32 => {
                if min_b.len() < 4 || max_b.len() < 4 {
                    false
                } else {
                    let raw_min = i32::from_le_bytes(min_b[..4].try_into().unwrap());
                    let raw_max = i32::from_le_bytes(max_b[..4].try_into().unwrap());
                    let invalid_narrow = !stats.is_written_by_questdb
                        && match probe_ty.tag() {
                            sql_tag::BYTE => raw_min < i8::MIN as i32 || raw_max > i8::MAX as i32,
                            sql_tag::SHORT => {
                                raw_min < i16::MIN as i32 || raw_max > i16::MAX as i32
                            }
                            _ => false,
                        };
                    if raw_min > raw_max || invalid_narrow {
                        false
                    } else if probe_ty.tag() == sql_tag::DATE {
                        match (
                            (raw_min as i64).checked_mul(MILLIS_PER_DAY),
                            (raw_max as i64).checked_mul(MILLIS_PER_DAY),
                        ) {
                            (Some(lo), Some(hi)) => {
                                can_skip_signed64_page(rf, probe_ty, lo, hi, is_constant)
                            }
                            _ => false,
                        }
                    } else {
                        can_skip_signed64_page(
                            rf,
                            probe_ty,
                            raw_min as i64,
                            raw_max as i64,
                            is_constant,
                        )
                    }
                }
            }
            PhysicalType::Int64 => {
                if min_b.len() < 8 || max_b.len() < 8 {
                    false
                } else {
                    let p_min = i64::from_le_bytes(min_b[..8].try_into().unwrap());
                    let p_max = i64::from_le_bytes(max_b[..8].try_into().unwrap());
                    p_min <= p_max
                        && can_skip_signed64_page(rf, probe_ty, p_min, p_max, is_constant)
                }
            }
            PhysicalType::Float => {
                if min_b.len() < 4 || max_b.len() < 4 || filter_ty.tag() != sql_tag::FLOAT {
                    false
                } else {
                    let p_min = f32::from_le_bytes(min_b[..4].try_into().unwrap());
                    let p_max = f32::from_le_bytes(max_b[..4].try_into().unwrap());
                    if p_min.is_nan() || p_max.is_nan() || p_min > p_max {
                        false
                    } else {
                        let mut skip = false;
                        if let Some((
                            _,
                            MinMax::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf },
                        )) = rf.minmax()
                        {
                            let lo = p_min as f64;
                            let hi = p_max as f64;
                            let hits_finite = *has_finite && hi >= *min && lo <= *max;
                            let hits_neg_inf = *has_neg_inf && lo == f64::NEG_INFINITY;
                            let hits_pos_inf = *has_pos_inf && hi == f64::INFINITY;
                            if !hits_finite && !hits_neg_inf && !hits_pos_inf {
                                skip = true;
                            }
                        }
                        if !skip {
                            if let Some(exact) = rf.exact_values() {
                                if exact.value_width() == 4 {
                                    let mut any_in = false;
                                    for chunk in exact.data().as_chunks::<4>().0 {
                                        let v = f32::from_le_bytes(*chunk);
                                        if !v.is_nan() && v >= p_min && v <= p_max {
                                            any_in = true;
                                            break;
                                        }
                                    }
                                    if !any_in {
                                        skip = true;
                                    }
                                }
                            }
                        }
                        if !skip && is_constant {
                            if p_min == 0.0 {
                                if !rf.contains_float_bits(0.0f32.to_bits() as u64)
                                    && !rf.contains_float_bits((-0.0f32).to_bits() as u64)
                                {
                                    skip = true;
                                }
                            } else if !rf.contains_float_bits(p_min.to_bits() as u64) {
                                skip = true;
                            }
                        }
                        skip
                    }
                }
            }
            PhysicalType::Double => {
                if min_b.len() < 8 || max_b.len() < 8 || filter_ty.tag() != sql_tag::DOUBLE {
                    false
                } else {
                    let p_min = f64::from_le_bytes(min_b[..8].try_into().unwrap());
                    let p_max = f64::from_le_bytes(max_b[..8].try_into().unwrap());
                    if p_min.is_nan() || p_max.is_nan() || p_min > p_max {
                        false
                    } else {
                        let mut skip = false;
                        if let Some((
                            _,
                            MinMax::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf },
                        )) = rf.minmax()
                        {
                            let hits_finite = *has_finite && p_max >= *min && p_min <= *max;
                            let hits_neg_inf = *has_neg_inf && p_min == f64::NEG_INFINITY;
                            let hits_pos_inf = *has_pos_inf && p_max == f64::INFINITY;
                            if !hits_finite && !hits_neg_inf && !hits_pos_inf {
                                skip = true;
                            }
                        }
                        if !skip {
                            if let Some(exact) = rf.exact_values() {
                                if exact.value_width() == 8 {
                                    let mut any_in = false;
                                    for chunk in exact.data().as_chunks::<8>().0 {
                                        let v = f64::from_le_bytes(*chunk);
                                        if !v.is_nan() && v >= p_min && v <= p_max {
                                            any_in = true;
                                            break;
                                        }
                                    }
                                    if !any_in {
                                        skip = true;
                                    }
                                }
                            }
                        }
                        if !skip && is_constant {
                            if p_min == 0.0 {
                                if !rf.contains_float_bits(0.0f64.to_bits())
                                    && !rf.contains_float_bits((-0.0f64).to_bits())
                                {
                                    skip = true;
                                }
                            } else if !rf.contains_float_bits(p_min.to_bits()) {
                                skip = true;
                            }
                        }
                        skip
                    }
                }
            }
            PhysicalType::ByteArray => {
                if min_b > max_b || !filter_ty.is_text() {
                    false
                } else {
                    let mut skip = false;
                    if let Some(exact) = rf.exact_values() {
                        if exact.value_width() == 0 {
                            let offsets = exact.offsets();
                            let data = exact.data();
                            let mut any_in = false;
                            for i in 0..exact.count() {
                                let s = offsets[i] as usize;
                                let e = offsets[i + 1] as usize;
                                let val = &data[s..e];
                                if val >= min_b && val <= max_b {
                                    any_in = true;
                                    break;
                                }
                            }
                            if !any_in {
                                skip = true;
                            }
                        }
                    }
                    if !skip {
                        if let Some((
                            _,
                            MinMax::TextPrefix {
                                min, min_len, max, max_len, max_truncated, ..
                            },
                        )) = rf.minmax()
                        {
                            let rf_min = &min[..*min_len as usize];
                            let rf_max = &max[..*max_len as usize];
                            if max_b < rf_min {
                                skip = true;
                            } else if *max_truncated {
                                let cmp_len = min_b.len().min(rf_max.len());
                                if &min_b[..cmp_len] > rf_max {
                                    skip = true;
                                }
                            } else if min_b > rf_max {
                                skip = true;
                            }
                        }
                    }
                    skip || (is_constant && !rf.contains_utf8(min_b))
                }
            }
            PhysicalType::FixedLenByteArray(len) => {
                if min_b.len() != *len || max_b.len() != *len {
                    false
                } else {
                    match (probe_ty.tag(), *len) {
                        (sql_tag::UUID, 16) if filter_ty.tag() == sql_tag::UUID => {
                            let min_hi = u64::from_be_bytes(min_b[..8].try_into().unwrap());
                            let min_lo = u64::from_be_bytes(min_b[8..16].try_into().unwrap());
                            let max_hi = u64::from_be_bytes(max_b[..8].try_into().unwrap());
                            let max_lo = u64::from_be_bytes(max_b[8..16].try_into().unwrap());
                            if (min_hi, min_lo) > (max_hi, max_lo) {
                                false
                            } else {
                                let mut skip = false;
                                if let Some((
                                    _,
                                    MinMax::Unsigned128 {
                                        min_hi: r_min_hi,
                                        min_lo: r_min_lo,
                                        max_hi: r_max_hi,
                                        max_lo: r_max_lo,
                                    },
                                )) = rf.minmax()
                                {
                                    if (max_hi, max_lo) < (*r_min_hi, *r_min_lo)
                                        || (min_hi, min_lo) > (*r_max_hi, *r_max_lo)
                                    {
                                        skip = true;
                                    }
                                }
                                if !skip {
                                    if let Some(exact) = rf.exact_values() {
                                        if exact.value_width() == 16 {
                                            let mut any_in = false;
                                            for chunk in exact.data().as_chunks::<16>().0 {
                                                let lo = u64::from_le_bytes(
                                                    chunk[..8].try_into().unwrap(),
                                                );
                                                let hi = u64::from_le_bytes(
                                                    chunk[8..16].try_into().unwrap(),
                                                );
                                                if (hi, lo) >= (min_hi, min_lo)
                                                    && (hi, lo) <= (max_hi, max_lo)
                                                {
                                                    any_in = true;
                                                    break;
                                                }
                                            }
                                            if !any_in {
                                                skip = true;
                                            }
                                        }
                                    }
                                }
                                skip || (is_constant && !rf.contains_pair_words([min_lo, min_hi]))
                            }
                        }
                        (
                            sql_tag::DECIMAL8
                            | sql_tag::DECIMAL16
                            | sql_tag::DECIMAL32
                            | sql_tag::DECIMAL64,
                            1..=8,
                        ) => {
                            let lo = decode_signed_be_i64(min_b);
                            let hi = decode_signed_be_i64(max_b);
                            lo <= hi && can_skip_signed64_page(rf, probe_ty, lo, hi, is_constant)
                        }
                        (sql_tag::DECIMAL128, 1..=16) => {
                            let lo = decode_signed_be_i128(min_b);
                            let hi = decode_signed_be_i128(max_b);
                            if lo > hi {
                                false
                            } else {
                                let mut skip = false;
                                if let Some((_, MinMax::Signed128 { min, max })) = rf.minmax() {
                                    if hi < *min || lo > *max {
                                        skip = true;
                                    }
                                }
                                if !skip {
                                    if let Some(exact) = rf.exact_values() {
                                        if exact.value_width() == 16 {
                                            let mut any_in = false;
                                            for chunk in exact.data().as_chunks::<16>().0 {
                                                let w0 = u64::from_le_bytes(
                                                    chunk[..8].try_into().unwrap(),
                                                );
                                                let w1 = u64::from_le_bytes(
                                                    chunk[8..16].try_into().unwrap(),
                                                );
                                                let v = decimal128_to_i128([w0, w1]);
                                                if v >= lo && v <= hi {
                                                    any_in = true;
                                                    break;
                                                }
                                            }
                                            if !any_in {
                                                skip = true;
                                            }
                                        }
                                    }
                                }
                                skip || (is_constant
                                    && !rf.contains_pair_words(i128_to_decimal128(lo)))
                            }
                        }
                        (sql_tag::DECIMAL256, 1..=32) => {
                            let lo = decode_signed_be_256(min_b);
                            let hi = decode_signed_be_256(max_b);
                            if cmp_decimal256(lo, hi).is_gt() {
                                false
                            } else {
                                let mut skip = false;
                                if let Some((_, MinMax::Signed256 { min, max })) = rf.minmax() {
                                    if cmp_decimal256(hi, *min).is_lt()
                                        || cmp_decimal256(lo, *max).is_gt()
                                    {
                                        skip = true;
                                    }
                                }
                                if !skip {
                                    if let Some(exact) = rf.exact_values() {
                                        if exact.value_width() == 32 {
                                            let mut any_in = false;
                                            for chunk in exact.data().as_chunks::<32>().0 {
                                                let v = [
                                                    u64::from_le_bytes(
                                                        chunk[0..8].try_into().unwrap(),
                                                    ),
                                                    u64::from_le_bytes(
                                                        chunk[8..16].try_into().unwrap(),
                                                    ),
                                                    u64::from_le_bytes(
                                                        chunk[16..24].try_into().unwrap(),
                                                    ),
                                                    u64::from_le_bytes(
                                                        chunk[24..32].try_into().unwrap(),
                                                    ),
                                                ];
                                                if !cmp_decimal256(v, lo).is_lt()
                                                    && !cmp_decimal256(v, hi).is_gt()
                                                {
                                                    any_in = true;
                                                    break;
                                                }
                                            }
                                            if !any_in {
                                                skip = true;
                                            }
                                        }
                                    }
                                }
                                skip || (is_constant && !rf.contains_quad_words(lo))
                            }
                        }
                        _ => false,
                    }
                }
            }
            _ => false,
        };
        if skipped_by_minmax {
            return true;
        }
    }

    can_skip_bloom_by_rf(rf, stats, has_implicit_zeros)
}

#[cfg(all(test, feature = "batch-engine"))]
pub(crate) fn can_skip_page_by_rf(rf: &RuntimeFilter, stats: &StatsInput<'_>) -> bool {
    can_skip_stats_by_rf(rf, stats)
}

/// Probes a row-group Parquet Bloom Filter bitset with a single-key [`RuntimeFilter`]'s small
/// exact value set (`<= 64` distinct keys) or singleton min/max (`min == max`). Returns `true`
/// iff every candidate key in `rf` is proven absent from `stats.bloom_bitset`.
#[cfg(feature = "batch-engine")]
fn can_skip_bloom_by_rf(
    rf: &RuntimeFilter,
    stats: &StatsInput<'_>,
    has_implicit_zeros: bool,
) -> bool {
    let bitset = stats.bloom_bitset;
    if bitset.len() < 32 || !bitset.len().is_multiple_of(32) {
        return false;
    }
    if has_implicit_zeros && rf.contains_int_word(0) {
        // Def-level-0 column-top rows decode to 0 and were never hashed into the Parquet bloom set.
        return false;
    }

    let filter_ty = rf.spec().primary_type();
    let probe_ty = SqlType::of(stats.qdb_column_type);
    let phys = stats.physical_type;
    let is_decimal = ParquetDecoder::decimal_filter_size(stats.qdb_column_type).is_some();

    // External non-QuestDB Int32 columns decoded into narrow BYTE/SHORT/CHAR types truncate
    // out-of-range values during decode; decline Bloom pruning unless min/max prove every
    // stored value fits losslessly inside the narrow type's range.
    if !stats.is_written_by_questdb
        && matches!(phys, PhysicalType::Int32)
        && matches!(
            probe_ty.tag(),
            sql_tag::BYTE | sql_tag::SHORT | sql_tag::CHAR
        )
    {
        let (Some(min_b), Some(max_b)) = (stats.min_bytes, stats.max_bytes) else {
            return false;
        };
        if min_b.len() < 4 || max_b.len() < 4 {
            return false;
        }
        let raw_min = i32::from_le_bytes(min_b[..4].try_into().unwrap());
        let raw_max = i32::from_le_bytes(max_b[..4].try_into().unwrap());
        let in_bounds = match probe_ty.tag() {
            sql_tag::BYTE => raw_min >= i8::MIN as i32 && raw_max <= i8::MAX as i32,
            sql_tag::SHORT => raw_min >= i16::MIN as i32 && raw_max <= i16::MAX as i32,
            sql_tag::CHAR => raw_min >= 0 && raw_max <= u16::MAX as i32,
            _ => false,
        };
        if !in_bounds || raw_min > raw_max {
            return false;
        }
    }

    let probe_signed64 = |v_filter: i64| -> Option<bool> {
        let v_probe =
            if filter_ty == SqlType::TIMESTAMP_MICRO && probe_ty == SqlType::TIMESTAMP_NANO {
                match micro_to_exact_nano(v_filter) {
                    Some(n) => n,
                    None => return Some(false),
                }
            } else if filter_ty == SqlType::TIMESTAMP_NANO && probe_ty == SqlType::TIMESTAMP_MICRO {
                match nano_to_exact_micro(v_filter) {
                    Some(m) => m,
                    None => return Some(false),
                }
            } else if filter_ty.tag() == sql_tag::DATE && probe_ty == SqlType::TIMESTAMP_MICRO {
                if !(MIN_MILLI_FOR_MICRO..=MAX_MILLI_FOR_MICRO).contains(&v_filter) {
                    return Some(false);
                }
                v_filter * 1_000
            } else if filter_ty.tag() == sql_tag::DATE && probe_ty == SqlType::TIMESTAMP_NANO {
                if !(MIN_MILLI_FOR_NANO..=MAX_MILLI_FOR_NANO).contains(&v_filter) {
                    return Some(false);
                }
                v_filter * 1_000_000
            } else if filter_ty == SqlType::TIMESTAMP_MICRO && probe_ty.tag() == sql_tag::DATE {
                if v_filter.rem_euclid(1_000) != 0 {
                    return Some(false);
                }
                v_filter.div_euclid(1_000)
            } else if filter_ty == SqlType::TIMESTAMP_NANO && probe_ty.tag() == sql_tag::DATE {
                if v_filter.rem_euclid(1_000_000) != 0 {
                    return Some(false);
                }
                v_filter.div_euclid(1_000_000)
            } else {
                v_filter
            };

        if probe_ty.tag() == sql_tag::DATE && matches!(phys, PhysicalType::Int32) {
            if v_probe.rem_euclid(MILLIS_PER_DAY) != 0 {
                return Some(false);
            }
            let Ok(days) = i32::try_from(v_probe.div_euclid(MILLIS_PER_DAY)) else {
                return Some(false);
            };
            return Some(parquet2::bloom_filter::is_in_set(
                bitset,
                parquet2::bloom_filter::hash_native(days),
            ));
        }

        match phys {
            PhysicalType::Int32 => {
                let Ok(v32) = i32::try_from(v_probe) else {
                    return Some(false);
                };
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(v32),
                ))
            }
            PhysicalType::Int64 => Some(parquet2::bloom_filter::is_in_set(
                bitset,
                parquet2::bloom_filter::hash_native(v_probe),
            )),
            PhysicalType::FixedLenByteArray(len) if is_decimal && (1..=32).contains(len) => {
                let be = v_probe.to_be_bytes();
                let mut buf = [0u8; 32];
                if !resize_signed_be(&be, &mut buf[..*len]) {
                    return Some(false);
                }
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_byte(&buf[..*len]),
                ))
            }
            _ => None,
        }
    };

    let probe_u32 = |v: u32| -> Option<bool> {
        match phys {
            PhysicalType::Int32 => Some(parquet2::bloom_filter::is_in_set(
                bitset,
                parquet2::bloom_filter::hash_native(v as i32),
            )),
            _ => None,
        }
    };

    let probe_f32 = |v: f32| -> Option<bool> {
        match phys {
            PhysicalType::Float => Some(if v == 0.0 {
                parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(0.0f32),
                ) || parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(-0.0f32),
                )
            } else {
                parquet2::bloom_filter::is_in_set(bitset, parquet2::bloom_filter::hash_native(v))
            }),
            _ => None,
        }
    };

    let probe_f64 = |v: f64| -> Option<bool> {
        match phys {
            PhysicalType::Double => Some(if v == 0.0 {
                parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(0.0f64),
                ) || parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(-0.0f64),
                )
            } else {
                parquet2::bloom_filter::is_in_set(bitset, parquet2::bloom_filter::hash_native(v))
            }),
            _ => None,
        }
    };

    let probe_utf8 = |bytes: &[u8]| -> Option<bool> {
        match phys {
            PhysicalType::ByteArray => Some(parquet2::bloom_filter::is_in_set(
                bitset,
                parquet2::bloom_filter::hash_byte(bytes),
            )),
            _ => None,
        }
    };

    let probe_uuid = |lo: u64, hi: u64| -> Option<bool> {
        match phys {
            PhysicalType::FixedLenByteArray(16) if probe_ty.tag() == sql_tag::UUID => {
                let mut be = [0u8; 16];
                be[..8].copy_from_slice(&hi.to_be_bytes());
                be[8..].copy_from_slice(&lo.to_be_bytes());
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_byte(be),
                ))
            }
            _ => None,
        }
    };

    let probe_dec128 = |v: i128| -> Option<bool> {
        let be = v.to_be_bytes();
        match phys {
            PhysicalType::Int32 => {
                let Ok(v32) = i32::try_from(v) else {
                    return Some(false);
                };
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(v32),
                ))
            }
            PhysicalType::Int64 => {
                let Ok(v64) = i64::try_from(v) else {
                    return Some(false);
                };
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(v64),
                ))
            }
            PhysicalType::FixedLenByteArray(len) if is_decimal && (1..=32).contains(len) => {
                let mut buf = [0u8; 32];
                if !resize_signed_be(&be, &mut buf[..*len]) {
                    return Some(false);
                }
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_byte(&buf[..*len]),
                ))
            }
            _ => None,
        }
    };

    let probe_dec256 = |w: [u64; 4]| -> Option<bool> {
        let mut be = [0u8; 32];
        be[0..8].copy_from_slice(&w[0].to_be_bytes());
        be[8..16].copy_from_slice(&w[1].to_be_bytes());
        be[16..24].copy_from_slice(&w[2].to_be_bytes());
        be[24..32].copy_from_slice(&w[3].to_be_bytes());
        match phys {
            PhysicalType::FixedLenByteArray(len) if is_decimal && (1..=32).contains(len) => {
                let mut buf = [0u8; 32];
                if !resize_signed_be(&be, &mut buf[..*len]) {
                    return Some(false);
                }
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_byte(&buf[..*len]),
                ))
            }
            PhysicalType::Int32 => {
                let mut buf = [0u8; 4];
                if !resize_signed_be(&be, &mut buf) {
                    return Some(false);
                }
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(i32::from_be_bytes(buf)),
                ))
            }
            PhysicalType::Int64 => {
                let mut buf = [0u8; 8];
                if !resize_signed_be(&be, &mut buf) {
                    return Some(false);
                }
                Some(parquet2::bloom_filter::is_in_set(
                    bitset,
                    parquet2::bloom_filter::hash_native(i64::from_be_bytes(buf)),
                ))
            }
            _ => None,
        }
    };

    if let Some(exact) = rf.exact_values() {
        if exact.count() > 0 {
            let w = exact.value_width();
            return match filter_ty.tag() {
                sql_tag::BYTE
                | sql_tag::SHORT
                | sql_tag::INT
                | sql_tag::LONG
                | sql_tag::DATE
                | sql_tag::TIMESTAMP
                | sql_tag::DECIMAL8
                | sql_tag::DECIMAL16
                | sql_tag::DECIMAL32
                | sql_tag::DECIMAL64
                | sql_tag::GEOBYTE
                | sql_tag::GEOSHORT
                | sql_tag::GEOINT
                | sql_tag::GEOLONG
                    if matches!(w, 1 | 2 | 4 | 8) =>
                {
                    for chunk in exact.data().chunks_exact(w) {
                        let v = match w {
                            1 => chunk[0] as i8 as i64,
                            2 => i16::from_le_bytes(chunk.try_into().unwrap()) as i64,
                            4 => i32::from_le_bytes(chunk.try_into().unwrap()) as i64,
                            8 => i64::from_le_bytes(chunk.try_into().unwrap()),
                            _ => unreachable!(),
                        };
                        match probe_signed64(v) {
                            Some(false) => {}
                            _ => return false,
                        }
                    }
                    true
                }
                sql_tag::CHAR | sql_tag::IPV4 if w == 2 || w == 4 => {
                    for chunk in exact.data().chunks_exact(w) {
                        let v = if w == 4 {
                            u32::from_le_bytes(chunk.try_into().unwrap())
                        } else {
                            u16::from_le_bytes(chunk.try_into().unwrap()) as u32
                        };
                        match probe_u32(v) {
                            Some(false) => {}
                            _ => return false,
                        }
                    }
                    true
                }
                sql_tag::FLOAT if w == 4 => {
                    for chunk in exact.data().as_chunks::<4>().0 {
                        let v = f32::from_le_bytes(*chunk);
                        if v.is_nan() {
                            return false;
                        }
                        match probe_f32(v) {
                            Some(false) => {}
                            _ => return false,
                        }
                    }
                    true
                }
                sql_tag::DOUBLE if w == 8 => {
                    for chunk in exact.data().as_chunks::<8>().0 {
                        let v = f64::from_le_bytes(*chunk);
                        if v.is_nan() {
                            return false;
                        }
                        match probe_f64(v) {
                            Some(false) => {}
                            _ => return false,
                        }
                    }
                    true
                }
                sql_tag::UUID if w == 16 => {
                    for chunk in exact.data().as_chunks::<16>().0 {
                        let lo = u64::from_le_bytes(chunk[..8].try_into().unwrap());
                        let hi = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
                        match probe_uuid(lo, hi) {
                            Some(false) => {}
                            _ => return false,
                        }
                    }
                    true
                }
                sql_tag::DECIMAL128 if w == 16 => {
                    for chunk in exact.data().as_chunks::<16>().0 {
                        let w0 = u64::from_le_bytes(chunk[..8].try_into().unwrap());
                        let w1 = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
                        match probe_dec128(decimal128_to_i128([w0, w1])) {
                            Some(false) => {}
                            _ => return false,
                        }
                    }
                    true
                }
                sql_tag::DECIMAL256 if w == 32 => {
                    for chunk in exact.data().as_chunks::<32>().0 {
                        let limbs = [
                            u64::from_le_bytes(chunk[0..8].try_into().unwrap()),
                            u64::from_le_bytes(chunk[8..16].try_into().unwrap()),
                            u64::from_le_bytes(chunk[16..24].try_into().unwrap()),
                            u64::from_le_bytes(chunk[24..32].try_into().unwrap()),
                        ];
                        match probe_dec256(limbs) {
                            Some(false) => {}
                            _ => return false,
                        }
                    }
                    true
                }
                _ if filter_ty.is_text() && w == 0 => {
                    let offsets = exact.offsets();
                    let data = exact.data();
                    for i in 0..exact.count() {
                        let s = offsets[i] as usize;
                        let e = offsets[i + 1] as usize;
                        match probe_utf8(&data[s..e]) {
                            Some(false) => {}
                            _ => return false,
                        }
                    }
                    true
                }
                _ => false,
            };
        }
    }

    // Singleton MinMax fallback (e.g., MinMaxOnly filter built from a single distinct key).
    if let Some((_, mm)) = rf.minmax() {
        return match mm {
            MinMax::Signed64 { min, max } if min == max => probe_signed64(*min) == Some(false),
            MinMax::Unsigned32 { min, max } if min == max => probe_u32(*min) == Some(false),
            MinMax::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } => {
                if *has_finite && !*has_neg_inf && !*has_pos_inf && min == max {
                    if filter_ty.tag() == sql_tag::FLOAT {
                        let f = *min as f32;
                        (f as f64) == *min && probe_f32(f) == Some(false)
                    } else if filter_ty.tag() == sql_tag::DOUBLE {
                        probe_f64(*min) == Some(false)
                    } else {
                        false
                    }
                } else if !*has_finite && *has_neg_inf && !*has_pos_inf {
                    if filter_ty.tag() == sql_tag::FLOAT {
                        probe_f32(f32::NEG_INFINITY) == Some(false)
                    } else if filter_ty.tag() == sql_tag::DOUBLE {
                        probe_f64(f64::NEG_INFINITY) == Some(false)
                    } else {
                        false
                    }
                } else if !*has_finite && !*has_neg_inf && *has_pos_inf {
                    if filter_ty.tag() == sql_tag::FLOAT {
                        probe_f32(f32::INFINITY) == Some(false)
                    } else if filter_ty.tag() == sql_tag::DOUBLE {
                        probe_f64(f64::INFINITY) == Some(false)
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            MinMax::Signed128 { min, max } if min == max => probe_dec128(*min) == Some(false),
            MinMax::Unsigned128 { min_hi, min_lo, max_hi, max_lo }
                if (min_hi, min_lo) == (max_hi, max_lo) =>
            {
                probe_uuid(*min_lo, *min_hi) == Some(false)
            }
            MinMax::Signed256 { min, max } if min == max => probe_dec256(*min) == Some(false),
            MinMax::TextPrefix {
                min,
                min_len,
                min_truncated: false,
                max,
                max_len,
                max_truncated: false,
            } if min_len == max_len && min[..*min_len as usize] == max[..*max_len as usize] => {
                probe_utf8(&min[..*min_len as usize]) == Some(false)
            }
            _ => false,
        };
    }

    false
}

#[cfg(feature = "batch-engine")]
fn rf_could_contain_i64(rf: &RuntimeFilter, qdb_column_type: i32, value: i64) -> bool {
    !can_skip_signed64_page(rf, SqlType::of(qdb_column_type), value, value, true)
}

#[cfg(feature = "batch-engine")]
fn can_skip_signed64_page(
    rf: &RuntimeFilter,
    probe_ty: SqlType,
    p_min: i64,
    p_max: i64,
    is_constant: bool,
) -> bool {
    let filter_ty = rf.spec().primary_type();
    if !matches!(
        filter_ty.tag(),
        sql_tag::BOOLEAN
            | sql_tag::BYTE
            | sql_tag::SHORT
            | sql_tag::INT
            | sql_tag::LONG
            | sql_tag::DATE
            | sql_tag::TIMESTAMP
            | sql_tag::DECIMAL8
            | sql_tag::DECIMAL16
            | sql_tag::DECIMAL32
            | sql_tag::DECIMAL64
            | sql_tag::GEOBYTE
            | sql_tag::GEOSHORT
            | sql_tag::GEOINT
            | sql_tag::GEOLONG
    ) {
        return false;
    }
    // Convert page range `[p_min, p_max]` into filter key's precision when TIMESTAMP_MICRO <-> TIMESTAMP_NANO.
    let (conv_min, conv_max, is_const_exact) =
        if filter_ty == SqlType::TIMESTAMP_MICRO && probe_ty == SqlType::TIMESTAMP_NANO {
            if is_constant {
                match nano_to_exact_micro(p_min) {
                    Some(m) => (m, m, true),
                    None => return true,
                }
            } else {
                let lo = p_min.div_euclid(1_000) + i64::from(p_min.rem_euclid(1_000) != 0);
                let hi = p_max.div_euclid(1_000);
                if lo > hi {
                    return true;
                }
                (lo, hi, false)
            }
        } else if filter_ty == SqlType::TIMESTAMP_NANO && probe_ty == SqlType::TIMESTAMP_MICRO {
            if is_constant {
                match micro_to_exact_nano(p_min) {
                    Some(n) => (n, n, true),
                    None => return true,
                }
            } else {
                if p_max < MIN_MICRO_FOR_NANO || p_min > MAX_MICRO_FOR_NANO {
                    return true;
                }
                let lo = p_min.max(MIN_MICRO_FOR_NANO) * 1_000;
                let hi = p_max.min(MAX_MICRO_FOR_NANO) * 1_000;
                (lo, hi, false)
            }
        } else if filter_ty == SqlType::TIMESTAMP_MICRO && probe_ty.tag() == sql_tag::DATE {
            if p_max < MIN_MILLI_FOR_MICRO || p_min > MAX_MILLI_FOR_MICRO {
                return true;
            }
            let lo = p_min.max(MIN_MILLI_FOR_MICRO) * 1_000;
            let hi = p_max.min(MAX_MILLI_FOR_MICRO) * 1_000;
            (lo, hi, is_constant)
        } else if filter_ty == SqlType::TIMESTAMP_NANO && probe_ty.tag() == sql_tag::DATE {
            if p_max < MIN_MILLI_FOR_NANO || p_min > MAX_MILLI_FOR_NANO {
                return true;
            }
            let lo = p_min.max(MIN_MILLI_FOR_NANO) * 1_000_000;
            let hi = p_max.min(MAX_MILLI_FOR_NANO) * 1_000_000;
            (lo, hi, is_constant)
        } else if filter_ty.tag() == sql_tag::DATE && probe_ty == SqlType::TIMESTAMP_MICRO {
            if is_constant {
                if p_min.rem_euclid(1_000) != 0 {
                    return true;
                }
                let m = p_min.div_euclid(1_000);
                (m, m, true)
            } else {
                let lo = p_min.div_euclid(1_000) + i64::from(p_min.rem_euclid(1_000) != 0);
                let hi = p_max.div_euclid(1_000);
                if lo > hi {
                    return true;
                }
                (lo, hi, false)
            }
        } else if filter_ty.tag() == sql_tag::DATE && probe_ty == SqlType::TIMESTAMP_NANO {
            if is_constant {
                if p_min.rem_euclid(1_000_000) != 0 {
                    return true;
                }
                let m = p_min.div_euclid(1_000_000);
                (m, m, true)
            } else {
                let lo = p_min.div_euclid(1_000_000) + i64::from(p_min.rem_euclid(1_000_000) != 0);
                let hi = p_max.div_euclid(1_000_000);
                if lo > hi {
                    return true;
                }
                (lo, hi, false)
            }
        } else {
            (p_min, p_max, is_constant)
        };

    // 1. Min/Max range disjointness.
    if let Some((_, MinMax::Signed64 { min, max })) = rf.minmax() {
        if conv_max < *min || conv_min > *max {
            return true;
        }
    }

    // 2. Small exact-value set (<= 64 distinct values): skip if none lies inside [conv_min, conv_max].
    if let Some(exact) = rf.exact_values() {
        let w = exact.value_width();
        if matches!(w, 1 | 2 | 4 | 8) {
            let mut any_in = false;
            for chunk in exact.data().chunks_exact(w) {
                let v = match w {
                    1 => chunk[0] as i8 as i64,
                    2 => i16::from_le_bytes(chunk.try_into().unwrap()) as i64,
                    4 => i32::from_le_bytes(chunk.try_into().unwrap()) as i64,
                    8 => i64::from_le_bytes(chunk.try_into().unwrap()),
                    _ => unreachable!(),
                };
                if v >= conv_min && v <= conv_max {
                    any_in = true;
                    break;
                }
            }
            if !any_in {
                return true;
            }
        }
    }

    // 3. Constant page: probe ExactBitset / SplitBloom directly.
    is_const_exact && !rf.contains_int_word(conv_min as u64)
}

/// Two-pointer O(|a| + |b|) intersection of two sorted, disjoint, non-empty interval lists.
pub fn intersect_sorted_ranges(
    a: &[Range<usize>],
    b: &[Range<usize>],
    out: &mut Vec<Range<usize>>,
) {
    out.clear();
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        let lo = a[i].start.max(b[j].start);
        let hi = a[i].end.min(b[j].end);
        if lo < hi {
            out.push(lo..hi);
        }
        if a[i].end <= b[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
}

// ============================================================================
// Intra-row-group page-boundary-aligned slicing
// ============================================================================

/// Splits `[row_lo, row_hi)` into up to `k = min(target_slices, (row_hi - row_lo) / min_slice_rows)`
/// contiguous slices whose internal cut points snap to `first_row_index` of `offset_index`,
/// guaranteeing 0% duplicate decompression on the driving column.
///
/// Adjacent identical cuts are deduplicated. If fewer than 2 distinct slices can be formed
/// (e.g. a single page covers the whole range), emits the single range `[row_lo, row_hi)`.
pub fn compute_rg_page_slices(
    row_lo: usize,
    row_hi: usize,
    target_slices: usize,
    min_slice_rows: usize,
    offset_index: &ValidatedOffsetIndex,
    out: &mut Vec<Range<usize>>,
) {
    out.clear();
    if row_lo >= row_hi {
        return;
    }
    let total_rows = row_hi - row_lo;
    let k = total_rows
        .checked_div(min_slice_rows)
        .map_or(0, |q| target_slices.min(q));
    if k < 2 {
        out.push(row_lo..row_hi);
        return;
    }

    let pages = &offset_index.pages;
    let first_page = pages.partition_point(|p| p.row_end() <= row_lo);
    let last_page = pages.partition_point(|p| p.first_row_index < row_hi);
    // Internal page boundaries strictly inside (row_lo, row_hi) start at pages[first_page + 1..last_page].
    if last_page <= first_page + 1 {
        out.push(row_lo..row_hi);
        return;
    }

    let mut prev_cut = row_lo;
    let cut_candidates = &pages[first_page + 1..last_page];
    for s in 1..k {
        let target_row = row_lo + ((total_rows as u128 * s as u128) / k as u128) as usize;
        let idx = cut_candidates.partition_point(|p| p.first_row_index < target_row);
        let snapped = match (
            idx.checked_sub(1).and_then(|i| cut_candidates.get(i)),
            cut_candidates.get(idx),
        ) {
            (Some(left), Some(right)) => {
                if target_row - left.first_row_index <= right.first_row_index - target_row {
                    left.first_row_index
                } else {
                    right.first_row_index
                }
            }
            (Some(left), None) => left.first_row_index,
            (None, Some(right)) => right.first_row_index,
            (None, None) => continue,
        };
        if snapped > prev_cut && snapped < row_hi {
            out.push(prev_cut..snapped);
            prev_cut = snapped;
        }
    }
    out.push(prev_cut..row_hi);
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_read::FILTER_OP_NULL_MATCHING_FLAG;
    use crate::parquet_write::file::ParquetWriter;
    use crate::parquet_write::schema::{Column, Partition};
    use parquet2::compression::CompressionOptions;
    use parquet2::read::read_metadata_with_size;
    use parquet2::write::Version;
    use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
    use parquet_format_safe::{BoundaryOrder, PageLocation};
    use std::io::Cursor;

    pub(crate) fn serialize_offset_index(locs: Vec<PageLocation>) -> Vec<u8> {
        let idx = OffsetIndex::new(locs);
        let mut out = Vec::new();
        {
            let mut prot = TCompactOutputProtocol::new(&mut out);
            idx.write_to_out_protocol(&mut prot).unwrap();
        }
        out
    }

    fn serialize_column_index(ci: &ColumnIndex) -> Vec<u8> {
        let mut out = Vec::new();
        {
            let mut prot = TCompactOutputProtocol::new(&mut out);
            ci.write_to_out_protocol(&mut prot).unwrap();
        }
        out
    }

    fn make_filter(
        column_index: u32,
        count: u32,
        op: u8,
        ptr: u64,
        col_type: i32,
    ) -> ColumnFilterPacked {
        ColumnFilterPacked {
            col_idx_and_count: (column_index as u64)
                | (((count as u64) & 0x00FF_FFFF) << 32)
                | ((op as u64) << 56),
            ptr,
            column_type: col_type as u64,
        }
    }

    #[test]
    fn offset_index_validation_accepts_valid_with_and_without_dict() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Chunk at [1000, 1500), dict at [1000, 1080), 3 data pages covering 300 rows.
        let raw = serialize_offset_index(vec![
            PageLocation::new(1080, 120, 0),
            PageLocation::new(1200, 150, 100),
            PageLocation::new(1350, 150, 220),
        ]);
        let v = parse_and_validate_offset_index(&raw, 1000, 500, 300, &alloc).unwrap();
        assert_eq!(v.dict_range, Some(0..80));
        assert_eq!(v.pages.len(), 3);
        assert_eq!(v.pages[0].byte_range(), 80..200);
        assert_eq!(v.pages[0].first_row_index, 0);
        assert_eq!(v.pages[0].row_count, 100);
        assert_eq!(v.pages[1].byte_range(), 200..350);
        assert_eq!(v.pages[1].first_row_index, 100);
        assert_eq!(v.pages[1].row_count, 120);
        assert_eq!(v.pages[2].byte_range(), 350..500);
        assert_eq!(v.pages[2].first_row_index, 220);
        assert_eq!(v.pages[2].row_count, 80);

        // Without dictionary page (p[0].offset == chunk_start).
        let raw_no_dict = serialize_offset_index(vec![
            PageLocation::new(1000, 250, 0),
            PageLocation::new(1250, 250, 150),
        ]);
        let v2 = parse_and_validate_offset_index(&raw_no_dict, 1000, 500, 300, &alloc).unwrap();
        assert_eq!(v2.dict_range, None);
        assert_eq!(v2.pages.len(), 2);
        assert_eq!(v2.pages[0].row_count, 150);
        assert_eq!(v2.pages[1].row_count, 150);
    }

    #[test]
    fn offset_index_validation_rejects_hostile_and_corrupt_inputs() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Empty / truncated / garbage bytes.
        assert!(parse_and_validate_offset_index(&[], 100, 500, 100, &alloc).is_none());
        assert!(
            parse_and_validate_offset_index(&[0xFF, 0xFE, 0x01], 100, 500, 100, &alloc).is_none()
        );

        // Empty page list.
        let empty = serialize_offset_index(vec![]);
        assert!(parse_and_validate_offset_index(&empty, 100, 500, 100, &alloc).is_none());

        // Offset before chunk_start.
        let before = serialize_offset_index(vec![PageLocation::new(99, 100, 0)]);
        assert!(parse_and_validate_offset_index(&before, 100, 500, 100, &alloc).is_none());

        // Offset + size exceeds chunk_end.
        let past_end = serialize_offset_index(vec![PageLocation::new(100, 501, 0)]);
        assert!(parse_and_validate_offset_index(&past_end, 100, 500, 100, &alloc).is_none());

        // Zero or negative compressed_page_size.
        let zero_sz = serialize_offset_index(vec![PageLocation::new(100, 0, 0)]);
        assert!(parse_and_validate_offset_index(&zero_sz, 100, 500, 100, &alloc).is_none());
        let neg_sz = serialize_offset_index(vec![PageLocation::new(100, -10, 0)]);
        assert!(parse_and_validate_offset_index(&neg_sz, 100, 500, 100, &alloc).is_none());

        // Negative offset or first_row_index.
        let neg_off = serialize_offset_index(vec![PageLocation::new(-1, 50, 0)]);
        assert!(parse_and_validate_offset_index(&neg_off, 0, 500, 100, &alloc).is_none());
        let neg_row = serialize_offset_index(vec![PageLocation::new(100, 50, -1)]);
        assert!(parse_and_validate_offset_index(&neg_row, 100, 500, 100, &alloc).is_none());

        // Page 0 does not start at row 0.
        let non_zero_start = serialize_offset_index(vec![PageLocation::new(100, 100, 5)]);
        assert!(parse_and_validate_offset_index(&non_zero_start, 100, 500, 100, &alloc).is_none());

        // Non-monotonic first_row_index (equal or decreasing).
        let equal_rows = serialize_offset_index(vec![
            PageLocation::new(100, 100, 0),
            PageLocation::new(200, 100, 0),
        ]);
        assert!(parse_and_validate_offset_index(&equal_rows, 100, 500, 100, &alloc).is_none());
        let dec_rows = serialize_offset_index(vec![
            PageLocation::new(100, 100, 0),
            PageLocation::new(200, 100, 50),
            PageLocation::new(300, 100, 40),
        ]);
        assert!(parse_and_validate_offset_index(&dec_rows, 100, 500, 100, &alloc).is_none());

        // first_row_index >= rg_row_count.
        let row_oob = serialize_offset_index(vec![
            PageLocation::new(100, 100, 0),
            PageLocation::new(200, 100, 100),
        ]);
        assert!(parse_and_validate_offset_index(&row_oob, 100, 500, 100, &alloc).is_none());

        // Overlapping page byte ranges.
        let overlap = serialize_offset_index(vec![
            PageLocation::new(100, 150, 0),
            PageLocation::new(200, 100, 50),
        ]);
        assert!(parse_and_validate_offset_index(&overlap, 100, 500, 100, &alloc).is_none());

        // Bytes between two data pages: a page that the index does not list, such as a dictionary.
        let gap = serialize_offset_index(vec![
            PageLocation::new(100, 100, 0),
            PageLocation::new(201, 100, 50),
        ]);
        assert!(parse_and_validate_offset_index(&gap, 100, 500, 100, &alloc).is_none());

        // More pages than rg_row_count.
        let too_many = serialize_offset_index(vec![
            PageLocation::new(100, 50, 0),
            PageLocation::new(150, 50, 1),
            PageLocation::new(200, 50, 2),
        ]);
        assert!(parse_and_validate_offset_index(&too_many, 100, 500, 2, &alloc).is_none());

        // Truncated valid payload.
        let valid = serialize_offset_index(vec![
            PageLocation::new(100, 100, 0),
            PageLocation::new(200, 100, 50),
        ]);
        for cut in 0..valid.len() {
            assert!(
                parse_and_validate_offset_index(&valid[..cut], 100, 500, 100, &alloc).is_none(),
                "truncated at {cut} must fail cleanly"
            );
        }

        // Offset + size u64 overflow.
        let overflow = serialize_offset_index(vec![PageLocation::new(i64::MAX, 10, 0)]);
        assert!(parse_and_validate_offset_index(&overflow, 0, u64::MAX, 100, &alloc).is_none());
    }

    #[test]
    fn column_index_validation_rejects_mismatched_and_corrupt() {
        assert!(parse_and_validate_column_index(&[], 2).is_none());
        assert!(parse_and_validate_column_index(&[0xFF, 0xFF], 2).is_none());

        // Mismatched min/max/null_pages/null_counts lengths.
        let bad_ci = ColumnIndex::new(
            vec![false, false],
            vec![0i64.to_le_bytes().to_vec()],
            vec![10i64.to_le_bytes().to_vec(), 20i64.to_le_bytes().to_vec()],
            BoundaryOrder::UNORDERED,
            Some(vec![0, 0]),
        );
        let bytes = serialize_column_index(&bad_ci);
        assert!(parse_and_validate_column_index(&bytes, 2).is_none());

        let bad_nc = ColumnIndex::new(
            vec![false, false],
            vec![0i64.to_le_bytes().to_vec(), 11i64.to_le_bytes().to_vec()],
            vec![10i64.to_le_bytes().to_vec(), 20i64.to_le_bytes().to_vec()],
            BoundaryOrder::UNORDERED,
            Some(vec![0]),
        );
        let bytes_nc = serialize_column_index(&bad_nc);
        assert!(parse_and_validate_column_index(&bytes_nc, 2).is_none());

        let good_ci = ColumnIndex::new(
            vec![false, true],
            vec![0i64.to_le_bytes().to_vec(), vec![]],
            vec![10i64.to_le_bytes().to_vec(), vec![]],
            BoundaryOrder::UNORDERED,
            Some(vec![0, 50]),
        );
        let bytes_good = serialize_column_index(&good_ci);
        assert!(parse_and_validate_column_index(&bytes_good, 2).is_some());
        assert!(parse_and_validate_column_index(&bytes_good, 3).is_none());
    }

    #[test]
    fn streaming_thrift_footer_matches_file_metadata_directory() {
        let n = 4_000usize;
        let ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000).collect();
        let vals: Vec<i64> = (0..n as i64).collect();
        let ts_col = Column::from_raw_data(
            0,
            "ts",
            ColumnTypeTag::Timestamp.into_type().code(),
            0,
            n,
            ts.as_ptr() as *const u8,
            std::mem::size_of_val(ts.as_slice()),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            true,
            true,
            0,
        )
        .unwrap();
        let val_col = Column::from_raw_data(
            1,
            "v",
            ColumnTypeTag::Long.into_type().code(),
            0,
            n,
            vals.as_ptr() as *const u8,
            std::mem::size_of_val(vals.as_slice()),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )
        .unwrap();

        let mut buf = Cursor::new(Vec::new());
        ParquetWriter::new(&mut buf)
            .with_statistics(true)
            .with_compression(CompressionOptions::Snappy)
            .with_version(Version::V1)
            .with_row_group_size(Some(2_000))
            .with_data_page_size(Some(2_048))
            .finish(Partition {
                table: "t".to_string(),
                columns: vec![ts_col, val_col],
            })
            .unwrap();
        let file = buf.into_inner();
        let file_len = file.len() as u64;

        let meta = read_metadata_with_size(&mut Cursor::new(&file), file_len).unwrap();
        let footer_len =
            u32::from_le_bytes(file[file.len() - 8..file.len() - 4].try_into().unwrap()) as usize;
        let footer_start = file.len() - 8 - footer_len;
        let footer_bytes = &file[footer_start..footer_start + footer_len];

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let dir_meta = FooterIndexDirectory::from_file_metadata(&meta, alloc.clone()).unwrap();
        let dir_stream = FooterIndexDirectory::parse_thrift_footer(
            footer_bytes,
            meta.row_groups.len(),
            meta.schema_descr.columns().len(),
            alloc.clone(),
        )
        .unwrap();

        assert_eq!(dir_meta.row_group_count(), dir_stream.row_group_count());
        assert_eq!(dir_meta.col_count(), dir_stream.col_count());
        assert!(dir_stream.has_any_offset_index());
        assert!(dir_stream.has_any_column_index());

        for rg in 0..dir_meta.row_group_count() {
            for col in 0..dir_meta.col_count() {
                assert_eq!(dir_meta.get(rg, col), dir_stream.get(rg, col));
            }
        }

        // Verify FilePageIndex loads real OffsetIndexes cleanly and produces multi-page chunks.
        let page_index =
            FilePageIndex::from_thrift_footer(footer_bytes, 2, 2, alloc.clone()).unwrap();
        let (chunk_start, chunk_len) = meta.row_groups[0].columns()[1].byte_range();
        let oi = page_index
            .get_or_load_offset_index_from_file(0, 1, &file, chunk_start, chunk_len, 2_000)
            .unwrap();
        assert!(
            oi.pages.len() >= 2,
            "expected multiple pages, got {}",
            oi.pages.len()
        );

        // Truncated footer fails silently without panicking.
        assert!(FooterIndexDirectory::parse_thrift_footer(
            &footer_bytes[..footer_bytes.len() / 2],
            2,
            2,
            alloc.clone(),
        )
        .is_none());
        // Mismatched RG/column count fails silently.
        assert!(
            FooterIndexDirectory::parse_thrift_footer(footer_bytes, 3, 2, alloc.clone()).is_none()
        );
        assert!(FooterIndexDirectory::parse_thrift_footer(footer_bytes, 2, 3, alloc).is_none());
    }

    #[test]
    fn oom_in_page_index_falls_back_cleanly_with_zero_leaks() {
        let raw = serialize_offset_index(vec![
            PageLocation::new(100, 100, 0),
            PageLocation::new(200, 100, 50),
            PageLocation::new(300, 100, 100),
            PageLocation::new(400, 100, 150),
        ]);

        // Set allocator limit too small for 4 ValidatedPageLocations (4 * 32 = 128 bytes).
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(32);
        let alloc = tas.allocator();
        assert!(parse_and_validate_offset_index(&raw, 100, 400, 200, &alloc).is_none());
        // Allocator error must have been cleared so the query itself does not fail.
        assert!(take_last_alloc_error().is_none());
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    #[allow(clippy::single_range_in_vec_init)]
    fn prune_pages_handles_all_null_nan_neg_zero_sentinels_utf8_and_null_matching() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let make_oi = |counts: &[usize]| -> Arc<ValidatedOffsetIndex> {
            let mut locs = Vec::new();
            let mut off = 100i64;
            let mut row = 0i64;
            let mut total = 0usize;
            for &c in counts {
                locs.push(PageLocation::new(off, 100, row));
                off += 100;
                row += c as i64;
                total += c;
            }
            let raw = serialize_offset_index(locs);
            Arc::new(
                parse_and_validate_offset_index(
                    &raw,
                    100,
                    (counts.len() * 100) as u64,
                    total,
                    &alloc,
                )
                .unwrap(),
            )
        };

        // 1. All-null page + non-null pages on INT64, including i64::MIN sentinel & NULL_MATCHING_OP_FLAG.
        let oi = make_oi(&[100, 100, 100]);
        let ci = ColumnIndex::new(
            vec![true, false, false],
            vec![
                vec![],
                (i64::MIN + 1).to_le_bytes().to_vec(),
                1000i64.to_le_bytes().to_vec(),
            ],
            vec![
                vec![],
                500i64.to_le_bytes().to_vec(),
                2000i64.to_le_bytes().to_vec(),
            ],
            BoundaryOrder::UNORDERED,
            Some(vec![100, 0, 5]),
        );

        // EQ 1500 -> skips page 0 (all-null) and page 1 ([MIN+1, 500]), keeps page 2 ([200, 300)).
        let v1500 = 1500i64;
        let f_eq = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &v1500 as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let end = unsafe { (&v1500 as *const i64).add(1) } as u64;
        let res = prune_row_group_pages(300, &[f_eq], end, |_| {
            Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Int64,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi.clone(),
                column_index: ci.clone(),
            })
        })
        .unwrap();
        assert_eq!(res, RowRangeResult::Ranges(vec![200..300]));

        // EQ NULL (i64::MIN) -> keeps page 0 (all-null) and page 2 (5 nulls), skips page 1 (0 nulls).
        let v_null = i64::MIN;
        let f_eq_null = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &v_null as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let end_null = unsafe { (&v_null as *const i64).add(1) } as u64;
        let res = prune_row_group_pages(300, &[f_eq_null], end_null, |_| {
            Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Int64,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi.clone(),
                column_index: ci.clone(),
            })
        })
        .unwrap();
        assert_eq!(res, RowRangeResult::Ranges(vec![0..100, 200..300]));

        // IS NOT NULL -> skips page 0 (all-null), keeps pages 1 & 2 coalesced as [100, 300).
        let f_not_null = make_filter(0, 0, FILTER_OP_IS_NOT_NULL, 0, ColumnTypeTag::Long as i32);
        let res = prune_row_group_pages(300, &[f_not_null], 0, |_| {
            Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Int64,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi.clone(),
                column_index: ci.clone(),
            })
        })
        .unwrap();
        assert_eq!(res, RowRangeResult::Ranges(vec![100..300]));

        // IS NULL -> keeps page 0 (all-null) and page 2 (5 nulls), skips page 1 (0 nulls).
        let f_is_null = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Long as i32);
        let res = prune_row_group_pages(300, &[f_is_null], 0, |_| {
            Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Int64,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi.clone(),
                column_index: ci.clone(),
            })
        })
        .unwrap();
        assert_eq!(res, RowRangeResult::Ranges(vec![0..100, 200..300]));

        // NULL_MATCHING_OP_FLAG (e.g. NOT (x < 600) or != 1500):
        // GT 600 with NULL_MATCHING_OP_FLAG:
        //   page 0: all-null -> KEPT (null matches!)
        //   page 1: [MIN+1, 500], null_count=0 -> SKIPPED (no nulls AND max 500 <= 600)
        //   page 2: [1000, 2000], null_count=5 -> KEPT (has nulls AND values > 600)
        let v600 = 600i64;
        let f_gt_null = make_filter(
            0,
            1,
            FILTER_OP_GT | FILTER_OP_NULL_MATCHING_FLAG,
            &v600 as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let end600 = unsafe { (&v600 as *const i64).add(1) } as u64;
        let res = prune_row_group_pages(300, &[f_gt_null], end600, |_| {
            Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Int64,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi.clone(),
                column_index: ci.clone(),
            })
        })
        .unwrap();
        assert_eq!(res, RowRangeResult::Ranges(vec![0..100, 200..300]));

        // 2. IEEE-754 NaN and -0.0 on DOUBLE.
        let oi_dbl = make_oi(&[50, 50, 50]);
        let ci_dbl = ColumnIndex::new(
            vec![false, false, false],
            vec![
                (-0.0f64).to_le_bytes().to_vec(),
                f64::NAN.to_le_bytes().to_vec(),
                10.0f64.to_le_bytes().to_vec(),
            ],
            vec![
                0.0f64.to_le_bytes().to_vec(),
                5.0f64.to_le_bytes().to_vec(),
                20.0f64.to_le_bytes().to_vec(),
            ],
            BoundaryOrder::UNORDERED,
            Some(vec![0, 0, 0]),
        );
        // EQ +0.0 -> matches page 0 ([-0.0, 0.0]), keeps page 1 (NaN bound declines pruning), skips page 2 ([10, 20]).
        let v0 = 0.0f64;
        let f_dbl = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &v0 as *const f64 as u64,
            ColumnTypeTag::Double as i32,
        );
        let end0 = unsafe { (&v0 as *const f64).add(1) } as u64;
        let res = prune_row_group_pages(150, &[f_dbl], end0, |_| {
            Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Double,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi_dbl.clone(),
                column_index: ci_dbl.clone(),
            })
        })
        .unwrap();
        assert_eq!(res, RowRangeResult::Ranges(vec![0..100]));

        // 3. Multi-byte & 4-byte UTF-8 strings (unsigned byte order).
        let oi_str = make_oi(&[100, 100, 100]);
        let ci_str = ColumnIndex::new(
            vec![false, false, false],
            vec![
                "alpha".as_bytes().to_vec(),
                "café".as_bytes().to_vec(),
                "🚀a".as_bytes().to_vec(),
            ],
            vec![
                "beta".as_bytes().to_vec(),
                "delta".as_bytes().to_vec(),
                "🚀z".as_bytes().to_vec(),
            ],
            BoundaryOrder::UNORDERED,
            Some(vec![0, 0, 0]),
        );
        let needle = "🚀m".as_bytes();
        let mut payload = Vec::new();
        payload.extend_from_slice(&(needle.len() as i32).to_le_bytes());
        payload.extend_from_slice(needle);
        let f_utf8 = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            payload.as_ptr() as u64,
            ColumnTypeTag::Varchar as i32,
        );
        let end_utf8 = payload.as_ptr_range().end as u64;
        let res = prune_row_group_pages(300, &[f_utf8], end_utf8, |_| {
            Some(ColumnPagePruneContext {
                physical_type: PhysicalType::ByteArray,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi_str.clone(),
                column_index: ci_str.clone(),
            })
        })
        .unwrap();
        assert_eq!(res, RowRangeResult::Ranges(vec![200..300]));

        // 4. Multi-column conjunctive intersection (col 0 keeps [0..200), col 1 keeps [100..300) -> [100..200);
        //    disjoint filters -> Empty).
        let oi0 = make_oi(&[100, 100, 100]);
        let oi1 = make_oi(&[150, 150]);
        let ci0 = ColumnIndex::new(
            vec![false, false, false],
            vec![
                0i32.to_le_bytes().to_vec(),
                100i32.to_le_bytes().to_vec(),
                200i32.to_le_bytes().to_vec(),
            ],
            vec![
                99i32.to_le_bytes().to_vec(),
                199i32.to_le_bytes().to_vec(),
                299i32.to_le_bytes().to_vec(),
            ],
            BoundaryOrder::UNORDERED,
            Some(vec![0, 0, 0]),
        );
        let ci1 = ColumnIndex::new(
            vec![false, false],
            vec![0i32.to_le_bytes().to_vec(), 500i32.to_le_bytes().to_vec()],
            vec![499i32.to_le_bytes().to_vec(), 999i32.to_le_bytes().to_vec()],
            BoundaryOrder::UNORDERED,
            Some(vec![0, 0]),
        );
        let b0 = 150i32; // col 0 < 150 -> keeps pages 0,1 = [0..200)
        let b1 = 600i32; // col 1 >= 600 -> keeps page 1 = [150..300)
        let vals_buf = [b0, b1];
        let f0 = make_filter(
            0,
            1,
            FILTER_OP_LT,
            vals_buf.as_ptr() as u64,
            ColumnTypeTag::Int as i32,
        );
        let f1 = make_filter(
            1,
            1,
            FILTER_OP_GE,
            unsafe { vals_buf.as_ptr().add(1) } as u64,
            ColumnTypeTag::Int as i32,
        );
        let buf_end = vals_buf.as_ptr_range().end as u64;
        let res = prune_row_group_pages(300, &[f0, f1], buf_end, |col| match col {
            0 => Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Int32,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi0.clone(),
                column_index: ci0.clone(),
            }),
            1 => Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Int32,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi1.clone(),
                column_index: ci1.clone(),
            }),
            _ => None,
        })
        .unwrap();
        assert_eq!(res, RowRangeResult::Ranges(vec![150..200]));

        // Disjoint: col 0 < 50 -> [0..100), col 1 >= 600 -> [150..300) => Empty!
        let b0_disjoint = 50i32;
        let vals_disjoint = [b0_disjoint, b1];
        let f0_d = make_filter(
            0,
            1,
            FILTER_OP_LT,
            vals_disjoint.as_ptr() as u64,
            ColumnTypeTag::Int as i32,
        );
        let f1_d = make_filter(
            1,
            1,
            FILTER_OP_GE,
            unsafe { vals_disjoint.as_ptr().add(1) } as u64,
            ColumnTypeTag::Int as i32,
        );
        let res_empty = prune_row_group_pages(
            300,
            &[f0_d, f1_d],
            vals_disjoint.as_ptr_range().end as u64,
            |col| match col {
                0 => Some(ColumnPagePruneContext {
                    physical_type: PhysicalType::Int32,
                    is_written_by_questdb: true,
                    is_unsigned_parquet_int: false,
                    is_flat: true,
                    offset_index: oi0.clone(),
                    column_index: ci0.clone(),
                }),
                1 => Some(ColumnPagePruneContext {
                    physical_type: PhysicalType::Int32,
                    is_written_by_questdb: true,
                    is_unsigned_parquet_int: false,
                    is_flat: true,
                    offset_index: oi1.clone(),
                    column_index: ci1.clone(),
                }),
                _ => None,
            },
        )
        .unwrap();
        assert_eq!(res_empty, RowRangeResult::Empty);
    }

    #[test]
    fn compute_rg_page_slices_snaps_and_deduplicates_cuts() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        // 10 pages of 1_000 rows each = 10_000 rows.
        let mut locs = Vec::new();
        for p in 0..10 {
            locs.push(PageLocation::new(100 + p * 200, 200, p * 1_000));
        }
        let raw = serialize_offset_index(locs);
        let oi = parse_and_validate_offset_index(&raw, 100, 2_000, 10_000, &alloc).unwrap();

        let mut slices = Vec::new();
        // Target 4 slices, min_slice_rows = 2_000 -> ideal cuts at 2500, 5000, 7500 -> snap to 2000, 5000, 7000.
        compute_rg_page_slices(0, 10_000, 4, 2_000, &oi, &mut slices);
        assert_eq!(
            slices,
            vec![0..2_000, 2_000..5_000, 5_000..7_000, 7_000..10_000]
        );
        // Every internal cut must be an exact page first_row_index!
        for w in slices.windows(2) {
            assert_eq!(w[0].end, w[1].start);
            assert!(oi.pages.iter().any(|p| p.first_row_index == w[0].end));
        }

        // Single page spanning [0..10_000) -> no split.
        let single_raw = serialize_offset_index(vec![PageLocation::new(100, 2_000, 0)]);
        let single_oi =
            parse_and_validate_offset_index(&single_raw, 100, 2_000, 10_000, &alloc).unwrap();
        compute_rg_page_slices(0, 10_000, 4, 2_000, &single_oi, &mut slices);
        assert_eq!(slices, vec![0..10_000]);

        // Huge target_slices with only 2 pages -> deduplicates to exactly 2 slices.
        let two_raw = serialize_offset_index(vec![
            PageLocation::new(100, 1_000, 0),
            PageLocation::new(1_100, 1_000, 5_000),
        ]);
        let two_oi = parse_and_validate_offset_index(&two_raw, 100, 2_000, 10_000, &alloc).unwrap();
        compute_rg_page_slices(0, 10_000, 8, 1_000, &two_oi, &mut slices);
        assert_eq!(slices, vec![0..5_000, 5_000..10_000]);
    }

    #[test]
    fn all_null_page_does_not_skip_range_filters_with_null_bounds() {
        // Finding #1: in QuestDB SQL, DOUBLE/FLOAT <= / >= with NULL (NaN) evaluates TRUE;
        // an all-null page/RG must never be skipped when any range filter bound is SQL NULL.
        let nan_f64 = f64::NAN;
        let nan_f32 = f32::NAN;
        let null_i32 = i32::MIN;
        let null_i64 = i64::MIN;
        let finite_f64 = 10.0f64;
        let between_with_nan = [1.0f64, f64::NAN];

        let all_null_f64 = StatsInput {
            physical_type: &PhysicalType::Double,
            qdb_column_type: ColumnTypeTag::Double as i32,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            null_count: Some(100),
            num_values: Some(100),
            is_all_null_page: true,
            min_bytes: None,
            max_bytes: None,
            bloom_bitset: &[],
        };
        for op in [FILTER_OP_LT, FILTER_OP_LE, FILTER_OP_GT, FILTER_OP_GE] {
            let f_nan = make_filter(
                0,
                1,
                op,
                &nan_f64 as *const f64 as u64,
                ColumnTypeTag::Double as i32,
            );
            assert!(
                !can_skip_by_stats(&f_nan, (&nan_f64 as *const f64 as u64) + 8, &all_null_f64,)
                    .unwrap(),
                "all-null DOUBLE page must NOT skip for op {op} with NaN bound"
            );
            let f_finite = make_filter(
                0,
                1,
                op,
                &finite_f64 as *const f64 as u64,
                ColumnTypeTag::Double as i32,
            );
            assert!(
                can_skip_by_stats(
                    &f_finite,
                    (&finite_f64 as *const f64 as u64) + 8,
                    &all_null_f64,
                )
                .unwrap(),
                "all-null DOUBLE page SHOULD skip for op {op} with finite bound"
            );
        }
        let f_between_nan = make_filter(
            0,
            2,
            FILTER_OP_BETWEEN,
            between_with_nan.as_ptr() as u64,
            ColumnTypeTag::Double as i32,
        );
        assert!(!can_skip_by_stats(
            &f_between_nan,
            between_with_nan.as_ptr_range().end as u64,
            &all_null_f64,
        )
        .unwrap());

        let all_null_f32 = StatsInput {
            physical_type: &PhysicalType::Float,
            qdb_column_type: ColumnTypeTag::Float as i32,
            ..all_null_f64
        };
        let f_f32 = make_filter(
            0,
            1,
            FILTER_OP_LE,
            &nan_f32 as *const f32 as u64,
            ColumnTypeTag::Float as i32,
        );
        assert!(
            !can_skip_by_stats(&f_f32, (&nan_f32 as *const f32 as u64) + 4, &all_null_f32).unwrap()
        );

        let all_null_i32 = StatsInput {
            physical_type: &PhysicalType::Int32,
            qdb_column_type: ColumnTypeTag::Int as i32,
            ..all_null_f64
        };
        let f_i32 = make_filter(
            0,
            1,
            FILTER_OP_LE,
            &null_i32 as *const i32 as u64,
            ColumnTypeTag::Int as i32,
        );
        assert!(
            !can_skip_by_stats(&f_i32, (&null_i32 as *const i32 as u64) + 4, &all_null_i32)
                .unwrap()
        );

        let all_null_i64 = StatsInput {
            physical_type: &PhysicalType::Int64,
            qdb_column_type: ColumnTypeTag::Long as i32,
            ..all_null_f64
        };
        let f_i64 = make_filter(
            0,
            1,
            FILTER_OP_GE,
            &null_i64 as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        assert!(
            !can_skip_by_stats(&f_i64, (&null_i64 as *const i64 as u64) + 8, &all_null_i64)
                .unwrap()
        );
    }

    #[test]
    fn array_column_is_not_null_never_skips_when_leaf_null_count_equals_num_values() {
        // Finding #10: nested ARRAY leaf null_count == num_values can still represent non-null
        // empty arrays [[]] or [[NULL]]; FILTER_OP_IS_NOT_NULL must NOT skip.
        let array_stats = StatsInput {
            physical_type: &PhysicalType::Double,
            qdb_column_type: ColumnTypeTag::Array as i32,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            null_count: Some(100),
            num_values: Some(100),
            is_all_null_page: false,
            min_bytes: None,
            max_bytes: None,
            bloom_bitset: &[],
        };
        let f_is_not_null =
            make_filter(0, 0, FILTER_OP_IS_NOT_NULL, 0, ColumnTypeTag::Array as i32);
        assert!(!can_skip_by_stats(&f_is_not_null, 0, &array_stats).unwrap());
    }

    #[test]
    fn column_index_without_null_counts_does_not_prune_null_matching_predicates() {
        // Test Gap #3: when ColumnIndex omits null_counts (None), IS NULL and NULL_MATCHING
        // predicates (!=, NOT IN, NOT BETWEEN) must not prune pages with non-null bounds.
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let oi = Arc::new(
            parse_and_validate_offset_index(
                &serialize_offset_index(vec![
                    PageLocation::new(0, 100, 0),
                    PageLocation::new(100, 100, 50),
                ]),
                0,
                200,
                100,
                &alloc,
            )
            .unwrap(),
        );
        let ci = parse_and_validate_column_index(
            &serialize_column_index(&ColumnIndex::new(
                vec![false, false],
                vec![10i32.to_le_bytes().to_vec(), 100i32.to_le_bytes().to_vec()],
                vec![20i32.to_le_bytes().to_vec(), 200i32.to_le_bytes().to_vec()],
                BoundaryOrder::ASCENDING,
                None, // null_counts absent!
            )),
            2,
        )
        .unwrap();
        let ctx_fn = |col: usize| {
            (col == 0).then(|| ColumnPagePruneContext {
                physical_type: PhysicalType::Int32,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: oi.clone(),
                column_index: ci.clone(),
            })
        };

        // IS NULL must NOT prune when null_counts is None.
        let f_is_null = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Int as i32);
        assert_eq!(
            prune_row_group_pages(100, &[f_is_null], 0, ctx_fn).unwrap(),
            RowRangeResult::All
        );

        // NULL_MATCHING range (e.g. NOT (x BETWEEN 5 AND 30) -> x < 5 OR x IS NULL) must NOT prune.
        let bound = 5i32;
        let f_null_match = make_filter(
            0,
            1,
            FILTER_OP_LT | FILTER_OP_NULL_MATCHING_FLAG,
            &bound as *const i32 as u64,
            ColumnTypeTag::Int as i32,
        );
        assert_eq!(
            prune_row_group_pages(
                100,
                &[f_null_match],
                (&bound as *const i32 as u64) + 4,
                ctx_fn,
            )
            .unwrap(),
            RowRangeResult::All
        );
    }

    #[test]
    fn compact_slice_reader_rejects_malformed_nonzero_stop_byte() {
        // Finding #14: stop byte in Thrift Compact protocol must be exactly 0x00, not 0x10/0xF0.
        for bad in [0x10u8, 0x20u8, 0xF0u8] {
            let data = [bad];
            let mut r = CompactSliceReader::new(&data);
            let mut last_id = 0i16;
            assert!(
                r.read_field_header(&mut last_id).is_none(),
                "non-zero stop byte 0x{bad:02x} must be rejected"
            );
        }
        let ok = [0x00u8];
        let mut r = CompactSliceReader::new(&ok);
        let mut last_id = 0i16;
        assert_eq!(r.read_field_header(&mut last_id), Some((0, COMPACT_STOP)));
    }

    #[test]
    fn file_page_index_acvec_oom_falls_back_with_zero_leaks() {
        // Finding #11: FilePageIndex row_groups and RgIndexSlot.columns use AcVec tracked in
        // QdbAllocator; OOM returns None, clears last alloc error, and leaks 0 bytes.
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let thrift_meta = parquet_format_safe::FileMetaData {
            version: 1,
            schema: vec![],
            num_rows: 100,
            row_groups: vec![
                parquet_format_safe::RowGroup {
                    columns: vec![parquet_format_safe::ColumnChunk {
                        file_path: None,
                        file_offset: 0,
                        meta_data: None,
                        offset_index_offset: Some(10),
                        offset_index_length: Some(20),
                        column_index_offset: Some(30),
                        column_index_length: Some(40),
                        crypto_metadata: None,
                        encrypted_column_metadata: None,
                    }],
                    total_byte_size: 100,
                    num_rows: 100,
                    sorting_columns: None,
                    file_offset: None,
                    total_compressed_size: None,
                    ordinal: None,
                };
                64
            ],
            key_value_metadata: None,
            created_by: None,
            column_orders: None,
            encryption_algorithm: None,
            footer_signing_key_metadata: None,
        };
        let mut footer_bytes = Vec::new();
        {
            let mut prot = TCompactOutputProtocol::new(&mut footer_bytes);
            thrift_meta.write_to_out_protocol(&mut prot).unwrap();
        }
        // Limit RSS below the space needed for 64 row-group slots + directory.
        tas.set_mem_rss_limit(128);
        let res = FilePageIndex::from_thrift_footer(&footer_bytes, 64, 1, alloc.clone());
        assert!(res.is_none());
        assert!(
            crate::allocator::take_last_alloc_error().is_none(),
            "OOM fallback must clear thread-local alloc error"
        );
        tas.set_mem_rss_limit(usize::MAX);
        assert_eq!(tas.tagged_used(), 0);
    }

    #[test]
    #[cfg(feature = "batch-engine")]
    fn rf_page_index_prunes_range_nulls_exact_gap_and_constant_pages() {
        use crate::kernel::held::{shared, Held};
        use crate::kernel::runtime_filter::{RuntimeFilterKeySpec, RuntimeFilterSpec};

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let make_rf = |vals: &[i64], is_null_equal: bool| {
            let spec = RuntimeFilterSpec::new(
                &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal }],
                &alloc,
            )
            .unwrap();
            let rf = RuntimeFilter::new(spec, &alloc);
            rf.build_from_i64_values(vals).unwrap();
            Held::new_for_test(shared(rf, &alloc).unwrap(), alloc.clone())
        };

        // Build > 64 keys so ExactValues overflows and Bloom/ExactBitset handles constant-page miss:
        // keys = {100, 102, 104, ..., 300} (even numbers only, 101 keys).
        let even_keys: Vec<i64> = (50..=150).map(|x| x * 2).collect();
        let rf_even = make_rf(&even_keys, true);

        // 5 pages of 100 rows each:
        // p0: [0, 50]       -> range disjoint (skipped)
        // p1: all-null page -> skipped because rf_even has no NULLs
        // p2: [151, 151]    -> constant page inside [100, 300] but ODD -> skipped by ExactBitset/Bloom!
        // p3: [150, 150]    -> constant page inside [100, 300] and EVEN -> kept!
        // p4: [400, 500]    -> range disjoint (skipped)
        let mut pages = AcVec::new_in(alloc.clone());
        for p in 0..5 {
            pages
                .push(ValidatedPageLocation {
                    rel_offset: p * 64,
                    compressed_size: 64,
                    first_row_index: p * 100,
                    row_count: 100,
                })
                .unwrap();
        }
        let offset_index =
            Arc::new(ValidatedOffsetIndex { dict_range: None, rg_row_count: 500, pages });
        let ci = ColumnIndex {
            null_pages: vec![false, true, false, false, false],
            min_values: vec![
                0i64.to_le_bytes().to_vec(),
                vec![],
                151i64.to_le_bytes().to_vec(),
                150i64.to_le_bytes().to_vec(),
                400i64.to_le_bytes().to_vec(),
            ],
            max_values: vec![
                50i64.to_le_bytes().to_vec(),
                vec![],
                151i64.to_le_bytes().to_vec(),
                150i64.to_le_bytes().to_vec(),
                500i64.to_le_bytes().to_vec(),
            ],
            boundary_order: parquet_format_safe::BoundaryOrder::UNORDERED,
            null_counts: Some(vec![0, 100, 0, 0, 0]),
        };
        let rf_desc = RfPageFilterDesc {
            parquet_col_idx: 0,
            qdb_col_type: SqlType::LONG.code(),
            rf: &rf_even as *const Shared<RuntimeFilter>,
        };
        let mut stats = [0i64; 2];
        let res = prune_row_group_pages_with_rf(500, &[], 0, &[rf_desc], &mut stats, |_| {
            Some(ColumnPagePruneContext {
                physical_type: PhysicalType::Int64,
                is_written_by_questdb: true,
                is_unsigned_parquet_int: false,
                is_flat: true,
                offset_index: Arc::clone(&offset_index),
                column_index: ci.clone(),
            })
        })
        .unwrap();
        #[allow(clippy::single_range_in_vec_init)]
        let expected_single = RowRangeResult::Ranges(vec![300..400]);
        assert_eq!(res, expected_single);
        assert_eq!(
            stats,
            [4, 5],
            "4 of 5 pages must be pruned (2 range, 1 null, 1 const miss)"
        );

        // When build includes NULL (and is_null_equal = true), all-null page p1 MUST survive!
        let rf_with_null = make_rf(&[150, i64::MIN], true);
        let rf_desc_null = RfPageFilterDesc {
            parquet_col_idx: 0,
            qdb_col_type: SqlType::LONG.code(),
            rf: &rf_with_null as *const Shared<RuntimeFilter>,
        };
        let mut stats_null = [0i64; 2];
        let res_null =
            prune_row_group_pages_with_rf(500, &[], 0, &[rf_desc_null], &mut stats_null, |_| {
                Some(ColumnPagePruneContext {
                    physical_type: PhysicalType::Int64,
                    is_written_by_questdb: true,
                    is_unsigned_parquet_int: false,
                    is_flat: true,
                    offset_index: Arc::clone(&offset_index),
                    column_index: ci.clone(),
                })
            })
            .unwrap();
        assert_eq!(res_null, RowRangeResult::Ranges(vec![100..200, 300..400]));
        assert_eq!(stats_null, [3, 5]);

        // Exact-set gap pruning: build = {10, 450}, page p2=[151,151] and p3=[150,150] fall in the gap!
        let rf_gap = make_rf(&[10, 450], true);
        let rf_desc_gap = RfPageFilterDesc {
            parquet_col_idx: 0,
            qdb_col_type: SqlType::LONG.code(),
            rf: &rf_gap as *const Shared<RuntimeFilter>,
        };
        let mut stats_gap = [0i64; 2];
        let res_gap =
            prune_row_group_pages_with_rf(500, &[], 0, &[rf_desc_gap], &mut stats_gap, |_| {
                Some(ColumnPagePruneContext {
                    physical_type: PhysicalType::Int64,
                    is_written_by_questdb: true,
                    is_unsigned_parquet_int: false,
                    is_flat: true,
                    offset_index: Arc::clone(&offset_index),
                    column_index: ci.clone(),
                })
            })
            .unwrap();
        assert_eq!(res_gap, RowRangeResult::Ranges(vec![0..100, 400..500]));
        assert_eq!(stats_gap, [3, 5]);

        // Empty RF returns Empty immediately.
        let rf_empty_spec = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: true }],
            &alloc,
        )
        .unwrap();
        let rf_empty = Held::new_for_test(
            shared(RuntimeFilter::new(rf_empty_spec, &alloc), &alloc).unwrap(),
            alloc.clone(),
        );
        rf_empty.value.set_empty().unwrap();
        let rf_desc_empty = RfPageFilterDesc {
            parquet_col_idx: 0,
            qdb_col_type: SqlType::LONG.code(),
            rf: &rf_empty as *const Shared<RuntimeFilter>,
        };
        let res_empty =
            prune_row_group_pages_with_rf(500, &[], 0, &[rf_desc_empty], &mut stats_gap, |_| None)
                .unwrap();
        assert_eq!(res_empty, RowRangeResult::Empty);
    }

    #[test]
    #[cfg(feature = "batch-engine")]
    fn rf_page_index_rejects_incompatible_types_and_external_narrowing_overflow() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::types::SqlType;
        use crate::kernel::row_store::{Field, RowRun};
        use crate::kernel::runtime_filter::{
            RuntimeFilter, RuntimeFilterKeySpec, RuntimeFilterSpec,
        };

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let make_typed_rf = |ty: SqlType, vals: &[i64]| -> RuntimeFilter {
            let spec =
                RuntimeFilterSpec::new(&[RuntimeFilterKeySpec { ty, is_null_equal: true }], &alloc)
                    .unwrap();
            let rf = RuntimeFilter::new(spec, &alloc);
            rf.begin_join_build(vals.len(), None);
            let width = ty.fixed_width().unwrap();
            let mut raw = vec![0u8; vals.len() * width];
            for (i, &v) in vals.iter().enumerate() {
                let dst = &mut raw[i * width..(i + 1) * width];
                match width {
                    1 => dst[0] = v as u8,
                    2 => dst.copy_from_slice(&(v as i16).to_le_bytes()),
                    4 => dst.copy_from_slice(&(v as i32).to_le_bytes()),
                    8 => dst.copy_from_slice(&v.to_le_bytes()),
                    _ => unreachable!(),
                }
            }
            let run = RowRun { start: raw.as_ptr(), rows: vals.len() };
            let field = Field { offset: 0, width, ty };
            unsafe {
                rf.ingest_join_run(run, width, &[field], &[None]).unwrap();
            }
            rf.finish_join_build();
            rf
        };

        // 1. GEOHASH bit-precision mismatch (5b vs 6b): must NEVER prune even disjoint page stats.
        let geo5b = SqlType::geohash(5);
        let geo6b = SqlType::geohash(6);
        let rf_geo5 = make_typed_rf(geo5b, &[1]);
        let stats_geo6 = StatsInput {
            qdb_column_type: geo6b.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&10i32.to_le_bytes()),
            max_bytes: Some(&20i32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(100),
            bloom_bitset: &[],
        };
        assert!(!can_skip_page_by_rf(&rf_geo5, &stats_geo6));

        // 2. Cross-type INT RF vs VARCHAR probe column: must NEVER prune.
        let rf_int = make_typed_rf(SqlType::INT, &[10]);
        let stats_vc = StatsInput {
            qdb_column_type: SqlType::VARCHAR.code(),
            physical_type: &PhysicalType::ByteArray,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(b"zzz"),
            max_bytes: Some(b"zzz"),
            null_count: Some(0),
            num_values: Some(100),
            bloom_bitset: &[],
        };
        assert!(!can_skip_page_by_rf(&rf_int, &stats_vc));

        // 3. External Parquet CHAR with max > u16::MAX (would truncate mod 65536 to match 'A'): must NOT prune!
        let rf_char = make_typed_rf(SqlType::CHAR, &[65]);
        let ext_char_overflow = StatsInput {
            qdb_column_type: SqlType::CHAR.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: false,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&(65_536 + 65i32).to_le_bytes()),
            max_bytes: Some(&(65_536 + 65i32).to_le_bytes()),
            null_count: Some(0),
            num_values: Some(100),
            bloom_bitset: &[],
        };
        assert!(!can_skip_page_by_rf(&rf_char, &ext_char_overflow));

        // 4. External Parquet BYTE outside i8::MIN..=i8::MAX (256 + 5 truncates to 5): must NOT prune!
        let rf_byte = make_typed_rf(SqlType::BYTE, &[5]);
        let ext_byte_overflow = StatsInput {
            qdb_column_type: SqlType::BYTE.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: false,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&261i32.to_le_bytes()),
            max_bytes: Some(&261i32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(100),
            bloom_bitset: &[],
        };
        assert!(!can_skip_page_by_rf(&rf_byte, &ext_byte_overflow));
        let ext_byte_in_range = StatsInput {
            min_bytes: Some(&20i32.to_le_bytes()),
            max_bytes: Some(&30i32.to_le_bytes()),
            ..ext_byte_overflow
        };
        assert!(can_skip_page_by_rf(&rf_byte, &ext_byte_in_range));

        // 5. External Parquet SHORT outside i16::MIN..=i16::MAX (65536 + 5 truncates to 5): must NOT prune!
        let rf_short = make_typed_rf(SqlType::SHORT, &[5]);
        let ext_short_overflow = StatsInput {
            qdb_column_type: SqlType::SHORT.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: false,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&65_541i32.to_le_bytes()),
            max_bytes: Some(&65_541i32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(100),
            bloom_bitset: &[],
        };
        assert!(!can_skip_page_by_rf(&rf_short, &ext_short_overflow));
        let ext_short_in_range = StatsInput {
            min_bytes: Some(&200i32.to_le_bytes()),
            max_bytes: Some(&300i32.to_le_bytes()),
            ..ext_short_overflow
        };
        assert!(can_skip_page_by_rf(&rf_short, &ext_short_in_range));
    }

    #[test]
    #[cfg(feature = "batch-engine")]
    fn rf_stats_bloom_and_extended_types_pruning() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::types::SqlType;
        use crate::kernel::row_store::{Field, RowRun};
        use crate::kernel::runtime_filter::{
            RuntimeFilter, RuntimeFilterKeySpec, RuntimeFilterSpec,
        };
        use crate::kernel::simd::KeyRange;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let make_raw_rf = |ty: SqlType, raw: &[u8], rows: usize| -> RuntimeFilter {
            let spec = RuntimeFilterSpec::new(
                &[RuntimeFilterKeySpec { ty, is_null_equal: false }],
                &alloc,
            )
            .unwrap();
            let rf = RuntimeFilter::new(spec, &alloc);
            rf.begin_join_build(rows, None);
            let width = ty.fixed_width().unwrap();
            let run = RowRun { start: raw.as_ptr(), rows };
            let field = Field { offset: 0, width, ty };
            unsafe {
                rf.ingest_join_run(run, width, &[field], &[None]).unwrap();
            }
            rf.finish_join_build();
            rf
        };

        // 1. Parquet Bloom filter probing with RF exact values (keys inside [rg_min, rg_max]!).
        let mut bloom = vec![0u8; 256];
        for v in [10i64, 50, 90] {
            parquet2::bloom_filter::insert(&mut bloom, parquet2::bloom_filter::hash_native(v));
        }
        let rf_miss_vals = [25i64, 75];
        let rf_miss = make_raw_rf(
            SqlType::LONG,
            unsafe { std::slice::from_raw_parts(rf_miss_vals.as_ptr() as *const u8, 16) },
            2,
        );
        let stats_with_bloom = StatsInput {
            qdb_column_type: SqlType::LONG.code(),
            physical_type: &PhysicalType::Int64,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&10i64.to_le_bytes()),
            max_bytes: Some(&90i64.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(100),
            bloom_bitset: &bloom,
        };
        assert!(
            can_skip_stats_by_rf(&rf_miss, &stats_with_bloom),
            "bloom must prune RG when all RF exact keys are absent despite overlapping min/max"
        );
        // If bloom contains one of the RF keys, must NOT skip.
        let rf_hit_vals = [25i64, 50];
        let rf_hit = make_raw_rf(
            SqlType::LONG,
            unsafe { std::slice::from_raw_parts(rf_hit_vals.as_ptr() as *const u8, 16) },
            2,
        );
        assert!(!can_skip_stats_by_rf(&rf_hit, &stats_with_bloom));

        // 2. Singleton MinMaxOnly RF (no exact_values, min == max = 42) probes Parquet Bloom!
        let rf_single_spec = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: false }],
            &alloc,
        )
        .unwrap();
        let rf_single = RuntimeFilter::new(rf_single_spec, &alloc);
        rf_single.set_build_hints(1, crate::kernel::runtime_filter::BUILD_HINT_HAS_PRUNING);
        let _ = rf_single.begin_join_build(
            100,
            Some(KeyRange { min: 42, max: 42, has_sentinel: false }),
        );
        assert!(can_skip_stats_by_rf(&rf_single, &stats_with_bloom));

        // 3. Implicit zero safety: BYTE with nulls + RF containing 0 must NOT prune by bloom!
        let mut bloom_i32 = vec![0u8; 256];
        parquet2::bloom_filter::insert(&mut bloom_i32, parquet2::bloom_filter::hash_native(5i32));
        let rf_zero = make_raw_rf(SqlType::BYTE, &[0u8], 1);
        let stats_byte_nulls = StatsInput {
            qdb_column_type: SqlType::BYTE.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&5i32.to_le_bytes()),
            max_bytes: Some(&5i32.to_le_bytes()),
            null_count: Some(10),
            num_values: Some(100),
            bloom_bitset: &bloom_i32,
        };
        assert!(!can_skip_stats_by_rf(&rf_zero, &stats_byte_nulls));

        // 4. DATE <-> TIMESTAMP_MICRO / TIMESTAMP_NANO cross-unit pruning.
        // Build = TIMESTAMP_MICRO at day 10 (10 * 86_400_000_000 micros).
        let ts_day10 = [10i64 * MILLIS_PER_DAY * 1_000];
        let rf_ts = make_raw_rf(
            SqlType::TIMESTAMP_MICRO,
            unsafe { std::slice::from_raw_parts(ts_day10.as_ptr() as *const u8, 8) },
            1,
        );
        let stats_date_miss = StatsInput {
            qdb_column_type: SqlType::DATE.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&1i32.to_le_bytes()),
            max_bytes: Some(&9i32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(50),
            bloom_bitset: &[],
        };
        assert!(can_skip_stats_by_rf(&rf_ts, &stats_date_miss));
        let stats_date_hit = StatsInput {
            min_bytes: Some(&10i32.to_le_bytes()),
            max_bytes: Some(&20i32.to_le_bytes()),
            ..stats_date_miss
        };
        assert!(!can_skip_stats_by_rf(&rf_ts, &stats_date_hit));

        // Sub-millisecond constant TIMESTAMP_MICRO page vs DATE RF must be skipped.
        let date_day10 = [10i64 * MILLIS_PER_DAY];
        let rf_date = make_raw_rf(
            SqlType::DATE,
            unsafe { std::slice::from_raw_parts(date_day10.as_ptr() as *const u8, 8) },
            1,
        );
        let sub_ms_ts = 10i64 * MILLIS_PER_DAY * 1_000 + 500;
        let stats_ts_subms = StatsInput {
            qdb_column_type: SqlType::TIMESTAMP_MICRO.code(),
            physical_type: &PhysicalType::Int64,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&sub_ms_ts.to_le_bytes()),
            max_bytes: Some(&sub_ms_ts.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(50),
            bloom_bitset: &[],
        };
        assert!(can_skip_stats_by_rf(&rf_date, &stats_ts_subms));

        // 5. BOOLEAN pruning (including all-null column top decoding to false).
        let rf_true = make_raw_rf(SqlType::BOOLEAN, &[1u8], 1);
        let stats_bool_false = StatsInput {
            qdb_column_type: SqlType::BOOLEAN.code(),
            physical_type: &PhysicalType::Boolean,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&[0u8]),
            max_bytes: Some(&[0u8]),
            null_count: Some(0),
            num_values: Some(50),
            bloom_bitset: &[],
        };
        assert!(can_skip_stats_by_rf(&rf_true, &stats_bool_false));
        let stats_bool_all_null = StatsInput {
            is_all_null_page: true,
            min_bytes: None,
            max_bytes: None,
            ..stats_bool_false
        };
        assert!(can_skip_stats_by_rf(&rf_true, &stats_bool_all_null));
        let rf_false = make_raw_rf(SqlType::BOOLEAN, &[0u8], 1);
        assert!(!can_skip_stats_by_rf(&rf_false, &stats_bool_all_null));

        // 6. Float exact-set gap pruning + Double bloom pruning (-0.0 == +0.0).
        let f_vals = [1.0f32, 100.0f32];
        let rf_f32 = make_raw_rf(
            SqlType::FLOAT,
            unsafe { std::slice::from_raw_parts(f_vals.as_ptr() as *const u8, 8) },
            2,
        );
        let stats_f32_gap = StatsInput {
            qdb_column_type: SqlType::FLOAT.code(),
            physical_type: &PhysicalType::Float,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&10.0f32.to_le_bytes()),
            max_bytes: Some(&20.0f32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(50),
            bloom_bitset: &[],
        };
        assert!(can_skip_stats_by_rf(&rf_f32, &stats_f32_gap));

        let mut bloom_f64 = vec![0u8; 256];
        parquet2::bloom_filter::insert(&mut bloom_f64, parquet2::bloom_filter::hash_native(0.0f64));
        let neg_zero = [-0.0f64];
        let rf_neg_zero = make_raw_rf(
            SqlType::DOUBLE,
            unsafe { std::slice::from_raw_parts(neg_zero.as_ptr() as *const u8, 8) },
            1,
        );
        let stats_f64_bloom = StatsInput {
            qdb_column_type: SqlType::DOUBLE.code(),
            physical_type: &PhysicalType::Double,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&(-1.0f64).to_le_bytes()),
            max_bytes: Some(&1.0f64.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(50),
            bloom_bitset: &bloom_f64,
        };
        assert!(!can_skip_stats_by_rf(&rf_neg_zero, &stats_f64_bloom));

        // 7. UUID exact-set gap pruning + big-endian Bloom pruning.
        let mut uuid_raw = [0u8; 32];
        // UUID 1: hi=1, lo=1; UUID 2: hi=100, lo=1 (memory order: [lo, hi] LE).
        uuid_raw[0..8].copy_from_slice(&1u64.to_le_bytes());
        uuid_raw[8..16].copy_from_slice(&1u64.to_le_bytes());
        uuid_raw[16..24].copy_from_slice(&1u64.to_le_bytes());
        uuid_raw[24..32].copy_from_slice(&100u64.to_le_bytes());
        let rf_uuid = make_raw_rf(SqlType::UUID, &uuid_raw, 2);
        let mut uuid_min = [0u8; 16];
        uuid_min[..8].copy_from_slice(&20u64.to_be_bytes());
        let mut uuid_max = [0u8; 16];
        uuid_max[..8].copy_from_slice(&50u64.to_be_bytes());
        let stats_uuid_gap = StatsInput {
            qdb_column_type: SqlType::UUID.code(),
            physical_type: &PhysicalType::FixedLenByteArray(16),
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&uuid_min),
            max_bytes: Some(&uuid_max),
            null_count: Some(0),
            num_values: Some(50),
            bloom_bitset: &[],
        };
        assert!(can_skip_stats_by_rf(&rf_uuid, &stats_uuid_gap));

        // 8. GEOHASH same-precision exact-set pruning.
        let geo5 = SqlType::geohash(5);
        let geo_vals = [1i8, 30i8];
        let rf_geo = make_raw_rf(
            geo5,
            unsafe { std::slice::from_raw_parts(geo_vals.as_ptr() as *const u8, 2) },
            2,
        );
        let stats_geo_gap = StatsInput {
            qdb_column_type: geo5.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&5i32.to_le_bytes()),
            max_bytes: Some(&20i32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(50),
            bloom_bitset: &[],
        };
        assert!(can_skip_stats_by_rf(&rf_geo, &stats_geo_gap));

        // 9. C3: Float/Double Bloom filter containing ONLY -0.0 must NOT be skipped when RF has +0.0.
        let pos_zero_f32 = [0.0f32];
        let rf_pos_zero_f32 = make_raw_rf(
            SqlType::FLOAT,
            unsafe { std::slice::from_raw_parts(pos_zero_f32.as_ptr() as *const u8, 4) },
            1,
        );
        let mut bloom_neg_zero_f32 = vec![0u8; 32];
        parquet2::bloom_filter::insert(
            &mut bloom_neg_zero_f32,
            parquet2::bloom_filter::hash_native(-0.0f32),
        );
        let stats_neg_zero_f32 = StatsInput {
            qdb_column_type: SqlType::FLOAT.code(),
            physical_type: &PhysicalType::Float,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&(-1.0f32).to_le_bytes()),
            max_bytes: Some(&1.0f32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(10),
            bloom_bitset: &bloom_neg_zero_f32,
        };
        assert!(!can_skip_stats_by_rf(&rf_pos_zero_f32, &stats_neg_zero_f32));
        let neg_zero_f32 = [-0.0f32];
        let rf_neg_zero_f32 = make_raw_rf(
            SqlType::FLOAT,
            unsafe { std::slice::from_raw_parts(neg_zero_f32.as_ptr() as *const u8, 4) },
            1,
        );
        assert!(!can_skip_stats_by_rf(&rf_neg_zero_f32, &stats_neg_zero_f32));

        let pos_zero_f64 = [0.0f64];
        let rf_pos_zero_f64 = make_raw_rf(
            SqlType::DOUBLE,
            unsafe { std::slice::from_raw_parts(pos_zero_f64.as_ptr() as *const u8, 8) },
            1,
        );
        let mut bloom_neg_zero_f64 = vec![0u8; 32];
        parquet2::bloom_filter::insert(
            &mut bloom_neg_zero_f64,
            parquet2::bloom_filter::hash_native(-0.0f64),
        );
        let stats_neg_zero_f64 = StatsInput {
            qdb_column_type: SqlType::DOUBLE.code(),
            physical_type: &PhysicalType::Double,
            is_written_by_questdb: true,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&(-1.0f64).to_le_bytes()),
            max_bytes: Some(&1.0f64.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(10),
            bloom_bitset: &bloom_neg_zero_f64,
        };
        assert!(!can_skip_stats_by_rf(&rf_pos_zero_f64, &stats_neg_zero_f64));
        let neg_zero_f64 = [-0.0f64];
        let rf_neg_zero_f64_bloom = make_raw_rf(
            SqlType::DOUBLE,
            unsafe { std::slice::from_raw_parts(neg_zero_f64.as_ptr() as *const u8, 8) },
            1,
        );
        assert!(!can_skip_stats_by_rf(
            &rf_neg_zero_f64_bloom,
            &stats_neg_zero_f64
        ));

        // 10. C4: DECIMAL128 / DECIMAL256 physically stored in Int32 / Int64 constant RG/page must NOT falsely skip.
        let dec128_ty = SqlType::decimal(38, 2);
        let dec128_val: [u8; 16] = 42i128.to_be_bytes();
        let rf_dec128 = make_raw_rf(dec128_ty, &dec128_val, 1);
        let stats_dec128_i32 = StatsInput {
            qdb_column_type: dec128_ty.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: false,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&42i32.to_le_bytes()),
            max_bytes: Some(&42i32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(10),
            bloom_bitset: &[],
        };
        assert!(!can_skip_stats_by_rf(&rf_dec128, &stats_dec128_i32));
        let stats_dec128_i64 = StatsInput {
            physical_type: &PhysicalType::Int64,
            min_bytes: Some(&42i64.to_le_bytes()),
            max_bytes: Some(&42i64.to_le_bytes()),
            ..stats_dec128_i32
        };
        assert!(!can_skip_stats_by_rf(&rf_dec128, &stats_dec128_i64));

        let dec256_ty = SqlType::decimal(76, 2);
        let mut dec256_val = [0u8; 32];
        dec256_val[24..32].copy_from_slice(&42u64.to_be_bytes());
        let rf_dec256 = make_raw_rf(dec256_ty, &dec256_val, 1);
        let stats_dec256_i64 = StatsInput {
            qdb_column_type: dec256_ty.code(),
            physical_type: &PhysicalType::Int64,
            is_written_by_questdb: false,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&42i64.to_le_bytes()),
            max_bytes: Some(&42i64.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(10),
            bloom_bitset: &[],
        };
        assert!(!can_skip_stats_by_rf(&rf_dec256, &stats_dec256_i64));

        // 11. C5: External !is_written_by_questdb Int32 column with out-of-range value 65_541
        //     truncated to SHORT 5 must NOT be skipped by Bloom filter (even with missing or out-of-range stats).
        let short5 = [5i16];
        let rf_short5 = make_raw_rf(
            SqlType::SHORT,
            unsafe { std::slice::from_raw_parts(short5.as_ptr() as *const u8, 2) },
            1,
        );
        let mut bloom_65541 = vec![0u8; 32];
        parquet2::bloom_filter::insert(
            &mut bloom_65541,
            parquet2::bloom_filter::hash_native(65_541i32),
        );
        let stats_ext_short_oob = StatsInput {
            qdb_column_type: SqlType::SHORT.code(),
            physical_type: &PhysicalType::Int32,
            is_written_by_questdb: false,
            is_unsigned_parquet_int: false,
            is_all_null_page: false,
            min_bytes: Some(&65_541i32.to_le_bytes()),
            max_bytes: Some(&65_541i32.to_le_bytes()),
            null_count: Some(0),
            num_values: Some(10),
            bloom_bitset: &bloom_65541,
        };
        assert!(!can_skip_stats_by_rf(&rf_short5, &stats_ext_short_oob));
        let stats_ext_short_no_minmax = StatsInput {
            min_bytes: None,
            max_bytes: None,
            ..stats_ext_short_oob
        };
        assert!(!can_skip_stats_by_rf(
            &rf_short5,
            &stats_ext_short_no_minmax
        ));
        // When external Int32 min/max prove all stored values are in i16 range [0, 100], Bloom pruning is safe.
        let mut bloom_in_range = vec![0u8; 32];
        parquet2::bloom_filter::insert(
            &mut bloom_in_range,
            parquet2::bloom_filter::hash_native(7i32),
        );
        let stats_ext_short_in_range = StatsInput {
            min_bytes: Some(&0i32.to_le_bytes()),
            max_bytes: Some(&100i32.to_le_bytes()),
            bloom_bitset: &bloom_in_range,
            ..stats_ext_short_oob
        };
        assert!(can_skip_stats_by_rf(&rf_short5, &stats_ext_short_in_range));
    }

    #[test]
    fn byte_span_handles_empty_partial_corrupt_overflow_and_matches_plan_rg() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let make_dir = |rgs: usize, cols: usize, entries: &[ChunkIndexLoc]| {
            let mut sink = AcPageIndexSink::new(alloc.clone());
            sink.hint_total_chunks(rgs * cols);
            for &loc in entries {
                sink.push(PageIndexLocation {
                    offset_index_offset: loc.offset_index_offset,
                    offset_index_length: loc.offset_index_length,
                    column_index_offset: loc.column_index_offset,
                    column_index_length: loc.column_index_length,
                });
            }
            sink.into_file_page_index(rgs, cols)
        };

        // 1. No page index at all -> sink returns None.
        assert!(make_dir(2, 2, &[ChunkIndexLoc::default(); 4]).is_none());

        // 2. ColumnIndex-only (no OffsetIndex) -> directory exists, but byte_span returns None
        //    (matches plan_rg_index_ranges which requires a valid OffsetIndex).
        let col_only = make_dir(
            1,
            2,
            &[
                ChunkIndexLoc {
                    offset_index_offset: 0,
                    offset_index_length: 0,
                    column_index_offset: 500,
                    column_index_length: 64,
                },
                ChunkIndexLoc::default(),
            ],
        )
        .unwrap();
        assert!(col_only.directory().has_any_column_index());
        assert!(!col_only.directory().has_any_offset_index());
        assert_eq!(col_only.directory().byte_span(4096), None);

        // 3. OffsetIndex-only (no ColumnIndex) -> returns exact offset span; file_size == 0 -> None.
        let off_only = make_dir(
            2,
            2,
            &[
                ChunkIndexLoc::default(),
                ChunkIndexLoc {
                    offset_index_offset: 1200,
                    offset_index_length: 80,
                    column_index_offset: 0,
                    column_index_length: 0,
                },
                ChunkIndexLoc {
                    offset_index_offset: 900,
                    offset_index_length: 50,
                    column_index_offset: 0,
                    column_index_length: 0,
                },
                ChunkIndexLoc::default(),
            ],
        )
        .unwrap();
        assert_eq!(off_only.directory().byte_span(0), None);
        assert_eq!(off_only.directory().byte_span(1279), Some(900..950));
        assert_eq!(off_only.directory().byte_span(1280), Some(900..1280));

        // 4. Corrupt / negative / zero / overflowing offsets mixed with valid entries.
        let mixed = make_dir(
            2,
            3,
            &[
                // Negative offset & length -> ignored.
                ChunkIndexLoc {
                    offset_index_offset: -10,
                    offset_index_length: 100,
                    column_index_offset: 10,
                    column_index_length: -5,
                },
                // Overflowing offset + length (i64::MAX + 100) -> ignored safely under overflow-checks.
                ChunkIndexLoc {
                    offset_index_offset: i64::MAX,
                    offset_index_length: 100,
                    column_index_offset: i64::MAX - 10,
                    column_index_length: 100,
                },
                // Valid OffsetIndex + corrupt/OOB ColumnIndex -> OffsetIndex kept, ColumnIndex ignored.
                ChunkIndexLoc {
                    offset_index_offset: 2000,
                    offset_index_length: 100,
                    column_index_offset: 999_999,
                    column_index_length: 50,
                },
                // Corrupt OffsetIndex + valid ColumnIndex -> whole chunk skipped (matches plan_rg_index_ranges).
                ChunkIndexLoc {
                    offset_index_offset: 999_999,
                    offset_index_length: 50,
                    column_index_offset: 100,
                    column_index_length: 50,
                },
                // Valid both (lowest col_idx, highest off_idx).
                ChunkIndexLoc {
                    offset_index_offset: 3000,
                    offset_index_length: 250,
                    column_index_offset: 1500,
                    column_index_length: 120,
                },
                // Zero offset (PAR1 header sentinel) -> ignored.
                ChunkIndexLoc {
                    offset_index_offset: 0,
                    offset_index_length: 50,
                    column_index_offset: 0,
                    column_index_length: 50,
                },
            ],
        )
        .unwrap();
        let file_size = 4096u64;
        assert_eq!(mixed.directory().byte_span(file_size), Some(1500..3250));

        // Must match union of plan_rg_index_ranges across all RGs and columns identically.
        let mut min_lo = u64::MAX;
        let mut max_hi = 0u64;
        let mut ranges = Vec::new();
        for rg in 0..2 {
            mixed.plan_rg_index_ranges(rg, &[0, 1, 2], &[], file_size, file_size, &mut ranges);
            for r in &ranges {
                min_lo = min_lo.min(r.lo);
                max_hi = max_hi.max(r.hi);
            }
        }
        assert_eq!(mixed.directory().byte_span(file_size), Some(min_lo..max_hi));

        // 5. All offsets exceed file_size -> None.
        assert_eq!(mixed.directory().byte_span(1000), None);
    }
}
