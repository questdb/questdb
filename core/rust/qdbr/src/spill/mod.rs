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

//! Storage-agnostic, key-agnostic bounded-memory columnar run spill store and
//! `O(1)`-block-RAM column-at-a-time streaming K-way merge engine.
//!
//! Designed as a general-purpose external run facility shared across bulk ingestion
//! (`COPY ... FROM` for both Native `.attachable` and `FORMAT PARQUET` tables,
//! `CREATE TABLE ... AS SELECT`, `INSERT INTO ... SELECT`) and future external
//! query operators (such as bounded-memory `ORDER BY`, hash `GROUP BY`, or hash `JOIN`).
//!
//! # Architecture
//!
//! - [`store`]: Append-only RAM-First LZ4-compressed columnar run store
//!   ([`SpillWriter`] -> [`SpillFileHandle`]) with a single monotonic split point
//!   between exact-capacity in-RAM blocks and a lazily created overflow `.qrun` file,
//!   plus [`SpillRunReader`] for sequential reading of unsorted/hash-partitioned runs.
//!   Supports all QuestDB physical column layouts (`Fixed`, `Varchar`, `String`,
//!   `Binary`, `Array`) and zero-copy permutation spilling (`order: Option<&[u32]>`).
//! - [`key`]: Pluggable [`MergeKeySpec`] trait decoupling K-way merge ordering from
//!   the underlying block store, with inline-key / 8-byte order-preserving prefix
//!   pruning (`Inline`, `INLINE_EXACT`) and built-in [`I64AscKey`], [`U64Key`],
//!   [`FixedBytesKey`], [`VarBytesKey`], and multi-column QuestDB-native
//!   [`CompositeKeySpec`].
//! - [`merge`]: Inline-key tournament loser-tree [`SpillMergeCursor`] (single-run
//!   zero-comparison fast path, `ceil(log2(R))` L1-resident comparisons/row with zero
//!   key cloning) paired with thread-safe `O(1)`-block-RAM column-at-a-time
//!   materialization via [`GroupedPicks`] and [`MergeColScratch`].

#[cfg(not(target_endian = "little"))]
compile_error!(
    "qdbr::spill requires a little-endian target (matching QuestDB native column storage)"
);

pub mod key;
pub mod merge;
pub mod store;
#[cfg(test)]
mod tests;

use std::fmt::{Display, Formatter};
use std::sync::Arc;

use crate::allocator::{take_last_alloc_error, AllocFailure};
use crate::kernel::error::KernelError;
use crate::parquet::error::{ParquetError, ParquetErrorReason};

pub use key::{
    CompositeKeyBlock, CompositeKeySpec, FixedBytesKey, I64AscKey, KeyColType, KeyColumn,
    MergeKeySpec, NullOrder, SortDirection, U64Key, VarBytesKey, VarBytesKeyBlock,
};
pub use merge::{ActiveBlockSlice, GroupedPicks, MergeColScratch, RowPick, SpillMergeCursor};
pub use store::{
    BlockSource, SpillBlockView, SpillFileHandle, SpillRunReader, SpillWriter, SPILL_BLOCK_ROWS,
    SPILL_MAX_BLOCK_RAW_BYTES, SPILL_MIN_BLOCK_RAW_BYTES,
};

// QuestDB physical VARCHAR aux-entry constants (16-byte aux entry layout).
pub(crate) const VARCHAR_HEADER_FLAG_INLINED: u8 = 1 << 0;
pub(crate) const VARCHAR_HEADER_FLAG_NULL: u8 = 1 << 2;
pub(crate) const VARCHAR_HEADER_FLAGS_WIDTH: u32 = 4;
pub(crate) const VARCHAR_AUX_ENTRY_BYTES: usize = 16;
pub(crate) const VARCHAR_MAX_COLUMN_SIZE: usize = 1usize << 48;

// QuestDB physical ARRAY aux-entry constants (16-byte `ArrayAuxEntry` layout):
// bytes [0..6]: 48-bit unsigned data offset; bytes [6..8]: reserved;
// bytes [8..12]: 32-bit byte size (0 = NULL); bytes [12..16]: reserved.
pub(crate) const ARRAY_AUX_ENTRY_BYTES: usize = 16;
pub(crate) const ARRAY_MAX_COLUMN_SIZE: usize = 1usize << 48;

/// Error returned by the columnar spill store and K-way merge engine.
#[derive(Clone, Debug)]
pub enum SpillError {
    /// `QdbAllocator` refused an allocation (query memory limit or system OOM).
    OutOfMemory(Option<AllocFailure>),
    /// Underlying filesystem or LZ4 codec I/O error.
    Io {
        context: &'static str,
        source: Arc<std::io::Error>,
    },
    /// Corrupt block data, mismatched schema, or violated API invariant.
    InvalidLayout(String),
    /// Operation aborted because the caller's cancellation flag fired.
    Cancelled(&'static str),
}

pub type SpillResult<T> = Result<T, SpillError>;

impl SpillError {
    #[cold]
    #[inline(never)]
    pub(crate) fn out_of_memory() -> Self {
        Self::OutOfMemory(take_last_alloc_error())
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn io(context: &'static str, err: std::io::Error) -> Self {
        Self::Io { context, source: Arc::new(err) }
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn invalid_layout(msg: impl Into<String>) -> Self {
        Self::InvalidLayout(msg.into())
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn cancelled(msg: &'static str) -> Self {
        Self::Cancelled(msg)
    }

    pub fn is_out_of_memory(&self) -> bool {
        matches!(self, Self::OutOfMemory(_))
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled(_))
    }
}

impl Display for SpillError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OutOfMemory(Some(failure)) => {
                write!(f, "out of memory in columnar spill: {failure}")
            }
            Self::OutOfMemory(None) => write!(f, "out of memory in columnar spill"),
            Self::Io { context, source } => write!(f, "{context}: {source}"),
            Self::InvalidLayout(msg) => f.write_str(msg),
            Self::Cancelled(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for SpillError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::OutOfMemory(Some(failure)) => Some(failure),
            Self::Io { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

impl From<SpillError> for ParquetError {
    fn from(err: SpillError) -> Self {
        match err {
            SpillError::OutOfMemory(failure) => ParquetError::with_descr(
                ParquetErrorReason::OutOfMemory(failure),
                "out of memory in columnar spill",
            ),
            SpillError::Io { context, source } => {
                ParquetError::with_descr(ParquetErrorReason::Io(source), context)
            }
            SpillError::InvalidLayout(msg) => {
                ParquetError::with_descr(ParquetErrorReason::InvalidLayout, msg)
            }
            SpillError::Cancelled(msg) => {
                ParquetError::with_descr(ParquetErrorReason::Unsupported, msg)
            }
        }
    }
}

impl From<SpillError> for KernelError {
    fn from(err: SpillError) -> Self {
        match err {
            SpillError::OutOfMemory(failure) => KernelError::out_of_memory_with(failure),
            SpillError::Io { context, source } => {
                KernelError::query(format!("{context}: {source}"))
            }
            SpillError::InvalidLayout(msg) => KernelError::invalid(msg),
            SpillError::Cancelled(msg) => KernelError::query(msg),
        }
    }
}

/// Column physical layout understood by [`SpillWriter`], [`SpillRunReader`], and
/// [`SpillMergeCursor::materialize_column`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpillColKind {
    /// Contiguous fixed-width elements of `elem_size` bytes (covers all primitive numeric,
    /// temporal, symbol, UUID, IPv4, geohash, decimal, and fixed-width normalized key columns).
    Fixed { elem_size: usize },
    /// QuestDB 16-byte aux entries + out-of-line UTF-8 data buffer.
    Varchar,
    /// QuestDB `i64` byte-offset aux array (`rows + 1` entries) + UTF-16 data buffer.
    String,
    /// QuestDB `i64` byte-offset aux array (`rows + 1` entries) + opaque byte payload
    /// (also directly stores variable-length normalized sort keys).
    Binary,
    /// QuestDB 16-byte `ArrayAuxEntry` (`rows` entries) + aligned array payload buffer.
    Array,
}

/// Read-only view of one column in a run being spilled (written sequentially or
/// indexed via `order: Option<&[u32]>`).
#[derive(Clone, Copy)]
pub enum SpillColSlice<'a> {
    Fixed { data: &'a [u8], elem_size: usize },
    Varchar { aux: &'a [u8], data: &'a [u8] },
    String { aux: &'a [i64], data: &'a [u8] },
    Binary { aux: &'a [i64], data: &'a [u8] },
    Array { aux: &'a [u8], data: &'a [u8] },
}

impl<'a> SpillColSlice<'a> {
    /// Wraps a contiguous `&[i64]` slice (such as timestamps, dates, or longs) as a
    /// `Fixed { elem_size: 8 }` column slice with zero copies.
    #[inline]
    pub fn from_i64(values: &'a [i64]) -> Self {
        // SAFETY: `[i64]` is a contiguous POD byte slice with alignment >= 1.
        let bytes = unsafe {
            std::slice::from_raw_parts(values.as_ptr() as *const u8, std::mem::size_of_val(values))
        };
        Self::Fixed { data: bytes, elem_size: std::mem::size_of::<i64>() }
    }

    /// Wraps a contiguous `&[u64]` slice (such as single-word normalized sort keys) as a
    /// `Fixed { elem_size: 8 }` column slice with zero copies.
    #[inline]
    pub fn from_u64(values: &'a [u64]) -> Self {
        // SAFETY: `[u64]` is a contiguous POD byte slice with alignment >= 1.
        let bytes = unsafe {
            std::slice::from_raw_parts(values.as_ptr() as *const u8, std::mem::size_of_val(values))
        };
        Self::Fixed { data: bytes, elem_size: std::mem::size_of::<u64>() }
    }
}

/// Fixed 24-byte on-disk directory entry describing one column inside a spill block.
#[derive(Clone, Copy, Debug, Default)]
pub struct ColDirEntry {
    pub data_rel_off: u32,
    /// Top bit (`COMP_FLAG_LZ4`) indicates LZ4 block compression; lower 31 bits store stored byte len.
    pub data_comp_tagged: u32,
    pub data_raw_len: u32,
    pub aux_rel_off: u32,
    pub aux_comp_tagged: u32,
    pub aux_raw_len: u32,
}

pub(crate) const COL_DIR_ENTRY_BYTES: usize = 24;

impl ColDirEntry {
    #[inline]
    pub(crate) fn encode(&self, dst: &mut [u8; COL_DIR_ENTRY_BYTES]) {
        dst[0..4].copy_from_slice(&self.data_rel_off.to_le_bytes());
        dst[4..8].copy_from_slice(&self.data_comp_tagged.to_le_bytes());
        dst[8..12].copy_from_slice(&self.data_raw_len.to_le_bytes());
        dst[12..16].copy_from_slice(&self.aux_rel_off.to_le_bytes());
        dst[16..20].copy_from_slice(&self.aux_comp_tagged.to_le_bytes());
        dst[20..24].copy_from_slice(&self.aux_raw_len.to_le_bytes());
    }

    #[inline]
    pub(crate) fn decode(src: &[u8]) -> Self {
        Self {
            data_rel_off: u32::from_le_bytes(src[0..4].try_into().unwrap()),
            data_comp_tagged: u32::from_le_bytes(src[4..8].try_into().unwrap()),
            data_raw_len: u32::from_le_bytes(src[8..12].try_into().unwrap()),
            aux_rel_off: u32::from_le_bytes(src[12..16].try_into().unwrap()),
            aux_comp_tagged: u32::from_le_bytes(src[16..20].try_into().unwrap()),
            aux_raw_len: u32::from_le_bytes(src[20..24].try_into().unwrap()),
        }
    }
}

/// Compact in-RAM index entry for one columnar block within a spill run.
#[derive(Clone, Copy, Debug)]
pub struct SpillBlockMeta {
    pub file_offset: u64,
    pub row_count: u32,
}

/// Compact in-RAM descriptor for one spilled run belonging to `(worker_id, group_key)`.
#[derive(Clone, Debug)]
pub struct SpillRunMeta {
    pub worker_id: u32,
    pub run_seq: u32,
    /// Caller-defined grouping key (e.g. partition timestamp for partitioned ingestion,
    /// partition/bucket id for hash spill, or `0` for unpartitioned operators like `ORDER BY`).
    pub group_key: i64,
    pub total_rows: usize,
    /// Total uncompressed payload + aux bytes across all columns in this run.
    pub raw_bytes: u64,
    pub blocks: Vec<SpillBlockMeta>,
}
