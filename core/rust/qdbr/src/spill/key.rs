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

//! Generic sort-key abstractions with inline L1-cache prefix pruning for K-way merge.
//!
//! [`MergeKeySpec`] decouples [`super::SpillMergeCursor`] from any single column type or
//! schema without sacrificing hot-loop speed:
//! - Each active run loads ONLY the key column(s) required for comparison into its
//!   allocator-tracked `Block`, keeping all non-key payload columns compressed until
//!   column-at-a-time materialization.
//! - Each loser-tree node caches a small `Copy` [`MergeKeySpec::Inline`] key:
//!   - When [`MergeKeySpec::INLINE_EXACT`] is `true` ([`I64AscKey`], [`U64Key`]),
//!     LLVM dead-code-eliminates the `Block` comparison fallback completely so the
//!     loser-tree replay loop compares strictly in CPU registers with ZERO pointer
//!     indirection into `runs[]` or `Block`.
//!   - When [`MergeKeySpec::INLINE_EXACT`] is `false` ([`FixedBytesKey`], [`VarBytesKey`],
//!     [`CompositeKeySpec`]), `Inline = u64` stores an 8-byte order-preserving big-endian
//!     prefix that resolves the vast majority of comparisons in a single register compare,
//!     touching `Block` only on exact prefix ties.

use std::cmp::Ordering;

use qdb_core::col_type::nulls;

use crate::allocator::{AcVec, QdbAllocator};
use crate::spill::store::{
    read_and_decompress_from_source, read_and_decompress_into_slice_from_source, BlockSource,
};
use crate::spill::{
    ColDirEntry, SpillError, SpillFileHandle, SpillResult, VARCHAR_AUX_ENTRY_BYTES,
    VARCHAR_HEADER_FLAGS_WIDTH, VARCHAR_HEADER_FLAG_INLINED, VARCHAR_HEADER_FLAG_NULL,
};

const SIGN_U64: u64 = 1u64 << 63;

/// Sort order direction for a key column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortDirection {
    Asc,
    Desc,
}

/// Placement of QuestDB NULL sentinel values relative to non-NULL values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NullOrder {
    NullsFirst,
    NullsLast,
}

/// Trait describing how [`super::SpillMergeCursor`] loads and compares sort keys from
/// spilled columnar blocks.
///
/// All per-run key buffers are created via [`MergeKeySpec::new_block`] using the caller's
/// [`QdbAllocator`] so K-way merge key memory is fully tracked and bounded.
pub trait MergeKeySpec {
    /// Decoded key column(s) for one active block of a single run.
    type Block;

    /// Small inline key value cached directly in each loser-tree node.
    type Inline: Copy + Default;

    /// When `true`, `cmp_inline` completely determines row ordering so the loser tree
    /// never calls `cmp_rows` during replay.
    ///
    /// When `false`, `cmp_inline` must be a sound order-preserving prefix:
    /// - `cmp_inline(a, b) == Less` implies `cmp_rows(a, b) == Less`;
    /// - `cmp_inline(a, b) == Greater` implies `cmp_rows(a, b) == Greater`;
    /// - `cmp_inline(a, b) == Equal` falls back to exact `cmp_rows`.
    const INLINE_EXACT: bool;

    /// Allocates an empty reusable block container bound to `allocator`.
    fn new_block(&self, allocator: &QdbAllocator) -> Self::Block;

    /// Releases any memory held by `block` back to `QdbAllocator` when a run is exhausted.
    fn release_block(&self, block: &mut Self::Block, allocator: &QdbAllocator);

    /// Validates that `self` is compatible with a spill block having `num_cols` columns.
    fn validate(&self, num_cols: usize) -> SpillResult<()>;

    /// Decompresses ONLY the key column(s) for one block from `source` into `out_block`.
    #[allow(clippy::too_many_arguments)]
    fn load_block_from_source(
        &self,
        source: BlockSource<'_>,
        payload_base: u64,
        row_count: usize,
        col_dir: &[ColDirEntry],
        io_scratch: &mut AcVec<u8>,
        raw_scratch: &mut AcVec<u8>,
        out_block: &mut Self::Block,
    ) -> SpillResult<()>;

    /// Decompresses ONLY the key column(s) for one block into `out_block`.
    #[allow(clippy::too_many_arguments)]
    fn load_block(
        &self,
        file: &SpillFileHandle,
        payload_base: u64,
        row_count: usize,
        col_dir: &[ColDirEntry],
        io_scratch: &mut AcVec<u8>,
        raw_scratch: &mut AcVec<u8>,
        out_block: &mut Self::Block,
    ) -> SpillResult<()> {
        self.load_block_from_source(
            BlockSource::File(file),
            payload_base,
            row_count,
            col_dir,
            io_scratch,
            raw_scratch,
            out_block,
        )
    }

    /// Extracts the inline key (or order-preserving prefix) for `row` in `block`.
    fn inline_key(&self, block: &Self::Block, row: usize) -> Self::Inline;

    /// Compares two inline keys.
    fn cmp_inline(&self, a: Self::Inline, b: Self::Inline) -> Ordering;

    /// Exact row comparison invoked when `!INLINE_EXACT` and `cmp_inline == Equal`.
    fn cmp_rows(&self, a: &Self::Block, a_row: usize, b: &Self::Block, b_row: usize) -> Ordering;
}

/// Zero-overhead fast path for a single ascending `i64` key column (such as designated
/// `TIMESTAMP` / `TIMESTAMP_NS`, `DATE`, or `LONG` with `i64::MIN` sorting first).
///
/// Decompresses directly into `AcVec<i64>` with zero extra copies on little-endian targets
/// and runs with `INLINE_EXACT = true` inside the loser tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct I64AscKey {
    pub col_idx: usize,
}

impl MergeKeySpec for I64AscKey {
    type Block = AcVec<i64>;
    type Inline = i64;
    const INLINE_EXACT: bool = true;

    fn new_block(&self, allocator: &QdbAllocator) -> Self::Block {
        AcVec::new_in(allocator.clone())
    }

    fn release_block(&self, block: &mut Self::Block, allocator: &QdbAllocator) {
        *block = AcVec::new_in(allocator.clone());
    }

    fn validate(&self, num_cols: usize) -> SpillResult<()> {
        if self.col_idx >= num_cols {
            return Err(SpillError::invalid_layout(format!(
                "I64AscKey col_idx {} >= num_cols {}",
                self.col_idx, num_cols
            )));
        }
        Ok(())
    }

    fn load_block_from_source(
        &self,
        source: BlockSource<'_>,
        payload_base: u64,
        row_count: usize,
        col_dir: &[ColDirEntry],
        io_scratch: &mut AcVec<u8>,
        raw_scratch: &mut AcVec<u8>,
        out_block: &mut Self::Block,
    ) -> SpillResult<()> {
        let entry = col_dir[self.col_idx];
        let expected_bytes = row_count
            .checked_mul(std::mem::size_of::<i64>())
            .ok_or_else(|| SpillError::invalid_layout("i64 key block byte length overflow"))?;
        if entry.data_raw_len as usize != expected_bytes {
            return Err(SpillError::invalid_layout(format!(
                "spill i64 key payload length {} != {}",
                entry.data_raw_len, expected_bytes
            )));
        }
        out_block
            .resize(row_count, 0)
            .map_err(|_| SpillError::out_of_memory())?;
        let _ = raw_scratch;
        // SAFETY: `[i64]` is POD and aligned; `spill/mod.rs` enforces little-endian targets, so
        // its in-memory representation matches the stored little-endian bytes identically.
        let dst_bytes = unsafe {
            std::slice::from_raw_parts_mut(out_block.as_mut_ptr() as *mut u8, expected_bytes)
        };
        read_and_decompress_into_slice_from_source(
            source,
            payload_base,
            entry.data_rel_off,
            entry.data_comp_tagged,
            entry.data_raw_len,
            io_scratch,
            dst_bytes,
        )
    }

    #[inline(always)]
    fn inline_key(&self, block: &Self::Block, row: usize) -> i64 {
        block[row]
    }

    #[inline(always)]
    fn cmp_inline(&self, a: i64, b: i64) -> Ordering {
        a.cmp(&b)
    }

    #[inline(always)]
    fn cmp_rows(&self, a: &Self::Block, a_row: usize, b: &Self::Block, b_row: usize) -> Ordering {
        a[a_row].cmp(&b[b_row])
    }
}

/// Zero-overhead fast path for a single `u64` key column (direct 1:1 match for
/// single-word normalized sort keys such as `kernel::sort::entry::Fixed<1>`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct U64Key {
    pub col_idx: usize,
    pub direction: SortDirection,
}

impl MergeKeySpec for U64Key {
    type Block = AcVec<u64>;
    type Inline = u64;
    const INLINE_EXACT: bool = true;

    fn new_block(&self, allocator: &QdbAllocator) -> Self::Block {
        AcVec::new_in(allocator.clone())
    }

    fn release_block(&self, block: &mut Self::Block, allocator: &QdbAllocator) {
        *block = AcVec::new_in(allocator.clone());
    }

    fn validate(&self, num_cols: usize) -> SpillResult<()> {
        if self.col_idx >= num_cols {
            return Err(SpillError::invalid_layout(format!(
                "U64Key col_idx {} >= num_cols {}",
                self.col_idx, num_cols
            )));
        }
        Ok(())
    }

    fn load_block_from_source(
        &self,
        source: BlockSource<'_>,
        payload_base: u64,
        row_count: usize,
        col_dir: &[ColDirEntry],
        io_scratch: &mut AcVec<u8>,
        raw_scratch: &mut AcVec<u8>,
        out_block: &mut Self::Block,
    ) -> SpillResult<()> {
        let entry = col_dir[self.col_idx];
        let expected_bytes = row_count
            .checked_mul(std::mem::size_of::<u64>())
            .ok_or_else(|| SpillError::invalid_layout("u64 key block byte length overflow"))?;
        if entry.data_raw_len as usize != expected_bytes {
            return Err(SpillError::invalid_layout(format!(
                "spill u64 key payload length {} != {}",
                entry.data_raw_len, expected_bytes
            )));
        }
        out_block
            .resize(row_count, 0)
            .map_err(|_| SpillError::out_of_memory())?;
        let _ = raw_scratch;
        // SAFETY: `[u64]` is POD and aligned; `spill/mod.rs` enforces little-endian targets, so
        // its in-memory representation matches the stored little-endian bytes identically.
        let dst_bytes = unsafe {
            std::slice::from_raw_parts_mut(out_block.as_mut_ptr() as *mut u8, expected_bytes)
        };
        read_and_decompress_into_slice_from_source(
            source,
            payload_base,
            entry.data_rel_off,
            entry.data_comp_tagged,
            entry.data_raw_len,
            io_scratch,
            dst_bytes,
        )
    }

    #[inline(always)]
    fn inline_key(&self, block: &Self::Block, row: usize) -> u64 {
        match self.direction {
            SortDirection::Asc => block[row],
            SortDirection::Desc => !block[row],
        }
    }

    #[inline(always)]
    fn cmp_inline(&self, a: u64, b: u64) -> Ordering {
        a.cmp(&b)
    }

    #[inline(always)]
    fn cmp_rows(&self, a: &Self::Block, a_row: usize, b: &Self::Block, b_row: usize) -> Ordering {
        apply_dir(a[a_row].cmp(&b[b_row]), self.direction)
    }
}

/// Lexicographic key comparator over a fixed-width byte column (`SpillColKind::Fixed`),
/// with 8-byte big-endian inline prefix pruning in the loser tree.
///
/// Directly supports order-preserving big-endian normalized sort keys (such as
/// `kernel::sort::entry::Fixed<2..4>`) as well as raw fixed-length byte arrays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixedBytesKey {
    pub col_idx: usize,
    pub key_len: usize,
    pub direction: SortDirection,
}

impl MergeKeySpec for FixedBytesKey {
    type Block = AcVec<u8>;
    type Inline = u64;
    const INLINE_EXACT: bool = false;

    fn new_block(&self, allocator: &QdbAllocator) -> Self::Block {
        AcVec::new_in(allocator.clone())
    }

    fn release_block(&self, block: &mut Self::Block, allocator: &QdbAllocator) {
        *block = AcVec::new_in(allocator.clone());
    }

    fn validate(&self, num_cols: usize) -> SpillResult<()> {
        if self.col_idx >= num_cols {
            return Err(SpillError::invalid_layout(format!(
                "FixedBytesKey col_idx {} >= num_cols {}",
                self.col_idx, num_cols
            )));
        }
        if self.key_len == 0 {
            return Err(SpillError::invalid_layout(
                "FixedBytesKey key_len must be > 0",
            ));
        }
        Ok(())
    }

    fn load_block_from_source(
        &self,
        source: BlockSource<'_>,
        payload_base: u64,
        row_count: usize,
        col_dir: &[ColDirEntry],
        io_scratch: &mut AcVec<u8>,
        _raw_scratch: &mut AcVec<u8>,
        out_block: &mut Self::Block,
    ) -> SpillResult<()> {
        let entry = col_dir[self.col_idx];
        read_and_decompress_from_source(
            source,
            payload_base,
            entry.data_rel_off,
            entry.data_comp_tagged,
            entry.data_raw_len,
            io_scratch,
            out_block,
        )?;
        let expected_bytes = row_count
            .checked_mul(self.key_len)
            .ok_or_else(|| SpillError::invalid_layout("fixed-bytes key byte length overflow"))?;
        if out_block.len() != expected_bytes {
            return Err(SpillError::invalid_layout(format!(
                "spill fixed-bytes key payload length {} != {}",
                out_block.len(),
                expected_bytes
            )));
        }
        Ok(())
    }

    #[inline(always)]
    fn inline_key(&self, block: &Self::Block, row: usize) -> u64 {
        let off = row * self.key_len;
        let prefix = be_u64_prefix(&block[off..off + self.key_len]);
        match self.direction {
            SortDirection::Asc => prefix,
            SortDirection::Desc => !prefix,
        }
    }

    #[inline(always)]
    fn cmp_inline(&self, a: u64, b: u64) -> Ordering {
        a.cmp(&b)
    }

    #[inline(always)]
    fn cmp_rows(&self, a: &Self::Block, a_row: usize, b: &Self::Block, b_row: usize) -> Ordering {
        let len = self.key_len;
        let a_off = a_row * len;
        let b_off = b_row * len;
        apply_dir(
            a[a_off..a_off + len].cmp(&b[b_off..b_off + len]),
            self.direction,
        )
    }
}

/// Decoded block for [`VarBytesKey`]: validated `(start, end)` offsets into `data`.
pub struct VarBytesKeyBlock {
    aux: AcVec<i64>,
    data: AcVec<u8>,
}

impl VarBytesKeyBlock {
    #[inline]
    pub fn slice(&self, row: usize) -> &[u8] {
        let s = self.aux[row] as usize;
        let e = self.aux[row + 1] as usize;
        &self.data[s..e]
    }
}

/// Lexicographic key comparator over variable-length raw byte slices stored in a
/// [`super::SpillColKind::Binary`] column (`aux: &[i64]`, `data: &[u8]`), with 8-byte
/// big-endian inline prefix pruning in the loser tree.
///
/// Directly compares `&data[aux[r]..aux[r + 1]]` without any length prefix, making it a
/// direct match for pre-encoded variable-length normalized keys from `kernel::sort`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VarBytesKey {
    pub col_idx: usize,
    pub direction: SortDirection,
}

impl MergeKeySpec for VarBytesKey {
    type Block = VarBytesKeyBlock;
    type Inline = u64;
    const INLINE_EXACT: bool = false;

    fn new_block(&self, allocator: &QdbAllocator) -> Self::Block {
        VarBytesKeyBlock {
            aux: AcVec::new_in(allocator.clone()),
            data: AcVec::new_in(allocator.clone()),
        }
    }

    fn release_block(&self, block: &mut Self::Block, allocator: &QdbAllocator) {
        block.aux = AcVec::new_in(allocator.clone());
        block.data = AcVec::new_in(allocator.clone());
    }

    fn validate(&self, num_cols: usize) -> SpillResult<()> {
        if self.col_idx >= num_cols {
            return Err(SpillError::invalid_layout(format!(
                "VarBytesKey col_idx {} >= num_cols {}",
                self.col_idx, num_cols
            )));
        }
        Ok(())
    }

    fn load_block_from_source(
        &self,
        source: BlockSource<'_>,
        payload_base: u64,
        row_count: usize,
        col_dir: &[ColDirEntry],
        io_scratch: &mut AcVec<u8>,
        raw_scratch: &mut AcVec<u8>,
        out_block: &mut Self::Block,
    ) -> SpillResult<()> {
        let entry = col_dir[self.col_idx];
        load_varlen_aux_and_data(
            source,
            payload_base,
            row_count,
            entry,
            io_scratch,
            raw_scratch,
            &mut out_block.aux,
            &mut out_block.data,
        )
    }

    #[inline(always)]
    fn inline_key(&self, block: &Self::Block, row: usize) -> u64 {
        let prefix = be_u64_prefix(block.slice(row));
        match self.direction {
            SortDirection::Asc => prefix,
            SortDirection::Desc => !prefix,
        }
    }

    #[inline(always)]
    fn cmp_inline(&self, a: u64, b: u64) -> Ordering {
        a.cmp(&b)
    }

    #[inline(always)]
    fn cmp_rows(&self, a: &Self::Block, a_row: usize, b: &Self::Block, b_row: usize) -> Ordering {
        apply_dir(a.slice(a_row).cmp(b.slice(b_row)), self.direction)
    }
}

/// Physical QuestDB key column type understood by [`CompositeKeySpec`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyColType {
    /// Non-nullable 1-byte boolean (`0` = false, non-zero = true).
    Bool,
    /// Non-nullable signed 1-byte integer (`BYTE`).
    I8,
    /// Non-nullable signed 2-byte integer (`SHORT`).
    I16,
    /// Nullable signed 1-byte decimal (`DECIMAL8`, NULL = `i8::MIN`).
    Decimal8,
    /// Nullable signed 2-byte decimal (`DECIMAL16`, NULL = `i16::MIN`).
    Decimal16,
    /// Nullable unsigned 2-byte code unit (`CHAR`, NULL = `0`).
    Char,
    /// Nullable signed 4-byte integer (`INT`, `DECIMAL32`, NULL = `i32::MIN`).
    I32,
    /// Nullable signed 8-byte integer (`LONG`, `DATE`, `TIMESTAMP`, `TIMESTAMP_NS`, `DECIMAL64`, NULL = `i64::MIN`).
    I64,
    /// Nullable unsigned 4-byte integer (`IPV4`, NULL = `0`).
    U32,
    /// Nullable 4-byte QuestDB SQL float (`FLOAT`, NULL = `!is_finite()` (`NaN`, `+/-Infinity`), `-0.0 == +0.0`).
    F32,
    /// Nullable 8-byte QuestDB SQL double (`DOUBLE`, NULL = `!is_finite()` (`NaN`, `+/-Infinity`), `-0.0 == +0.0`).
    F64,
    /// Nullable 1-byte geohash (`GEOBYTE`, NULL = `-1`).
    GeoByte,
    /// Nullable 2-byte geohash (`GEOSHORT`, NULL = `-1`).
    GeoShort,
    /// Nullable 4-byte geohash (`GEOINT`, NULL = `-1`).
    GeoInt,
    /// Nullable 8-byte geohash (`GEOLONG`, NULL = `-1`).
    GeoLong,
    /// Nullable 16-byte UUID (`[lo: u64, hi: u64]`, NULL = `[i64::MIN, i64::MIN]`, ordered by `(hi, lo)`).
    Uuid,
    /// Nullable 16-byte `LONG128` (`[lo: u64, hi: u64]`, NULL = `[i64::MIN, i64::MIN]`, signed `(hi, lo)`).
    Long128,
    /// Nullable 32-byte `LONG256` (`[w0, w1, w2, w3]` LE, NULL = `[i64::MIN; 4]`, unsigned `(w3, w2, w1, w0)`).
    Long256,
    /// Nullable 16-byte `DECIMAL128` (`[hi: i64, lo: u64]` LE, NULL = `(i64::MIN, 0)`).
    Decimal128,
    /// Nullable 32-byte `DECIMAL256` (`[hh: i64, hi: u64, lo: u64, ll: u64]` LE, NULL = `(i64::MIN, 0, 0, 0)`).
    Decimal256,
    /// QuestDB 16-byte aux + UTF-8 data (`VARCHAR`, NULL = `HEADER_FLAG_NULL`).
    Varchar,
    /// QuestDB `i64` offsets + 4-byte char length + UTF-16LE (`STRING`, NULL = `-1i32`).
    String,
    /// QuestDB `i64` offsets + 8-byte byte length + bytes (`BINARY`, NULL = `-1i64`).
    Binary,
}

impl KeyColType {
    #[inline]
    fn fixed_width(self) -> Option<usize> {
        match self {
            Self::Bool | Self::I8 | Self::Decimal8 | Self::GeoByte => Some(1),
            Self::I16 | Self::Decimal16 | Self::Char | Self::GeoShort => Some(2),
            Self::I32 | Self::U32 | Self::F32 | Self::GeoInt => Some(4),
            Self::I64 | Self::F64 | Self::GeoLong => Some(8),
            Self::Uuid | Self::Long128 | Self::Decimal128 => Some(16),
            Self::Long256 | Self::Decimal256 => Some(32),
            Self::Varchar | Self::String | Self::Binary => None,
        }
    }
}

/// One column term in a [`CompositeKeySpec`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyColumn {
    pub col_idx: usize,
    pub col_type: KeyColType,
    pub direction: SortDirection,
    pub null_order: NullOrder,
}

enum LoadedKeyCol {
    Fixed(AcVec<u8>),
    Varchar { aux: AcVec<u8>, data: AcVec<u8> },
    Varlen { aux: AcVec<i64>, data: AcVec<u8> },
}

/// Decoded key columns for one active block under [`CompositeKeySpec`].
pub struct CompositeKeyBlock {
    cols: Vec<LoadedKeyCol>,
}

/// Native multi-column QuestDB key comparator for K-way merging arbitrary schemas,
/// with 8-byte order-preserving primary-column prefix pruning in the loser tree.
///
/// Decompresses ONLY the columns listed in `keys` for each run's active block while
/// keeping all non-key payload columns compressed until `materialize_column`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompositeKeySpec {
    pub keys: Vec<KeyColumn>,
}

impl CompositeKeySpec {
    pub fn new(keys: Vec<KeyColumn>) -> Self {
        Self { keys }
    }
}

impl MergeKeySpec for CompositeKeySpec {
    type Block = CompositeKeyBlock;
    type Inline = u64;
    const INLINE_EXACT: bool = false;

    fn new_block(&self, allocator: &QdbAllocator) -> Self::Block {
        let mut cols = Vec::with_capacity(self.keys.len());
        for k in &self.keys {
            let col = match k.col_type {
                KeyColType::Varchar => LoadedKeyCol::Varchar {
                    aux: AcVec::new_in(allocator.clone()),
                    data: AcVec::new_in(allocator.clone()),
                },
                KeyColType::String | KeyColType::Binary => LoadedKeyCol::Varlen {
                    aux: AcVec::new_in(allocator.clone()),
                    data: AcVec::new_in(allocator.clone()),
                },
                _ => LoadedKeyCol::Fixed(AcVec::new_in(allocator.clone())),
            };
            cols.push(col);
        }
        CompositeKeyBlock { cols }
    }

    fn release_block(&self, block: &mut Self::Block, _allocator: &QdbAllocator) {
        block.cols = Vec::new();
    }

    fn validate(&self, num_cols: usize) -> SpillResult<()> {
        if self.keys.is_empty() {
            return Err(SpillError::invalid_layout(
                "CompositeKeySpec requires at least 1 key column",
            ));
        }
        for k in &self.keys {
            if k.col_idx >= num_cols {
                return Err(SpillError::invalid_layout(format!(
                    "CompositeKeySpec col_idx {} >= num_cols {}",
                    k.col_idx, num_cols
                )));
            }
        }
        Ok(())
    }

    fn load_block_from_source(
        &self,
        source: BlockSource<'_>,
        payload_base: u64,
        row_count: usize,
        col_dir: &[ColDirEntry],
        io_scratch: &mut AcVec<u8>,
        raw_scratch: &mut AcVec<u8>,
        out_block: &mut Self::Block,
    ) -> SpillResult<()> {
        for (k, dst) in self.keys.iter().zip(out_block.cols.iter_mut()) {
            let entry = col_dir[k.col_idx];
            match (k.col_type, dst) {
                (KeyColType::Varchar, LoadedKeyCol::Varchar { aux, data }) => {
                    read_and_decompress_from_source(
                        source,
                        payload_base,
                        entry.aux_rel_off,
                        entry.aux_comp_tagged,
                        entry.aux_raw_len,
                        io_scratch,
                        aux,
                    )?;
                    let needed_aux = row_count
                        .checked_mul(VARCHAR_AUX_ENTRY_BYTES)
                        .ok_or_else(|| SpillError::invalid_layout("varchar key aux overflow"))?;
                    if aux.len() < needed_aux {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill varchar key aux len {} < expected {}",
                            aux.len(),
                            needed_aux
                        )));
                    }
                    read_and_decompress_from_source(
                        source,
                        payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        io_scratch,
                        data,
                    )?;
                    for r in 0..row_count {
                        let e =
                            &aux[r * VARCHAR_AUX_ENTRY_BYTES..(r + 1) * VARCHAR_AUX_ENTRY_BYTES];
                        if (e[0] & VARCHAR_HEADER_FLAG_NULL) != 0 {
                            continue;
                        }
                        if (e[0] & VARCHAR_HEADER_FLAG_INLINED) != 0 {
                            let len = (e[0] >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
                            if len > 9 {
                                return Err(SpillError::invalid_layout(format!(
                                    "corrupt inline varchar key length {}",
                                    len
                                )));
                            }
                        } else {
                            let hdr = u32::from_le_bytes(e[0..4].try_into().unwrap());
                            let len = (hdr >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
                            let off =
                                (u64::from_le_bytes(e[8..16].try_into().unwrap()) >> 16) as usize;
                            if off.saturating_add(len) > data.len() {
                                return Err(SpillError::invalid_layout(format!(
                                    "corrupt spill varchar key slice [{}..+{}) > data len {}",
                                    off,
                                    len,
                                    data.len()
                                )));
                            }
                        }
                    }
                }
                (KeyColType::String, LoadedKeyCol::Varlen { aux, data }) => {
                    load_varlen_aux_and_data(
                        source,
                        payload_base,
                        row_count,
                        entry,
                        io_scratch,
                        raw_scratch,
                        aux,
                        data,
                    )?;
                    for r in 0..row_count {
                        let s = aux[r] as usize;
                        let e = aux[r + 1] as usize;
                        let span = e - s;
                        if span < 4 {
                            return Err(SpillError::invalid_layout(format!(
                                "corrupt spill string key row {} span {} < 4",
                                r, span
                            )));
                        }
                        let char_len = i32::from_le_bytes(data[s..s + 4].try_into().unwrap());
                        if char_len == -1 {
                            if span != 4 {
                                return Err(SpillError::invalid_layout(format!(
                                    "corrupt spill NULL string key row {} span {}",
                                    r, span
                                )));
                            }
                        } else if char_len < 0
                            || (char_len as usize)
                                .checked_mul(2)
                                .and_then(|b| b.checked_add(4))
                                != Some(span)
                        {
                            return Err(SpillError::invalid_layout(format!(
                                "corrupt spill string key row {} char_len {} vs span {}",
                                r, char_len, span
                            )));
                        }
                    }
                }
                (KeyColType::Binary, LoadedKeyCol::Varlen { aux, data }) => {
                    load_varlen_aux_and_data(
                        source,
                        payload_base,
                        row_count,
                        entry,
                        io_scratch,
                        raw_scratch,
                        aux,
                        data,
                    )?;
                    for r in 0..row_count {
                        let s = aux[r] as usize;
                        let e = aux[r + 1] as usize;
                        let span = e - s;
                        if span < 8 {
                            return Err(SpillError::invalid_layout(format!(
                                "corrupt spill binary key row {} span {} < 8",
                                r, span
                            )));
                        }
                        let byte_len = i64::from_le_bytes(data[s..s + 8].try_into().unwrap());
                        if byte_len == -1 {
                            if span != 8 {
                                return Err(SpillError::invalid_layout(format!(
                                    "corrupt spill NULL binary key row {} span {}",
                                    r, span
                                )));
                            }
                        } else if byte_len < 0
                            || usize::try_from(byte_len)
                                .ok()
                                .and_then(|b| b.checked_add(8))
                                != Some(span)
                        {
                            return Err(SpillError::invalid_layout(format!(
                                "corrupt spill binary key row {} byte_len {} vs span {}",
                                r, byte_len, span
                            )));
                        }
                    }
                }
                (fixed_ty, LoadedKeyCol::Fixed(buf)) => {
                    let width = fixed_ty.fixed_width().unwrap();
                    read_and_decompress_from_source(
                        source,
                        payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        io_scratch,
                        buf,
                    )?;
                    let needed = row_count
                        .checked_mul(width)
                        .ok_or_else(|| SpillError::invalid_layout("fixed key block overflow"))?;
                    if buf.len() < needed {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill fixed key col {} len {} < expected {}",
                            k.col_idx,
                            buf.len(),
                            needed
                        )));
                    }
                }
                _ => unreachable!("CompositeKeyBlock layout must match CompositeKeySpec"),
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn inline_key(&self, block: &Self::Block, row: usize) -> u64 {
        primary_col_inline_prefix(&self.keys[0], &block.cols[0], row)
    }

    #[inline(always)]
    fn cmp_inline(&self, a: u64, b: u64) -> Ordering {
        a.cmp(&b)
    }

    #[inline]
    fn cmp_rows(&self, a: &Self::Block, a_row: usize, b: &Self::Block, b_row: usize) -> Ordering {
        for (i, k) in self.keys.iter().enumerate() {
            let ord = cmp_loaded_key_col(k, &a.cols[i], a_row, &b.cols[i], b_row);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }
}

/// Packs the first `<= 8` bytes of `s` into a big-endian `u64` (zero-padded on the right).
/// Guarantees `be_u64_prefix(a) < be_u64_prefix(b) ==> a < b` for all byte slices.
#[inline(always)]
fn be_u64_prefix(s: &[u8]) -> u64 {
    if s.len() >= 8 {
        u64::from_be_bytes(s[0..8].try_into().unwrap())
    } else {
        let mut buf = [0u8; 8];
        buf[..s.len()].copy_from_slice(s);
        u64::from_be_bytes(buf)
    }
}

/// Packs the first `<= 4` UTF-16LE code units of `s` into a big-endian `u64` (zero-padded).
#[inline(always)]
fn utf16_u64_prefix(s: &[u8]) -> u64 {
    let mut out = 0u64;
    let units = (s.len() / 2).min(4);
    for i in 0..units {
        let cu = u16::from_le_bytes(s[i * 2..i * 2 + 2].try_into().unwrap()) as u64;
        out |= cu << (48 - i * 16);
    }
    out
}

#[inline(always)]
fn null_prefix_u64(null_order: NullOrder) -> u64 {
    match null_order {
        NullOrder::NullsFirst => 0,
        NullOrder::NullsLast => u64::MAX,
    }
}

#[inline(always)]
fn dir_prefix_u64(v: u64, dir: SortDirection) -> u64 {
    match dir {
        SortDirection::Asc => v,
        SortDirection::Desc => !v,
    }
}

/// Order-preserving 8-byte prefix for a `KeyColumn` guaranteed to satisfy:
/// `prefix(a) < prefix(b) ==> cmp_loaded_key_col(a, b) == Less`.
#[inline]
fn primary_col_inline_prefix(k: &KeyColumn, col: &LoadedKeyCol, row: usize) -> u64 {
    match (k.col_type, col) {
        (KeyColType::Bool, LoadedKeyCol::Fixed(b)) => {
            dir_prefix_u64((b[row] != 0) as u64, k.direction)
        }
        (KeyColType::I8, LoadedKeyCol::Fixed(b)) => {
            dir_prefix_u64((b[row] ^ 0x80) as u64, k.direction)
        }
        (KeyColType::I16, LoadedKeyCol::Fixed(b)) => {
            let v = u16::from_le_bytes(b[row * 2..row * 2 + 2].try_into().unwrap()) ^ 0x8000;
            dir_prefix_u64(v as u64, k.direction)
        }
        (KeyColType::Decimal8, LoadedKeyCol::Fixed(b)) => {
            let v = b[row] as i8;
            if v == i8::MIN {
                return null_prefix_u64(k.null_order);
            }
            let ord = (v as u8) ^ 0x80;
            let directed = match k.direction {
                SortDirection::Asc => ord as u64,
                SortDirection::Desc => (!ord) as u64,
            };
            directed + 1
        }
        (KeyColType::Decimal16, LoadedKeyCol::Fixed(b)) => {
            let v = i16::from_le_bytes(b[row * 2..row * 2 + 2].try_into().unwrap());
            if v == i16::MIN {
                return null_prefix_u64(k.null_order);
            }
            let ord = (v as u16) ^ 0x8000;
            let directed = match k.direction {
                SortDirection::Asc => ord as u64,
                SortDirection::Desc => (!ord) as u64,
            };
            directed + 1
        }
        (KeyColType::Char, LoadedKeyCol::Fixed(b)) => {
            let v = u16::from_le_bytes(b[row * 2..row * 2 + 2].try_into().unwrap());
            if v == 0 {
                return null_prefix_u64(k.null_order);
            }
            let directed = match k.direction {
                SortDirection::Asc => v as u64,
                SortDirection::Desc => (!v) as u64,
            };
            directed + 1
        }
        (KeyColType::I32, LoadedKeyCol::Fixed(b)) => {
            let v = i32::from_le_bytes(b[row * 4..row * 4 + 4].try_into().unwrap());
            if v == nulls::INT {
                return null_prefix_u64(k.null_order);
            }
            let ord = (v as u32) ^ 0x8000_0000;
            let directed = match k.direction {
                SortDirection::Asc => ord as u64,
                SortDirection::Desc => (!ord) as u64,
            };
            directed + 1
        }
        (KeyColType::U32, LoadedKeyCol::Fixed(b)) => {
            let v = u32::from_le_bytes(b[row * 4..row * 4 + 4].try_into().unwrap());
            if v == nulls::IPV4 as u32 {
                return null_prefix_u64(k.null_order);
            }
            let directed = match k.direction {
                SortDirection::Asc => v as u64,
                SortDirection::Desc => (!v) as u64,
            };
            directed + 1
        }
        (KeyColType::F32, LoadedKeyCol::Fixed(b)) => {
            let f = f32::from_le_bytes(b[row * 4..row * 4 + 4].try_into().unwrap());
            if !f.is_finite() {
                return null_prefix_u64(k.null_order);
            }
            let bits = (if f == 0.0 { 0.0f32 } else { f }).to_bits();
            let ord = bits ^ (((bits as i32) >> 31) as u32 | 0x8000_0000);
            let directed = match k.direction {
                SortDirection::Asc => ord as u64,
                SortDirection::Desc => (!ord) as u64,
            };
            directed + 1
        }
        (KeyColType::I64, LoadedKeyCol::Fixed(b)) => {
            let v = i64::from_le_bytes(b[row * 8..row * 8 + 8].try_into().unwrap());
            if v == nulls::LONG {
                return null_prefix_u64(k.null_order);
            }
            let ord = (v as u64) ^ SIGN_U64; // strictly in 1..=u64::MAX
            match (k.direction, k.null_order) {
                (SortDirection::Asc, NullOrder::NullsFirst) => ord,
                (SortDirection::Asc, NullOrder::NullsLast) => ord - 1,
                (SortDirection::Desc, NullOrder::NullsFirst) => (!ord) + 1,
                (SortDirection::Desc, NullOrder::NullsLast) => !ord,
            }
        }
        (KeyColType::F64, LoadedKeyCol::Fixed(b)) => {
            let f = f64::from_le_bytes(b[row * 8..row * 8 + 8].try_into().unwrap());
            if !f.is_finite() {
                return null_prefix_u64(k.null_order);
            }
            let bits = (if f == 0.0 { 0.0f64 } else { f }).to_bits();
            // Finite IEEE-754 mapped order lies strictly within (0, u64::MAX).
            let ord = bits ^ (((bits as i64) >> 63) as u64 | SIGN_U64);
            dir_prefix_u64(ord, k.direction)
        }
        (KeyColType::GeoByte, LoadedKeyCol::Fixed(b)) => {
            let v = b[row] as i8;
            if v == nulls::GEOHASH_BYTE {
                return null_prefix_u64(k.null_order);
            }
            let ord = (v as u8) ^ 0x80;
            let directed = match k.direction {
                SortDirection::Asc => ord as u64,
                SortDirection::Desc => (!ord) as u64,
            };
            directed + 1
        }
        (KeyColType::GeoShort, LoadedKeyCol::Fixed(b)) => {
            let v = i16::from_le_bytes(b[row * 2..row * 2 + 2].try_into().unwrap());
            if v == nulls::GEOHASH_SHORT {
                return null_prefix_u64(k.null_order);
            }
            let ord = (v as u16) ^ 0x8000;
            let directed = match k.direction {
                SortDirection::Asc => ord as u64,
                SortDirection::Desc => (!ord) as u64,
            };
            directed + 1
        }
        (KeyColType::GeoInt, LoadedKeyCol::Fixed(b)) => {
            let v = i32::from_le_bytes(b[row * 4..row * 4 + 4].try_into().unwrap());
            if v == nulls::GEOHASH_INT {
                return null_prefix_u64(k.null_order);
            }
            let ord = (v as u32) ^ 0x8000_0000;
            let directed = match k.direction {
                SortDirection::Asc => ord as u64,
                SortDirection::Desc => (!ord) as u64,
            };
            directed + 1
        }
        (KeyColType::GeoLong, LoadedKeyCol::Fixed(b)) => {
            let v = i64::from_le_bytes(b[row * 8..row * 8 + 8].try_into().unwrap());
            if v == nulls::GEOHASH_LONG {
                return null_prefix_u64(k.null_order);
            }
            // Non-null geohashes are >= 0, so `v as u64 ^ SIGN_U64` is in `SIGN_U64..=u64::MAX`,
            // or shift to `(v as u64) + 1` in `1..=i64::MAX as u64 + 1` (strictly within (0, u64::MAX)).
            let ord = (v as u64) ^ SIGN_U64;
            let shifted = ord >> 1; // strictly in 0..SIGN_U64, shift +1 -> (0, u64::MAX)
            match k.direction {
                SortDirection::Asc => shifted + 1,
                SortDirection::Desc => (!shifted) - 1,
            }
        }
        (KeyColType::Uuid, LoadedKeyCol::Fixed(b)) => {
            let lo = u64::from_le_bytes(b[row * 16..row * 16 + 8].try_into().unwrap());
            let hi = u64::from_le_bytes(b[row * 16 + 8..row * 16 + 16].try_into().unwrap());
            if lo == SIGN_U64 && hi == SIGN_U64 {
                return null_prefix_u64(k.null_order);
            }
            dir_prefix_u64(hi, k.direction)
        }
        (KeyColType::Long128, LoadedKeyCol::Fixed(b)) => {
            let lo = u64::from_le_bytes(b[row * 16..row * 16 + 8].try_into().unwrap());
            let hi = u64::from_le_bytes(b[row * 16 + 8..row * 16 + 16].try_into().unwrap());
            if lo == SIGN_U64 && hi == SIGN_U64 {
                return null_prefix_u64(k.null_order);
            }
            dir_prefix_u64(hi ^ SIGN_U64, k.direction)
        }
        (KeyColType::Long256, LoadedKeyCol::Fixed(b)) => {
            let base = row * 32;
            let w0 = u64::from_le_bytes(b[base..base + 8].try_into().unwrap());
            let w1 = u64::from_le_bytes(b[base + 8..base + 16].try_into().unwrap());
            let w2 = u64::from_le_bytes(b[base + 16..base + 24].try_into().unwrap());
            let w3 = u64::from_le_bytes(b[base + 24..base + 32].try_into().unwrap());
            if w0 == SIGN_U64 && w1 == SIGN_U64 && w2 == SIGN_U64 && w3 == SIGN_U64 {
                return null_prefix_u64(k.null_order);
            }
            dir_prefix_u64(w3, k.direction)
        }
        (KeyColType::Decimal128, LoadedKeyCol::Fixed(b)) => {
            let hi = i64::from_le_bytes(b[row * 16..row * 16 + 8].try_into().unwrap());
            let lo = u64::from_le_bytes(b[row * 16 + 8..row * 16 + 16].try_into().unwrap());
            if hi == i64::MIN && lo == 0 {
                return null_prefix_u64(k.null_order);
            }
            dir_prefix_u64((hi as u64) ^ SIGN_U64, k.direction)
        }
        (KeyColType::Decimal256, LoadedKeyCol::Fixed(b)) => {
            let base = row * 32;
            let hh = i64::from_le_bytes(b[base..base + 8].try_into().unwrap());
            let hi = u64::from_le_bytes(b[base + 8..base + 16].try_into().unwrap());
            let lo = u64::from_le_bytes(b[base + 16..base + 24].try_into().unwrap());
            let ll = u64::from_le_bytes(b[base + 24..base + 32].try_into().unwrap());
            if hh == i64::MIN && hi == 0 && lo == 0 && ll == 0 {
                return null_prefix_u64(k.null_order);
            }
            dir_prefix_u64((hh as u64) ^ SIGN_U64, k.direction)
        }
        (KeyColType::Varchar, LoadedKeyCol::Varchar { aux, data }) => {
            match decode_varchar_key(aux, data, row) {
                None => null_prefix_u64(k.null_order),
                Some(s) => dir_prefix_u64(be_u64_prefix(s), k.direction),
            }
        }
        (KeyColType::String, LoadedKeyCol::Varlen { aux, data }) => {
            match decode_string_key(aux, data, row) {
                None => null_prefix_u64(k.null_order),
                Some(s) => dir_prefix_u64(utf16_u64_prefix(s), k.direction),
            }
        }
        (KeyColType::Binary, LoadedKeyCol::Varlen { aux, data }) => {
            match decode_binary_key(aux, data, row) {
                None => null_prefix_u64(k.null_order),
                Some(s) => dir_prefix_u64(be_u64_prefix(s), k.direction),
            }
        }
        _ => unreachable!("CompositeKeyBlock layout must match CompositeKeySpec"),
    }
}

#[allow(clippy::too_many_arguments)]
fn load_varlen_aux_and_data(
    source: BlockSource<'_>,
    payload_base: u64,
    row_count: usize,
    entry: ColDirEntry,
    io_scratch: &mut AcVec<u8>,
    raw_scratch: &mut AcVec<u8>,
    out_aux: &mut AcVec<i64>,
    out_data: &mut AcVec<u8>,
) -> SpillResult<()> {
    read_and_decompress_from_source(
        source,
        payload_base,
        entry.aux_rel_off,
        entry.aux_comp_tagged,
        entry.aux_raw_len,
        io_scratch,
        raw_scratch,
    )?;
    let needed_aux = (row_count + 1)
        .checked_mul(8)
        .ok_or_else(|| SpillError::invalid_layout("varlen key aux size overflow"))?;
    if raw_scratch.len() < needed_aux {
        return Err(SpillError::invalid_layout(format!(
            "corrupt spill varlen key aux len {} < expected {}",
            raw_scratch.len(),
            needed_aux
        )));
    }
    read_and_decompress_from_source(
        source,
        payload_base,
        entry.data_rel_off,
        entry.data_comp_tagged,
        entry.data_raw_len,
        io_scratch,
        out_data,
    )?;

    out_aux.clear();
    out_aux
        .reserve(row_count + 1)
        .map_err(|_| SpillError::out_of_memory())?;
    let data_len = out_data.len() as i64;
    let mut prev = 0i64;
    for (idx, chunk) in raw_scratch[..needed_aux]
        .as_chunks::<8>()
        .0
        .iter()
        .enumerate()
    {
        let off = i64::from_le_bytes(*chunk);
        if off < 0 || off > data_len || (idx > 0 && off < prev) {
            return Err(SpillError::invalid_layout(format!(
                "corrupt spill varlen key offset {} at idx {} (prev {}, data_len {})",
                off, idx, prev, data_len
            )));
        }
        prev = off;
        out_aux.push(off).map_err(|_| SpillError::out_of_memory())?;
    }
    Ok(())
}

#[inline(always)]
fn apply_dir(ord: Ordering, dir: SortDirection) -> Ordering {
    match dir {
        SortDirection::Asc => ord,
        SortDirection::Desc => ord.reverse(),
    }
}

#[inline(always)]
fn cmp_nullable<T>(
    a: Option<T>,
    b: Option<T>,
    dir: SortDirection,
    null_order: NullOrder,
    cmp_val: impl FnOnce(T, T) -> Ordering,
) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => match null_order {
            NullOrder::NullsFirst => Ordering::Less,
            NullOrder::NullsLast => Ordering::Greater,
        },
        (Some(_), None) => match null_order {
            NullOrder::NullsFirst => Ordering::Greater,
            NullOrder::NullsLast => Ordering::Less,
        },
        (Some(av), Some(bv)) => apply_dir(cmp_val(av, bv), dir),
    }
}

#[inline(always)]
fn decode_varchar_key<'a>(aux: &'a [u8], data: &'a [u8], row: usize) -> Option<&'a [u8]> {
    let e = &aux[row * VARCHAR_AUX_ENTRY_BYTES..(row + 1) * VARCHAR_AUX_ENTRY_BYTES];
    if (e[0] & VARCHAR_HEADER_FLAG_NULL) != 0 {
        return None;
    }
    if (e[0] & VARCHAR_HEADER_FLAG_INLINED) != 0 {
        let len = (e[0] >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
        return Some(&e[1..1 + len]);
    }
    let hdr = u32::from_le_bytes(e[0..4].try_into().unwrap());
    let len = (hdr >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
    let off = (u64::from_le_bytes(e[8..16].try_into().unwrap()) >> 16) as usize;
    Some(&data[off..off + len])
}

#[inline(always)]
fn decode_string_key<'a>(aux: &[i64], data: &'a [u8], row: usize) -> Option<&'a [u8]> {
    let s = aux[row] as usize;
    let e = aux[row + 1] as usize;
    let char_len = i32::from_le_bytes(data[s..s + 4].try_into().unwrap());
    if char_len < 0 {
        None
    } else {
        Some(&data[s + 4..e])
    }
}

#[inline(always)]
fn decode_binary_key<'a>(aux: &[i64], data: &'a [u8], row: usize) -> Option<&'a [u8]> {
    let s = aux[row] as usize;
    let e = aux[row + 1] as usize;
    let byte_len = i64::from_le_bytes(data[s..s + 8].try_into().unwrap());
    if byte_len < 0 {
        None
    } else {
        Some(&data[s + 8..e])
    }
}

#[inline]
fn cmp_utf16_le(a: &[u8], b: &[u8]) -> Ordering {
    for (ca, cb) in a.as_chunks::<2>().0.iter().zip(b.as_chunks::<2>().0.iter()) {
        let ua = u16::from_le_bytes(*ca);
        let ub = u16::from_le_bytes(*cb);
        let ord = ua.cmp(&ub);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

#[inline]
fn cmp_loaded_key_col(
    k: &KeyColumn,
    a_col: &LoadedKeyCol,
    a_row: usize,
    b_col: &LoadedKeyCol,
    b_row: usize,
) -> Ordering {
    match (k.col_type, a_col, b_col) {
        (KeyColType::Bool, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            apply_dir((a[a_row] != 0).cmp(&(b[b_row] != 0)), k.direction)
        }
        (KeyColType::I8, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            apply_dir((a[a_row] as i8).cmp(&(b[b_row] as i8)), k.direction)
        }
        (KeyColType::I16, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = i16::from_le_bytes(a[a_row * 2..a_row * 2 + 2].try_into().unwrap());
            let bv = i16::from_le_bytes(b[b_row * 2..b_row * 2 + 2].try_into().unwrap());
            apply_dir(av.cmp(&bv), k.direction)
        }
        (KeyColType::Decimal8, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = a[a_row] as i8;
            let bv = b[b_row] as i8;
            cmp_nullable(
                (av != i8::MIN).then_some(av),
                (bv != i8::MIN).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::Decimal16, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = i16::from_le_bytes(a[a_row * 2..a_row * 2 + 2].try_into().unwrap());
            let bv = i16::from_le_bytes(b[b_row * 2..b_row * 2 + 2].try_into().unwrap());
            cmp_nullable(
                (av != i16::MIN).then_some(av),
                (bv != i16::MIN).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::Char, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = u16::from_le_bytes(a[a_row * 2..a_row * 2 + 2].try_into().unwrap());
            let bv = u16::from_le_bytes(b[b_row * 2..b_row * 2 + 2].try_into().unwrap());
            cmp_nullable(
                (av != 0).then_some(av),
                (bv != 0).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::I32, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = i32::from_le_bytes(a[a_row * 4..a_row * 4 + 4].try_into().unwrap());
            let bv = i32::from_le_bytes(b[b_row * 4..b_row * 4 + 4].try_into().unwrap());
            cmp_nullable(
                (av != nulls::INT).then_some(av),
                (bv != nulls::INT).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::I64, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = i64::from_le_bytes(a[a_row * 8..a_row * 8 + 8].try_into().unwrap());
            let bv = i64::from_le_bytes(b[b_row * 8..b_row * 8 + 8].try_into().unwrap());
            cmp_nullable(
                (av != nulls::LONG).then_some(av),
                (bv != nulls::LONG).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::U32, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = u32::from_le_bytes(a[a_row * 4..a_row * 4 + 4].try_into().unwrap());
            let bv = u32::from_le_bytes(b[b_row * 4..b_row * 4 + 4].try_into().unwrap());
            let null_v = nulls::IPV4 as u32;
            cmp_nullable(
                (av != null_v).then_some(av),
                (bv != null_v).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::F32, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = f32::from_le_bytes(a[a_row * 4..a_row * 4 + 4].try_into().unwrap());
            let bv = f32::from_le_bytes(b[b_row * 4..b_row * 4 + 4].try_into().unwrap());
            let norm = |v: f32| if v == 0.0 { 0.0f32 } else { v };
            cmp_nullable(
                av.is_finite().then(|| norm(av)),
                bv.is_finite().then(|| norm(bv)),
                k.direction,
                k.null_order,
                |x, y| x.total_cmp(&y),
            )
        }
        (KeyColType::F64, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = f64::from_le_bytes(a[a_row * 8..a_row * 8 + 8].try_into().unwrap());
            let bv = f64::from_le_bytes(b[b_row * 8..b_row * 8 + 8].try_into().unwrap());
            let norm = |v: f64| if v == 0.0 { 0.0f64 } else { v };
            cmp_nullable(
                av.is_finite().then(|| norm(av)),
                bv.is_finite().then(|| norm(bv)),
                k.direction,
                k.null_order,
                |x, y| x.total_cmp(&y),
            )
        }
        (KeyColType::GeoByte, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = a[a_row] as i8;
            let bv = b[b_row] as i8;
            cmp_nullable(
                (av != nulls::GEOHASH_BYTE).then_some(av),
                (bv != nulls::GEOHASH_BYTE).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::GeoShort, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = i16::from_le_bytes(a[a_row * 2..a_row * 2 + 2].try_into().unwrap());
            let bv = i16::from_le_bytes(b[b_row * 2..b_row * 2 + 2].try_into().unwrap());
            cmp_nullable(
                (av != nulls::GEOHASH_SHORT).then_some(av),
                (bv != nulls::GEOHASH_SHORT).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::GeoInt, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = i32::from_le_bytes(a[a_row * 4..a_row * 4 + 4].try_into().unwrap());
            let bv = i32::from_le_bytes(b[b_row * 4..b_row * 4 + 4].try_into().unwrap());
            cmp_nullable(
                (av != nulls::GEOHASH_INT).then_some(av),
                (bv != nulls::GEOHASH_INT).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::GeoLong, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let av = i64::from_le_bytes(a[a_row * 8..a_row * 8 + 8].try_into().unwrap());
            let bv = i64::from_le_bytes(b[b_row * 8..b_row * 8 + 8].try_into().unwrap());
            cmp_nullable(
                (av != nulls::GEOHASH_LONG).then_some(av),
                (bv != nulls::GEOHASH_LONG).then_some(bv),
                k.direction,
                k.null_order,
                |x, y| x.cmp(&y),
            )
        }
        (KeyColType::Uuid, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let a_lo = u64::from_le_bytes(a[a_row * 16..a_row * 16 + 8].try_into().unwrap());
            let a_hi = u64::from_le_bytes(a[a_row * 16 + 8..a_row * 16 + 16].try_into().unwrap());
            let b_lo = u64::from_le_bytes(b[b_row * 16..b_row * 16 + 8].try_into().unwrap());
            let b_hi = u64::from_le_bytes(b[b_row * 16 + 8..b_row * 16 + 16].try_into().unwrap());
            let a_opt = (!(a_lo == SIGN_U64 && a_hi == SIGN_U64)).then_some((a_hi, a_lo));
            let b_opt = (!(b_lo == SIGN_U64 && b_hi == SIGN_U64)).then_some((b_hi, b_lo));
            cmp_nullable(a_opt, b_opt, k.direction, k.null_order, |x, y| x.cmp(&y))
        }
        (KeyColType::Long128, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let a_lo = u64::from_le_bytes(a[a_row * 16..a_row * 16 + 8].try_into().unwrap());
            let a_hi = i64::from_le_bytes(a[a_row * 16 + 8..a_row * 16 + 16].try_into().unwrap());
            let b_lo = u64::from_le_bytes(b[b_row * 16..b_row * 16 + 8].try_into().unwrap());
            let b_hi = i64::from_le_bytes(b[b_row * 16 + 8..b_row * 16 + 16].try_into().unwrap());
            let a_opt = (!(a_lo == SIGN_U64 && a_hi == i64::MIN)).then_some((a_hi, a_lo));
            let b_opt = (!(b_lo == SIGN_U64 && b_hi == i64::MIN)).then_some((b_hi, b_lo));
            cmp_nullable(a_opt, b_opt, k.direction, k.null_order, |x, y| x.cmp(&y))
        }
        (KeyColType::Long256, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let ab = a_row * 32;
            let bb = b_row * 32;
            let a0 = u64::from_le_bytes(a[ab..ab + 8].try_into().unwrap());
            let a1 = u64::from_le_bytes(a[ab + 8..ab + 16].try_into().unwrap());
            let a2 = u64::from_le_bytes(a[ab + 16..ab + 24].try_into().unwrap());
            let a3 = u64::from_le_bytes(a[ab + 24..ab + 32].try_into().unwrap());
            let b0 = u64::from_le_bytes(b[bb..bb + 8].try_into().unwrap());
            let b1 = u64::from_le_bytes(b[bb + 8..bb + 16].try_into().unwrap());
            let b2 = u64::from_le_bytes(b[bb + 16..bb + 24].try_into().unwrap());
            let b3 = u64::from_le_bytes(b[bb + 24..bb + 32].try_into().unwrap());
            let a_opt = (!(a0 == SIGN_U64 && a1 == SIGN_U64 && a2 == SIGN_U64 && a3 == SIGN_U64))
                .then_some((a3, a2, a1, a0));
            let b_opt = (!(b0 == SIGN_U64 && b1 == SIGN_U64 && b2 == SIGN_U64 && b3 == SIGN_U64))
                .then_some((b3, b2, b1, b0));
            cmp_nullable(a_opt, b_opt, k.direction, k.null_order, |x, y| x.cmp(&y))
        }
        (KeyColType::Decimal128, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let a_hi = i64::from_le_bytes(a[a_row * 16..a_row * 16 + 8].try_into().unwrap());
            let a_lo = u64::from_le_bytes(a[a_row * 16 + 8..a_row * 16 + 16].try_into().unwrap());
            let b_hi = i64::from_le_bytes(b[b_row * 16..b_row * 16 + 8].try_into().unwrap());
            let b_lo = u64::from_le_bytes(b[b_row * 16 + 8..b_row * 16 + 16].try_into().unwrap());
            let a_opt = (!(a_hi == i64::MIN && a_lo == 0)).then_some((a_hi, a_lo));
            let b_opt = (!(b_hi == i64::MIN && b_lo == 0)).then_some((b_hi, b_lo));
            cmp_nullable(a_opt, b_opt, k.direction, k.null_order, |x, y| x.cmp(&y))
        }
        (KeyColType::Decimal256, LoadedKeyCol::Fixed(a), LoadedKeyCol::Fixed(b)) => {
            let ab = a_row * 32;
            let bb = b_row * 32;
            let ahh = i64::from_le_bytes(a[ab..ab + 8].try_into().unwrap());
            let ahi = u64::from_le_bytes(a[ab + 8..ab + 16].try_into().unwrap());
            let alo = u64::from_le_bytes(a[ab + 16..ab + 24].try_into().unwrap());
            let all = u64::from_le_bytes(a[ab + 24..ab + 32].try_into().unwrap());
            let bhh = i64::from_le_bytes(b[bb..bb + 8].try_into().unwrap());
            let bhi = u64::from_le_bytes(b[bb + 8..bb + 16].try_into().unwrap());
            let blo = u64::from_le_bytes(b[bb + 16..bb + 24].try_into().unwrap());
            let bll = u64::from_le_bytes(b[bb + 24..bb + 32].try_into().unwrap());
            let a_opt = (!(ahh == i64::MIN && ahi == 0 && alo == 0 && all == 0))
                .then_some((ahh, ahi, alo, all));
            let b_opt = (!(bhh == i64::MIN && bhi == 0 && blo == 0 && bll == 0))
                .then_some((bhh, bhi, blo, bll));
            cmp_nullable(a_opt, b_opt, k.direction, k.null_order, |x, y| x.cmp(&y))
        }
        (
            KeyColType::Varchar,
            LoadedKeyCol::Varchar { aux: aa, data: ad },
            LoadedKeyCol::Varchar { aux: ba, data: bd },
        ) => cmp_nullable(
            decode_varchar_key(aa, ad, a_row),
            decode_varchar_key(ba, bd, b_row),
            k.direction,
            k.null_order,
            |x, y| x.cmp(y),
        ),
        (
            KeyColType::String,
            LoadedKeyCol::Varlen { aux: aa, data: ad },
            LoadedKeyCol::Varlen { aux: ba, data: bd },
        ) => cmp_nullable(
            decode_string_key(aa, ad, a_row),
            decode_string_key(ba, bd, b_row),
            k.direction,
            k.null_order,
            cmp_utf16_le,
        ),
        (
            KeyColType::Binary,
            LoadedKeyCol::Varlen { aux: aa, data: ad },
            LoadedKeyCol::Varlen { aux: ba, data: bd },
        ) => cmp_nullable(
            decode_binary_key(aa, ad, a_row),
            decode_binary_key(ba, bd, b_row),
            k.direction,
            k.null_order,
            |x, y| x.cmp(y),
        ),
        _ => unreachable!("CompositeKeyBlock layout must match CompositeKeySpec"),
    }
}
