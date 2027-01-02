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

//! Sort-key abstractions with inline L1-cache key storage for K-way merge.
//!
//! [`MergeKeySpec`] decouples [`super::SpillMergeCursor`] from any single column layout
//! without sacrificing hot-loop speed:
//! - Each active run loads ONLY the key column required for comparison into its
//!   allocator-tracked `Block`, keeping all non-key payload columns compressed until
//!   column-at-a-time materialization.
//! - Each loser-tree node caches a small `Copy` [`MergeKeySpec::Inline`] key:
//!   when [`MergeKeySpec::INLINE_EXACT`] is `true` ([`I64AscKey`]), LLVM
//!   dead-code-eliminates the `Block` comparison fallback completely so the
//!   loser-tree replay loop compares strictly in CPU registers with ZERO pointer
//!   indirection into `runs[]` or `Block`.

use std::cmp::Ordering;

use crate::allocator::{AcVec, QdbAllocator};
use crate::spill::store::{read_and_decompress_into_slice_from_source, BlockSource};
use crate::spill::{ColDirEntry, SpillError, SpillResult};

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
