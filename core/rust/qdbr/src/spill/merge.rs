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

//! Inline-key tournament loser-tree streaming K-way merge cursor and `O(1)`-block-RAM
//! column-at-a-time materializer.
//!
//! - [`SpillMergeCursor`] merges `R` sorted runs using a [`MergeKeySpec`]:
//!   - `R == 1`: zero-comparison sequential drain fast path.
//!   - `R >= 2`: L1-resident inline-key tournament loser tree doing strictly `ceil(log2(R))`
//!     comparisons per row with zero per-row allocations and deterministic tie-breaking
//!     by `(worker_id, run_seq)` (`run_idx` order).
//!     When `K::INLINE_EXACT == true`, LLVM eliminates the `Block` comparison fallback
//!     completely so the replay loop runs entirely in registers + L1 with zero pointer
//!     indirection. When `K::INLINE_EXACT == false`, an 8-byte order-preserving prefix
//!     resolves non-ties in registers before inspecting `Block`.
//! - [`GroupedPicks`] packs `(out_row, row_in_block)` contiguously by `slice_idx` once per
//!   chunk so [`SpillMergeCursor::materialize_column`] decompresses each active spill block
//!   at most once per column (`O(1)` block RAM), uses const-generic `1/2/4/8/16`-byte
//!   fixed scatter, and may run concurrently across Rayon workers.

use std::cmp::Ordering as CmpOrdering;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::allocator::{AcVec, QdbAllocator};
use crate::spill::key::MergeKeySpec;
use crate::spill::store::{
    read_and_decompress_from_source, read_block_header_from_source, BlockSource,
    BLOCK_HEADER_FIXED_BYTES, SPILL_MAX_BLOCK_RAW_BYTES,
};
use crate::spill::{
    ColDirEntry, SpillBlockMeta, SpillColKind, SpillError, SpillFileHandle, SpillResult,
    SpillRunMeta, ARRAY_AUX_ENTRY_BYTES, ARRAY_MAX_COLUMN_SIZE, COL_DIR_ENTRY_BYTES,
    VARCHAR_AUX_ENTRY_BYTES, VARCHAR_HEADER_FLAGS_WIDTH, VARCHAR_HEADER_FLAG_INLINED,
    VARCHAR_HEADER_FLAG_NULL, VARCHAR_MAX_COLUMN_SIZE,
};

const EMPTY_RUN: u32 = u32::MAX;
const ARRAY_OFFSET_MASK: u64 = (1u64 << 48) - 1;

/// Identifies one row picked during K-way merge: `(slice_idx, row_in_block)`.
#[derive(Clone, Copy, Debug)]
pub struct RowPick {
    pub slice_idx: u32,
    pub row_in_block: u32,
}

/// Describes one spilled block referenced by at least one [`RowPick`] in the current output chunk.
#[derive(Clone, Debug)]
pub struct ActiveBlockSlice {
    pub file_idx: usize,
    pub worker_id: usize,
    pub row_count: usize,
    pub payload_base: u64,
    pub col_dir: Vec<ColDirEntry>,
    pub(crate) ram_block: Option<(u64, Arc<AcVec<u8>>)>,
}

#[inline]
fn block_source_from_ram<'a>(
    files: &'a [SpillFileHandle],
    file_idx: usize,
    ram_block: &'a Option<(u64, Arc<AcVec<u8>>)>,
) -> BlockSource<'a> {
    match ram_block.as_ref() {
        Some((start_offset, buf)) => {
            BlockSource::Ram { start_offset: *start_offset, data: buf.as_slice() }
        }
        None => BlockSource::File(&files[file_idx]),
    }
}

#[inline]
fn trim_acvec_cap(buf: &mut AcVec<u8>, cap_bytes: usize) {
    buf.clear();
    if buf.capacity() > cap_bytes {
        let alloc = buf.allocator().clone();
        *buf = AcVec::new_in(alloc);
    }
}

/// Reusable slice-grouped row picks computed ONCE per K-way merge chunk and shared read-only
/// across all columns (including concurrently across Rayon worker threads).
///
/// Packs `(out_row, row_in_block)` contiguously by `slice_idx` via a 2-pass linear counting sort
/// so every column decompresses each active spill block strictly once (`O(1)` block RAM) without
/// repeating the counting sort per column.
#[derive(Default)]
pub struct GroupedPicks {
    slice_counts: Vec<u32>,
    slice_offsets: Vec<u32>,
    slice_cursors: Vec<u32>,
    /// Minimum required `ActiveBlockSlice::row_count` per slice (`max(row_in_block) + 1`, or `0`
    /// when a slice has no picks), verified in `materialize_column` so unsafe scatter remains
    /// bounds-checked even if a caller passes a mismatched `active_slices` slice.
    slice_min_rows: Vec<usize>,
    /// Packed `(out_row, row_in_block)` grouped contiguously by `slice_idx`.
    grouped_picks: Vec<(u32, u32)>,
    row_count: usize,
}

impl GroupedPicks {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Validates `picks` against `active_slices` and groups `(out_row, row_in_block)` pairs
    /// contiguously by `slice_idx`. Reuses internal allocations across chunks.
    pub fn build(
        &mut self,
        picks: &[RowPick],
        active_slices: &[ActiveBlockSlice],
    ) -> SpillResult<()> {
        self.row_count = 0;
        self.slice_counts.clear();
        self.slice_offsets.clear();
        self.slice_min_rows.clear();
        self.grouped_picks.clear();

        let row_count = picks.len();
        if row_count == 0 {
            return Ok(());
        }
        if row_count > u32::MAX as usize {
            return Err(SpillError::invalid_layout(format!(
                "spill merge chunk row_count {} exceeds u32::MAX",
                row_count
            )));
        }

        let slice_count = active_slices.len();
        self.slice_counts.resize(slice_count, 0);
        self.slice_min_rows.resize(slice_count, 0);
        for pick in picks {
            let s = pick.slice_idx as usize;
            let r = pick.row_in_block as usize;
            if s >= slice_count || r >= active_slices[s].row_count {
                self.slice_counts.clear();
                self.slice_min_rows.clear();
                return Err(SpillError::invalid_layout(format!(
                    "spill merge pick ({}, {}) out of bounds",
                    pick.slice_idx, pick.row_in_block
                )));
            }
            self.slice_counts[s] += 1;
            let min_rows = r + 1;
            if min_rows > self.slice_min_rows[s] {
                self.slice_min_rows[s] = min_rows;
            }
        }

        self.slice_offsets.resize(slice_count, 0);
        self.slice_cursors.clear();
        self.slice_cursors.resize(slice_count, 0);
        let mut running = 0u32;
        for s in 0..slice_count {
            self.slice_offsets[s] = running;
            self.slice_cursors[s] = running;
            running += self.slice_counts[s];
        }

        self.grouped_picks.resize(row_count, (0, 0));
        for (out_row, pick) in picks.iter().enumerate() {
            let s = pick.slice_idx as usize;
            let pos = self.slice_cursors[s] as usize;
            self.slice_cursors[s] = (pos + 1) as u32;
            self.grouped_picks[pos] = (out_row as u32, pick.row_in_block);
        }
        self.row_count = row_count;
        Ok(())
    }
}

/// Reusable per-worker `O(1)`-block scratch buffers for column-at-a-time decompression during
/// Phase 2 merge. Holds strictly ONE decompressed block (`one_data`/`one_aux`/`io_scratch`)
/// tracked by `QdbAllocator`, plus small varlen-only scratch, independent of how many runs or
/// active slices participate in the merge. Multiple worker threads can hold independent
/// [`MergeColScratch`] instances and call [`SpillMergeCursor::materialize_column`] concurrently
/// on a shared `&SpillMergeCursor` + `&GroupedPicks` with zero lock contention.
pub struct MergeColScratch {
    io_scratch: AcVec<u8>,
    one_data: AcVec<u8>,
    one_aux: AcVec<u8>,
    row_lens: Vec<u32>,
    row_dst_offs: Vec<u64>,
    grouped_src_offs: Vec<u32>,
    slice_has_data: Vec<bool>,
}

impl MergeColScratch {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            io_scratch: AcVec::new_in(allocator.clone()),
            one_data: AcVec::new_in(allocator.clone()),
            one_aux: AcVec::new_in(allocator),
            row_lens: Vec::new(),
            row_dst_offs: Vec::new(),
            grouped_src_offs: Vec::new(),
            slice_has_data: Vec::new(),
        }
    }
}

/// Compact loser-tree node caching the inline key (or 8-byte prefix) right beside `run`.
#[derive(Clone, Copy)]
struct TreeNode<I: Copy> {
    key: I,
    run: u32,
}

impl<I: Copy + Default> TreeNode<I> {
    #[inline(always)]
    fn empty() -> Self {
        Self { key: I::default(), run: EMPTY_RUN }
    }
}

struct RunStreamState<B> {
    file_idx: usize,
    worker_id: usize,
    blocks: Vec<SpillBlockMeta>,
    block_idx: usize,
    row_in_block: usize,
    block_rows: usize,
    key_block: B,
    col_dir: Vec<ColDirEntry>,
    ram_block: Option<(u64, Arc<AcVec<u8>>)>,
    /// Index in `active_slices` for the current block during the active `next_chunk` call, or `u32::MAX`.
    active_slice_id: u32,
}

/// Streaming K-way merge cursor over `R` sorted spill runs ordered by `K: MergeKeySpec`.
///
/// Key memory footprint is bounded to ONE active block's key columns per run (`K::Block`,
/// tracked by [`QdbAllocator`]); all non-key columns remain compressed until
/// [`SpillMergeCursor::materialize_column`].
pub struct SpillMergeCursor<K: MergeKeySpec> {
    files: Arc<Vec<SpillFileHandle>>,
    num_cols: usize,
    key_spec: K,
    allocator: QdbAllocator,
    consume_ram: bool,
    /// Ordered deterministically by `(worker_id, run_seq)` so `run_idx` itself defines
    /// exact stability tie-breaking.
    runs: Vec<RunStreamState<K::Block>>,
    /// Inline-key tournament loser tree of size `k = runs.len().next_power_of_two()` (when
    /// `runs.len() >= 2`): `tree[0]` holds the overall winner; `tree[1..k]` hold the loser
    /// at each internal match node.
    tree: Vec<TreeNode<K::Inline>>,
    tree_leaves: usize,
    header_scratch: Vec<u8>,
    io_scratch: AcVec<u8>,
    raw_scratch: AcVec<u8>,
    poisoned: bool,
}

const _: () = {
    fn assert_static_send<T: Send + 'static>() {}
    let _ = assert_static_send::<SpillMergeCursor<super::key::I64AscKey>>;
};

impl<K: MergeKeySpec> SpillMergeCursor<K> {
    /// Creates a streaming K-way merge cursor for `run_inputs` ordered by `key_spec`.
    /// `run_inputs` carries `(file_idx, SpillRunMeta)` which are deterministically ordered
    /// by `(worker_id, run_seq)` for stable tie-breaking. Does NOT consume RAM blocks.
    pub fn new(
        files: Arc<Vec<SpillFileHandle>>,
        num_cols: usize,
        key_spec: K,
        run_inputs: Vec<(usize, SpillRunMeta)>,
        allocator: QdbAllocator,
    ) -> SpillResult<Self> {
        Self::new_inner(files, num_cols, key_spec, run_inputs, allocator, false)
    }

    /// Creates a streaming K-way merge cursor that consumes each checked-out RAM block from
    /// [`SpillFileHandle`] on first load, allowing spill RSS to drop monotonically as blocks
    /// are merged and materialized.
    pub fn new_consuming(
        files: Arc<Vec<SpillFileHandle>>,
        num_cols: usize,
        key_spec: K,
        run_inputs: Vec<(usize, SpillRunMeta)>,
        allocator: QdbAllocator,
    ) -> SpillResult<Self> {
        Self::new_inner(files, num_cols, key_spec, run_inputs, allocator, true)
    }

    fn new_inner(
        files: Arc<Vec<SpillFileHandle>>,
        num_cols: usize,
        key_spec: K,
        mut run_inputs: Vec<(usize, SpillRunMeta)>,
        allocator: QdbAllocator,
        consume_ram: bool,
    ) -> SpillResult<Self> {
        if num_cols == 0 {
            return Err(SpillError::invalid_layout(
                "SpillMergeCursor requires num_cols > 0",
            ));
        }
        key_spec.validate(num_cols)?;
        run_inputs.sort_by_key(|(file_idx, meta)| (meta.worker_id, meta.run_seq, *file_idx));

        let mut header_scratch = Vec::new();
        let mut io_scratch = AcVec::new_in(allocator.clone());
        let mut raw_scratch = AcVec::new_in(allocator.clone());
        let mut runs = Vec::with_capacity(run_inputs.len());

        for (file_idx, meta) in run_inputs {
            if meta.blocks.is_empty() {
                continue;
            }
            if file_idx >= files.len() {
                return Err(SpillError::invalid_layout(format!(
                    "spill run file_idx {} >= files len {}",
                    file_idx,
                    files.len()
                )));
            }
            let block0 = &meta.blocks[0];
            let ram_block = files[file_idx].checkout_ram_block(block0.file_offset, consume_ram)?;
            let source = block_source_from_ram(&files, file_idx, &ram_block);
            let mut col_dir = Vec::new();
            let payload_base = read_block_header_from_source(
                source,
                block0,
                num_cols,
                &mut header_scratch,
                &mut col_dir,
            )?;
            let mut key_block = key_spec.new_block(&allocator);
            key_spec.load_block_from_source(
                source,
                payload_base,
                block0.row_count as usize,
                &col_dir,
                &mut io_scratch,
                &mut raw_scratch,
                &mut key_block,
            )?;
            runs.push(RunStreamState {
                file_idx,
                worker_id: meta.worker_id as usize,
                block_rows: block0.row_count as usize,
                blocks: meta.blocks,
                block_idx: 0,
                row_in_block: 0,
                key_block,
                col_dir,
                ram_block,
                active_slice_id: u32::MAX,
            });
        }

        if runs.len() >= u32::MAX as usize {
            return Err(SpillError::invalid_layout(
                "spill merge run count exceeds u32::MAX - 1",
            ));
        }

        let (tree, tree_leaves) = if runs.len() >= 2 {
            let k = runs.len().next_power_of_two();
            let mut tree = vec![TreeNode::empty(); k];
            let mut winners = vec![TreeNode::empty(); k];
            let leaf_node = |leaf: usize| -> TreeNode<K::Inline> {
                if leaf < runs.len() {
                    TreeNode {
                        key: key_spec.inline_key(&runs[leaf].key_block, 0),
                        run: leaf as u32,
                    }
                } else {
                    TreeNode::empty()
                }
            };
            for p in (1..k).rev() {
                let left = if 2 * p >= k {
                    leaf_node(2 * p - k)
                } else {
                    winners[2 * p]
                };
                let right = if 2 * p + 1 >= k {
                    leaf_node(2 * p + 1 - k)
                } else {
                    winners[2 * p + 1]
                };
                if node_is_better(&key_spec, &runs, left, right) {
                    winners[p] = left;
                    tree[p] = right;
                } else {
                    winners[p] = right;
                    tree[p] = left;
                }
            }
            tree[0] = winners[1];
            (tree, k)
        } else {
            (Vec::new(), 0)
        };

        Ok(Self {
            files,
            num_cols,
            key_spec,
            allocator,
            consume_ram,
            runs,
            tree,
            tree_leaves,
            header_scratch,
            io_scratch,
            raw_scratch,
            poisoned: false,
        })
    }

    /// Merges up to `max_rows` next rows in key order, populating `picks` and `active_slices`
    /// for subsequent column-at-a-time materialization.
    ///
    /// Returns the number of rows produced (`0` when all runs are exhausted).
    pub fn next_chunk(
        &mut self,
        max_rows: usize,
        picks: &mut Vec<RowPick>,
        active_slices: &mut Vec<ActiveBlockSlice>,
        cancel_flag: Option<&AtomicBool>,
    ) -> SpillResult<usize> {
        self.next_chunk_with(max_rows, picks, active_slices, cancel_flag, |_, _| Ok(()))
    }

    /// Merges up to `max_rows` next rows in key order, invoking `on_pick(&key_block, row_in_block)`
    /// for each selected row.
    ///
    /// Callers whose key column is also an output column (for example designated timestamps)
    /// can copy the already-decompressed key values inside `on_pick` and skip calling
    /// [`SpillMergeCursor::materialize_column`] for that column.
    pub fn next_chunk_with<F>(
        &mut self,
        max_rows: usize,
        picks: &mut Vec<RowPick>,
        active_slices: &mut Vec<ActiveBlockSlice>,
        cancel_flag: Option<&AtomicBool>,
        mut on_pick: F,
    ) -> SpillResult<usize>
    where
        F: FnMut(&K::Block, usize) -> SpillResult<()>,
    {
        picks.clear();
        active_slices.clear();
        if self.poisoned {
            return Err(SpillError::invalid_layout(
                "SpillMergeCursor cannot be polled after an error",
            ));
        }
        if max_rows == 0 || self.runs.is_empty() {
            return Ok(0);
        }

        let header_len = (BLOCK_HEADER_FIXED_BYTES + self.num_cols * COL_DIR_ENTRY_BYTES) as u64;

        // Single-run zero-comparison fast path.
        if self.runs.len() == 1 {
            let run = &mut self.runs[0];
            if run.block_idx >= run.blocks.len() {
                return Ok(0);
            }
            run.active_slice_id = u32::MAX;
            picks.reserve(max_rows);
            let mut produced = 0usize;
            while produced < max_rows && run.block_idx < run.blocks.len() {
                if run.active_slice_id == u32::MAX {
                    let slice_id = active_slices.len() as u32;
                    let block = &run.blocks[run.block_idx];
                    active_slices.push(ActiveBlockSlice {
                        file_idx: run.file_idx,
                        worker_id: run.worker_id,
                        row_count: block.row_count as usize,
                        payload_base: block.file_offset + header_len,
                        col_dir: run.col_dir.clone(),
                        ram_block: run.ram_block.as_ref().map(|(off, b)| (*off, Arc::clone(b))),
                    });
                    run.active_slice_id = slice_id;
                }
                let slice_id = run.active_slice_id;
                let avail = (run.block_rows - run.row_in_block).min(max_rows - produced);
                for _ in 0..avail {
                    if (produced & 4095) == 0 {
                        if let Some(flag) = cancel_flag {
                            if flag.load(Ordering::Relaxed) {
                                return Err(SpillError::cancelled(
                                    "columnar K-way merge cancelled",
                                ));
                            }
                        }
                    }
                    let row = run.row_in_block;
                    on_pick(&run.key_block, row)?;
                    picks.push(RowPick { slice_idx: slice_id, row_in_block: row as u32 });
                    run.row_in_block = row + 1;
                    produced += 1;
                }
                if run.row_in_block >= run.block_rows {
                    run.block_idx += 1;
                    run.row_in_block = 0;
                    run.block_rows = 0;
                    run.active_slice_id = u32::MAX;
                    run.ram_block = None;
                    if run.block_idx < run.blocks.len() {
                        let next_block = &run.blocks[run.block_idx];
                        let next_ram = match self.files[run.file_idx]
                            .checkout_ram_block(next_block.file_offset, self.consume_ram)
                        {
                            Ok(rb) => rb,
                            Err(err) => {
                                self.poisoned = true;
                                return Err(err);
                            }
                        };
                        let source = block_source_from_ram(&self.files, run.file_idx, &next_ram);
                        let payload_base = match read_block_header_from_source(
                            source,
                            next_block,
                            self.num_cols,
                            &mut self.header_scratch,
                            &mut run.col_dir,
                        ) {
                            Ok(base) => base,
                            Err(err) => {
                                self.poisoned = true;
                                return Err(err);
                            }
                        };
                        if let Err(err) = self.key_spec.load_block_from_source(
                            source,
                            payload_base,
                            next_block.row_count as usize,
                            &run.col_dir,
                            &mut self.io_scratch,
                            &mut self.raw_scratch,
                            &mut run.key_block,
                        ) {
                            self.poisoned = true;
                            return Err(err);
                        }
                        run.ram_block = next_ram;
                        run.block_rows = next_block.row_count as usize;
                    } else {
                        self.key_spec
                            .release_block(&mut run.key_block, &self.allocator);
                        run.col_dir = Vec::new();
                    }
                }
            }
            return Ok(produced);
        }

        // Multi-run inline-key tournament loser-tree merge path (`runs.len() >= 2`).
        if self.tree[0].run == EMPTY_RUN {
            return Ok(0);
        }
        for run in &mut self.runs {
            run.active_slice_id = u32::MAX;
        }
        picks.reserve(max_rows);

        let mut produced = 0usize;
        while produced < max_rows {
            if (produced & 4095) == 0 {
                if let Some(flag) = cancel_flag {
                    if flag.load(Ordering::Relaxed) {
                        return Err(SpillError::cancelled("columnar K-way merge cancelled"));
                    }
                }
            }
            let win_idx = self.tree[0].run;
            if win_idx == EMPTY_RUN {
                break;
            }
            let run = &mut self.runs[win_idx as usize];
            let row = run.row_in_block;
            on_pick(&run.key_block, row)?;

            if run.active_slice_id == u32::MAX {
                let slice_id = active_slices.len() as u32;
                let block = &run.blocks[run.block_idx];
                active_slices.push(ActiveBlockSlice {
                    file_idx: run.file_idx,
                    worker_id: run.worker_id,
                    row_count: block.row_count as usize,
                    payload_base: block.file_offset + header_len,
                    col_dir: run.col_dir.clone(),
                    ram_block: run.ram_block.as_ref().map(|(off, b)| (*off, Arc::clone(b))),
                });
                run.active_slice_id = slice_id;
            }
            let slice_id = run.active_slice_id;
            picks.push(RowPick { slice_idx: slice_id, row_in_block: row as u32 });
            produced += 1;

            run.row_in_block = row + 1;
            let mut cur = if run.row_in_block < run.block_rows {
                TreeNode {
                    key: self.key_spec.inline_key(&run.key_block, run.row_in_block),
                    run: win_idx,
                }
            } else {
                run.block_idx += 1;
                run.row_in_block = 0;
                run.block_rows = 0;
                run.active_slice_id = u32::MAX;
                run.ram_block = None;
                if run.block_idx < run.blocks.len() {
                    let next_block = &run.blocks[run.block_idx];
                    let next_ram = match self.files[run.file_idx]
                        .checkout_ram_block(next_block.file_offset, self.consume_ram)
                    {
                        Ok(rb) => rb,
                        Err(err) => {
                            self.tree[0] = TreeNode::empty();
                            self.poisoned = true;
                            return Err(err);
                        }
                    };
                    let source = block_source_from_ram(&self.files, run.file_idx, &next_ram);
                    let payload_base = match read_block_header_from_source(
                        source,
                        next_block,
                        self.num_cols,
                        &mut self.header_scratch,
                        &mut run.col_dir,
                    ) {
                        Ok(base) => base,
                        Err(err) => {
                            self.tree[0] = TreeNode::empty();
                            self.poisoned = true;
                            return Err(err);
                        }
                    };
                    if let Err(err) = self.key_spec.load_block_from_source(
                        source,
                        payload_base,
                        next_block.row_count as usize,
                        &run.col_dir,
                        &mut self.io_scratch,
                        &mut self.raw_scratch,
                        &mut run.key_block,
                    ) {
                        self.tree[0] = TreeNode::empty();
                        self.poisoned = true;
                        return Err(err);
                    }
                    run.ram_block = next_ram;
                    run.block_rows = next_block.row_count as usize;
                    TreeNode {
                        key: self.key_spec.inline_key(&run.key_block, 0),
                        run: win_idx,
                    }
                } else {
                    self.key_spec
                        .release_block(&mut run.key_block, &self.allocator);
                    run.col_dir = Vec::new();
                    TreeNode::empty()
                }
            };

            // Replay the inline-key loser tree from leaf `win_idx` up to root `tree[0]`.
            let mut p = (self.tree_leaves + win_idx as usize) >> 1;
            while p > 0 {
                let opp = self.tree[p];
                if !node_is_better(&self.key_spec, &self.runs, cur, opp) {
                    self.tree[p] = cur;
                    cur = opp;
                }
                p >>= 1;
            }
            self.tree[0] = cur;
        }

        Ok(produced)
    }

    /// Decompresses ONLY `col_idx` ONE block at a time (`O(1)` block RAM regardless of
    /// `active_slices.len()`) and gathers `grouped_picks.row_count` rows into the caller's output
    /// column buffers, optionally applying per-worker `i32` symbol remapping
    /// (`worker_sym_remaps[worker_id]`).
    ///
    /// Thread-safe on `&self`: multiple Rayon workers may invoke this concurrently for distinct
    /// columns sharing the same `&GroupedPicks` and `&[ActiveBlockSlice]`.
    #[allow(clippy::too_many_arguments)]
    pub fn materialize_column(
        &self,
        col_idx: usize,
        kind: SpillColKind,
        grouped_picks: &GroupedPicks,
        active_slices: &[ActiveBlockSlice],
        worker_sym_remaps: Option<&[Option<AcVec<i32>>]>,
        out_data: &mut AcVec<u8>,
        out_aux: &mut AcVec<u8>,
        out_aux_i64: &mut AcVec<i64>,
        scratch: &mut MergeColScratch,
        cancel_flag: Option<&AtomicBool>,
    ) -> SpillResult<()> {
        if col_idx >= self.num_cols {
            return Err(SpillError::invalid_layout(format!(
                "materialize_column col_idx {} >= num_cols {}",
                col_idx, self.num_cols
            )));
        }
        let row_count = grouped_picks.row_count;
        if row_count == 0 {
            out_data.clear();
            out_aux.clear();
            out_aux_i64.clear();
            if matches!(kind, SpillColKind::String | SpillColKind::Binary) {
                out_aux_i64
                    .push(0i64)
                    .map_err(|_| SpillError::out_of_memory())?;
            }
            return Ok(());
        }

        let slice_count = active_slices.len();
        if grouped_picks.slice_counts.len() != slice_count {
            return Err(SpillError::invalid_layout(format!(
                "spill grouped picks slice count {} != active slices {}",
                grouped_picks.slice_counts.len(),
                slice_count
            )));
        }

        match kind {
            SpillColKind::Fixed { elem_size } => {
                if elem_size == 0 {
                    return Err(SpillError::invalid_layout(
                        "materialize_column fixed elem_size == 0",
                    ));
                }
                out_data.clear();
                let total_bytes = row_count
                    .checked_mul(elem_size)
                    .ok_or_else(SpillError::out_of_memory)?;
                out_data
                    .resize(total_bytes, 0)
                    .map_err(|_| SpillError::out_of_memory())?;

                for (s, slice) in active_slices.iter().enumerate() {
                    let cnt = grouped_picks.slice_counts[s] as usize;
                    if cnt == 0 {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(SpillError::cancelled("columnar K-way merge cancelled"));
                        }
                    }
                    let entry = self.validate_slice_access(
                        s,
                        slice,
                        grouped_picks.slice_min_rows[s],
                        col_idx,
                    )?;
                    read_and_decompress_from_source(
                        block_source_from_ram(&self.files, slice.file_idx, &slice.ram_block),
                        slice.payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_data,
                    )?;
                    let needed = slice.row_count.checked_mul(elem_size).ok_or_else(|| {
                        SpillError::invalid_layout("spill fixed block byte size overflow")
                    })?;
                    if scratch.one_data.len() < needed {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill fixed column payload: len {} < expected {}",
                            scratch.one_data.len(),
                            needed
                        )));
                    }

                    let off = grouped_picks.slice_offsets[s] as usize;
                    let slice_picks = &grouped_picks.grouped_picks[off..off + cnt];
                    if let (4, Some(remaps)) = (elem_size, worker_sym_remaps) {
                        let remap_opt = remaps.get(slice.worker_id).and_then(|o| o.as_deref());
                        // SAFETY: `out_data.len() == row_count * 4`, `one_data.len() >= slice.row_count * 4`,
                        // `GroupedPicks::build` guarantees `out_row < row_count`, and
                        // `slice.row_count >= grouped_picks.slice_min_rows[s]` guarantees
                        // `row_in_block < slice.row_count`.
                        unsafe {
                            let src_base = scratch.one_data.as_ptr();
                            let dst_base = out_data.as_mut_ptr();
                            if let Some(remap) = remap_opt {
                                for &(out_row, row_in_block) in slice_picks {
                                    let k = ptr::read_unaligned(
                                        src_base.add((row_in_block as usize) * 4) as *const i32,
                                    );
                                    let out_k = if k >= 0 {
                                        let ku = k as usize;
                                        if ku >= remap.len() {
                                            return Err(SpillError::invalid_layout(format!(
                                                "spilled symbol key {} out of remap bounds {}",
                                                ku,
                                                remap.len()
                                            )));
                                        }
                                        remap[ku]
                                    } else {
                                        k
                                    };
                                    ptr::write_unaligned(
                                        dst_base.add((out_row as usize) * 4) as *mut i32,
                                        out_k,
                                    );
                                }
                            } else {
                                scatter_fixed_const::<4>(src_base, dst_base, slice_picks);
                            }
                        }
                    } else {
                        // SAFETY: `out_data.len() == row_count * elem_size`,
                        // `one_data.len() >= slice.row_count * elem_size`,
                        // `GroupedPicks::build` guarantees `out_row < row_count`, and
                        // `slice.row_count >= grouped_picks.slice_min_rows[s]` guarantees
                        // `row_in_block < slice.row_count`.
                        unsafe {
                            scatter_fixed(
                                scratch.one_data.as_ptr(),
                                out_data.as_mut_ptr(),
                                elem_size,
                                slice_picks,
                            );
                        }
                    }
                }
            }
            SpillColKind::Varchar => {
                out_aux.clear();
                out_data.clear();
                let total_aux_bytes = row_count
                    .checked_mul(VARCHAR_AUX_ENTRY_BYTES)
                    .ok_or_else(SpillError::out_of_memory)?;
                out_aux
                    .resize(total_aux_bytes, 0)
                    .map_err(|_| SpillError::out_of_memory())?;
                scratch.row_lens.clear();
                scratch.row_lens.resize(row_count, 0);
                scratch.grouped_src_offs.clear();
                scratch.grouped_src_offs.resize(row_count, 0);
                scratch.slice_has_data.clear();
                scratch.slice_has_data.resize(slice_count, false);

                // Pass 1: Decompress ONLY tiny aux buffers (one block at a time), copy
                // header/prefix/inlined bytes into `out_aux`, and record exact out-of-line lengths.
                for (s, slice) in active_slices.iter().enumerate() {
                    let cnt = grouped_picks.slice_counts[s] as usize;
                    if cnt == 0 {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(SpillError::cancelled("columnar K-way merge cancelled"));
                        }
                    }
                    let entry = self.validate_slice_access(
                        s,
                        slice,
                        grouped_picks.slice_min_rows[s],
                        col_idx,
                    )?;
                    read_and_decompress_from_source(
                        block_source_from_ram(&self.files, slice.file_idx, &slice.ram_block),
                        slice.payload_base,
                        entry.aux_rel_off,
                        entry.aux_comp_tagged,
                        entry.aux_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_aux,
                    )?;
                    let needed_aux = slice
                        .row_count
                        .checked_mul(VARCHAR_AUX_ENTRY_BYTES)
                        .ok_or_else(|| SpillError::invalid_layout("spill varchar aux overflow"))?;
                    if scratch.one_aux.len() < needed_aux {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill varchar aux payload: len {} < expected {}",
                            scratch.one_aux.len(),
                            needed_aux
                        )));
                    }

                    let off = grouped_picks.slice_offsets[s] as usize;
                    let mut slice_needs_data = false;
                    for gi in off..off + cnt {
                        let (out_row_u32, r_u32) = grouped_picks.grouped_picks[gi];
                        let out_row = out_row_u32 as usize;
                        let r = r_u32 as usize;
                        let src_entry = &scratch.one_aux
                            [r * VARCHAR_AUX_ENTRY_BYTES..(r + 1) * VARCHAR_AUX_ENTRY_BYTES];
                        out_aux[out_row * VARCHAR_AUX_ENTRY_BYTES
                            ..(out_row + 1) * VARCHAR_AUX_ENTRY_BYTES]
                            .copy_from_slice(src_entry);
                        if (src_entry[0] & (VARCHAR_HEADER_FLAG_NULL | VARCHAR_HEADER_FLAG_INLINED))
                            == 0
                        {
                            let hdr = u32::from_le_bytes(src_entry[0..4].try_into().unwrap());
                            let len = hdr >> VARCHAR_HEADER_FLAGS_WIDTH;
                            let hi_word = u64::from_le_bytes(src_entry[8..16].try_into().unwrap());
                            let old_off = hi_word >> 16;
                            if old_off.saturating_add(len as u64) > entry.data_raw_len as u64 {
                                return Err(SpillError::invalid_layout(format!(
                                    "corrupt spill varchar slice [{old_off}..+{len}] > data_raw_len {}",
                                    entry.data_raw_len
                                )));
                            }
                            scratch.row_lens[out_row] = len;
                            scratch.grouped_src_offs[gi] = old_off as u32;
                            if len > 0 {
                                slice_needs_data = true;
                            }
                        }
                    }
                    scratch.slice_has_data[s] = slice_needs_data;
                }

                // Prefix sum: compute strictly monotonic `out_data` offsets in exact `0..row_count` order.
                scratch.row_dst_offs.clear();
                scratch.row_dst_offs.reserve(row_count);
                let mut total_data: u64 = 0;
                for out_row in 0..row_count {
                    scratch.row_dst_offs.push(total_data);
                    let dst_entry = &mut out_aux[out_row * VARCHAR_AUX_ENTRY_BYTES
                        ..(out_row + 1) * VARCHAR_AUX_ENTRY_BYTES];
                    dst_entry[10..16].copy_from_slice(&total_data.to_le_bytes()[0..6]);
                    total_data = total_data
                        .checked_add(scratch.row_lens[out_row] as u64)
                        .ok_or_else(|| {
                            SpillError::invalid_layout("varchar column data size overflow")
                        })?;
                    if total_data >= VARCHAR_MAX_COLUMN_SIZE as u64 {
                        return Err(SpillError::invalid_layout(
                            "varchar column data size exceeds 48-bit limit",
                        ));
                    }
                }

                // Pass 2: Allocate `out_data` once to its exact final size and decompress ONLY
                // slices with out-of-line bytes, one block at a time.
                let total_data_usize =
                    usize::try_from(total_data).map_err(|_| SpillError::out_of_memory())?;
                out_data
                    .resize(total_data_usize, 0)
                    .map_err(|_| SpillError::out_of_memory())?;
                for (s, slice) in active_slices.iter().enumerate() {
                    if !scratch.slice_has_data[s] {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(SpillError::cancelled("columnar K-way merge cancelled"));
                        }
                    }
                    let entry = slice.col_dir[col_idx];
                    read_and_decompress_from_source(
                        block_source_from_ram(&self.files, slice.file_idx, &slice.ram_block),
                        slice.payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_data,
                    )?;
                    if scratch.one_data.len() != entry.data_raw_len as usize {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill varchar data payload: len {} != {}",
                            scratch.one_data.len(),
                            entry.data_raw_len
                        )));
                    }
                    let off = grouped_picks.slice_offsets[s] as usize;
                    let cnt = grouped_picks.slice_counts[s] as usize;
                    for gi in off..off + cnt {
                        let out_row = grouped_picks.grouped_picks[gi].0 as usize;
                        let len = scratch.row_lens[out_row] as usize;
                        if len == 0 {
                            continue;
                        }
                        let src_off = scratch.grouped_src_offs[gi] as usize;
                        let dst_off = scratch.row_dst_offs[out_row] as usize;
                        out_data[dst_off..dst_off + len]
                            .copy_from_slice(&scratch.one_data[src_off..src_off + len]);
                    }
                }
            }
            SpillColKind::Array => {
                out_aux.clear();
                out_data.clear();
                let total_aux_bytes = row_count
                    .checked_mul(ARRAY_AUX_ENTRY_BYTES)
                    .ok_or_else(SpillError::out_of_memory)?;
                out_aux
                    .resize(total_aux_bytes, 0)
                    .map_err(|_| SpillError::out_of_memory())?;
                scratch.row_lens.clear();
                scratch.row_lens.resize(row_count, 0);
                scratch.grouped_src_offs.clear();
                scratch.grouped_src_offs.resize(row_count, 0);
                scratch.slice_has_data.clear();
                scratch.slice_has_data.resize(slice_count, false);

                // Pass 1: Decompress aux buffers one block at a time, preserve reserved + size
                // bytes in `out_aux`, and record per-row byte lengths and source offsets.
                for (s, slice) in active_slices.iter().enumerate() {
                    let cnt = grouped_picks.slice_counts[s] as usize;
                    if cnt == 0 {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(SpillError::cancelled("columnar K-way merge cancelled"));
                        }
                    }
                    let entry = self.validate_slice_access(
                        s,
                        slice,
                        grouped_picks.slice_min_rows[s],
                        col_idx,
                    )?;
                    read_and_decompress_from_source(
                        block_source_from_ram(&self.files, slice.file_idx, &slice.ram_block),
                        slice.payload_base,
                        entry.aux_rel_off,
                        entry.aux_comp_tagged,
                        entry.aux_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_aux,
                    )?;
                    let needed_aux = slice
                        .row_count
                        .checked_mul(ARRAY_AUX_ENTRY_BYTES)
                        .ok_or_else(|| SpillError::invalid_layout("spill array aux overflow"))?;
                    if scratch.one_aux.len() < needed_aux {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill array aux payload: len {} < expected {}",
                            scratch.one_aux.len(),
                            needed_aux
                        )));
                    }

                    let off = grouped_picks.slice_offsets[s] as usize;
                    let mut slice_needs_data = false;
                    for gi in off..off + cnt {
                        let (out_row_u32, r_u32) = grouped_picks.grouped_picks[gi];
                        let out_row = out_row_u32 as usize;
                        let r = r_u32 as usize;
                        let src_entry = &scratch.one_aux
                            [r * ARRAY_AUX_ENTRY_BYTES..(r + 1) * ARRAY_AUX_ENTRY_BYTES];
                        out_aux[out_row * ARRAY_AUX_ENTRY_BYTES
                            ..(out_row + 1) * ARRAY_AUX_ENTRY_BYTES]
                            .copy_from_slice(src_entry);
                        let len = u32::from_le_bytes(src_entry[8..12].try_into().unwrap());
                        if len > 0 {
                            let old_off = u64::from_le_bytes(src_entry[0..8].try_into().unwrap())
                                & ARRAY_OFFSET_MASK;
                            if old_off.saturating_add(len as u64) > entry.data_raw_len as u64 {
                                return Err(SpillError::invalid_layout(format!(
                                    "corrupt spill array slice [{old_off}..+{len}] > data_raw_len {}",
                                    entry.data_raw_len
                                )));
                            }
                            scratch.row_lens[out_row] = len;
                            scratch.grouped_src_offs[gi] = old_off as u32;
                            slice_needs_data = true;
                        }
                    }
                    scratch.slice_has_data[s] = slice_needs_data;
                }

                // Prefix sum: rebase 48-bit offsets monotonically into `out_aux[0..6]`.
                scratch.row_dst_offs.clear();
                scratch.row_dst_offs.reserve(row_count);
                let mut total_data: u64 = 0;
                for out_row in 0..row_count {
                    scratch.row_dst_offs.push(total_data);
                    let dst_entry = &mut out_aux
                        [out_row * ARRAY_AUX_ENTRY_BYTES..(out_row + 1) * ARRAY_AUX_ENTRY_BYTES];
                    dst_entry[0..6].copy_from_slice(&total_data.to_le_bytes()[0..6]);
                    total_data = total_data
                        .checked_add(scratch.row_lens[out_row] as u64)
                        .ok_or_else(|| {
                            SpillError::invalid_layout("array column data size overflow")
                        })?;
                    if total_data >= ARRAY_MAX_COLUMN_SIZE as u64 {
                        return Err(SpillError::invalid_layout(
                            "array column data size exceeds 48-bit limit",
                        ));
                    }
                }

                // Pass 2: Allocate `out_data` once and scatter active slices one block at a time.
                let total_data_usize =
                    usize::try_from(total_data).map_err(|_| SpillError::out_of_memory())?;
                out_data
                    .resize(total_data_usize, 0)
                    .map_err(|_| SpillError::out_of_memory())?;
                for (s, slice) in active_slices.iter().enumerate() {
                    if !scratch.slice_has_data[s] {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(SpillError::cancelled("columnar K-way merge cancelled"));
                        }
                    }
                    let entry = slice.col_dir[col_idx];
                    read_and_decompress_from_source(
                        block_source_from_ram(&self.files, slice.file_idx, &slice.ram_block),
                        slice.payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_data,
                    )?;
                    if scratch.one_data.len() != entry.data_raw_len as usize {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill array data payload: len {} != {}",
                            scratch.one_data.len(),
                            entry.data_raw_len
                        )));
                    }
                    let off = grouped_picks.slice_offsets[s] as usize;
                    let cnt = grouped_picks.slice_counts[s] as usize;
                    for gi in off..off + cnt {
                        let out_row = grouped_picks.grouped_picks[gi].0 as usize;
                        let len = scratch.row_lens[out_row] as usize;
                        if len == 0 {
                            continue;
                        }
                        let src_off = scratch.grouped_src_offs[gi] as usize;
                        let dst_off = scratch.row_dst_offs[out_row] as usize;
                        out_data[dst_off..dst_off + len]
                            .copy_from_slice(&scratch.one_data[src_off..src_off + len]);
                    }
                }
            }
            SpillColKind::String | SpillColKind::Binary => {
                out_aux_i64.clear();
                out_data.clear();
                scratch.row_lens.clear();
                scratch.row_lens.resize(row_count, 0);
                scratch.grouped_src_offs.clear();
                scratch.grouped_src_offs.resize(row_count, 0);
                scratch.slice_has_data.clear();
                scratch.slice_has_data.resize(slice_count, false);

                // Pass 1: Decompress ONLY aux offsets one block at a time.
                for (s, slice) in active_slices.iter().enumerate() {
                    let cnt = grouped_picks.slice_counts[s] as usize;
                    if cnt == 0 {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(SpillError::cancelled("columnar K-way merge cancelled"));
                        }
                    }
                    let entry = self.validate_slice_access(
                        s,
                        slice,
                        grouped_picks.slice_min_rows[s],
                        col_idx,
                    )?;
                    read_and_decompress_from_source(
                        block_source_from_ram(&self.files, slice.file_idx, &slice.ram_block),
                        slice.payload_base,
                        entry.aux_rel_off,
                        entry.aux_comp_tagged,
                        entry.aux_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_aux,
                    )?;
                    let needed_aux = (slice.row_count + 1)
                        .checked_mul(8)
                        .ok_or_else(|| SpillError::invalid_layout("spill varlen aux overflow"))?;
                    if scratch.one_aux.len() < needed_aux {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill varlen aux payload: len {} < expected {}",
                            scratch.one_aux.len(),
                            needed_aux
                        )));
                    }

                    let off = grouped_picks.slice_offsets[s] as usize;
                    let mut slice_needs_data = false;
                    for gi in off..off + cnt {
                        let (out_row_u32, r_u32) = grouped_picks.grouped_picks[gi];
                        let out_row = out_row_u32 as usize;
                        let r = r_u32 as usize;
                        let start = i64::from_le_bytes(
                            scratch.one_aux[r * 8..(r + 1) * 8].try_into().unwrap(),
                        );
                        let end = i64::from_le_bytes(
                            scratch.one_aux[(r + 1) * 8..(r + 2) * 8]
                                .try_into()
                                .unwrap(),
                        );
                        if start < 0 || end < start || (end as u64) > entry.data_raw_len as u64 {
                            return Err(SpillError::invalid_layout(format!(
                                "corrupt spill varlen offset range [{start}..{end}] > data_raw_len {}",
                                entry.data_raw_len
                            )));
                        }
                        let len = (end - start) as u32;
                        scratch.row_lens[out_row] = len;
                        scratch.grouped_src_offs[gi] = start as u32;
                        if len > 0 {
                            slice_needs_data = true;
                        }
                    }
                    scratch.slice_has_data[s] = slice_needs_data;
                }

                // Prefix sum into `out_aux_i64` and `row_dst_offs`.
                out_aux_i64
                    .reserve(row_count + 1)
                    .map_err(|_| SpillError::out_of_memory())?;
                out_aux_i64
                    .push(0i64)
                    .map_err(|_| SpillError::out_of_memory())?;
                scratch.row_dst_offs.clear();
                scratch.row_dst_offs.reserve(row_count);
                let mut total_data: u64 = 0;
                for out_row in 0..row_count {
                    scratch.row_dst_offs.push(total_data);
                    total_data = total_data
                        .checked_add(scratch.row_lens[out_row] as u64)
                        .ok_or_else(|| SpillError::invalid_layout("varlen data size overflow"))?;
                    let off_i64 = i64::try_from(total_data).map_err(|_| {
                        SpillError::invalid_layout("varlen offset exceeds i64::MAX")
                    })?;
                    out_aux_i64
                        .push(off_i64)
                        .map_err(|_| SpillError::out_of_memory())?;
                }

                // Pass 2: Allocate `out_data` once and scatter one block at a time.
                let total_data_usize =
                    usize::try_from(total_data).map_err(|_| SpillError::out_of_memory())?;
                out_data
                    .resize(total_data_usize, 0)
                    .map_err(|_| SpillError::out_of_memory())?;
                for (s, slice) in active_slices.iter().enumerate() {
                    if !scratch.slice_has_data[s] {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(SpillError::cancelled("columnar K-way merge cancelled"));
                        }
                    }
                    let entry = slice.col_dir[col_idx];
                    read_and_decompress_from_source(
                        block_source_from_ram(&self.files, slice.file_idx, &slice.ram_block),
                        slice.payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_data,
                    )?;
                    if scratch.one_data.len() != entry.data_raw_len as usize {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill varlen data payload: len {} != {}",
                            scratch.one_data.len(),
                            entry.data_raw_len
                        )));
                    }
                    let off = grouped_picks.slice_offsets[s] as usize;
                    let cnt = grouped_picks.slice_counts[s] as usize;
                    for gi in off..off + cnt {
                        let out_row = grouped_picks.grouped_picks[gi].0 as usize;
                        let len = scratch.row_lens[out_row] as usize;
                        if len == 0 {
                            continue;
                        }
                        let src_off = scratch.grouped_src_offs[gi] as usize;
                        let dst_off = scratch.row_dst_offs[out_row] as usize;
                        out_data[dst_off..dst_off + len]
                            .copy_from_slice(&scratch.one_data[src_off..src_off + len]);
                    }
                }
            }
        }

        trim_acvec_cap(&mut scratch.one_data, SPILL_MAX_BLOCK_RAW_BYTES);
        trim_acvec_cap(&mut scratch.one_aux, SPILL_MAX_BLOCK_RAW_BYTES);
        trim_acvec_cap(&mut scratch.io_scratch, SPILL_MAX_BLOCK_RAW_BYTES);
        Ok(())
    }

    #[inline]
    fn validate_slice_access(
        &self,
        slice_idx: usize,
        slice: &ActiveBlockSlice,
        min_rows: usize,
        col_idx: usize,
    ) -> SpillResult<ColDirEntry> {
        if slice.row_count < min_rows {
            return Err(SpillError::invalid_layout(format!(
                "spill merge slice {} row_count {} < required {}",
                slice_idx, slice.row_count, min_rows
            )));
        }
        if slice.file_idx >= self.files.len() {
            return Err(SpillError::invalid_layout(format!(
                "spill merge slice {} file_idx {} >= files len {}",
                slice_idx,
                slice.file_idx,
                self.files.len()
            )));
        }
        slice.col_dir.get(col_idx).copied().ok_or_else(|| {
            SpillError::invalid_layout(format!(
                "spill merge slice {} col_idx {} >= col_dir len {}",
                slice_idx,
                col_idx,
                slice.col_dir.len()
            ))
        })
    }
}

/// Const-generic fixed-width scatter avoiding per-row `memcpy` calls for `1/2/4/8/16`-byte types.
///
/// # Safety
/// Caller guarantees `out_row * N + N <= out_data.len()` and
/// `row_in_block * N + N <= one_data.len()` for every pair in `picks`.
#[inline(always)]
unsafe fn scatter_fixed_const<const N: usize>(
    src_base: *const u8,
    dst_base: *mut u8,
    picks: &[(u32, u32)],
) {
    for &(out_row, row_in_block) in picks {
        // SAFETY: forwarded to caller.
        unsafe {
            let val =
                ptr::read_unaligned(src_base.add((row_in_block as usize) * N) as *const [u8; N]);
            ptr::write_unaligned(dst_base.add((out_row as usize) * N) as *mut [u8; N], val);
        }
    }
}

/// Dispatches fixed-width scatter to const-generic `1/2/4/8/16`-byte specializations.
///
/// # Safety
/// Caller guarantees every `(out_row, row_in_block)` in `picks` is in bounds for `elem_size`.
#[inline]
unsafe fn scatter_fixed(
    src_base: *const u8,
    dst_base: *mut u8,
    elem_size: usize,
    picks: &[(u32, u32)],
) {
    // SAFETY: forwarded to caller.
    unsafe {
        match elem_size {
            1 => scatter_fixed_const::<1>(src_base, dst_base, picks),
            2 => scatter_fixed_const::<2>(src_base, dst_base, picks),
            4 => scatter_fixed_const::<4>(src_base, dst_base, picks),
            8 => scatter_fixed_const::<8>(src_base, dst_base, picks),
            16 => scatter_fixed_const::<16>(src_base, dst_base, picks),
            _ => {
                for &(out_row, row_in_block) in picks {
                    ptr::copy_nonoverlapping(
                        src_base.add((row_in_block as usize) * elem_size),
                        dst_base.add((out_row as usize) * elem_size),
                        elem_size,
                    );
                }
            }
        }
    }
}

/// Returns `true` iff node `a` strictly precedes node `b` in stable merge order.
/// `EMPTY_RUN` loses to every active run.
///
/// When `K::INLINE_EXACT` is `true`, the `cmp_rows` branch is dead-code-eliminated at
/// compile time so the loser-tree loop never dereferences `runs[]` or `key_block`.
#[inline(always)]
fn node_is_better<K: MergeKeySpec>(
    key_spec: &K,
    runs: &[RunStreamState<K::Block>],
    a: TreeNode<K::Inline>,
    b: TreeNode<K::Inline>,
) -> bool {
    if a.run == EMPTY_RUN {
        return false;
    }
    if b.run == EMPTY_RUN {
        return true;
    }
    match key_spec.cmp_inline(a.key, b.key) {
        CmpOrdering::Less => true,
        CmpOrdering::Greater => false,
        CmpOrdering::Equal => {
            if K::INLINE_EXACT {
                a.run < b.run
            } else {
                let ra = &runs[a.run as usize];
                let rb = &runs[b.run as usize];
                match key_spec.cmp_rows(
                    &ra.key_block,
                    ra.row_in_block,
                    &rb.key_block,
                    rb.row_in_block,
                ) {
                    CmpOrdering::Less => true,
                    CmpOrdering::Greater => false,
                    CmpOrdering::Equal => a.run < b.run,
                }
            }
        }
    }
}
