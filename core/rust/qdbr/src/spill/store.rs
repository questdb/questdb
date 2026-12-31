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

//! Append-only RAM-First LZ4-compressed columnar spill store and sequential run reader.
//!
//! Uses a single monotonic split point `ram_end_offset`:
//! - Logical offsets `[0, ram_end_offset)` reside in immutable exact-capacity `AcVec<u8>`
//!   blocks tracked by [`QdbAllocator`].
//! - Once the shared `ram_budget` is exhausted or `QdbAllocator` refuses allocation,
//!   `has_spilled_to_disk` latches permanently and all subsequent blocks stream to a lazily
//!   created `qdb_spill_*.qrun` file at physical offset `offset - ram_end_offset`.
//!
//! Key invariants:
//! - At most ONE temp file per worker/writer (`W` open FDs total, independent of run count).
//! - Unsorted batches spill directly through a permutation `order: Option<&[u32]>` without
//!   permuting whole column buffers in RAM, using width-specialized fixed-size gather
//!   (`1/2/4/8/16` bytes) to avoid per-row `memcpy` calls.
//! - Every block is capped by both row count ([`SPILL_BLOCK_ROWS`]) and cumulative
//!   multi-column uncompressed payload (`max_block_raw_bytes`).
//! - Temp files are unlinked on [`Drop`] (best-effort) so cancelled or failed executions
//!   never leak spill files.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
#[cfg(windows)]
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::spill::{
    ColDirEntry, SpillBlockMeta, SpillColKind, SpillColSlice, SpillError, SpillResult,
    SpillRunMeta, ARRAY_AUX_ENTRY_BYTES, ARRAY_MAX_COLUMN_SIZE, COL_DIR_ENTRY_BYTES,
    VARCHAR_AUX_ENTRY_BYTES, VARCHAR_HEADER_FLAGS_WIDTH, VARCHAR_HEADER_FLAG_INLINED,
    VARCHAR_HEADER_FLAG_NULL,
};

/// Target maximum rows per spilled block. Kept compact so K-way merge over
/// hundreds of runs holds tiny key slices in RAM.
pub const SPILL_BLOCK_ROWS: usize = 16_384;

/// Default maximum cumulative uncompressed payload bytes across ALL columns
/// inside one spill block before splitting into the next block.
pub const SPILL_MAX_BLOCK_RAW_BYTES: usize = 16 * 1024 * 1024;

/// Minimum allowed block raw-byte cap when running under tight memory limits.
pub const SPILL_MIN_BLOCK_RAW_BYTES: usize = 256 * 1024;

/// Upper bound accepted by `lz4::block::compress_to_buffer` / `decompress_to_buffer`
/// (`i32` safety cap).
pub(crate) const LZ4_MAX_SINGLE_BUF: usize = 128 * 1024 * 1024;

pub(crate) const BLOCK_MAGIC: [u8; 4] = *b"QBLK";
pub(crate) const BLOCK_HEADER_FIXED_BYTES: usize = 12; // magic(4) + row_count(4) + num_cols(4)
const COMP_FLAG_LZ4: u32 = 1u32 << 31;
const COMP_LEN_MASK: u32 = !COMP_FLAG_LZ4;
const ARRAY_OFFSET_MASK: u64 = (1u64 << 48) - 1;

static SPILL_FILE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Read-only thread-safe handle to one worker's spill store.
///
/// Uses a single monotonic split point `ram_end_offset`:
/// - Logical offsets `[0, ram_end_offset)` reside in exact-capacity `ram_blocks` that may be
///   checked out once (consuming) by K-way merge cursors so RSS drops monotonically during merge.
/// - Logical offsets `[ram_end_offset, ..)` reside in the optional lazily-created temp file
///   at physical offset `offset - ram_end_offset`.
///
/// Automatically unlinks the temp file on [`Drop`] (if one was created) and returns all
/// remaining `ram_blocks` to [`QdbAllocator`].
type RamBlockSlots = Mutex<Vec<Option<Arc<AcVec<u8>>>>>;

pub struct SpillFileHandle {
    ram_offsets: Vec<u64>,
    ram_blocks: RamBlockSlots,
    ram_end_offset: u64,
    path: Option<PathBuf>,
    #[cfg(unix)]
    file: Option<File>,
    #[cfg(windows)]
    file: Option<Mutex<File>>,
}

/// Source for reading a single spill block: either a checked-out zero-copy RAM slice or
/// the backing [`SpillFileHandle`].
#[derive(Clone, Copy)]
pub enum BlockSource<'a> {
    Ram { start_offset: u64, data: &'a [u8] },
    File(&'a SpillFileHandle),
}

impl SpillFileHandle {
    fn split_ram_blocks(ram_blocks: Vec<(u64, AcVec<u8>)>) -> (Vec<u64>, RamBlockSlots) {
        let mut ram_offsets = Vec::with_capacity(ram_blocks.len());
        let mut blocks = Vec::with_capacity(ram_blocks.len());
        for (off, data) in ram_blocks {
            ram_offsets.push(off);
            blocks.push(Some(Arc::new(data)));
        }
        (ram_offsets, Mutex::new(blocks))
    }

    fn from_ram(ram_blocks: Vec<(u64, AcVec<u8>)>, ram_end_offset: u64) -> Self {
        let (ram_offsets, ram_blocks) = Self::split_ram_blocks(ram_blocks);
        Self {
            ram_offsets,
            ram_blocks,
            ram_end_offset,
            path: None,
            file: None,
        }
    }

    fn open_hybrid(
        ram_blocks: Vec<(u64, AcVec<u8>)>,
        ram_end_offset: u64,
        path: PathBuf,
    ) -> SpillResult<Self> {
        let file =
            File::open(&path).map_err(|e| SpillError::io("open spill file for reading", e))?;
        let (ram_offsets, ram_blocks) = Self::split_ram_blocks(ram_blocks);
        Ok(Self {
            ram_offsets,
            ram_blocks,
            ram_end_offset,
            path: Some(path),
            #[cfg(unix)]
            file: Some(file),
            #[cfg(windows)]
            file: Some(Mutex::new(file)),
        })
    }

    /// Checks out the in-RAM block starting at `block_offset`, returning `Ok(None)` without
    /// locking when `block_offset >= self.ram_end_offset` (disk-backed block).
    ///
    /// When `consume == true`, removes the block from `self.ram_blocks` so memory is freed as
    /// soon as the caller drops its `Arc<AcVec<u8>>`; attempting to check out an already-consumed
    /// block returns `Err(InvalidLayout)`.
    pub(crate) fn checkout_ram_block(
        &self,
        block_offset: u64,
        consume: bool,
    ) -> SpillResult<Option<(u64, Arc<AcVec<u8>>)>> {
        if block_offset >= self.ram_end_offset {
            return Ok(None);
        }
        let idx = self.ram_offsets.binary_search(&block_offset).map_err(|_| {
            SpillError::invalid_layout(format!(
                "spill RAM checkout offset {} does not match any block start",
                block_offset
            ))
        })?;
        let mut guard = self
            .ram_blocks
            .lock()
            .map_err(|_| SpillError::invalid_layout("spill RAM blocks mutex poisoned"))?;
        let block = if consume {
            guard[idx].take()
        } else {
            guard[idx].as_ref().map(Arc::clone)
        };
        let block = block.ok_or_else(|| {
            SpillError::invalid_layout(format!(
                "spill RAM block at offset {} was already consumed",
                block_offset
            ))
        })?;
        Ok(Some((block_offset, block)))
    }

    /// Reads exactly `buf.len()` bytes starting at logical offset `offset` without consuming
    /// RAM blocks. Returns `Err(InvalidLayout)` if the target RAM block was already consumed.
    pub fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> SpillResult<()> {
        if buf.is_empty() {
            return Ok(());
        }
        if offset < self.ram_end_offset {
            let end_off = offset
                .checked_add(buf.len() as u64)
                .ok_or_else(|| SpillError::invalid_layout("spill RAM read offset overflow"))?;
            if end_off > self.ram_end_offset {
                return Err(SpillError::invalid_layout(format!(
                    "spill RAM read [{}..{}) crosses RAM/disk split at {}",
                    offset, end_off, self.ram_end_offset
                )));
            }
            let idx = self.ram_offsets.partition_point(|&start| start <= offset);
            if idx == 0 {
                return Err(SpillError::invalid_layout(format!(
                    "spill RAM read offset {} precedes first block",
                    offset
                )));
            }
            let start = self.ram_offsets[idx - 1];
            let guard = self
                .ram_blocks
                .lock()
                .map_err(|_| SpillError::invalid_layout("spill RAM blocks mutex poisoned"))?;
            let block = guard[idx - 1].as_ref().ok_or_else(|| {
                SpillError::invalid_layout(format!(
                    "spill RAM block at offset {} was already consumed",
                    start
                ))
            })?;
            let rel = usize::try_from(offset - start)
                .map_err(|_| SpillError::invalid_layout("spill RAM relative offset overflow"))?;
            let rel_end = rel
                .checked_add(buf.len())
                .ok_or_else(|| SpillError::invalid_layout("spill RAM slice end overflow"))?;
            if rel_end > block.len() {
                return Err(SpillError::invalid_layout(format!(
                    "spill RAM read [{}..{}) exceeds block length {}",
                    rel,
                    rel_end,
                    block.len()
                )));
            }
            buf.copy_from_slice(&block[rel..rel_end]);
            return Ok(());
        }

        let file_offset = offset - self.ram_end_offset;
        let file = self.file.as_ref().ok_or_else(|| {
            SpillError::invalid_layout(format!(
                "spill read at logical offset {} beyond ram_end_offset {} without backing file",
                offset, self.ram_end_offset
            ))
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            file.read_exact_at(buf, file_offset)
                .map_err(|e| SpillError::io("read spill file block", e))
        }
        #[cfg(windows)]
        {
            use std::io::Read;
            let mut guard = file
                .lock()
                .map_err(|_| SpillError::invalid_layout("spill file mutex poisoned"))?;
            guard
                .seek(SeekFrom::Start(file_offset))
                .map_err(|e| SpillError::io("seek spill file", e))?;
            guard
                .read_exact(buf)
                .map_err(|e| SpillError::io("read spill file block", e))
        }
    }

    #[cfg(test)]
    pub(crate) fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    #[cfg(test)]
    pub(crate) fn ram_block_count(&self) -> usize {
        self.ram_offsets.len()
    }

    #[cfg(test)]
    pub(crate) fn live_ram_block_count(&self) -> usize {
        self.ram_blocks
            .lock()
            .map(|guard| guard.iter().filter(|slot| slot.is_some()).count())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn ram_end_offset(&self) -> u64 {
        self.ram_end_offset
    }
}

impl Drop for SpillFileHandle {
    fn drop(&mut self) {
        // Close the file handle before unlinking so Windows does not fail with a sharing violation.
        self.file = None;
        if let Some(ref path) = self.path {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Append-only columnar spill writer owned by one worker/operator during Phase 1.
///
/// When configured with a shared `ram_budget`, serialized LZ4 blocks are stored in
/// exact-capacity `AcVec<u8>` buffers without opening any temp file until the budget is
/// exhausted or `QdbAllocator` reports OOM. Once flipped to disk (`has_spilled_to_disk = true`),
/// the split point `ram_end_offset` is frozen and all remaining blocks stream to a lazily
/// created `qdb_spill_*.qrun` file.
///
/// Automatically removes its temp file if dropped before [`SpillWriter::finish`].
pub struct SpillWriter {
    allocator: QdbAllocator,
    dir: PathBuf,
    pub(crate) path: PathBuf,
    writer: Option<BufWriter<File>>,
    ram_budget: Option<Arc<AtomicUsize>>,
    has_spilled_to_disk: bool,
    ram_blocks: Vec<(u64, AcVec<u8>)>,
    ram_end_offset: u64,
    written_offset: u64,
    worker_id: u32,
    max_block_raw_bytes: usize,
    next_run_seq: u32,
    runs: Vec<SpillRunMeta>,
    // Reusable staging buffers tracked by QdbAllocator with bounded retention across runs.
    payload_buf: AcVec<u8>,
    comp_buf: AcVec<u8>,
    aux_scratch: AcVec<u8>,
    data_scratch: AcVec<u8>,
    dir_scratch: Vec<ColDirEntry>,
    block_row_bytes: Vec<usize>,
}

impl SpillWriter {
    /// Creates a pure disk-backed spill writer in `dir`.
    pub fn create(
        dir: &Path,
        worker_id: u32,
        max_block_raw_bytes: usize,
        allocator: QdbAllocator,
    ) -> SpillResult<Self> {
        Self::create_with_ram_budget(dir, worker_id, max_block_raw_bytes, None, allocator)
    }

    /// Creates a RAM-First spill writer with an optional shared `ram_budget` across workers.
    /// When `ram_budget` is `None`, blocks stream directly to disk in `dir`.
    pub fn create_with_ram_budget(
        dir: &Path,
        worker_id: u32,
        max_block_raw_bytes: usize,
        ram_budget: Option<Arc<AtomicUsize>>,
        allocator: QdbAllocator,
    ) -> SpillResult<Self> {
        let block_cap =
            max_block_raw_bytes.clamp(SPILL_MIN_BLOCK_RAW_BYTES, SPILL_MAX_BLOCK_RAW_BYTES);
        let has_spilled_to_disk = ram_budget.is_none();
        let mut s = Self {
            payload_buf: AcVec::new_in(allocator.clone()),
            comp_buf: AcVec::new_in(allocator.clone()),
            aux_scratch: AcVec::new_in(allocator.clone()),
            data_scratch: AcVec::new_in(allocator.clone()),
            allocator,
            dir: dir.to_path_buf(),
            path: PathBuf::new(),
            writer: None,
            ram_budget,
            has_spilled_to_disk,
            ram_blocks: Vec::new(),
            ram_end_offset: 0,
            written_offset: 0,
            worker_id,
            max_block_raw_bytes: block_cap,
            next_run_seq: 0,
            runs: Vec::new(),
            dir_scratch: Vec::new(),
            block_row_bytes: Vec::new(),
        };
        if has_spilled_to_disk {
            // Preserve immediate directory/file creation semantics for pure disk-spill callers.
            s.ensure_disk_writer()?;
        }
        Ok(s)
    }

    fn ensure_disk_writer(&mut self) -> SpillResult<&mut BufWriter<File>> {
        if self.writer.is_none() {
            std::fs::create_dir_all(&self.dir)
                .map_err(|e| SpillError::io("create spill directory", e))?;
            let seq = SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
            let pid = std::process::id();
            let file_name = format!("qdb_spill_{pid}_w{}_{seq}.qrun", self.worker_id);
            let path = self.dir.join(file_name);
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&path)
                .map_err(|e| SpillError::io("create spill file", e))?;
            self.path = path;
            self.writer = Some(BufWriter::with_capacity(256 * 1024, file));
        }
        Ok(self.writer.as_mut().unwrap())
    }

    /// Spills one columnar run of `row_count` rows under `group_key`.
    ///
    /// When `order` is `Some(perm)`, rows are serialized in `perm[0..row_count]` order directly
    /// from the unsorted input slices without permuting whole column buffers in RAM.
    pub fn spill_run(
        &mut self,
        group_key: i64,
        row_count: usize,
        cols: &[SpillColSlice<'_>],
        order: Option<&[u32]>,
        cancel_flag: Option<&AtomicBool>,
    ) -> SpillResult<()> {
        if row_count == 0 {
            return Ok(());
        }
        if cols.is_empty() {
            return Err(SpillError::invalid_layout(
                "cannot spill a run with 0 columns",
            ));
        }
        validate_col_slices(cols, row_count)?;
        if let Some(ord) = order {
            if ord.len() != row_count {
                return Err(SpillError::invalid_layout(format!(
                    "sort order length {} != row_count {}",
                    ord.len(),
                    row_count
                )));
            }
            if ord.iter().any(|&idx| (idx as usize) >= row_count) {
                return Err(SpillError::invalid_layout(format!(
                    "sort order index out of bounds for row_count {}",
                    row_count
                )));
            }
        }

        let mut blocks = Vec::new();
        let mut run_raw_bytes = 0u64;
        let mut lo = 0usize;
        while lo < row_count {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(SpillError::cancelled("columnar spill cancelled"));
                }
            }
            let hi = choose_block_end(
                cols,
                lo,
                row_count,
                order,
                self.max_block_raw_bytes,
                &mut self.block_row_bytes,
            );
            let (block_meta, block_raw_bytes) = self.write_block(cols, lo, hi, order)?;
            run_raw_bytes = run_raw_bytes.saturating_add(block_raw_bytes);
            blocks.push(block_meta);
            lo = hi;
        }

        // Retain staging buffer capacity up to bounded caps across runs to avoid repeated
        // malloc/realloc churn, while releasing any oversized single-row spikes immediately.
        let payload_cap = self.max_block_raw_bytes.saturating_mul(2);
        let scratch_cap = self.max_block_raw_bytes;
        clear_or_release_acvec(&mut self.payload_buf, payload_cap, &self.allocator);
        clear_or_release_acvec(&mut self.comp_buf, payload_cap, &self.allocator);
        clear_or_release_acvec(&mut self.aux_scratch, scratch_cap, &self.allocator);
        clear_or_release_acvec(&mut self.data_scratch, scratch_cap, &self.allocator);

        let run_seq = self.next_run_seq;
        self.next_run_seq = self.next_run_seq.wrapping_add(1);
        self.runs.push(SpillRunMeta {
            worker_id: self.worker_id,
            run_seq,
            group_key,
            total_rows: row_count,
            raw_bytes: run_raw_bytes,
            blocks,
        });
        Ok(())
    }

    /// Immediately frees all tracked staging buffers back to [`QdbAllocator`].
    pub fn release_staging_buffers(&mut self) {
        self.payload_buf = AcVec::new_in(self.allocator.clone());
        self.comp_buf = AcVec::new_in(self.allocator.clone());
        self.aux_scratch = AcVec::new_in(self.allocator.clone());
        self.data_scratch = AcVec::new_in(self.allocator.clone());
        self.dir_scratch = Vec::new();
        self.block_row_bytes = Vec::new();
    }

    fn write_block(
        &mut self,
        cols: &[SpillColSlice<'_>],
        lo: usize,
        hi: usize,
        order: Option<&[u32]>,
    ) -> SpillResult<(SpillBlockMeta, u64)> {
        let block_rows = hi - lo;
        let num_cols = cols.len();
        let file_offset = self.written_offset;

        self.payload_buf.clear();
        self.dir_scratch.clear();
        self.dir_scratch.resize(num_cols, ColDirEntry::default());

        for (c, col) in cols.iter().enumerate() {
            match col {
                SpillColSlice::Fixed { data, elem_size } => {
                    let es = *elem_size;
                    let (rel_off, comp_tagged, raw_len) = match order {
                        None => {
                            let raw = &data[lo * es..hi * es];
                            compress_append(raw, &mut self.comp_buf, &mut self.payload_buf)?
                        }
                        Some(ord) => {
                            let total = block_rows
                                .checked_mul(es)
                                .ok_or_else(SpillError::out_of_memory)?;
                            self.data_scratch
                                .resize(total, 0)
                                .map_err(|_| SpillError::out_of_memory())?;
                            gather_fixed(data, &ord[lo..hi], es, &mut self.data_scratch);
                            compress_append(
                                &self.data_scratch,
                                &mut self.comp_buf,
                                &mut self.payload_buf,
                            )?
                        }
                    };
                    self.dir_scratch[c].data_rel_off = rel_off;
                    self.dir_scratch[c].data_comp_tagged = comp_tagged;
                    self.dir_scratch[c].data_raw_len = raw_len;
                }
                SpillColSlice::Varchar { aux, data } => {
                    self.aux_scratch.clear();
                    self.data_scratch.clear();
                    self.aux_scratch
                        .reserve(block_rows * VARCHAR_AUX_ENTRY_BYTES)
                        .map_err(|_| SpillError::out_of_memory())?;
                    for idx in lo..hi {
                        let r = match order {
                            Some(ord) => ord[idx] as usize,
                            None => idx,
                        };
                        let entry =
                            &aux[r * VARCHAR_AUX_ENTRY_BYTES..(r + 1) * VARCHAR_AUX_ENTRY_BYTES];
                        let mut rebased = [0u8; VARCHAR_AUX_ENTRY_BYTES];
                        rebased.copy_from_slice(entry);
                        let new_off = self.data_scratch.len() as u64;
                        if (entry[0] & (VARCHAR_HEADER_FLAG_NULL | VARCHAR_HEADER_FLAG_INLINED))
                            == 0
                        {
                            let hdr = u32::from_le_bytes(entry[0..4].try_into().unwrap());
                            let len = (hdr >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
                            let hi_word = u64::from_le_bytes(entry[8..16].try_into().unwrap());
                            let old_off = (hi_word >> 16) as usize;
                            let end = old_off.checked_add(len).ok_or_else(|| {
                                SpillError::invalid_layout("spill varchar slice overflow")
                            })?;
                            if end > data.len() {
                                return Err(SpillError::invalid_layout(format!(
                                    "spill varchar slice [{}..{}) exceeds data len {}",
                                    old_off,
                                    end,
                                    data.len()
                                )));
                            }
                            self.data_scratch
                                .extend_from_slice(&data[old_off..end])
                                .map_err(|_| SpillError::out_of_memory())?;
                        }
                        rebased[10..16].copy_from_slice(&new_off.to_le_bytes()[0..6]);
                        self.aux_scratch
                            .extend_from_slice(&rebased)
                            .map_err(|_| SpillError::out_of_memory())?;
                    }
                    let (d_off, d_comp, d_raw) = compress_append(
                        &self.data_scratch,
                        &mut self.comp_buf,
                        &mut self.payload_buf,
                    )?;
                    let (a_off, a_comp, a_raw) = compress_append(
                        &self.aux_scratch,
                        &mut self.comp_buf,
                        &mut self.payload_buf,
                    )?;
                    self.dir_scratch[c].data_rel_off = d_off;
                    self.dir_scratch[c].data_comp_tagged = d_comp;
                    self.dir_scratch[c].data_raw_len = d_raw;
                    self.dir_scratch[c].aux_rel_off = a_off;
                    self.dir_scratch[c].aux_comp_tagged = a_comp;
                    self.dir_scratch[c].aux_raw_len = a_raw;
                }
                SpillColSlice::Array { aux, data } => {
                    self.aux_scratch.clear();
                    self.data_scratch.clear();
                    self.aux_scratch
                        .reserve(block_rows * ARRAY_AUX_ENTRY_BYTES)
                        .map_err(|_| SpillError::out_of_memory())?;
                    for idx in lo..hi {
                        let r = match order {
                            Some(ord) => ord[idx] as usize,
                            None => idx,
                        };
                        let entry =
                            &aux[r * ARRAY_AUX_ENTRY_BYTES..(r + 1) * ARRAY_AUX_ENTRY_BYTES];
                        let mut rebased = [0u8; ARRAY_AUX_ENTRY_BYTES];
                        rebased.copy_from_slice(entry);
                        let new_off = self.data_scratch.len() as u64;
                        if new_off >= ARRAY_MAX_COLUMN_SIZE as u64 {
                            return Err(SpillError::invalid_layout(
                                "spill array data offset exceeds 48-bit limit",
                            ));
                        }
                        let len = u32::from_le_bytes(entry[8..12].try_into().unwrap()) as usize;
                        if len > 0 {
                            let old_off = (u64::from_le_bytes(entry[0..8].try_into().unwrap())
                                & ARRAY_OFFSET_MASK)
                                as usize;
                            let end = old_off.checked_add(len).ok_or_else(|| {
                                SpillError::invalid_layout("spill array slice overflow")
                            })?;
                            if end > data.len() {
                                return Err(SpillError::invalid_layout(format!(
                                    "spill array slice [{}..{}) exceeds data len {}",
                                    old_off,
                                    end,
                                    data.len()
                                )));
                            }
                            self.data_scratch
                                .extend_from_slice(&data[old_off..end])
                                .map_err(|_| SpillError::out_of_memory())?;
                        }
                        rebased[0..6].copy_from_slice(&new_off.to_le_bytes()[0..6]);
                        self.aux_scratch
                            .extend_from_slice(&rebased)
                            .map_err(|_| SpillError::out_of_memory())?;
                    }
                    let (d_off, d_comp, d_raw) = compress_append(
                        &self.data_scratch,
                        &mut self.comp_buf,
                        &mut self.payload_buf,
                    )?;
                    let (a_off, a_comp, a_raw) = compress_append(
                        &self.aux_scratch,
                        &mut self.comp_buf,
                        &mut self.payload_buf,
                    )?;
                    self.dir_scratch[c].data_rel_off = d_off;
                    self.dir_scratch[c].data_comp_tagged = d_comp;
                    self.dir_scratch[c].data_raw_len = d_raw;
                    self.dir_scratch[c].aux_rel_off = a_off;
                    self.dir_scratch[c].aux_comp_tagged = a_comp;
                    self.dir_scratch[c].aux_raw_len = a_raw;
                }
                SpillColSlice::String { aux, data } | SpillColSlice::Binary { aux, data } => {
                    let (d_off, d_comp, d_raw) = match order {
                        None => {
                            let base = aux[lo];
                            let end = aux[hi];
                            if base < 0 || end < base || (end as usize) > data.len() {
                                return Err(SpillError::invalid_layout(format!(
                                    "spill varlen slice [{}..{}) out of bounds for data len {}",
                                    base,
                                    end,
                                    data.len()
                                )));
                            }
                            let raw_data = &data[base as usize..end as usize];
                            self.aux_scratch.clear();
                            self.aux_scratch
                                .reserve((block_rows + 1) * 8)
                                .map_err(|_| SpillError::out_of_memory())?;
                            let mut prev = base;
                            for &off in &aux[lo..=hi] {
                                if off < prev || off > end {
                                    return Err(SpillError::invalid_layout(format!(
                                        "non-monotonic spill varlen offset {} outside [{}..{}]",
                                        off, prev, end
                                    )));
                                }
                                prev = off;
                                self.aux_scratch
                                    .extend_from_slice(&(off - base).to_le_bytes())
                                    .map_err(|_| SpillError::out_of_memory())?;
                            }
                            compress_append(raw_data, &mut self.comp_buf, &mut self.payload_buf)?
                        }
                        Some(ord) => {
                            self.aux_scratch.clear();
                            self.data_scratch.clear();
                            self.aux_scratch
                                .reserve((block_rows + 1) * 8)
                                .map_err(|_| SpillError::out_of_memory())?;
                            self.aux_scratch
                                .extend_from_slice(&0i64.to_le_bytes())
                                .map_err(|_| SpillError::out_of_memory())?;
                            for &r_u32 in &ord[lo..hi] {
                                let r = r_u32 as usize;
                                let s = aux[r];
                                let e = aux[r + 1];
                                if s < 0 || e < s || (e as usize) > data.len() {
                                    return Err(SpillError::invalid_layout(format!(
                                        "spill varlen row {} slice [{}..{}) out of bounds for data len {}",
                                        r,
                                        s,
                                        e,
                                        data.len()
                                    )));
                                }
                                self.data_scratch
                                    .extend_from_slice(&data[s as usize..e as usize])
                                    .map_err(|_| SpillError::out_of_memory())?;
                                self.aux_scratch
                                    .extend_from_slice(
                                        &(self.data_scratch.len() as i64).to_le_bytes(),
                                    )
                                    .map_err(|_| SpillError::out_of_memory())?;
                            }
                            compress_append(
                                &self.data_scratch,
                                &mut self.comp_buf,
                                &mut self.payload_buf,
                            )?
                        }
                    };
                    let (a_off, a_comp, a_raw) = compress_append(
                        &self.aux_scratch,
                        &mut self.comp_buf,
                        &mut self.payload_buf,
                    )?;
                    self.dir_scratch[c].data_rel_off = d_off;
                    self.dir_scratch[c].data_comp_tagged = d_comp;
                    self.dir_scratch[c].data_raw_len = d_raw;
                    self.dir_scratch[c].aux_rel_off = a_off;
                    self.dir_scratch[c].aux_comp_tagged = a_comp;
                    self.dir_scratch[c].aux_raw_len = a_raw;
                }
            }
        }

        let mut block_raw_bytes = 0u64;
        for entry in &self.dir_scratch {
            block_raw_bytes = block_raw_bytes
                .saturating_add(entry.data_raw_len as u64)
                .saturating_add(entry.aux_raw_len as u64);
        }

        let header_bytes = BLOCK_HEADER_FIXED_BYTES + num_cols * COL_DIR_ENTRY_BYTES;
        let total_len = header_bytes
            .checked_add(self.payload_buf.len())
            .ok_or_else(|| SpillError::invalid_layout("spill block byte length overflow"))?;

        // RAM-First single-split path: store exact-capacity serialized blocks in `ram_blocks`
        // until the shared budget is exhausted or `QdbAllocator` refuses allocation, at which
        // point `has_spilled_to_disk` latches permanently and all further blocks go to disk.
        if !self.has_spilled_to_disk {
            let mut stored_in_ram = false;
            if let Some(ref budget) = self.ram_budget {
                let reserved = budget
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |rem| {
                        rem.checked_sub(total_len)
                    })
                    .is_ok();
                if reserved {
                    match AcVec::with_capacity_in(total_len, self.allocator.clone()) {
                        Ok(mut block_vec) => {
                            let mut ok = block_vec.extend_from_slice(&BLOCK_MAGIC).is_ok()
                                && block_vec
                                    .extend_from_slice(&(block_rows as u32).to_le_bytes())
                                    .is_ok()
                                && block_vec
                                    .extend_from_slice(&(num_cols as u32).to_le_bytes())
                                    .is_ok();
                            let mut dir_buf = [0u8; COL_DIR_ENTRY_BYTES];
                            for entry in &self.dir_scratch {
                                if !ok {
                                    break;
                                }
                                entry.encode(&mut dir_buf);
                                ok = block_vec.extend_from_slice(&dir_buf).is_ok();
                            }
                            if ok {
                                ok = block_vec.extend_from_slice(&self.payload_buf).is_ok();
                            }
                            if ok {
                                self.ram_blocks.push((file_offset, block_vec));
                                self.written_offset += total_len as u64;
                                self.ram_end_offset = self.written_offset;
                                stored_in_ram = true;
                            } else {
                                let _ = take_last_alloc_error();
                                budget.fetch_add(total_len, Ordering::Relaxed);
                            }
                        }
                        Err(_) => {
                            // Clear thread-local QdbAllocator error before falling back cleanly to disk.
                            let _ = take_last_alloc_error();
                            budget.fetch_add(total_len, Ordering::Relaxed);
                        }
                    }
                }
            }
            if stored_in_ram {
                return Ok((
                    SpillBlockMeta { file_offset, row_count: block_rows as u32 },
                    block_raw_bytes,
                ));
            }
            self.has_spilled_to_disk = true;
        }

        self.ensure_disk_writer()?;
        let writer = self.writer.as_mut().unwrap();
        writer
            .write_all(&BLOCK_MAGIC)
            .map_err(|e| SpillError::io("write spill block magic", e))?;
        writer
            .write_all(&(block_rows as u32).to_le_bytes())
            .map_err(|e| SpillError::io("write spill block rows", e))?;
        writer
            .write_all(&(num_cols as u32).to_le_bytes())
            .map_err(|e| SpillError::io("write spill block num_cols", e))?;

        let mut dir_buf = [0u8; COL_DIR_ENTRY_BYTES];
        for entry in &self.dir_scratch {
            entry.encode(&mut dir_buf);
            writer
                .write_all(&dir_buf)
                .map_err(|e| SpillError::io("write spill block col dir", e))?;
        }
        writer
            .write_all(&self.payload_buf)
            .map_err(|e| SpillError::io("write spill block payload", e))?;

        self.written_offset += total_len as u64;

        Ok((
            SpillBlockMeta { file_offset, row_count: block_rows as u32 },
            block_raw_bytes,
        ))
    }

    /// Flushes any disk writer and converts this writer into an immutable, thread-safe
    /// [`SpillFileHandle`] plus all recorded [`SpillRunMeta`] entries.
    pub fn finish(mut self) -> SpillResult<(SpillFileHandle, Vec<SpillRunMeta>)> {
        let runs = std::mem::take(&mut self.runs);
        let ram_blocks = std::mem::take(&mut self.ram_blocks);
        let ram_end_offset = self.ram_end_offset;
        if let Some(mut w) = self.writer.take() {
            w.flush()
                .map_err(|e| SpillError::io("flush spill file", e))?;
            drop(w);
            // Open read handle BEFORE clearing `self.path` so Drop still unlinks the file on error.
            let handle =
                SpillFileHandle::open_hybrid(ram_blocks, ram_end_offset, self.path.clone())?;
            self.path.clear();
            Ok((handle, runs))
        } else {
            Ok((SpillFileHandle::from_ram(ram_blocks, ram_end_offset), runs))
        }
    }
}

impl Drop for SpillWriter {
    fn drop(&mut self) {
        self.writer = None;
        if !self.path.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Metadata for the currently positioned block in a [`SpillRunReader`].
#[derive(Clone, Copy, Debug)]
pub struct SpillBlockView {
    pub file_idx: usize,
    pub worker_id: u32,
    pub group_key: i64,
    pub row_count: usize,
}

/// Sequential block reader over one or more spilled runs (e.g. hash-partitioned spill
/// buckets for external `GROUP BY` or `JOIN` where no K-way merge sort is needed).
///
/// Decompresses columns lazily on demand via [`SpillRunReader::read_column`] using
/// `O(1)`-block RAM.
pub struct SpillRunReader<'a> {
    files: &'a [SpillFileHandle],
    num_cols: usize,
    runs: Vec<(usize, SpillRunMeta)>,
    run_idx: usize,
    block_idx: usize,
    cur_file_idx: usize,
    cur_row_count: usize,
    cur_payload_base: u64,
    cur_dir: Vec<ColDirEntry>,
    header_scratch: Vec<u8>,
    io_scratch: AcVec<u8>,
    raw_aux_scratch: AcVec<u8>,
}

impl<'a> SpillRunReader<'a> {
    pub fn new(
        files: &'a [SpillFileHandle],
        num_cols: usize,
        runs: Vec<(usize, SpillRunMeta)>,
        allocator: QdbAllocator,
    ) -> SpillResult<Self> {
        if num_cols == 0 {
            return Err(SpillError::invalid_layout(
                "SpillRunReader requires num_cols > 0",
            ));
        }
        for &(file_idx, _) in &runs {
            if file_idx >= files.len() {
                return Err(SpillError::invalid_layout(format!(
                    "spill run file_idx {} >= files len {}",
                    file_idx,
                    files.len()
                )));
            }
        }
        Ok(Self {
            files,
            num_cols,
            runs,
            run_idx: 0,
            block_idx: 0,
            cur_file_idx: 0,
            cur_row_count: 0,
            cur_payload_base: 0,
            cur_dir: Vec::new(),
            header_scratch: Vec::new(),
            io_scratch: AcVec::new_in(allocator.clone()),
            raw_aux_scratch: AcVec::new_in(allocator),
        })
    }

    /// Advances to the next spilled block across the configured runs, reading only its header
    /// and column directory. Returns `Ok(None)` when all runs are exhausted.
    pub fn next_block(
        &mut self,
        cancel_flag: Option<&AtomicBool>,
    ) -> SpillResult<Option<SpillBlockView>> {
        if let Some(flag) = cancel_flag {
            if flag.load(Ordering::Relaxed) {
                return Err(SpillError::cancelled("columnar spill read cancelled"));
            }
        }
        while self.run_idx < self.runs.len() {
            let (file_idx, ref run) = self.runs[self.run_idx];
            if self.block_idx < run.blocks.len() {
                let block = run.blocks[self.block_idx];
                self.block_idx += 1;
                let payload_base = read_block_header(
                    &self.files[file_idx],
                    &block,
                    self.num_cols,
                    &mut self.header_scratch,
                    &mut self.cur_dir,
                )?;
                self.cur_file_idx = file_idx;
                self.cur_row_count = block.row_count as usize;
                self.cur_payload_base = payload_base;
                return Ok(Some(SpillBlockView {
                    file_idx,
                    worker_id: run.worker_id,
                    group_key: run.group_key,
                    row_count: self.cur_row_count,
                }));
            }
            self.run_idx += 1;
            self.block_idx = 0;
        }
        self.cur_row_count = 0;
        Ok(None)
    }

    /// Decompresses column `col_idx` of the current block into the caller's output buffers.
    pub fn read_column(
        &mut self,
        col_idx: usize,
        kind: SpillColKind,
        out_data: &mut AcVec<u8>,
        out_aux: &mut AcVec<u8>,
        out_aux_i64: &mut AcVec<i64>,
    ) -> SpillResult<()> {
        if self.cur_row_count == 0 {
            return Err(SpillError::invalid_layout(
                "SpillRunReader::read_column called without an active block",
            ));
        }
        if col_idx >= self.num_cols {
            return Err(SpillError::invalid_layout(format!(
                "SpillRunReader::read_column col_idx {} >= num_cols {}",
                col_idx, self.num_cols
            )));
        }
        let file = &self.files[self.cur_file_idx];
        let entry = self.cur_dir[col_idx];
        match kind {
            SpillColKind::Fixed { elem_size } => {
                if elem_size == 0 {
                    return Err(SpillError::invalid_layout(
                        "read_column fixed elem_size == 0",
                    ));
                }
                read_and_decompress(
                    file,
                    self.cur_payload_base,
                    entry.data_rel_off,
                    entry.data_comp_tagged,
                    entry.data_raw_len,
                    &mut self.io_scratch,
                    out_data,
                )?;
                let expected = self
                    .cur_row_count
                    .checked_mul(elem_size)
                    .ok_or_else(|| SpillError::invalid_layout("read_column fixed size overflow"))?;
                if out_data.len() != expected {
                    return Err(SpillError::invalid_layout(format!(
                        "corrupt spill fixed column len {} != expected {}",
                        out_data.len(),
                        expected
                    )));
                }
            }
            SpillColKind::Varchar | SpillColKind::Array => {
                read_and_decompress(
                    file,
                    self.cur_payload_base,
                    entry.aux_rel_off,
                    entry.aux_comp_tagged,
                    entry.aux_raw_len,
                    &mut self.io_scratch,
                    out_aux,
                )?;
                let entry_bytes = match kind {
                    SpillColKind::Varchar => VARCHAR_AUX_ENTRY_BYTES,
                    SpillColKind::Array => ARRAY_AUX_ENTRY_BYTES,
                    _ => unreachable!(),
                };
                let expected_aux = self
                    .cur_row_count
                    .checked_mul(entry_bytes)
                    .ok_or_else(|| SpillError::invalid_layout("read_column aux size overflow"))?;
                if out_aux.len() != expected_aux {
                    return Err(SpillError::invalid_layout(format!(
                        "corrupt spill aux column len {} != expected {}",
                        out_aux.len(),
                        expected_aux
                    )));
                }
                read_and_decompress(
                    file,
                    self.cur_payload_base,
                    entry.data_rel_off,
                    entry.data_comp_tagged,
                    entry.data_raw_len,
                    &mut self.io_scratch,
                    out_data,
                )?;
            }
            SpillColKind::String | SpillColKind::Binary => {
                read_and_decompress(
                    file,
                    self.cur_payload_base,
                    entry.aux_rel_off,
                    entry.aux_comp_tagged,
                    entry.aux_raw_len,
                    &mut self.io_scratch,
                    &mut self.raw_aux_scratch,
                )?;
                let expected_aux = (self.cur_row_count + 1)
                    .checked_mul(8)
                    .ok_or_else(|| SpillError::invalid_layout("read_column varlen aux overflow"))?;
                if self.raw_aux_scratch.len() != expected_aux {
                    return Err(SpillError::invalid_layout(format!(
                        "corrupt spill varlen aux len {} != expected {}",
                        self.raw_aux_scratch.len(),
                        expected_aux
                    )));
                }
                read_and_decompress(
                    file,
                    self.cur_payload_base,
                    entry.data_rel_off,
                    entry.data_comp_tagged,
                    entry.data_raw_len,
                    &mut self.io_scratch,
                    out_data,
                )?;
                let data_len = out_data.len() as i64;
                out_aux_i64.clear();
                out_aux_i64
                    .reserve(self.cur_row_count + 1)
                    .map_err(|_| SpillError::out_of_memory())?;
                let mut prev = 0i64;
                for (idx, chunk) in self.raw_aux_scratch.as_chunks::<8>().0.iter().enumerate() {
                    let off = i64::from_le_bytes(*chunk);
                    if off < 0 || off > data_len || (idx > 0 && off < prev) {
                        return Err(SpillError::invalid_layout(format!(
                            "corrupt spill varlen offset {} at index {} (prev {}, data len {})",
                            off, idx, prev, data_len
                        )));
                    }
                    prev = off;
                    out_aux_i64
                        .push(off)
                        .map_err(|_| SpillError::out_of_memory())?;
                }
            }
        }
        Ok(())
    }
}

/// Width-specialized fixed-size gather: compiles `1/2/4/8/16`-byte elements into direct
/// unaligned register loads/stores with zero per-row `memcpy` calls.
#[inline]
fn gather_fixed(src: &[u8], order: &[u32], elem_size: usize, dst: &mut [u8]) {
    #[inline(always)]
    fn gather_const<const N: usize>(src: &[u8], order: &[u32], dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), order.len() * N);
        // SAFETY: `validate_col_slices` and `spill_run` guarantee every `r * N + N <= src.len()`,
        // and `dst.len() == order.len() * N`.
        unsafe {
            let sp = src.as_ptr();
            let dp = dst.as_mut_ptr();
            for (i, &r) in order.iter().enumerate() {
                let val = ptr::read_unaligned(sp.add((r as usize) * N) as *const [u8; N]);
                ptr::write_unaligned(dp.add(i * N) as *mut [u8; N], val);
            }
        }
    }

    match elem_size {
        1 => gather_const::<1>(src, order, dst),
        2 => gather_const::<2>(src, order, dst),
        4 => gather_const::<4>(src, order, dst),
        8 => gather_const::<8>(src, order, dst),
        16 => gather_const::<16>(src, order, dst),
        _ => {
            // SAFETY: `validate_col_slices` and `spill_run` guarantee bounds.
            unsafe {
                let sp = src.as_ptr();
                let dp = dst.as_mut_ptr();
                for (i, &r) in order.iter().enumerate() {
                    ptr::copy_nonoverlapping(
                        sp.add((r as usize) * elem_size),
                        dp.add(i * elem_size),
                        elem_size,
                    );
                }
            }
        }
    }
}

fn validate_col_slices(cols: &[SpillColSlice<'_>], row_count: usize) -> SpillResult<()> {
    for (c, col) in cols.iter().enumerate() {
        match col {
            SpillColSlice::Fixed { data, elem_size } => {
                if *elem_size == 0 {
                    return Err(SpillError::invalid_layout(format!(
                        "fixed column {} has elem_size == 0",
                        c
                    )));
                }
                let needed = row_count.checked_mul(*elem_size).ok_or_else(|| {
                    SpillError::invalid_layout(format!("fixed column {} byte size overflow", c))
                })?;
                if data.len() < needed {
                    return Err(SpillError::invalid_layout(format!(
                        "fixed column {} data len {} < expected {}",
                        c,
                        data.len(),
                        needed
                    )));
                }
            }
            SpillColSlice::Varchar { aux, .. } => {
                let needed = row_count
                    .checked_mul(VARCHAR_AUX_ENTRY_BYTES)
                    .ok_or_else(|| {
                        SpillError::invalid_layout(format!(
                            "varchar column {} aux size overflow",
                            c
                        ))
                    })?;
                if aux.len() < needed {
                    return Err(SpillError::invalid_layout(format!(
                        "varchar column {} aux len {} < expected {}",
                        c,
                        aux.len(),
                        needed
                    )));
                }
            }
            SpillColSlice::Array { aux, .. } => {
                let needed = row_count
                    .checked_mul(ARRAY_AUX_ENTRY_BYTES)
                    .ok_or_else(|| {
                        SpillError::invalid_layout(format!("array column {} aux size overflow", c))
                    })?;
                if aux.len() < needed {
                    return Err(SpillError::invalid_layout(format!(
                        "array column {} aux len {} < expected {}",
                        c,
                        aux.len(),
                        needed
                    )));
                }
            }
            SpillColSlice::String { aux, .. } | SpillColSlice::Binary { aux, .. } => {
                if aux.len() < row_count + 1 {
                    return Err(SpillError::invalid_layout(format!(
                        "varlen column {} aux len {} < expected {}",
                        c,
                        aux.len(),
                        row_count + 1
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Chooses the exclusive upper row index `hi` for the next spill block starting at `lo`,
/// capping row count (`SPILL_BLOCK_ROWS`), per-column raw payload, and cumulative
/// multi-column uncompressed payload (`max_block_raw_bytes`), while always advancing by
/// at least 1 row.
fn choose_block_end(
    cols: &[SpillColSlice<'_>],
    lo: usize,
    total_rows: usize,
    order: Option<&[u32]>,
    max_block_raw_bytes: usize,
    row_bytes: &mut Vec<usize>,
) -> usize {
    let mut fixed_per_row = 0usize;
    let mut has_varlen = false;
    for col in cols {
        match col {
            SpillColSlice::Fixed { elem_size, .. } => {
                fixed_per_row = fixed_per_row.saturating_add(*elem_size);
            }
            SpillColSlice::Varchar { .. } => {
                fixed_per_row = fixed_per_row.saturating_add(VARCHAR_AUX_ENTRY_BYTES);
                has_varlen = true;
            }
            SpillColSlice::Array { .. } => {
                fixed_per_row = fixed_per_row.saturating_add(ARRAY_AUX_ENTRY_BYTES);
                has_varlen = true;
            }
            SpillColSlice::String { .. } | SpillColSlice::Binary { .. } => {
                fixed_per_row = fixed_per_row.saturating_add(8);
                has_varlen = true;
            }
        }
    }

    let max_by_fixed = max_block_raw_bytes
        .checked_div(fixed_per_row)
        .map_or(SPILL_BLOCK_ROWS, |n| n.max(1));
    let mut hi = (lo + SPILL_BLOCK_ROWS.min(max_by_fixed)).min(total_rows);
    if !has_varlen || hi <= lo + 1 {
        return hi.max(lo + 1);
    }

    let span = hi - lo;
    row_bytes.clear();
    row_bytes.resize(span, fixed_per_row);

    for col in cols {
        match col {
            SpillColSlice::String { aux, .. } | SpillColSlice::Binary { aux, .. } => {
                let cur_span = hi - lo;
                let mut col_acc = 0usize;
                for (i, slot) in row_bytes[..cur_span].iter_mut().enumerate() {
                    let r = match order {
                        Some(ord) => ord[lo + i] as usize,
                        None => lo + i,
                    };
                    let len = usize::try_from(aux[r + 1].saturating_sub(aux[r]).max(0))
                        .unwrap_or(usize::MAX);
                    if col_acc.saturating_add(len) > max_block_raw_bytes && i > 0 {
                        hi = lo + i;
                        break;
                    }
                    col_acc = col_acc.saturating_add(len);
                    *slot = slot.saturating_add(len);
                }
            }
            SpillColSlice::Varchar { aux, .. } => {
                let cur_span = hi - lo;
                let mut col_acc = 0usize;
                for (i, slot) in row_bytes[..cur_span].iter_mut().enumerate() {
                    let r = match order {
                        Some(ord) => ord[lo + i] as usize,
                        None => lo + i,
                    };
                    let entry =
                        &aux[r * VARCHAR_AUX_ENTRY_BYTES..(r + 1) * VARCHAR_AUX_ENTRY_BYTES];
                    if (entry[0] & (VARCHAR_HEADER_FLAG_NULL | VARCHAR_HEADER_FLAG_INLINED)) == 0 {
                        let hdr = u32::from_le_bytes(entry[0..4].try_into().unwrap());
                        let len = (hdr >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
                        if col_acc.saturating_add(len) > max_block_raw_bytes && i > 0 {
                            hi = lo + i;
                            break;
                        }
                        col_acc = col_acc.saturating_add(len);
                        *slot = slot.saturating_add(len);
                    }
                }
            }
            SpillColSlice::Array { aux, .. } => {
                let cur_span = hi - lo;
                let mut col_acc = 0usize;
                for (i, slot) in row_bytes[..cur_span].iter_mut().enumerate() {
                    let r = match order {
                        Some(ord) => ord[lo + i] as usize,
                        None => lo + i,
                    };
                    let entry = &aux[r * ARRAY_AUX_ENTRY_BYTES..(r + 1) * ARRAY_AUX_ENTRY_BYTES];
                    let len = u32::from_le_bytes(entry[8..12].try_into().unwrap()) as usize;
                    if len > 0 {
                        if col_acc.saturating_add(len) > max_block_raw_bytes && i > 0 {
                            hi = lo + i;
                            break;
                        }
                        col_acc = col_acc.saturating_add(len);
                        *slot = slot.saturating_add(len);
                    }
                }
            }
            SpillColSlice::Fixed { .. } => {}
        }
    }

    // Apply cumulative multi-column raw byte budget across all columns combined.
    let mut total_acc = 0usize;
    for (i, &b) in row_bytes[..(hi - lo)].iter().enumerate() {
        if total_acc.saturating_add(b) > max_block_raw_bytes && i > 0 {
            hi = lo + i;
            break;
        }
        total_acc = total_acc.saturating_add(b);
    }

    hi.max(lo + 1)
}

fn compress_append(
    raw: &[u8],
    comp_buf: &mut AcVec<u8>,
    payload_buf: &mut AcVec<u8>,
) -> SpillResult<(u32, u32, u32)> {
    let rel_off = u32::try_from(payload_buf.len())
        .map_err(|_| SpillError::invalid_layout("spill block payload exceeded 4 GiB"))?;
    let raw_len = u32::try_from(raw.len())
        .map_err(|_| SpillError::invalid_layout("spill column raw payload exceeded 4 GiB"))?;
    if raw.is_empty() {
        return Ok((rel_off, 0, 0));
    }
    if raw.len() >= 64 && raw.len() <= LZ4_MAX_SINGLE_BUF {
        let bound = lz4::block::compress_bound(raw.len())
            .map_err(|e| SpillError::io("lz4 compress_bound", e))?;
        comp_buf
            .resize(bound, 0)
            .map_err(|_| SpillError::out_of_memory())?;
        let n = lz4::block::compress_to_buffer(raw, None, false, comp_buf)
            .map_err(|e| SpillError::io("lz4 compress spill block", e))?;
        if n < raw.len() && n <= COMP_LEN_MASK as usize {
            payload_buf
                .extend_from_slice(&comp_buf[..n])
                .map_err(|_| SpillError::out_of_memory())?;
            return Ok((rel_off, (n as u32) | COMP_FLAG_LZ4, raw_len));
        }
    }
    if raw.len() > COMP_LEN_MASK as usize {
        return Err(SpillError::invalid_layout(format!(
            "uncompressed spill column payload {} exceeded 2 GiB",
            raw.len()
        )));
    }
    payload_buf
        .extend_from_slice(raw)
        .map_err(|_| SpillError::out_of_memory())?;
    Ok((rel_off, raw_len, raw_len))
}

#[inline]
fn clear_or_release_acvec(buf: &mut AcVec<u8>, cap_bytes: usize, allocator: &QdbAllocator) {
    buf.clear();
    if buf.capacity() > cap_bytes {
        *buf = AcVec::new_in(allocator.clone());
    }
}

#[inline]
fn slice_from_ram(start_offset: u64, data: &[u8], offset: u64, len: usize) -> SpillResult<&[u8]> {
    let rel_u64 = offset.checked_sub(start_offset).ok_or_else(|| {
        SpillError::invalid_layout(format!(
            "spill RAM read offset {} precedes block start {}",
            offset, start_offset
        ))
    })?;
    let rel = usize::try_from(rel_u64)
        .map_err(|_| SpillError::invalid_layout("spill RAM relative offset overflow"))?;
    let rel_end = rel
        .checked_add(len)
        .ok_or_else(|| SpillError::invalid_layout("spill RAM slice end overflow"))?;
    if rel_end > data.len() {
        return Err(SpillError::invalid_layout(format!(
            "spill RAM read [{}..{}) exceeds block length {}",
            rel,
            rel_end,
            data.len()
        )));
    }
    Ok(&data[rel..rel_end])
}

/// Reads and decompresses a stored column entry directly into `dst`, which must already have
/// `dst.len() == raw_len as usize`. When `source` is [`BlockSource::Ram`], decompresses or
/// copies directly from the checked-out RAM slice with zero intermediate `io_scratch` copy,
/// zero mutex locking, and zero binary search.
pub(crate) fn read_and_decompress_into_slice_from_source(
    source: BlockSource<'_>,
    payload_base: u64,
    rel_off: u32,
    comp_tagged: u32,
    raw_len: u32,
    io_scratch: &mut AcVec<u8>,
    dst: &mut [u8],
) -> SpillResult<()> {
    let raw_usize = raw_len as usize;
    if dst.len() != raw_usize {
        return Err(SpillError::invalid_layout(format!(
            "spill decompress destination len {} != raw_len {}",
            dst.len(),
            raw_usize
        )));
    }
    if raw_usize == 0 {
        return Ok(());
    }
    let is_lz4 = (comp_tagged & COMP_FLAG_LZ4) != 0;
    let comp_len = (comp_tagged & COMP_LEN_MASK) as usize;
    let file_off = payload_base
        .checked_add(rel_off as u64)
        .ok_or_else(|| SpillError::invalid_layout("spill payload offset overflow"))?;
    if !is_lz4 {
        if comp_len != raw_usize {
            return Err(SpillError::invalid_layout(format!(
                "corrupt uncompressed spill entry: stored {} != raw {}",
                comp_len, raw_usize
            )));
        }
        return match source {
            BlockSource::Ram { start_offset, data } => {
                let src = slice_from_ram(start_offset, data, file_off, raw_usize)?;
                dst.copy_from_slice(src);
                Ok(())
            }
            BlockSource::File(file) => file.read_exact_at(dst, file_off),
        };
    }
    if raw_usize > LZ4_MAX_SINGLE_BUF {
        return Err(SpillError::invalid_layout(format!(
            "corrupt lz4 spill column raw_len {} exceeds max {}",
            raw_usize, LZ4_MAX_SINGLE_BUF
        )));
    }
    if comp_len == 0 || comp_len >= raw_usize {
        return Err(SpillError::invalid_layout(format!(
            "corrupt lz4 spill column: comp_len {} invalid for raw_len {}",
            comp_len, raw_usize
        )));
    }
    let dec = match source {
        BlockSource::Ram { start_offset, data } => {
            let src = slice_from_ram(start_offset, data, file_off, comp_len)?;
            lz4::block::decompress_to_buffer(src, Some(raw_len as i32), dst)
                .map_err(|e| SpillError::io("lz4 decompress spill column", e))?
        }
        BlockSource::File(file) => {
            io_scratch
                .resize(comp_len, 0)
                .map_err(|_| SpillError::out_of_memory())?;
            file.read_exact_at(io_scratch, file_off)?;
            lz4::block::decompress_to_buffer(io_scratch, Some(raw_len as i32), dst)
                .map_err(|e| SpillError::io("lz4 decompress spill column", e))?
        }
    };
    if dec != raw_usize {
        return Err(SpillError::invalid_layout(format!(
            "corrupt lz4 spill column: decompressed {} != expected {}",
            dec, raw_usize
        )));
    }
    Ok(())
}

/// Reads and decompresses a stored column entry from `source` into `out_raw`.
pub(crate) fn read_and_decompress_from_source(
    source: BlockSource<'_>,
    payload_base: u64,
    rel_off: u32,
    comp_tagged: u32,
    raw_len: u32,
    io_scratch: &mut AcVec<u8>,
    out_raw: &mut AcVec<u8>,
) -> SpillResult<()> {
    let raw_usize = raw_len as usize;
    out_raw.clear();
    if raw_usize == 0 {
        return Ok(());
    }
    out_raw
        .resize(raw_usize, 0)
        .map_err(|_| SpillError::out_of_memory())?;
    read_and_decompress_into_slice_from_source(
        source,
        payload_base,
        rel_off,
        comp_tagged,
        raw_len,
        io_scratch,
        out_raw,
    )
}

pub(crate) fn read_and_decompress(
    file: &SpillFileHandle,
    payload_base: u64,
    rel_off: u32,
    comp_tagged: u32,
    raw_len: u32,
    io_scratch: &mut AcVec<u8>,
    out_raw: &mut AcVec<u8>,
) -> SpillResult<()> {
    read_and_decompress_from_source(
        BlockSource::File(file),
        payload_base,
        rel_off,
        comp_tagged,
        raw_len,
        io_scratch,
        out_raw,
    )
}

/// Reads and validates a spill block header and column directory from `source`, returning `payload_base`.
pub(crate) fn read_block_header_from_source(
    source: BlockSource<'_>,
    block: &SpillBlockMeta,
    num_cols: usize,
    header_scratch: &mut Vec<u8>,
    out_dir: &mut Vec<ColDirEntry>,
) -> SpillResult<u64> {
    if block.row_count == 0 {
        return Err(SpillError::invalid_layout(
            "corrupt spill block with 0 rows",
        ));
    }
    let header_len = BLOCK_HEADER_FIXED_BYTES + num_cols * COL_DIR_ENTRY_BYTES;
    let hdr: &[u8] = match source {
        BlockSource::Ram { start_offset, data } => {
            slice_from_ram(start_offset, data, block.file_offset, header_len)?
        }
        BlockSource::File(file) => {
            header_scratch.resize(header_len, 0);
            file.read_exact_at(header_scratch, block.file_offset)?;
            &header_scratch[..header_len]
        }
    };
    if hdr[0..4] != BLOCK_MAGIC {
        return Err(SpillError::invalid_layout("corrupt spill block magic"));
    }
    let stored_rows = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
    let stored_cols = u32::from_le_bytes(hdr[8..12].try_into().unwrap()) as usize;
    if stored_rows != block.row_count || stored_cols != num_cols {
        return Err(SpillError::invalid_layout(format!(
            "spill block header mismatch: rows {}/{}, cols {}/{}",
            stored_rows, block.row_count, stored_cols, num_cols
        )));
    }

    out_dir.clear();
    out_dir.reserve(num_cols);
    for c in 0..num_cols {
        let pos = BLOCK_HEADER_FIXED_BYTES + c * COL_DIR_ENTRY_BYTES;
        out_dir.push(ColDirEntry::decode(&hdr[pos..pos + COL_DIR_ENTRY_BYTES]));
    }

    block
        .file_offset
        .checked_add(header_len as u64)
        .ok_or_else(|| SpillError::invalid_layout("spill block payload_base overflow"))
}

/// Reads and validates a spill block header and column directory, returning `payload_base`.
pub(crate) fn read_block_header(
    file: &SpillFileHandle,
    block: &SpillBlockMeta,
    num_cols: usize,
    header_scratch: &mut Vec<u8>,
    out_dir: &mut Vec<ColDirEntry>,
) -> SpillResult<u64> {
    read_block_header_from_source(
        BlockSource::File(file),
        block,
        num_cols,
        header_scratch,
        out_dir,
    )
}
