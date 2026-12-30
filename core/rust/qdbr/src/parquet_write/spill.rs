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

//! Bounded-memory LZ4-compressed columnar sorted-run spill store and
//! `O(1)`-block-RAM column-at-a-time streaming K-way merge engine.
//!
//! Shared across all `DirectParquetSink` ingestion paths (`COPY ... FROM` for
//! both Native and `FORMAT PARQUET`, `CREATE TABLE ... FORMAT PARQUET AS SELECT`,
//! and `INSERT INTO ... SELECT`).
//!
//! Key invariants:
//! - At most ONE append-only spill file per worker/writer (`W` open FDs total,
//!   independent of partition count or flush count).
//! - Unsorted partitions spill directly through a timestamp sort permutation
//!   `order: Option<&[u32]>` without permuting whole column buffers in RAM.
//! - Every spill block is capped by BOTH row count (`SPILL_BLOCK_ROWS`) and
//!   cumulative multi-column uncompressed payload (`max_block_raw_bytes`),
//!   guaranteeing bounded `SpillWriter` and Phase 2 merge working sets even on
//!   wide tables and tight `MemoryTracker` limits.
//! - Phase 2 K-way merge decompresses strictly ONE column block at a time via
//!   2-pass slice-grouped gather (`O(1)` block RAM regardless of run count `R`),
//!   producing strictly monotonic `Varchar`/`String`/`Binary` data buffers.
//! - Temp files are unlinked on [`Drop`] (best-effort) so cancelled or failed
//!   imports never leak spill files.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
#[cfg(windows)]
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(windows)]
use std::sync::Mutex;

use crate::allocator::{AcVec, QdbAllocator};
use crate::parquet::error::{fmt_err, ParquetError, ParquetErrorReason, ParquetResult};
use crate::parquet_write::varchar::{
    HEADER_FLAGS_WIDTH, HEADER_FLAG_INLINED, HEADER_FLAG_NULL, VARCHAR_MAX_COLUMN_SIZE,
};

/// Target maximum rows per spilled block. Kept compact so K-way merge over
/// hundreds of runs holds tiny timestamp slices (~64-128 KiB/run) in RAM.
pub(crate) const SPILL_BLOCK_ROWS: usize = 16_384;

/// Default maximum cumulative uncompressed payload bytes across ALL columns
/// inside one spill block before splitting into the next block.
pub(crate) const SPILL_MAX_BLOCK_RAW_BYTES: usize = 16 * 1024 * 1024;

/// Minimum allowed block raw-byte cap when running under tight memory limits.
pub(crate) const SPILL_MIN_BLOCK_RAW_BYTES: usize = 256 * 1024;

/// Upper bound accepted by `lz4::block::compress_to_buffer` / `decompress_to_buffer`
/// (`i32` safety cap).
const LZ4_MAX_SINGLE_BUF: usize = 128 * 1024 * 1024;

const BLOCK_MAGIC: [u8; 4] = *b"QBLK";
const BLOCK_HEADER_FIXED_BYTES: usize = 12; // magic(4) + row_count(4) + num_cols(4)
const COL_DIR_ENTRY_BYTES: usize = 24;
const COMP_FLAG_LZ4: u32 = 1u32 << 31;
const COMP_LEN_MASK: u32 = !COMP_FLAG_LZ4;
const VARCHAR_AUX_ENTRY_BYTES: usize = 16;

static SPILL_FILE_SEQ: AtomicU64 = AtomicU64::new(1);

#[inline]
fn oom_err() -> ParquetError {
    ParquetError::with_descr(
        ParquetErrorReason::OutOfMemory(None),
        "out of memory in direct sink spill",
    )
}

#[inline]
fn io_err(ctx: &str, err: std::io::Error) -> ParquetError {
    ParquetError::with_descr(ParquetErrorReason::Io(err.into()), ctx)
}

/// Column physical layout understood by the spill encoder and K-way merge gatherer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SpillColKind {
    Timestamps,
    Fixed { elem_size: usize },
    Varchar,
    String,
    Binary,
}

/// Read-only view of one column in a partition being spilled (sorted directly or
/// indexed via `order: Option<&[u32]>`).
pub(crate) enum SpillColSlice<'a> {
    Timestamps(&'a [i64]),
    Fixed { data: &'a [u8], elem_size: usize },
    Varchar { aux: &'a [u8], data: &'a [u8] },
    String { aux: &'a [i64], data: &'a [u8] },
    Binary { aux: &'a [i64], data: &'a [u8] },
}

/// Fixed 24-byte on-disk directory entry describing one column inside a spill block.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ColDirEntry {
    pub data_rel_off: u32,
    /// Top bit (`COMP_FLAG_LZ4`) indicates LZ4 block compression; lower 31 bits store on-disk byte len.
    pub data_comp_tagged: u32,
    pub data_raw_len: u32,
    pub aux_rel_off: u32,
    pub aux_comp_tagged: u32,
    pub aux_raw_len: u32,
}

impl ColDirEntry {
    #[inline]
    fn encode(&self, dst: &mut [u8; COL_DIR_ENTRY_BYTES]) {
        dst[0..4].copy_from_slice(&self.data_rel_off.to_le_bytes());
        dst[4..8].copy_from_slice(&self.data_comp_tagged.to_le_bytes());
        dst[8..12].copy_from_slice(&self.data_raw_len.to_le_bytes());
        dst[12..16].copy_from_slice(&self.aux_rel_off.to_le_bytes());
        dst[16..20].copy_from_slice(&self.aux_comp_tagged.to_le_bytes());
        dst[20..24].copy_from_slice(&self.aux_raw_len.to_le_bytes());
    }

    #[inline]
    fn decode(src: &[u8]) -> Self {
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

/// Compact in-RAM index entry for one sorted block within a spill run.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SpillBlockMeta {
    pub file_offset: u64,
    pub row_count: u32,
}

/// Compact in-RAM descriptor for one sorted spill run belonging to `(worker_id, part_ts)`.
#[derive(Clone, Debug)]
pub(crate) struct SpillRunMeta {
    pub worker_id: u32,
    pub run_seq: u32,
    pub part_ts: i64,
    pub total_rows: usize,
    pub min_ts: i64,
    pub max_ts: i64,
    pub blocks: Vec<SpillBlockMeta>,
}

/// Read-only thread-safe handle to one worker's spill file. Automatically unlinks
/// the temp file on [`Drop`] so failed or cancelled executions never leave leftovers.
pub(crate) struct SpillFileHandle {
    path: PathBuf,
    #[cfg(unix)]
    file: File,
    #[cfg(windows)]
    file: Mutex<File>,
}

impl SpillFileHandle {
    fn open_read(path: PathBuf) -> ParquetResult<Self> {
        let file = File::open(&path).map_err(|e| io_err("open spill file for reading", e))?;
        Ok(Self {
            path,
            #[cfg(unix)]
            file,
            #[cfg(windows)]
            file: Mutex::new(file),
        })
    }

    pub(crate) fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> ParquetResult<()> {
        if buf.is_empty() {
            return Ok(());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file
                .read_exact_at(buf, offset)
                .map_err(|e| io_err("read spill file block", e))
        }
        #[cfg(windows)]
        {
            use std::io::Read;
            let mut guard = self
                .file
                .lock()
                .map_err(|_| fmt_err!(InvalidLayout, "spill file mutex poisoned"))?;
            guard
                .seek(SeekFrom::Start(offset))
                .map_err(|e| io_err("seek spill file", e))?;
            guard
                .read_exact(buf)
                .map_err(|e| io_err("read spill file block", e))
        }
    }

    #[cfg(test)]
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SpillFileHandle {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Append-only single-file spill writer owned by one worker/sink during Phase 1.
/// Automatically removes its file if dropped before [`SpillWriter::finish`].
pub(crate) struct SpillWriter {
    allocator: QdbAllocator,
    path: PathBuf,
    writer: Option<BufWriter<File>>,
    written_offset: u64,
    worker_id: u32,
    max_block_raw_bytes: usize,
    next_run_seq: u32,
    runs: Vec<SpillRunMeta>,
    // Reusable staging buffers tracked by QdbAllocator and released after each spill.
    payload_buf: AcVec<u8>,
    comp_buf: AcVec<u8>,
    aux_scratch: AcVec<u8>,
    data_scratch: AcVec<u8>,
    block_row_bytes: Vec<usize>,
}

impl SpillWriter {
    pub(crate) fn create(
        dir: &Path,
        worker_id: u32,
        max_block_raw_bytes: usize,
        allocator: QdbAllocator,
    ) -> ParquetResult<Self> {
        std::fs::create_dir_all(dir).map_err(|e| io_err("create spill directory", e))?;
        let seq = SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let file_name = format!("qdb_spill_{pid}_w{worker_id}_{seq}.qrun");
        let path = dir.join(file_name);
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .map_err(|e| io_err("create spill file", e))?;
        let block_cap =
            max_block_raw_bytes.clamp(SPILL_MIN_BLOCK_RAW_BYTES, SPILL_MAX_BLOCK_RAW_BYTES);
        Ok(Self {
            payload_buf: AcVec::new_in(allocator.clone()),
            comp_buf: AcVec::new_in(allocator.clone()),
            aux_scratch: AcVec::new_in(allocator.clone()),
            data_scratch: AcVec::new_in(allocator.clone()),
            allocator,
            path,
            writer: Some(BufWriter::with_capacity(256 * 1024, file)),
            written_offset: 0,
            worker_id,
            max_block_raw_bytes: block_cap,
            next_run_seq: 0,
            runs: Vec::new(),
            block_row_bytes: Vec::new(),
        })
    }

    pub(crate) fn spill_sorted_partition(
        &mut self,
        part_ts: i64,
        row_count: usize,
        ts_col_idx: usize,
        cols: &[SpillColSlice<'_>],
        order: Option<&[u32]>,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        if row_count == 0 {
            return Ok(());
        }
        let ts_slice = match cols.get(ts_col_idx) {
            Some(SpillColSlice::Timestamps(ts)) => *ts,
            _ => {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid ts_col_idx {} for spill_sorted_partition",
                    ts_col_idx
                ));
            }
        };
        if ts_slice.len() != row_count {
            return Err(fmt_err!(
                InvalidLayout,
                "timestamp length {} != row_count {}",
                ts_slice.len(),
                row_count
            ));
        }
        if let Some(ord) = order {
            if ord.len() != row_count {
                return Err(fmt_err!(
                    InvalidLayout,
                    "sort order length {} != row_count {}",
                    ord.len(),
                    row_count
                ));
            }
            if ord.iter().any(|&idx| (idx as usize) >= row_count) {
                return Err(fmt_err!(
                    InvalidLayout,
                    "sort order index out of bounds for row_count {}",
                    row_count
                ));
            }
        }

        let mut blocks = Vec::new();
        let mut lo = 0usize;
        while lo < row_count {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "direct sink spill cancelled"));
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
            let block_meta = self.write_block(cols, lo, hi, order)?;
            blocks.push(block_meta);
            lo = hi;
        }

        // Release tracked staging buffers between partition spills so idle SpillWriter
        // holds zero QdbAllocator memory.
        self.payload_buf = AcVec::new_in(self.allocator.clone());
        self.comp_buf = AcVec::new_in(self.allocator.clone());
        self.aux_scratch = AcVec::new_in(self.allocator.clone());
        self.data_scratch = AcVec::new_in(self.allocator.clone());

        let (min_ts, max_ts) = match order {
            Some(ord) => (
                ts_slice[ord[0] as usize],
                ts_slice[ord[row_count - 1] as usize],
            ),
            None => (ts_slice[0], ts_slice[row_count - 1]),
        };
        let run_seq = self.next_run_seq;
        self.next_run_seq = self.next_run_seq.wrapping_add(1);
        self.runs.push(SpillRunMeta {
            worker_id: self.worker_id,
            run_seq,
            part_ts,
            total_rows: row_count,
            min_ts,
            max_ts,
            blocks,
        });
        Ok(())
    }

    fn write_block(
        &mut self,
        cols: &[SpillColSlice<'_>],
        lo: usize,
        hi: usize,
        order: Option<&[u32]>,
    ) -> ParquetResult<SpillBlockMeta> {
        let block_rows = hi - lo;
        let num_cols = cols.len();
        let file_offset = self.written_offset;

        self.payload_buf.clear();
        let mut dir = vec![ColDirEntry::default(); num_cols];

        for (c, col) in cols.iter().enumerate() {
            match col {
                SpillColSlice::Timestamps(ts) => {
                    let (rel_off, comp_tagged, raw_len) = match order {
                        None => {
                            let slice = &ts[lo..hi];
                            // SAFETY: `[i64]` is a contiguous POD byte slice.
                            let raw = unsafe {
                                std::slice::from_raw_parts(
                                    slice.as_ptr() as *const u8,
                                    std::mem::size_of_val(slice),
                                )
                            };
                            compress_append(raw, &mut self.comp_buf, &mut self.payload_buf)?
                        }
                        Some(ord) => {
                            self.data_scratch.clear();
                            self.data_scratch
                                .reserve(block_rows * 8)
                                .map_err(|_| oom_err())?;
                            for &r in &ord[lo..hi] {
                                self.data_scratch
                                    .extend_from_slice(&ts[r as usize].to_le_bytes())
                                    .map_err(|_| oom_err())?;
                            }
                            compress_append(
                                &self.data_scratch,
                                &mut self.comp_buf,
                                &mut self.payload_buf,
                            )?
                        }
                    };
                    dir[c].data_rel_off = rel_off;
                    dir[c].data_comp_tagged = comp_tagged;
                    dir[c].data_raw_len = raw_len;
                }
                SpillColSlice::Fixed { data, elem_size } => {
                    let es = *elem_size;
                    let (rel_off, comp_tagged, raw_len) = match order {
                        None => {
                            let raw = &data[lo * es..hi * es];
                            compress_append(raw, &mut self.comp_buf, &mut self.payload_buf)?
                        }
                        Some(ord) => {
                            let total = block_rows * es;
                            self.data_scratch.clear();
                            self.data_scratch.reserve(total).map_err(|_| oom_err())?;
                            for &r in &ord[lo..hi] {
                                let src_off = (r as usize) * es;
                                self.data_scratch
                                    .extend_from_slice(&data[src_off..src_off + es])
                                    .map_err(|_| oom_err())?;
                            }
                            compress_append(
                                &self.data_scratch,
                                &mut self.comp_buf,
                                &mut self.payload_buf,
                            )?
                        }
                    };
                    dir[c].data_rel_off = rel_off;
                    dir[c].data_comp_tagged = comp_tagged;
                    dir[c].data_raw_len = raw_len;
                }
                SpillColSlice::Varchar { aux, data } => {
                    self.aux_scratch.clear();
                    self.data_scratch.clear();
                    self.aux_scratch
                        .reserve(block_rows * VARCHAR_AUX_ENTRY_BYTES)
                        .map_err(|_| oom_err())?;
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
                        if (entry[0] & (HEADER_FLAG_NULL | HEADER_FLAG_INLINED)) == 0 {
                            let hdr = u32::from_le_bytes(entry[0..4].try_into().unwrap());
                            let len = (hdr >> HEADER_FLAGS_WIDTH) as usize;
                            let hi_word = u64::from_le_bytes(entry[8..16].try_into().unwrap());
                            let old_off = (hi_word >> 16) as usize;
                            self.data_scratch
                                .extend_from_slice(&data[old_off..old_off + len])
                                .map_err(|_| oom_err())?;
                        }
                        rebased[10..16].copy_from_slice(&new_off.to_le_bytes()[0..6]);
                        self.aux_scratch
                            .extend_from_slice(&rebased)
                            .map_err(|_| oom_err())?;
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
                    dir[c].data_rel_off = d_off;
                    dir[c].data_comp_tagged = d_comp;
                    dir[c].data_raw_len = d_raw;
                    dir[c].aux_rel_off = a_off;
                    dir[c].aux_comp_tagged = a_comp;
                    dir[c].aux_raw_len = a_raw;
                }
                SpillColSlice::String { aux, data } | SpillColSlice::Binary { aux, data } => {
                    let (d_off, d_comp, d_raw) = match order {
                        None => {
                            let base = aux[lo];
                            let end = aux[hi];
                            let raw_data = &data[base as usize..end as usize];
                            self.aux_scratch.clear();
                            self.aux_scratch
                                .reserve((block_rows + 1) * 8)
                                .map_err(|_| oom_err())?;
                            for &off in &aux[lo..=hi] {
                                self.aux_scratch
                                    .extend_from_slice(&(off - base).to_le_bytes())
                                    .map_err(|_| oom_err())?;
                            }
                            compress_append(raw_data, &mut self.comp_buf, &mut self.payload_buf)?
                        }
                        Some(ord) => {
                            self.aux_scratch.clear();
                            self.data_scratch.clear();
                            self.aux_scratch
                                .reserve((block_rows + 1) * 8)
                                .map_err(|_| oom_err())?;
                            self.aux_scratch
                                .extend_from_slice(&0i64.to_le_bytes())
                                .map_err(|_| oom_err())?;
                            for &r_u32 in &ord[lo..hi] {
                                let r = r_u32 as usize;
                                let s = aux[r] as usize;
                                let e = aux[r + 1] as usize;
                                self.data_scratch
                                    .extend_from_slice(&data[s..e])
                                    .map_err(|_| oom_err())?;
                                self.aux_scratch
                                    .extend_from_slice(
                                        &(self.data_scratch.len() as i64).to_le_bytes(),
                                    )
                                    .map_err(|_| oom_err())?;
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
                    dir[c].data_rel_off = d_off;
                    dir[c].data_comp_tagged = d_comp;
                    dir[c].data_raw_len = d_raw;
                    dir[c].aux_rel_off = a_off;
                    dir[c].aux_comp_tagged = a_comp;
                    dir[c].aux_raw_len = a_raw;
                }
            }
        }

        let header_bytes = BLOCK_HEADER_FIXED_BYTES + num_cols * COL_DIR_ENTRY_BYTES;
        let writer = self.writer.as_mut().unwrap();
        writer
            .write_all(&BLOCK_MAGIC)
            .map_err(|e| io_err("write spill block magic", e))?;
        writer
            .write_all(&(block_rows as u32).to_le_bytes())
            .map_err(|e| io_err("write spill block rows", e))?;
        writer
            .write_all(&(num_cols as u32).to_le_bytes())
            .map_err(|e| io_err("write spill block num_cols", e))?;

        let mut dir_buf = [0u8; COL_DIR_ENTRY_BYTES];
        for entry in &dir {
            entry.encode(&mut dir_buf);
            writer
                .write_all(&dir_buf)
                .map_err(|e| io_err("write spill block col dir", e))?;
        }
        writer
            .write_all(&self.payload_buf)
            .map_err(|e| io_err("write spill block payload", e))?;

        self.written_offset += (header_bytes + self.payload_buf.len()) as u64;

        Ok(SpillBlockMeta { file_offset, row_count: block_rows as u32 })
    }

    pub(crate) fn finish(mut self) -> ParquetResult<(SpillFileHandle, Vec<SpillRunMeta>)> {
        if let Some(mut w) = self.writer.take() {
            w.flush().map_err(|e| io_err("flush spill file", e))?;
        }
        // Open read handle BEFORE clearing `self.path` so Drop still unlinks the file on error.
        let handle = SpillFileHandle::open_read(self.path.clone())?;
        self.path.clear();
        let runs = std::mem::take(&mut self.runs);
        Ok((handle, runs))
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
            SpillColSlice::Timestamps(_) => fixed_per_row = fixed_per_row.saturating_add(8),
            SpillColSlice::Fixed { elem_size, .. } => {
                fixed_per_row = fixed_per_row.saturating_add(*elem_size);
            }
            SpillColSlice::Varchar { .. } => {
                fixed_per_row = fixed_per_row.saturating_add(VARCHAR_AUX_ENTRY_BYTES);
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
                    let len = (aux[r + 1] - aux[r]).max(0) as usize;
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
                    if (entry[0] & (HEADER_FLAG_NULL | HEADER_FLAG_INLINED)) == 0 {
                        let hdr = u32::from_le_bytes(entry[0..4].try_into().unwrap());
                        let len = (hdr >> HEADER_FLAGS_WIDTH) as usize;
                        if col_acc.saturating_add(len) > max_block_raw_bytes && i > 0 {
                            hi = lo + i;
                            break;
                        }
                        col_acc = col_acc.saturating_add(len);
                        *slot = slot.saturating_add(len);
                    }
                }
            }
            SpillColSlice::Timestamps(_) | SpillColSlice::Fixed { .. } => {}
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
) -> ParquetResult<(u32, u32, u32)> {
    let rel_off = u32::try_from(payload_buf.len())
        .map_err(|_| fmt_err!(InvalidLayout, "spill block payload exceeded 4 GiB"))?;
    let raw_len = u32::try_from(raw.len())
        .map_err(|_| fmt_err!(InvalidLayout, "spill column raw payload exceeded 4 GiB"))?;
    if raw.is_empty() {
        return Ok((rel_off, 0, 0));
    }
    if raw.len() >= 64 && raw.len() <= LZ4_MAX_SINGLE_BUF {
        let bound =
            lz4::block::compress_bound(raw.len()).map_err(|e| io_err("lz4 compress_bound", e))?;
        comp_buf.resize(bound, 0).map_err(|_| oom_err())?;
        let n = lz4::block::compress_to_buffer(raw, None, false, comp_buf)
            .map_err(|e| io_err("lz4 compress spill block", e))?;
        if n < raw.len() && n <= COMP_LEN_MASK as usize {
            payload_buf
                .extend_from_slice(&comp_buf[..n])
                .map_err(|_| oom_err())?;
            return Ok((rel_off, (n as u32) | COMP_FLAG_LZ4, raw_len));
        }
    }
    if raw.len() > COMP_LEN_MASK as usize {
        return Err(fmt_err!(
            InvalidLayout,
            "uncompressed spill column payload {} exceeded 2 GiB",
            raw.len()
        ));
    }
    payload_buf.extend_from_slice(raw).map_err(|_| oom_err())?;
    Ok((rel_off, raw_len, raw_len))
}

fn read_and_decompress(
    file: &SpillFileHandle,
    payload_base: u64,
    rel_off: u32,
    comp_tagged: u32,
    raw_len: u32,
    io_scratch: &mut AcVec<u8>,
    out_raw: &mut AcVec<u8>,
) -> ParquetResult<()> {
    let raw_usize = raw_len as usize;
    out_raw.clear();
    if raw_usize == 0 {
        return Ok(());
    }
    let is_lz4 = (comp_tagged & COMP_FLAG_LZ4) != 0;
    let comp_len = (comp_tagged & COMP_LEN_MASK) as usize;
    let file_off = payload_base + rel_off as u64;
    if !is_lz4 {
        if comp_len != raw_usize {
            return Err(fmt_err!(
                InvalidLayout,
                "corrupt uncompressed spill entry: stored {} != raw {}",
                comp_len,
                raw_usize
            ));
        }
        out_raw.resize(raw_usize, 0).map_err(|_| oom_err())?;
        file.read_exact_at(out_raw, file_off)?;
        return Ok(());
    }
    if raw_usize > LZ4_MAX_SINGLE_BUF {
        return Err(fmt_err!(
            InvalidLayout,
            "corrupt lz4 spill column raw_len {} exceeds max {}",
            raw_usize,
            LZ4_MAX_SINGLE_BUF
        ));
    }
    io_scratch.resize(comp_len, 0).map_err(|_| oom_err())?;
    file.read_exact_at(io_scratch, file_off)?;
    out_raw.resize(raw_usize, 0).map_err(|_| oom_err())?;
    let dec = lz4::block::decompress_to_buffer(io_scratch, Some(raw_len as i32), out_raw)
        .map_err(|e| io_err("lz4 decompress spill column", e))?;
    if dec != raw_usize {
        return Err(fmt_err!(
            InvalidLayout,
            "corrupt lz4 spill column: decompressed {} != expected {}",
            dec,
            raw_usize
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn read_block_header_and_ts(
    file: &SpillFileHandle,
    block: &SpillBlockMeta,
    num_cols: usize,
    ts_col_idx: usize,
    header_scratch: &mut Vec<u8>,
    io_scratch: &mut AcVec<u8>,
    raw_scratch: &mut AcVec<u8>,
    out_dir: &mut Vec<ColDirEntry>,
    out_ts: &mut Vec<i64>,
) -> ParquetResult<()> {
    if block.row_count == 0 {
        return Err(fmt_err!(InvalidLayout, "corrupt spill block with 0 rows"));
    }
    let header_len = BLOCK_HEADER_FIXED_BYTES + num_cols * COL_DIR_ENTRY_BYTES;
    header_scratch.resize(header_len, 0);
    file.read_exact_at(header_scratch, block.file_offset)?;
    if header_scratch[0..4] != BLOCK_MAGIC {
        return Err(fmt_err!(InvalidLayout, "corrupt spill block magic"));
    }
    let stored_rows = u32::from_le_bytes(header_scratch[4..8].try_into().unwrap());
    let stored_cols = u32::from_le_bytes(header_scratch[8..12].try_into().unwrap()) as usize;
    if stored_rows != block.row_count || stored_cols != num_cols {
        return Err(fmt_err!(
            InvalidLayout,
            "spill block header mismatch: rows {}/{}, cols {}/{}",
            stored_rows,
            block.row_count,
            stored_cols,
            num_cols
        ));
    }

    out_dir.clear();
    out_dir.reserve(num_cols);
    for c in 0..num_cols {
        let pos = BLOCK_HEADER_FIXED_BYTES + c * COL_DIR_ENTRY_BYTES;
        out_dir.push(ColDirEntry::decode(
            &header_scratch[pos..pos + COL_DIR_ENTRY_BYTES],
        ));
    }

    let ts_entry = out_dir[ts_col_idx];
    let payload_base = block.file_offset + header_len as u64;
    read_and_decompress(
        file,
        payload_base,
        ts_entry.data_rel_off,
        ts_entry.data_comp_tagged,
        ts_entry.data_raw_len,
        io_scratch,
        raw_scratch,
    )?;
    if raw_scratch.len() != (block.row_count as usize) * 8 {
        return Err(fmt_err!(
            InvalidLayout,
            "spill timestamp payload length {} != {}",
            raw_scratch.len(),
            (block.row_count as usize) * 8
        ));
    }
    out_ts.clear();
    out_ts.reserve(block.row_count as usize);
    for chunk in raw_scratch.as_chunks::<8>().0 {
        out_ts.push(i64::from_le_bytes(*chunk));
    }
    Ok(())
}

/// Identifies one row picked during K-way timestamp merge: `(slice_idx, row_in_block)`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RowPick {
    pub slice_idx: u32,
    pub row_in_block: u32,
}

/// Describes one spilled block referenced by at least one [`RowPick`] in the current output chunk.
#[derive(Clone, Debug)]
pub(crate) struct ActiveBlockSlice {
    pub file_idx: usize,
    pub worker_id: usize,
    pub row_count: usize,
    pub payload_base: u64,
    pub col_dir: Vec<ColDirEntry>,
}

/// Reusable slice-grouped row picks computed ONCE per K-way merge chunk and shared read-only
/// across all columns (including concurrently across Rayon worker threads).
///
/// Packs `(out_row, row_in_block)` contiguously by `slice_idx` via a 2-pass linear counting sort
/// so every column decompresses each active spill block strictly once (`O(1)` block RAM) without
/// repeating the counting sort per column.
#[derive(Default)]
pub(crate) struct GroupedPicks {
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
    pub(crate) fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    pub(crate) fn row_count(&self) -> usize {
        self.row_count
    }

    /// Validates `picks` against `active_slices` and groups `(out_row, row_in_block)` pairs
    /// contiguously by `slice_idx`. Reuses internal allocations across chunks.
    pub(crate) fn build(
        &mut self,
        picks: &[RowPick],
        active_slices: &[ActiveBlockSlice],
    ) -> ParquetResult<()> {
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
            return Err(fmt_err!(
                Unsupported,
                "spill merge chunk row_count {} exceeds u32::MAX",
                row_count
            ));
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
                return Err(fmt_err!(
                    InvalidLayout,
                    "spill merge pick ({}, {}) out of bounds",
                    pick.slice_idx,
                    pick.row_in_block
                ));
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
pub(crate) struct MergeColScratch {
    io_scratch: AcVec<u8>,
    one_data: AcVec<u8>,
    one_aux: AcVec<u8>,
    row_lens: Vec<u32>,
    row_dst_offs: Vec<u64>,
    grouped_src_offs: Vec<u32>,
    slice_has_data: Vec<bool>,
}

impl MergeColScratch {
    pub(crate) fn new(allocator: QdbAllocator) -> Self {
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

struct RunStreamState {
    file_idx: usize,
    worker_id: usize,
    blocks: Vec<SpillBlockMeta>,
    block_idx: usize,
    row_in_block: usize,
    ts_buf: Vec<i64>,
    col_dir: Vec<ColDirEntry>,
    /// Index in `active_slices` for the current block during the active `next_chunk` call, or `u32::MAX`.
    active_slice_id: u32,
}

/// Streaming K-way merge cursor over `R` sorted spill runs belonging to one partition.
///
/// Memory footprint is `O(R * SPILL_BLOCK_ROWS * 8 bytes)` for timestamps only;
/// all non-timestamp columns are decompressed lazily ONE column and ONE block
/// at a time in [`SpillMergeCursor::materialize_column`].
pub(crate) struct SpillMergeCursor<'a> {
    files: &'a [SpillFileHandle],
    num_cols: usize,
    ts_col_idx: usize,
    runs: Vec<RunStreamState>,
    /// Min-heap of `(timestamp, run_ord, run_idx)` guaranteeing stable deterministic order.
    heap: BinaryHeap<Reverse<(i64, u32, u32)>>,
    header_scratch: Vec<u8>,
    io_scratch: AcVec<u8>,
    raw_scratch: AcVec<u8>,
}

impl<'a> SpillMergeCursor<'a> {
    /// Creates a streaming K-way merge cursor for one partition.
    /// `run_inputs` carries `(file_idx, SpillRunMeta)` in deterministic worker/sequence order.
    pub(crate) fn new(
        files: &'a [SpillFileHandle],
        num_cols: usize,
        ts_col_idx: usize,
        mut run_inputs: Vec<(usize, SpillRunMeta)>,
        allocator: QdbAllocator,
    ) -> ParquetResult<Self> {
        run_inputs.sort_unstable_by_key(|(_, meta)| (meta.worker_id, meta.run_seq));

        let mut header_scratch = Vec::new();
        let mut io_scratch = AcVec::new_in(allocator.clone());
        let mut raw_scratch = AcVec::new_in(allocator);
        let mut runs = Vec::with_capacity(run_inputs.len());
        let mut heap = BinaryHeap::with_capacity(run_inputs.len());

        for (ord, (file_idx, meta)) in run_inputs.into_iter().enumerate() {
            if meta.blocks.is_empty() {
                continue;
            }
            let mut ts_buf = Vec::new();
            let mut col_dir = Vec::new();
            read_block_header_and_ts(
                &files[file_idx],
                &meta.blocks[0],
                num_cols,
                ts_col_idx,
                &mut header_scratch,
                &mut io_scratch,
                &mut raw_scratch,
                &mut col_dir,
                &mut ts_buf,
            )?;
            let first_ts = ts_buf[0];
            let run_idx = runs.len() as u32;
            runs.push(RunStreamState {
                file_idx,
                worker_id: meta.worker_id as usize,
                blocks: meta.blocks,
                block_idx: 0,
                row_in_block: 0,
                ts_buf,
                col_dir,
                active_slice_id: u32::MAX,
            });
            heap.push(Reverse((first_ts, ord as u32, run_idx)));
        }

        Ok(Self {
            files,
            num_cols,
            ts_col_idx,
            runs,
            heap,
            header_scratch,
            io_scratch,
            raw_scratch,
        })
    }

    /// Merges up to `max_rows` next sorted timestamps into `out_ts`, populating `picks`
    /// and `active_slices` for subsequent column-at-a-time materialization.
    /// Returns the number of rows produced (`0` when all runs are exhausted).
    pub(crate) fn next_chunk(
        &mut self,
        max_rows: usize,
        out_ts: &mut AcVec<i64>,
        picks: &mut Vec<RowPick>,
        active_slices: &mut Vec<ActiveBlockSlice>,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<usize> {
        out_ts.clear();
        picks.clear();
        active_slices.clear();
        if max_rows == 0 || self.heap.is_empty() {
            return Ok(0);
        }
        for run in &mut self.runs {
            run.active_slice_id = u32::MAX;
        }

        let header_len = (BLOCK_HEADER_FIXED_BYTES + self.num_cols * COL_DIR_ENTRY_BYTES) as u64;
        out_ts.reserve(max_rows).map_err(|_| oom_err())?;
        picks.reserve(max_rows);

        let mut produced = 0usize;
        while produced < max_rows {
            if (produced & 4095) == 0 {
                if let Some(flag) = cancel_flag {
                    if flag.load(Ordering::Relaxed) {
                        return Err(fmt_err!(Unsupported, "direct sink K-way merge cancelled"));
                    }
                }
            }
            let Some(Reverse((ts, run_ord, run_idx))) = self.heap.pop() else {
                break;
            };
            let run = &mut self.runs[run_idx as usize];
            if run.active_slice_id == u32::MAX {
                let slice_id = active_slices.len() as u32;
                let block = &run.blocks[run.block_idx];
                active_slices.push(ActiveBlockSlice {
                    file_idx: run.file_idx,
                    worker_id: run.worker_id,
                    row_count: block.row_count as usize,
                    payload_base: block.file_offset + header_len,
                    col_dir: run.col_dir.clone(),
                });
                run.active_slice_id = slice_id;
            }
            let slice_id = run.active_slice_id;
            let row = run.row_in_block as u32;
            out_ts.push(ts).map_err(|_| oom_err())?;
            picks.push(RowPick { slice_idx: slice_id, row_in_block: row });
            produced += 1;

            run.row_in_block += 1;
            if run.row_in_block < run.ts_buf.len() {
                let next_ts = run.ts_buf[run.row_in_block];
                self.heap.push(Reverse((next_ts, run_ord, run_idx)));
            } else {
                run.block_idx += 1;
                run.row_in_block = 0;
                run.active_slice_id = u32::MAX;
                if run.block_idx < run.blocks.len() {
                    read_block_header_and_ts(
                        &self.files[run.file_idx],
                        &run.blocks[run.block_idx],
                        self.num_cols,
                        self.ts_col_idx,
                        &mut self.header_scratch,
                        &mut self.io_scratch,
                        &mut self.raw_scratch,
                        &mut run.col_dir,
                        &mut run.ts_buf,
                    )?;
                    let next_ts = run.ts_buf[0];
                    self.heap.push(Reverse((next_ts, run_ord, run_idx)));
                } else {
                    // Release exhausted run's timestamp buffer immediately.
                    run.ts_buf = Vec::new();
                    run.col_dir = Vec::new();
                }
            }
        }

        Ok(produced)
    }

    /// Decompresses ONLY `col_idx` ONE block at a time (`O(1)` block RAM regardless of
    /// `active_slices.len()`) and gathers `grouped_picks.row_count` rows into the caller's output
    /// column buffers, optionally applying per-worker symbol remapping
    /// (`worker_sym_remaps[worker_id]`).
    ///
    /// Thread-safe on `&self`: multiple Rayon workers may invoke this concurrently for distinct
    /// columns sharing the same `&GroupedPicks` and `&[ActiveBlockSlice]`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn materialize_column(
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
    ) -> ParquetResult<()> {
        let row_count = grouped_picks.row_count;
        if matches!(kind, SpillColKind::Timestamps) {
            return Ok(());
        }
        if row_count == 0 {
            out_data.clear();
            out_aux.clear();
            out_aux_i64.clear();
            if matches!(kind, SpillColKind::String | SpillColKind::Binary) {
                out_aux_i64.push(0i64).map_err(|_| oom_err())?;
            }
            return Ok(());
        }

        let slice_count = active_slices.len();
        if grouped_picks.slice_counts.len() != slice_count {
            return Err(fmt_err!(
                InvalidLayout,
                "spill grouped picks slice count {} != active slices {}",
                grouped_picks.slice_counts.len(),
                slice_count
            ));
        }

        match kind {
            SpillColKind::Timestamps => unreachable!(),
            SpillColKind::Fixed { elem_size } => {
                out_data.clear();
                let total_bytes = row_count.checked_mul(elem_size).ok_or_else(oom_err)?;
                out_data.resize(total_bytes, 0).map_err(|_| oom_err())?;

                for (s, slice) in active_slices.iter().enumerate() {
                    let cnt = grouped_picks.slice_counts[s] as usize;
                    if cnt == 0 {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(fmt_err!(Unsupported, "direct sink K-way merge cancelled"));
                        }
                    }
                    if slice.row_count < grouped_picks.slice_min_rows[s] {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "spill merge slice {} row_count {} < required {}",
                            s,
                            slice.row_count,
                            grouped_picks.slice_min_rows[s]
                        ));
                    }
                    let entry = slice.col_dir[col_idx];
                    read_and_decompress(
                        &self.files[slice.file_idx],
                        slice.payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_data,
                    )?;
                    let needed = slice.row_count.checked_mul(elem_size).ok_or_else(|| {
                        fmt_err!(InvalidLayout, "spill fixed block byte size overflow")
                    })?;
                    if scratch.one_data.len() < needed {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "corrupt spill fixed column payload: len {} < expected {}",
                            scratch.one_data.len(),
                            needed
                        ));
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
                                            return Err(fmt_err!(
                                                InvalidLayout,
                                                "spilled symbol key {} out of remap bounds {}",
                                                ku,
                                                remap.len()
                                            ));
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
                                for &(out_row, row_in_block) in slice_picks {
                                    let k = ptr::read_unaligned(
                                        src_base.add((row_in_block as usize) * 4) as *const i32,
                                    );
                                    ptr::write_unaligned(
                                        dst_base.add((out_row as usize) * 4) as *mut i32,
                                        k,
                                    );
                                }
                            }
                        }
                    } else {
                        // SAFETY: `out_data.len() == row_count * elem_size`,
                        // `one_data.len() >= slice.row_count * elem_size`,
                        // `GroupedPicks::build` guarantees `out_row < row_count`, and
                        // `slice.row_count >= grouped_picks.slice_min_rows[s]` guarantees
                        // `row_in_block < slice.row_count`.
                        unsafe {
                            let src_base = scratch.one_data.as_ptr();
                            let dst_base = out_data.as_mut_ptr();
                            for &(out_row, row_in_block) in slice_picks {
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
            SpillColKind::Varchar => {
                out_aux.clear();
                out_data.clear();
                let total_aux_bytes = row_count
                    .checked_mul(VARCHAR_AUX_ENTRY_BYTES)
                    .ok_or_else(oom_err)?;
                out_aux.resize(total_aux_bytes, 0).map_err(|_| oom_err())?;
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
                            return Err(fmt_err!(Unsupported, "direct sink K-way merge cancelled"));
                        }
                    }
                    if slice.row_count < grouped_picks.slice_min_rows[s] {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "spill merge slice {} row_count {} < required {}",
                            s,
                            slice.row_count,
                            grouped_picks.slice_min_rows[s]
                        ));
                    }
                    let entry = slice.col_dir[col_idx];
                    read_and_decompress(
                        &self.files[slice.file_idx],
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
                        .ok_or_else(|| fmt_err!(InvalidLayout, "spill varchar aux overflow"))?;
                    if scratch.one_aux.len() < needed_aux {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "corrupt spill varchar aux payload: len {} < expected {}",
                            scratch.one_aux.len(),
                            needed_aux
                        ));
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
                        if (src_entry[0] & (HEADER_FLAG_NULL | HEADER_FLAG_INLINED)) == 0 {
                            let hdr = u32::from_le_bytes(src_entry[0..4].try_into().unwrap());
                            let len = hdr >> HEADER_FLAGS_WIDTH;
                            let hi_word = u64::from_le_bytes(src_entry[8..16].try_into().unwrap());
                            let old_off = hi_word >> 16;
                            if old_off.saturating_add(len as u64) > entry.data_raw_len as u64 {
                                return Err(fmt_err!(
                                    InvalidLayout,
                                    "corrupt spill varchar slice [{old_off}..+{len}] > data_raw_len {}",
                                    entry.data_raw_len
                                ));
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
                            fmt_err!(InvalidLayout, "varchar column data size overflow")
                        })?;
                    if total_data >= VARCHAR_MAX_COLUMN_SIZE as u64 {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "varchar column data size exceeds 48-bit limit"
                        ));
                    }
                }

                // Pass 2: Allocate `out_data` once to its exact final size and decompress ONLY
                // slices with out-of-line bytes, one block at a time.
                let total_data_usize = usize::try_from(total_data).map_err(|_| oom_err())?;
                out_data
                    .resize(total_data_usize, 0)
                    .map_err(|_| oom_err())?;
                for (s, slice) in active_slices.iter().enumerate() {
                    if !scratch.slice_has_data[s] {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(fmt_err!(Unsupported, "direct sink K-way merge cancelled"));
                        }
                    }
                    let entry = slice.col_dir[col_idx];
                    read_and_decompress(
                        &self.files[slice.file_idx],
                        slice.payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_data,
                    )?;
                    if scratch.one_data.len() != entry.data_raw_len as usize {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "corrupt spill varchar data payload: len {} != {}",
                            scratch.one_data.len(),
                            entry.data_raw_len
                        ));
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
                            return Err(fmt_err!(Unsupported, "direct sink K-way merge cancelled"));
                        }
                    }
                    if slice.row_count < grouped_picks.slice_min_rows[s] {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "spill merge slice {} row_count {} < required {}",
                            s,
                            slice.row_count,
                            grouped_picks.slice_min_rows[s]
                        ));
                    }
                    let entry = slice.col_dir[col_idx];
                    read_and_decompress(
                        &self.files[slice.file_idx],
                        slice.payload_base,
                        entry.aux_rel_off,
                        entry.aux_comp_tagged,
                        entry.aux_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_aux,
                    )?;
                    let needed_aux = (slice.row_count + 1)
                        .checked_mul(8)
                        .ok_or_else(|| fmt_err!(InvalidLayout, "spill varlen aux overflow"))?;
                    if scratch.one_aux.len() < needed_aux {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "corrupt spill varlen aux payload: len {} < expected {}",
                            scratch.one_aux.len(),
                            needed_aux
                        ));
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
                            return Err(fmt_err!(
                                InvalidLayout,
                                "corrupt spill varlen offset range [{start}..{end}] > data_raw_len {}",
                                entry.data_raw_len
                            ));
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
                out_aux_i64.reserve(row_count + 1).map_err(|_| oom_err())?;
                out_aux_i64.push(0i64).map_err(|_| oom_err())?;
                scratch.row_dst_offs.clear();
                scratch.row_dst_offs.reserve(row_count);
                let mut total_data: u64 = 0;
                for out_row in 0..row_count {
                    scratch.row_dst_offs.push(total_data);
                    total_data = total_data
                        .checked_add(scratch.row_lens[out_row] as u64)
                        .ok_or_else(|| fmt_err!(InvalidLayout, "varlen data size overflow"))?;
                    let off_i64 = i64::try_from(total_data)
                        .map_err(|_| fmt_err!(InvalidLayout, "varlen offset exceeds i64::MAX"))?;
                    out_aux_i64.push(off_i64).map_err(|_| oom_err())?;
                }

                // Pass 2: Allocate `out_data` once and scatter one block at a time.
                let total_data_usize = usize::try_from(total_data).map_err(|_| oom_err())?;
                out_data
                    .resize(total_data_usize, 0)
                    .map_err(|_| oom_err())?;
                for (s, slice) in active_slices.iter().enumerate() {
                    if !scratch.slice_has_data[s] {
                        continue;
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(fmt_err!(Unsupported, "direct sink K-way merge cancelled"));
                        }
                    }
                    let entry = slice.col_dir[col_idx];
                    read_and_decompress(
                        &self.files[slice.file_idx],
                        slice.payload_base,
                        entry.data_rel_off,
                        entry.data_comp_tagged,
                        entry.data_raw_len,
                        &mut scratch.io_scratch,
                        &mut scratch.one_data,
                    )?;
                    if scratch.one_data.len() != entry.data_raw_len as usize {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "corrupt spill varlen data payload: len {} != {}",
                            scratch.one_data.len(),
                            entry.data_raw_len
                        ));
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

        scratch.one_data.clear();
        scratch.one_aux.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet_write::varchar::{HEADER_FLAG_ASCII, VARCHAR_MAX_BYTES_FULLY_INLINED};

    fn push_varchar(aux: &mut Vec<u8>, data: &mut Vec<u8>, val: Option<&[u8]>) {
        let off = data.len() as u64;
        let mut entry = [0u8; 16];
        match val {
            None => {
                entry[0] = HEADER_FLAG_NULL;
            }
            Some(bytes) => {
                let is_ascii = bytes.is_ascii();
                if bytes.len() <= VARCHAR_MAX_BYTES_FULLY_INLINED {
                    let mut flags = HEADER_FLAG_INLINED;
                    if is_ascii {
                        flags |= HEADER_FLAG_ASCII;
                    }
                    entry[0] = ((bytes.len() as u8) << HEADER_FLAGS_WIDTH) | flags;
                    entry[1..1 + bytes.len()].copy_from_slice(bytes);
                } else {
                    let mut flags = 0u32;
                    if is_ascii {
                        flags |= HEADER_FLAG_ASCII as u32;
                    }
                    let hdr = ((bytes.len() as u32) << HEADER_FLAGS_WIDTH) | flags;
                    entry[0..4].copy_from_slice(&hdr.to_le_bytes());
                    entry[4..10].copy_from_slice(&bytes[..6]);
                    data.extend_from_slice(bytes);
                }
            }
        }
        entry[10..16].copy_from_slice(&off.to_le_bytes()[0..6]);
        aux.extend_from_slice(&entry);
    }

    fn read_varchar<'a>(aux: &'a [u8], data: &'a [u8], row: usize) -> Option<&'a [u8]> {
        let e = &aux[row * 16..(row + 1) * 16];
        if (e[0] & HEADER_FLAG_NULL) != 0 {
            return None;
        }
        if (e[0] & HEADER_FLAG_INLINED) != 0 {
            let len = (e[0] >> HEADER_FLAGS_WIDTH) as usize;
            return Some(&e[1..1 + len]);
        }
        let hdr = u32::from_le_bytes(e[0..4].try_into().unwrap());
        let len = (hdr >> HEADER_FLAGS_WIDTH) as usize;
        let off = (u64::from_le_bytes(e[8..16].try_into().unwrap()) >> 16) as usize;
        Some(&data[off..off + len])
    }

    fn push_string(aux: &mut Vec<i64>, data: &mut Vec<u8>, val: Option<&str>) {
        match val {
            None => data.extend_from_slice(&(-1i32).to_le_bytes()),
            Some(s) => {
                let u16s: Vec<u16> = s.encode_utf16().collect();
                data.extend_from_slice(&(u16s.len() as i32).to_le_bytes());
                for ch in u16s {
                    data.extend_from_slice(&ch.to_le_bytes());
                }
            }
        }
        aux.push(data.len() as i64);
    }

    #[test]
    fn test_spill_kway_merge_stability_symbols_varchar_string_and_cleanup() {
        let alloc_state = TestAllocatorState::new();
        let alloc = alloc_state.allocator();
        let tmp = tempfile::tempdir().unwrap();

        // Build 3 worker files, each with 2 interleaved sorted runs containing ties on timestamps.
        let mut handles = Vec::new();
        let mut all_runs = Vec::new();
        type ExpectedRow = (i64, u32, u32, i32, Option<Vec<u8>>, Option<String>);
        let mut expected: Vec<ExpectedRow> = Vec::new();

        for w in 0u32..3 {
            let mut writer =
                SpillWriter::create(tmp.path(), w, SPILL_MAX_BLOCK_RAW_BYTES, alloc.clone())
                    .unwrap();
            for r_seq in 0u32..2 {
                let n = 20_000usize; // > SPILL_BLOCK_ROWS (16_384) to span multiple blocks per run!
                let mut ts = Vec::with_capacity(n);
                let mut syms = Vec::with_capacity(n * 4);
                let mut vc_aux = Vec::new();
                let mut vc_data = Vec::new();
                let mut str_aux = vec![0i64];
                let mut str_data = Vec::new();

                for i in 0..n {
                    // Interleaved timestamps with deliberate ties across workers & runs.
                    let t = ((i as i64) * 3) + (r_seq as i64);
                    ts.push(t);
                    let local_sym = if i % 7 == 0 { -1i32 } else { (i as i32) % 5 };
                    syms.extend_from_slice(&local_sym.to_le_bytes());
                    let vc_val: Option<Vec<u8>> = match i % 4 {
                        0 => None,
                        1 => Some(format!("s{w}_{i}").into_bytes()), // short/inlined or near boundary
                        2 => Some(format!("long_varchar_w{w}_r{r_seq}_row_{i}_🦀").into_bytes()),
                        _ => Some(Vec::new()),
                    };
                    push_varchar(&mut vc_aux, &mut vc_data, vc_val.as_deref());
                    let str_val: Option<String> = match i % 3 {
                        0 => None,
                        1 => Some(String::new()),
                        _ => Some(format!("str_{w}_{r_seq}_{i}_€")),
                    };
                    push_string(&mut str_aux, &mut str_data, str_val.as_deref());

                    let global_sym = if local_sym < 0 {
                        -1
                    } else {
                        (w as i32) * 10 + local_sym
                    };
                    expected.push((t, w, r_seq, global_sym, vc_val, str_val));
                }

                let cols = [
                    SpillColSlice::Timestamps(&ts),
                    SpillColSlice::Fixed { data: &syms, elem_size: 4 },
                    SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
                    SpillColSlice::String { aux: &str_aux, data: &str_data },
                ];
                writer
                    .spill_sorted_partition(1_000_000, n, 0, &cols, None, None)
                    .unwrap();
            }
            let (handle, runs) = writer.finish().unwrap();
            let f_idx = handles.len();
            handles.push(handle);
            for run in runs {
                all_runs.push((f_idx, run));
            }
        }

        // Stable sort expected by (ts, worker_id, run_seq).
        expected.sort_by_key(|e| (e.0, e.1, e.2));

        // Build per-worker symbol remap tables: local_sym -> w * 10 + local_sym.
        let mut sym_remaps: Vec<Option<AcVec<i32>>> = Vec::new();
        for w in 0..3 {
            let mut m = AcVec::new_in(alloc.clone());
            for k in 0..5 {
                m.push(w * 10 + k).unwrap();
            }
            sym_remaps.push(Some(m));
        }

        let spill_paths: Vec<PathBuf> = handles.iter().map(|h| h.path().to_path_buf()).collect();
        for p in &spill_paths {
            assert!(p.exists(), "spill file must exist before drop");
        }

        {
            let mut cursor =
                SpillMergeCursor::new(&handles, 4, 0, all_runs, alloc.clone()).unwrap();
            let mut out_ts = AcVec::new_in(alloc.clone());
            let mut picks = Vec::new();
            let mut active = Vec::new();
            let mut grouped = GroupedPicks::new();
            let mut out_data = AcVec::new_in(alloc.clone());
            let mut out_aux = AcVec::new_in(alloc.clone());
            let mut out_aux_i64 = AcVec::new_in(alloc.clone());
            let mut scratch = MergeColScratch::new(alloc.clone());

            let mut checked = 0usize;
            loop {
                let got = cursor
                    .next_chunk(13_579, &mut out_ts, &mut picks, &mut active, None)
                    .unwrap();
                if got == 0 {
                    break;
                }
                for i in 0..got {
                    assert_eq!(out_ts[i], expected[checked + i].0);
                }
                grouped.build(&picks, &active).unwrap();

                // Column 1: SYMBOL with per-worker remap
                cursor
                    .materialize_column(
                        1,
                        SpillColKind::Fixed { elem_size: 4 },
                        &grouped,
                        &active,
                        Some(&sym_remaps),
                        &mut out_data,
                        &mut out_aux,
                        &mut out_aux_i64,
                        &mut scratch,
                        None,
                    )
                    .unwrap();
                for i in 0..got {
                    let sym = i32::from_le_bytes(out_data[i * 4..(i + 1) * 4].try_into().unwrap());
                    assert_eq!(sym, expected[checked + i].3);
                }

                // Column 2: VARCHAR (NULL, inline, out-of-line UTF-8, empty)
                cursor
                    .materialize_column(
                        2,
                        SpillColKind::Varchar,
                        &grouped,
                        &active,
                        None,
                        &mut out_data,
                        &mut out_aux,
                        &mut out_aux_i64,
                        &mut scratch,
                        None,
                    )
                    .unwrap();
                for i in 0..got {
                    assert_eq!(
                        read_varchar(&out_aux, &out_data, i),
                        expected[checked + i].4.as_deref()
                    );
                }

                // Column 3: STRING
                cursor
                    .materialize_column(
                        3,
                        SpillColKind::String,
                        &grouped,
                        &active,
                        None,
                        &mut out_data,
                        &mut out_aux,
                        &mut out_aux_i64,
                        &mut scratch,
                        None,
                    )
                    .unwrap();
                assert_eq!(out_aux_i64.len(), got + 1);
                for i in 0..got {
                    let s = out_aux_i64[i] as usize;
                    let e = out_aux_i64[i + 1] as usize;
                    let cell = &out_data[s..e];
                    let char_len = i32::from_le_bytes(cell[0..4].try_into().unwrap());
                    if char_len < 0 {
                        assert_eq!(expected[checked + i].5, None);
                    } else {
                        let u16s: Vec<u16> = cell[4..]
                            .as_chunks::<2>()
                            .0
                            .iter()
                            .map(|b| u16::from_le_bytes(*b))
                            .collect();
                        let decoded = String::from_utf16(&u16s).unwrap();
                        assert_eq!(Some(decoded), expected[checked + i].5);
                    }
                }

                checked += got;
            }
            assert_eq!(checked, expected.len());
        }

        // Dropping handles must unlink all temp spill files cleanly.
        drop(handles);
        for p in &spill_paths {
            assert!(!p.exists(), "spill file must be unlinked on Drop");
        }
    }

    #[test]
    fn test_spill_unsorted_zero_permute_order_and_64_run_o1_merge() {
        let alloc_state = TestAllocatorState::new();
        let alloc = alloc_state.allocator();
        let tmp = tempfile::tempdir().unwrap();

        // 64 interleaved runs spilled via unsorted `order: Some(&ord)` with a small block raw cap
        // (256 KiB) across multiple wide VARCHAR + STRING columns to verify multi-column block
        // splitting AND O(1)-block-RAM K-way merge over many runs!
        let mut writer =
            SpillWriter::create(tmp.path(), 0, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        type ExpectedRow = (i64, u32, i32, Option<Vec<u8>>, Option<String>);
        let mut expected: Vec<ExpectedRow> = Vec::new();
        let mut multi_block_seen = false;

        for run_id in 0u32..64 {
            let n = 400usize;
            let mut ts = Vec::with_capacity(n);
            let mut vals = Vec::with_capacity(n * 4);
            let mut vc_aux = Vec::new();
            let mut vc_data = Vec::new();
            let mut str_aux = vec![0i64];
            let mut str_data = Vec::new();

            for i in 0..n {
                // Reverse / scrambled timestamps so `order` is non-trivial.
                let t = ((n - 1 - i) as i64) * 100 + (run_id as i64);
                let v = (run_id as i32) * 10_000 + (i as i32);
                let vc = if i % 5 == 0 {
                    None
                } else {
                    Some(format!("payload_r{run_id:02}_i{i:03}_{}", "x".repeat(400)).into_bytes())
                };
                let st = if i % 4 == 0 {
                    None
                } else {
                    Some(format!("str_r{run_id:02}_i{i:03}_{}", "y".repeat(300)))
                };
                ts.push(t);
                vals.extend_from_slice(&v.to_le_bytes());
                push_varchar(&mut vc_aux, &mut vc_data, vc.as_deref());
                push_string(&mut str_aux, &mut str_data, st.as_deref());
                expected.push((t, run_id, v, vc, st));
            }

            let mut order: Vec<u32> = (0..n as u32).collect();
            order.sort_by_key(|&idx| ts[idx as usize]);
            let cols = [
                SpillColSlice::Timestamps(&ts),
                SpillColSlice::Fixed { data: &vals, elem_size: 4 },
                SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
                SpillColSlice::String { aux: &str_aux, data: &str_data },
            ];
            writer
                .spill_sorted_partition(0, n, 0, &cols, Some(&order), None)
                .unwrap();
        }

        let (handle, runs) = writer.finish().unwrap();
        for r in &runs {
            if r.blocks.len() > 1 {
                multi_block_seen = true;
            }
        }
        assert!(
            multi_block_seen,
            "cumulative multi-column raw byte cap must split wide runs into multiple blocks"
        );

        expected.sort_by_key(|e| (e.0, e.1));
        let handles = [handle];
        let run_inputs: Vec<(usize, SpillRunMeta)> = runs.into_iter().map(|r| (0, r)).collect();
        let mut cursor = SpillMergeCursor::new(&handles, 4, 0, run_inputs, alloc.clone()).unwrap();
        let mut out_ts = AcVec::new_in(alloc.clone());
        let mut picks = Vec::new();
        let mut active = Vec::new();
        let mut grouped = GroupedPicks::new();
        let mut out_data = AcVec::new_in(alloc.clone());
        let mut out_aux = AcVec::new_in(alloc.clone());
        let mut out_aux_i64 = AcVec::new_in(alloc.clone());
        let mut scratch = MergeColScratch::new(alloc.clone());

        let mut checked = 0usize;
        loop {
            let got = cursor
                .next_chunk(4_096, &mut out_ts, &mut picks, &mut active, None)
                .unwrap();
            if got == 0 {
                break;
            }
            for i in 0..got {
                assert_eq!(out_ts[i], expected[checked + i].0);
            }
            grouped.build(&picks, &active).unwrap();
            cursor
                .materialize_column(
                    1,
                    SpillColKind::Fixed { elem_size: 4 },
                    &grouped,
                    &active,
                    None,
                    &mut out_data,
                    &mut out_aux,
                    &mut out_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            for i in 0..got {
                let v = i32::from_le_bytes(out_data[i * 4..(i + 1) * 4].try_into().unwrap());
                assert_eq!(v, expected[checked + i].2);
            }
            cursor
                .materialize_column(
                    2,
                    SpillColKind::Varchar,
                    &grouped,
                    &active,
                    None,
                    &mut out_data,
                    &mut out_aux,
                    &mut out_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            for i in 0..got {
                assert_eq!(
                    read_varchar(&out_aux, &out_data, i),
                    expected[checked + i].3.as_deref()
                );
            }
            cursor
                .materialize_column(
                    3,
                    SpillColKind::String,
                    &grouped,
                    &active,
                    None,
                    &mut out_data,
                    &mut out_aux,
                    &mut out_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            for i in 0..got {
                let s = out_aux_i64[i] as usize;
                let e = out_aux_i64[i + 1] as usize;
                let cell = &out_data[s..e];
                let char_len = i32::from_le_bytes(cell[0..4].try_into().unwrap());
                if char_len < 0 {
                    assert_eq!(expected[checked + i].4, None);
                } else {
                    let u16s: Vec<u16> = cell[4..]
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|b| u16::from_le_bytes(*b))
                        .collect();
                    let decoded = String::from_utf16(&u16s).unwrap();
                    assert_eq!(Some(decoded), expected[checked + i].4);
                }
            }
            checked += got;
        }
        assert_eq!(checked, expected.len());
    }

    #[test]
    fn test_spill_cancellation_aborts_cleanly_and_unlinks() {
        let alloc_state = TestAllocatorState::new();
        let alloc = alloc_state.allocator();
        let tmp = tempfile::tempdir().unwrap();
        let flag = AtomicBool::new(true);
        let mut writer =
            SpillWriter::create(tmp.path(), 0, SPILL_MAX_BLOCK_RAW_BYTES, alloc).unwrap();
        let spill_path = writer.path.clone();
        assert!(spill_path.exists());
        let ts = [1i64, 2, 3];
        let cols = [SpillColSlice::Timestamps(&ts)];
        let err = writer
            .spill_sorted_partition(0, 3, 0, &cols, None, Some(&flag))
            .unwrap_err();
        assert!(err.to_string().contains("cancelled"));
        drop(writer);
        assert!(!spill_path.exists());
    }

    fn push_binary(aux: &mut Vec<i64>, data: &mut Vec<u8>, val: Option<&[u8]>) {
        match val {
            None => data.extend_from_slice(&(-1i64).to_le_bytes()),
            Some(bytes) => {
                data.extend_from_slice(&(bytes.len() as i64).to_le_bytes());
                data.extend_from_slice(bytes);
            }
        }
        aux.push(data.len() as i64);
    }

    #[test]
    fn test_grouped_picks_validation_reuse_and_parallel_materialize_all_kinds() {
        use rayon::prelude::*;

        // Compile-time guarantee that `SpillMergeCursor` and `GroupedPicks` can be shared
        // read-only across Rayon threads without locks.
        fn assert_sync<T: Sync>() {}
        assert_sync::<SpillMergeCursor<'_>>();
        assert_sync::<GroupedPicks>();

        let alloc_state = TestAllocatorState::new();
        let alloc = alloc_state.allocator();
        let tmp = tempfile::tempdir().unwrap();

        type ExpectedRow = (
            i64,
            u32,
            i32,
            i64,
            Option<Vec<u8>>,
            Option<String>,
            Option<Vec<u8>>,
        );
        let mut handles = Vec::new();
        let mut all_runs = Vec::new();
        let mut expected: Vec<ExpectedRow> = Vec::new();

        for w in 0u32..2 {
            let mut writer =
                SpillWriter::create(tmp.path(), w, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone())
                    .unwrap();
            let n = 1_000usize;
            let mut ts = Vec::with_capacity(n);
            let mut syms = Vec::with_capacity(n * 4);
            let mut longs = Vec::with_capacity(n * 8);
            let mut vc_aux = Vec::new();
            let mut vc_data = Vec::new();
            let mut str_aux = vec![0i64];
            let mut str_data = Vec::new();
            let mut bin_aux = vec![0i64];
            let mut bin_data = Vec::new();

            for i in 0..n {
                let t = (i as i64) * 5 + (w as i64) * 2;
                let local_sym = if i % 6 == 0 { -1i32 } else { (i % 4) as i32 };
                let global_sym = if local_sym < 0 {
                    -1
                } else {
                    (w as i32) * 100 + local_sym
                };
                let lv = if i % 11 == 0 {
                    i64::MIN
                } else {
                    (w as i64) * 100_000 + (i as i64)
                };
                let vc = match i % 4 {
                    0 => None,
                    1 => Some(Vec::new()),
                    2 => Some(format!("in_{w}_{i}").into_bytes()),
                    _ => Some(format!("out_of_line_vc_w{w}_row{i}_🦀").into_bytes()),
                };
                let st = match i % 3 {
                    0 => None,
                    1 => Some(String::new()),
                    _ => Some(format!("str_w{w}_row{i}_€")),
                };
                let bin = match i % 4 {
                    0 => None,
                    1 => Some(Vec::new()),
                    2 => Some(vec![w as u8, (i & 0xFF) as u8, 0xAB]),
                    _ => Some(vec![(i % 251) as u8; 40]),
                };
                ts.push(t);
                syms.extend_from_slice(&local_sym.to_le_bytes());
                longs.extend_from_slice(&lv.to_le_bytes());
                push_varchar(&mut vc_aux, &mut vc_data, vc.as_deref());
                push_string(&mut str_aux, &mut str_data, st.as_deref());
                push_binary(&mut bin_aux, &mut bin_data, bin.as_deref());
                expected.push((t, w, global_sym, lv, vc, st, bin));
            }

            let cols = [
                SpillColSlice::Timestamps(&ts),
                SpillColSlice::Fixed { data: &syms, elem_size: 4 },
                SpillColSlice::Fixed { data: &longs, elem_size: 8 },
                SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
                SpillColSlice::String { aux: &str_aux, data: &str_data },
                SpillColSlice::Binary { aux: &bin_aux, data: &bin_data },
            ];
            writer
                .spill_sorted_partition(0, n, 0, &cols, None, None)
                .unwrap();
            let (handle, runs) = writer.finish().unwrap();
            let f_idx = handles.len();
            handles.push(handle);
            for run in runs {
                all_runs.push((f_idx, run));
            }
        }
        expected.sort_by_key(|r| (r.0, r.1));

        let mut sym_remaps: Vec<Option<AcVec<i32>>> = Vec::new();
        for w in 0..2 {
            let mut m = AcVec::new_in(alloc.clone());
            for k in 0..4 {
                m.push(w * 100 + k).unwrap();
            }
            sym_remaps.push(Some(m));
        }

        let mut cursor = SpillMergeCursor::new(&handles, 6, 0, all_runs, alloc.clone()).unwrap();
        let mut out_ts = AcVec::new_in(alloc.clone());
        let mut picks = Vec::new();
        let mut active = Vec::new();
        let mut grouped = GroupedPicks::new();

        // 1. Validation: empty picks, out-of-bounds slice_idx, out-of-bounds row_in_block.
        grouped.build(&[], &active).unwrap();
        assert_eq!(grouped.row_count(), 0);
        {
            let mut d = AcVec::new_in(alloc.clone());
            let mut a = AcVec::new_in(alloc.clone());
            let mut ai = AcVec::new_in(alloc.clone());
            let mut sc = MergeColScratch::new(alloc.clone());
            cursor
                .materialize_column(
                    5,
                    SpillColKind::Binary,
                    &grouped,
                    &active,
                    None,
                    &mut d,
                    &mut a,
                    &mut ai,
                    &mut sc,
                    None,
                )
                .unwrap();
            assert!(d.is_empty());
            assert_eq!(ai.as_slice(), &[0i64]);
        }

        let chunk_sizes = [137usize, 419, 1_000, 1_000];
        let mut chunk_idx = 0usize;
        let mut checked = 0usize;
        loop {
            let req = chunk_sizes[chunk_idx.min(chunk_sizes.len() - 1)];
            chunk_idx += 1;
            let got = cursor
                .next_chunk(req, &mut out_ts, &mut picks, &mut active, None)
                .unwrap();
            if got == 0 {
                break;
            }
            grouped.build(&picks, &active).unwrap();
            assert_eq!(grouped.row_count(), got);

            // On first chunk, verify bounds validation and mismatched active_slices checks.
            if checked == 0 {
                let mut bad_grouped = GroupedPicks::new();
                bad_grouped.build(&picks, &active).unwrap();
                assert_eq!(bad_grouped.row_count(), got);

                let oob_slice = [RowPick { slice_idx: active.len() as u32, row_in_block: 0 }];
                assert!(bad_grouped.build(&oob_slice, &active).is_err());
                assert_eq!(
                    bad_grouped.row_count(),
                    0,
                    "failed build must reset stale row_count"
                );

                let oob_row = [RowPick {
                    slice_idx: 0,
                    row_in_block: active[0].row_count as u32,
                }];
                assert!(bad_grouped.build(&oob_row, &active).is_err());
                assert_eq!(bad_grouped.row_count(), 0);

                // Mismatched active_slices length must fail cleanly.
                let mut d = AcVec::new_in(alloc.clone());
                let mut a = AcVec::new_in(alloc.clone());
                let mut ai = AcVec::new_in(alloc.clone());
                let mut sc = MergeColScratch::new(alloc.clone());
                assert!(cursor
                    .materialize_column(
                        2,
                        SpillColKind::Fixed { elem_size: 8 },
                        &grouped,
                        &[],
                        None,
                        &mut d,
                        &mut a,
                        &mut ai,
                        &mut sc,
                        None,
                    )
                    .is_err());

                // Shrunk active_slices[0].row_count must fail cleanly before unsafe scatter.
                let mut shrunk = active.clone();
                shrunk[0].row_count = 0;
                assert!(cursor
                    .materialize_column(
                        2,
                        SpillColKind::Fixed { elem_size: 8 },
                        &grouped,
                        &shrunk,
                        None,
                        &mut d,
                        &mut a,
                        &mut ai,
                        &mut sc,
                        None,
                    )
                    .is_err());
            }

            // Materialize all 5 non-timestamp columns CONCURRENTLY on shared `&cursor` + `&grouped`.
            let col_specs = [
                (1usize, SpillColKind::Fixed { elem_size: 4 }, true),
                (2, SpillColKind::Fixed { elem_size: 8 }, false),
                (3, SpillColKind::Varchar, false),
                (4, SpillColKind::String, false),
                (5, SpillColKind::Binary, false),
            ];
            let mut outputs: Vec<(AcVec<u8>, AcVec<u8>, AcVec<i64>)> = (0..col_specs.len())
                .map(|_| {
                    (
                        AcVec::new_in(alloc.clone()),
                        AcVec::new_in(alloc.clone()),
                        AcVec::new_in(alloc.clone()),
                    )
                })
                .collect();

            crate::POOL
                .install(|| {
                    outputs
                        .par_iter_mut()
                        .zip(col_specs.par_iter())
                        .try_for_each_init(
                            || MergeColScratch::new(alloc.clone()),
                            |sc, ((d, a, ai), &(col_idx, kind, use_remap))| {
                                cursor.materialize_column(
                                    col_idx,
                                    kind,
                                    &grouped,
                                    &active,
                                    use_remap.then_some(sym_remaps.as_slice()),
                                    d,
                                    a,
                                    ai,
                                    sc,
                                    None,
                                )
                            },
                        )
                })
                .unwrap();

            for i in 0..got {
                assert_eq!(out_ts[i], expected[checked + i].0);
                let sym = i32::from_le_bytes(outputs[0].0[i * 4..(i + 1) * 4].try_into().unwrap());
                assert_eq!(sym, expected[checked + i].2);
                let lv = i64::from_le_bytes(outputs[1].0[i * 8..(i + 1) * 8].try_into().unwrap());
                assert_eq!(lv, expected[checked + i].3);
                assert_eq!(
                    read_varchar(&outputs[2].1, &outputs[2].0, i),
                    expected[checked + i].4.as_deref()
                );
                let ss = outputs[3].2[i] as usize;
                let se = outputs[3].2[i + 1] as usize;
                let scell = &outputs[3].0[ss..se];
                let clen = i32::from_le_bytes(scell[0..4].try_into().unwrap());
                if clen < 0 {
                    assert_eq!(expected[checked + i].5, None);
                } else {
                    let u16s: Vec<u16> = scell[4..]
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|b| u16::from_le_bytes(*b))
                        .collect();
                    assert_eq!(
                        Some(String::from_utf16(&u16s).unwrap()),
                        expected[checked + i].5
                    );
                }
                let bs = outputs[4].2[i] as usize;
                let be = outputs[4].2[i + 1] as usize;
                let bcell = &outputs[4].0[bs..be];
                let blen = i64::from_le_bytes(bcell[0..8].try_into().unwrap());
                if blen < 0 {
                    assert_eq!(expected[checked + i].6, None);
                } else {
                    assert_eq!(
                        Some(&bcell[8..8 + blen as usize]),
                        expected[checked + i].6.as_deref()
                    );
                }
            }
            checked += got;
        }
        assert_eq!(checked, expected.len());
        drop(out_ts);
        drop(cursor);
        drop(sym_remaps);
        drop(handles);
        assert_eq!(alloc_state.rss_mem_used(), 0);
    }

    #[test]
    fn test_materialize_column_cancellation_parallel() {
        use rayon::prelude::*;

        let alloc_state = TestAllocatorState::new();
        let alloc = alloc_state.allocator();
        let tmp = tempfile::tempdir().unwrap();

        let mut writer =
            SpillWriter::create(tmp.path(), 0, SPILL_MAX_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        let n = 64usize;
        let ts: Vec<i64> = (0..n as i64).collect();
        let vals: Vec<u8> = (0..n as i32).flat_map(i32::to_le_bytes).collect();
        let mut vc_aux = Vec::new();
        let mut vc_data = Vec::new();
        let mut str_aux = vec![0i64];
        let mut str_data = Vec::new();
        let mut bin_aux = vec![0i64];
        let mut bin_data = Vec::new();
        for i in 0..n {
            push_varchar(
                &mut vc_aux,
                &mut vc_data,
                Some(format!("long_vc_{i}_0123456789").as_bytes()),
            );
            push_string(&mut str_aux, &mut str_data, Some(&format!("s_{i}")));
            push_binary(&mut bin_aux, &mut bin_data, Some(&[i as u8; 12]));
        }
        let cols = [
            SpillColSlice::Timestamps(&ts),
            SpillColSlice::Fixed { data: &vals, elem_size: 4 },
            SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
            SpillColSlice::String { aux: &str_aux, data: &str_data },
            SpillColSlice::Binary { aux: &bin_aux, data: &bin_data },
        ];
        writer
            .spill_sorted_partition(0, n, 0, &cols, None, None)
            .unwrap();
        let (handle, runs) = writer.finish().unwrap();
        let handles = [handle];
        let run_inputs: Vec<(usize, SpillRunMeta)> = runs.into_iter().map(|r| (0, r)).collect();

        let mut cursor = SpillMergeCursor::new(&handles, 5, 0, run_inputs, alloc.clone()).unwrap();
        let mut out_ts = AcVec::new_in(alloc.clone());
        let mut picks = Vec::new();
        let mut active = Vec::new();
        let mut grouped = GroupedPicks::new();
        assert_eq!(
            cursor
                .next_chunk(n, &mut out_ts, &mut picks, &mut active, None)
                .unwrap(),
            n
        );
        grouped.build(&picks, &active).unwrap();

        let cancel = AtomicBool::new(true);
        let kinds = [
            (1usize, SpillColKind::Fixed { elem_size: 4 }),
            (2, SpillColKind::Varchar),
            (3, SpillColKind::String),
            (4, SpillColKind::Binary),
        ];
        crate::POOL.install(|| {
            kinds.par_iter().for_each(|&(col_idx, kind)| {
                let mut d = AcVec::new_in(alloc.clone());
                let mut a = AcVec::new_in(alloc.clone());
                let mut ai = AcVec::new_in(alloc.clone());
                let mut sc = MergeColScratch::new(alloc.clone());
                let err = cursor
                    .materialize_column(
                        col_idx,
                        kind,
                        &grouped,
                        &active,
                        None,
                        &mut d,
                        &mut a,
                        &mut ai,
                        &mut sc,
                        Some(&cancel),
                    )
                    .unwrap_err();
                assert!(
                    err.to_string().contains("cancelled"),
                    "col {col_idx} ({kind:?}) expected cancellation error, got: {err}"
                );
            });
        });

        drop(out_ts);
        drop(cursor);
        drop(handles);
        assert_eq!(alloc_state.rss_mem_used(), 0);
    }
}
