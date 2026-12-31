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

//! Parallel SIMD CSV `COPY ... FROM` ingestion engine for both Native
//! (`.attachable`) and `FORMAT PARQUET` (`data.parquet` + `_pm`) tables.
//!
//! Reads the CSV in a single streaming parallel pass via bounded `8 MiB/worker`
//! `pread` windows ([`file_stream::CsvSliceReader`]) with speculative boundary
//! splitting and exact SIMD quote-parity verification (resyncing only any slice
//! whose boundary fell inside a multiline quoted field), decodes into per-worker
//! [`DirectParquetSink`] partition accumulators with lock-free symbol interning
//! and bounded-memory LZ4 sorted-run spilling when exceeding memory budget,
//! merges unique symbols once, and finalizes in parallel straight to either
//! native `.attachable` column files or Parquet partitions (`data.parquet` + `_pm`).

use std::cell::UnsafeCell;
use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::simd::Tier;
use crate::parquet::error::{ParquetError, ParquetErrorReason};
use crate::parquet_write::direct_sink::{
    ColSpec, ColumnDesc, DirectParquetSink, PartitionMergePlan, SpillRunSet, APPEND_INVALID_TS,
    APPEND_OK, LAYOUT_ABSENT, LAYOUT_FIXED, LAYOUT_STRING, LAYOUT_VARCHAR_SLICE, TS_SCALE_IDENTITY,
};
#[cfg(test)]
use crate::parquet_write::direct_sink::{
    DirectEncodeOptions, PartitionEncodeResult, PartitionEncodeTarget, SymbolEncodeDesc,
};

use super::batch::{CopyBatchError, CsvBatchBuffers, CsvColumnSpec, CsvCopyOptions};
use super::file_stream::{
    find_speculative_slice_start, CsvInputSource, CsvSliceReader, DEFAULT_READ_WINDOW_BYTES,
};
use super::simd_scan::find_first_unquoted_nl;
use super::{CsvError, CsvResult};

/// Rows parsed per worker batch before handing off to `DirectParquetSink`.
const COPY_BATCH_ROWS: usize = 4_096;

/// Minimum bytes per worker chunk to engage parallel chunking.
const MIN_PARALLEL_CHUNK_BYTES: usize = 512 * 1024;

/// Minimum per-worker spill watermark when spill budget is enabled.
const MIN_PER_WORKER_SPILL_BYTES: usize = 64 * 1024;

/// Error kind codes written into `CopyIngestStats::error_kind`.
pub const COPY_ERR_NONE: i64 = 0;
pub const COPY_ERR_TS_PARSE: i64 = 1;
pub const COPY_ERR_TS_OOB: i64 = 2;
pub const COPY_ERR_COL_SYNTAX: i64 = 3;
pub const COPY_ERR_OOM: i64 = 4;
pub const COPY_ERR_CANCELLED: i64 = 5;
pub const COPY_ERR_FALLBACK: i64 = 6;
pub const COPY_ERR_INTERNAL: i64 = 7;
pub const COPY_ERR_IO: i64 = 8;

/// Schema descriptor for one target table column in a `COPY ... FROM` session.
#[derive(Clone, Debug)]
pub struct CopyColSpec {
    pub name: String,
    pub col_id: i32,
    pub col_type: ColumnType,
    /// CSV file column index, or `None` when omitted from the CSV file (filled with NULLs).
    pub file_col_idx: Option<usize>,
    /// `TS_FMT_*` parsing mode for `TIMESTAMP`, `TIMESTAMP_NS`, and `DATE` columns.
    pub ts_format_mode: u8,
    pub parquet_encoding_config: i32,
    pub is_bloom_filter: bool,
    pub is_designated_timestamp: bool,
}

/// Statistics and structured failure info returned from [`CopyIngestSession::stage`].
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct CopyIngestStats {
    pub rows_valid: i64,
    pub rows_seen: i64,
    pub ts_errors: i64,
    pub col_errors: i64,
    pub partition_count: i64,
    pub error_kind: i64,
    pub error_line_num: i64,
    pub error_byte_offset: i64,
    pub error_file_col_idx: i64,
}

/// Unified-to-global symbol key remap descriptor passed across JNI for Native finalization.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct CopyIngestSymbolRemap {
    pub target_col_idx: i32,
    pub _pad: i32,
    pub remap_ptr: u64,
    pub remap_len: u64,
}

const _: () = assert!(std::mem::size_of::<CopyIngestSymbolRemap>() == 24);

/// Compact, allocator-tracked UTF-8 symbol interner with zero per-row String heap allocations.
struct CopySymbolInterner {
    bytes: AcVec<u8>,
    /// `(byte_offset, byte_len)` inside `bytes` for each local symbol id `0..entries.len()`.
    entries: AcVec<(u32, u32)>,
    /// Power-of-two open-addressing hash table (`u32::MAX` = empty slot).
    table: AcVec<u32>,
    has_null: bool,
}

impl CopySymbolInterner {
    fn new(allocator: QdbAllocator) -> Self {
        Self {
            bytes: AcVec::new_in(allocator.clone()),
            entries: AcVec::new_in(allocator.clone()),
            table: AcVec::new_in(allocator),
            has_null: false,
        }
    }

    #[inline]
    fn count(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    fn value(&self, idx: usize) -> &[u8] {
        let (off, len) = self.entries[idx];
        let s = off as usize;
        &self.bytes[s..s + len as usize]
    }

    #[inline(always)]
    fn hash_bytes(bytes: &[u8]) -> u64 {
        crate::kernel::hash::hash_var(bytes)
    }

    fn grow_table(&mut self) -> CsvResult<()> {
        let new_cap = if self.table.is_empty() {
            64
        } else {
            self.table
                .len()
                .checked_mul(2)
                .ok_or_else(CsvError::out_of_memory)?
        };
        let mut new_table = AcVec::new_in(self.table.allocator().clone());
        new_table.resize(new_cap, u32::MAX)?;
        let mask = new_cap - 1;
        for id in 0..self.entries.len() {
            let (off, len) = self.entries[id];
            let s = &self.bytes[off as usize..off as usize + len as usize];
            let mut slot = (Self::hash_bytes(s) as usize) & mask;
            while new_table[slot] != u32::MAX {
                slot = (slot + 1) & mask;
            }
            new_table[slot] = id as u32;
        }
        self.table = new_table;
        Ok(())
    }

    #[inline]
    fn intern(&mut self, val: &[u8]) -> CsvResult<i32> {
        if self.table.is_empty() || (self.entries.len() + 1) * 3 > self.table.len() * 2 {
            self.grow_table()?;
        }
        let mask = self.table.len() - 1;
        let mut slot = (Self::hash_bytes(val) as usize) & mask;
        loop {
            let existing = self.table[slot];
            if existing == u32::MAX {
                let id = self.entries.len();
                if id >= i32::MAX as usize {
                    return Err(CsvError::parse("distinct symbol count exceeds i32::MAX"));
                }
                let off = self.bytes.len();
                let len = val.len();
                if off.saturating_add(len) > u32::MAX as usize {
                    return Err(CsvError::parse(
                        "symbol dictionary byte buffer exceeds 4 GiB",
                    ));
                }
                self.bytes.extend_from_slice(val)?;
                self.entries.push((off as u32, len as u32))?;
                self.table[slot] = id as u32;
                return Ok(id as i32);
            }
            let (e_off, e_len) = self.entries[existing as usize];
            if e_len as usize == val.len()
                && &self.bytes[e_off as usize..e_off as usize + e_len as usize] == val
            {
                return Ok(existing as i32);
            }
            slot = (slot + 1) & mask;
        }
    }

    /// Translates `rows` `LAYOUT_VARCHAR_SLICE` entries into local `i32` symbol keys.
    fn intern_varchar_slice_batch(
        &mut self,
        aux: &[u8],
        rows: usize,
        out_keys: &mut AcVec<i32>,
    ) -> CsvResult<()> {
        out_keys.clear();
        out_keys.reserve(rows)?;
        for r in 0..rows {
            let entry = &aux[r * 16..r * 16 + 16];
            let hdr = u64::from_le_bytes(entry[0..8].try_into().unwrap());
            if (hdr & 4) != 0 {
                self.has_null = true;
                out_keys.push(nulls::SYMBOL)?;
                continue;
            }
            let len = (hdr >> 4) as usize;
            if len == 0 {
                self.has_null = true;
                out_keys.push(nulls::SYMBOL)?;
                continue;
            }
            let ptr = u64::from_le_bytes(entry[8..16].try_into().unwrap()) as *const u8;
            // SAFETY: pointer points into `input` or `CsvBatchBuffers::unescape_arena`,
            // both alive for the duration of this call.
            let slice = unsafe { slice::from_raw_parts(ptr, len) };
            let key = self.intern(slice)?;
            out_keys.push(key)?;
        }
        Ok(())
    }
}

/// Result produced by one parallel CSV worker thread.
struct WorkerStageOutput {
    sink: DirectParquetSink,
    /// Per target column index: `Some(interner)` for CSV-present `SYMBOL` columns.
    sym_interners: Vec<Option<CopySymbolInterner>>,
    rows_valid: usize,
    rows_seen: usize,
    ts_errors: usize,
    col_errors: usize,
    actual_end: u64,
    end_quote_parity: u8,
}

/// Outcome of running a single worker slice (preserving boundary metadata even on error
/// so speculative boundary mismatches can discard spurious errors cleanly).
enum WorkerSliceOutcome {
    Ok(Box<WorkerStageOutput>),
    Err {
        err: CopyBatchError,
        rows_seen: usize,
        actual_end: Option<u64>,
    },
}

/// Disjoint per-worker sink slot allowing lock-free parallel tail spilling across
/// `0..worker_count` on an external scheduler (QuestDB Java `CopyImportParallelRunner`).
struct WorkerSinkSlot(UnsafeCell<DirectParquetSink>);

// SAFETY: `flush_worker_to_spill(&self, worker_idx)` accesses ONLY disjoint `workers[worker_idx]`
// under the caller's barrier protocol before `&mut self` methods run.
unsafe impl Send for WorkerSinkSlot {}
unsafe impl Sync for WorkerSinkSlot {}

/// Phase 1 & 2 single-threaded SIMD CSV ingest plan (ZERO Rayon).
///
/// Created once by [`CopyIngestPlan::create`], driven in parallel across `slice_idx in 0..slice_count`
/// via [`CopyIngestPlan::parse_slice`] on Java's `CopyImportParallelRunner`, and finalized into a
/// [`CopyIngestSession`] via [`CopyIngestPlan::reconcile`].
pub struct CopyIngestPlan {
    allocator: QdbAllocator,
    table_name: String,
    specs: Vec<CopyColSpec>,
    sink_specs: Vec<ColSpec>,
    proj_specs: Vec<CsvColumnSpec>,
    proj_ts_modes: Vec<u8>,
    target_to_proj: Vec<Option<usize>>,
    designated_ts_proj_idx: Option<usize>,
    has_omitted_cols: bool,
    ts_col_idx: usize,
    partition_by: i32,
    is_nano_ts: bool,
    source: CsvInputSource<'static>,
    data_start: u64,
    start_line_num: u64,
    delimiter: u8,
    num_file_cols: usize,
    skip_bad_rows: bool,
    spill_dir: Option<PathBuf>,
    per_worker_spill: usize,
    shared_ram_spill_budget: Option<Arc<AtomicUsize>>,
    evict_page_cache: bool,
    tier: Tier,
    raw_his: Vec<u64>,
    spec_starts: Vec<u64>,
    abort_fatal: AtomicBool,
    earliest_ts_err_worker: AtomicUsize,
    slice_outputs: Vec<UnsafeCell<Option<WorkerSliceOutcome>>>,
    preflight_err: Option<CopyIngestStats>,
}

// SAFETY: `parse_slice(&self, w)` reads immutable plan fields, shares lock-free atomics
// (`abort_fatal`, `earliest_ts_err_worker`, `shared_ram_spill_budget`), reads thread-safe
// `CsvInputSource` (`pread` / immutable slice), and writes ONLY to disjoint `slice_outputs[w]`.
unsafe impl Send for CopyIngestPlan {}
unsafe impl Sync for CopyIngestPlan {}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<CopyIngestPlan>;
};

impl CopyIngestPlan {
    #[inline]
    fn make_err_stats(kind: i64, line: u64, off: u64, col: usize) -> CopyIngestStats {
        CopyIngestStats {
            error_kind: kind,
            error_line_num: line as i64,
            error_byte_offset: off as i64,
            error_file_col_idx: col as i64,
            ..Default::default()
        }
    }

    fn with_preflight_err(allocator: QdbAllocator, specs_len: usize, err: CopyIngestStats) -> Self {
        Self {
            allocator,
            table_name: String::new(),
            specs: Vec::with_capacity(specs_len),
            sink_specs: Vec::new(),
            proj_specs: Vec::new(),
            proj_ts_modes: Vec::new(),
            target_to_proj: Vec::new(),
            designated_ts_proj_idx: None,
            has_omitted_cols: false,
            ts_col_idx: 0,
            partition_by: 0,
            is_nano_ts: false,
            source: CsvInputSource::Memory(&[]),
            data_start: 0,
            start_line_num: 0,
            delimiter: b',',
            num_file_cols: 0,
            skip_bad_rows: false,
            spill_dir: None,
            per_worker_spill: 0,
            shared_ram_spill_budget: None,
            evict_page_cache: false,
            tier: Tier::detect(),
            raw_his: Vec::new(),
            spec_starts: Vec::new(),
            abort_fatal: AtomicBool::new(false),
            earliest_ts_err_worker: AtomicUsize::new(usize::MAX),
            slice_outputs: Vec::new(),
            preflight_err: Some(err),
        }
    }

    /// Plans speculative byte boundaries across `1..=worker_count` slices without spawning threads.
    /// Any structured preflight error (e.g. file I/O or missing timestamp column) is recorded in
    /// `preflight_err` with `slice_count() == 0` so [`Self::reconcile`] reports it uniformly.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create(
        allocator: QdbAllocator,
        table_name: String,
        specs: Vec<CopyColSpec>,
        ts_col_idx: usize,
        partition_by: i32,
        is_nano_ts: bool,
        source: CsvInputSource<'static>,
        data_start: u64,
        start_line_num: u64,
        delimiter: u8,
        num_file_cols: usize,
        skip_bad_rows: bool,
        worker_count: usize,
        spill_dir: Option<PathBuf>,
        spill_budget_bytes: usize,
        ram_spill_budget_bytes: usize,
    ) -> Self {
        let target_col_count = specs.len();
        let total_len = source.len();
        if data_start >= total_len {
            return Self {
                allocator,
                table_name,
                specs,
                sink_specs: Vec::new(),
                proj_specs: Vec::new(),
                proj_ts_modes: Vec::new(),
                target_to_proj: Vec::new(),
                designated_ts_proj_idx: None,
                has_omitted_cols: false,
                ts_col_idx,
                partition_by,
                is_nano_ts,
                source,
                data_start,
                start_line_num,
                delimiter,
                num_file_cols,
                skip_bad_rows,
                spill_dir,
                per_worker_spill: 0,
                shared_ram_spill_budget: None,
                evict_page_cache: false,
                tier: Tier::detect(),
                raw_his: Vec::new(),
                spec_starts: Vec::new(),
                abort_fatal: AtomicBool::new(false),
                earliest_ts_err_worker: AtomicUsize::new(usize::MAX),
                slice_outputs: Vec::new(),
                preflight_err: None,
            };
        }

        if ts_col_idx >= target_col_count || specs[ts_col_idx].file_col_idx.is_none() {
            return Self::with_preflight_err(
                allocator,
                target_col_count,
                Self::make_err_stats(COPY_ERR_COL_SYNTAX, 0, 0, 0),
            );
        }

        let tier = Tier::detect();
        let data_len = total_len - data_start;
        let max_workers = worker_count.max(1);
        let num_slices = if max_workers <= 1 || data_len < (MIN_PARALLEL_CHUNK_BYTES * 2) as u64 {
            1
        } else {
            max_workers.min((data_len / MIN_PARALLEL_CHUNK_BYTES as u64) as usize)
        };

        let slice_size = data_len.div_ceil(num_slices as u64);
        let mut raw_his = Vec::with_capacity(num_slices);
        let mut spec_starts = Vec::with_capacity(num_slices);
        for w in 0..num_slices {
            let lo = data_start + (w as u64) * slice_size;
            let hi = (data_start + ((w as u64) + 1) * slice_size).min(total_len);
            raw_his.push(hi);
            if w == 0 {
                spec_starts.push(data_start);
            } else {
                match find_speculative_slice_start(&source, lo) {
                    Ok(start_opt) => spec_starts.push(start_opt.unwrap_or(total_len)),
                    Err(e) => {
                        return Self::with_preflight_err(
                            allocator,
                            target_col_count,
                            Self::make_err_stats(
                                if e.is_oom { COPY_ERR_OOM } else { COPY_ERR_IO },
                                0,
                                lo,
                                0,
                            ),
                        );
                    }
                }
            }
        }

        let per_worker_spill = if spill_dir.is_some() && spill_budget_bytes > 0 {
            (spill_budget_bytes / num_slices).max(MIN_PER_WORKER_SPILL_BYTES)
        } else {
            0
        };

        let sink_specs: Vec<ColSpec> = specs
            .iter()
            .map(|s| ColSpec {
                name: s.name.clone(),
                col_id: s.col_id,
                col_type: s.col_type,
                parquet_encoding_config: s.parquet_encoding_config,
                is_bloom_filter: s.is_bloom_filter,
                is_designated_timestamp: s.is_designated_timestamp,
                fixed_size: s.col_type.tag().fixed_size().unwrap_or(0),
            })
            .collect();

        let mut proj_specs = Vec::with_capacity(target_col_count);
        let mut proj_ts_modes = Vec::with_capacity(target_col_count);
        let mut target_to_proj: Vec<Option<usize>> = vec![None; target_col_count];
        let mut designated_ts_proj_idx: Option<usize> = None;
        let mut has_omitted_cols = false;

        for (t_idx, spec) in specs.iter().enumerate() {
            if let Some(file_col) = spec.file_col_idx {
                let p_idx = proj_specs.len();
                proj_specs.push(CsvColumnSpec { file_col_idx: file_col, col_type: spec.col_type });
                proj_ts_modes.push(spec.ts_format_mode);
                target_to_proj[t_idx] = Some(p_idx);
                if t_idx == ts_col_idx {
                    designated_ts_proj_idx = Some(p_idx);
                }
            } else {
                has_omitted_cols = true;
            }
        }

        let shared_ram_spill_budget: Option<Arc<AtomicUsize>> =
            if spill_dir.is_some() && per_worker_spill > 0 && ram_spill_budget_bytes > 0 {
                Some(Arc::new(AtomicUsize::new(ram_spill_budget_bytes)))
            } else {
                None
            };
        let evict_page_cache = shared_ram_spill_budget.is_some();
        let slice_outputs = (0..num_slices).map(|_| UnsafeCell::new(None)).collect();

        Self {
            allocator,
            table_name,
            specs,
            sink_specs,
            proj_specs,
            proj_ts_modes,
            target_to_proj,
            designated_ts_proj_idx,
            has_omitted_cols,
            ts_col_idx,
            partition_by,
            is_nano_ts,
            source,
            data_start,
            start_line_num,
            delimiter,
            num_file_cols,
            skip_bad_rows,
            spill_dir,
            per_worker_spill,
            shared_ram_spill_budget,
            evict_page_cache,
            tier,
            raw_his,
            spec_starts,
            abort_fatal: AtomicBool::new(false),
            earliest_ts_err_worker: AtomicUsize::new(usize::MAX),
            slice_outputs,
            preflight_err: None,
        }
    }

    pub(crate) fn with_io_error(allocator: QdbAllocator, specs_len: usize) -> Self {
        Self::with_preflight_err(
            allocator,
            specs_len,
            Self::make_err_stats(COPY_ERR_IO, 0, 0, 0),
        )
    }

    #[inline]
    pub fn slice_count(&self) -> usize {
        self.spec_starts.len()
    }

    /// Pure single-threaded SIMD CSV slice parser kernel for `slice_idx`.
    /// Thread-safe across distinct `slice_idx` values in `0..slice_count()`.
    pub fn parse_slice(&self, slice_idx: usize, cancel_flag: Option<&AtomicBool>) -> CsvResult<()> {
        if slice_idx >= self.spec_starts.len() {
            return Err(CsvError::invalid_config(format!(
                "copyIngestParseSlice: slice_idx {slice_idx} out of bounds ({})",
                self.spec_starts.len()
            )));
        }
        let outcome = self.run_worker(
            slice_idx,
            self.spec_starts[slice_idx],
            self.raw_his[slice_idx],
            slice_idx == 0,
            cancel_flag,
        );
        // SAFETY: caller schedules at most one thread per distinct `slice_idx`.
        unsafe {
            *self.slice_outputs[slice_idx].get() = Some(outcome);
        }
        Ok(())
    }

    fn run_worker(
        &self,
        w_idx: usize,
        start_offset: u64,
        raw_hi: u64,
        is_confirmed_start: bool,
        cancel_flag: Option<&AtomicBool>,
    ) -> WorkerSliceOutcome {
        let target_col_count = self.specs.len();
        let mut sink = match DirectParquetSink::new(
            self.allocator.clone(),
            self.table_name.clone(),
            self.sink_specs.clone(),
            self.ts_col_idx,
            self.partition_by,
            self.is_nano_ts,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        ) {
            Ok(s) => s,
            Err(e) => {
                self.abort_fatal.store(true, Ordering::Relaxed);
                return WorkerSliceOutcome::Err {
                    err: parquet_err_to_batch_err(e),
                    rows_seen: 0,
                    actual_end: None,
                };
            }
        };
        if let Some(ref dir) = self.spill_dir {
            if self.per_worker_spill > 0 {
                sink.configure_spill_with_ram_budget(
                    dir.clone(),
                    self.per_worker_spill,
                    self.shared_ram_spill_budget.clone(),
                    w_idx as u32,
                );
            }
        }

        let mut bufs = match CsvBatchBuffers::new_for_copy(self.allocator.clone(), &self.proj_specs)
        {
            Ok(b) => b,
            Err(e) => {
                self.abort_fatal.store(true, Ordering::Relaxed);
                return WorkerSliceOutcome::Err {
                    err: csv_err_to_batch_err(e),
                    rows_seen: 0,
                    actual_end: None,
                };
            }
        };

        let mut sym_interners: Vec<Option<CopySymbolInterner>> = (0..target_col_count)
            .map(|c| {
                if self.specs[c].col_type.tag() == ColumnTypeTag::Symbol
                    && self.specs[c].file_col_idx.is_some()
                {
                    Some(CopySymbolInterner::new(self.allocator.clone()))
                } else {
                    None
                }
            })
            .collect();

        let mut sym_key_bufs: Vec<Option<AcVec<i32>>> = (0..target_col_count)
            .map(|c| {
                if self.specs[c].col_type.tag() == ColumnTypeTag::Symbol
                    && self.specs[c].file_col_idx.is_some()
                {
                    Some(AcVec::new_in(self.allocator.clone()))
                } else {
                    None
                }
            })
            .collect();

        let mut descs: Vec<ColumnDesc> = self
            .specs
            .iter()
            .map(|s| ColumnDesc {
                layout: LAYOUT_ABSENT,
                col_type: s.col_type.code(),
                data_ptr: 0,
                data_size: 0,
                aux_ptr: 0,
                aux_size: 0,
                index_ptr: 0,
                identity_start: 0,
                identity_step: 1,
                errors_ptr: 0,
                error_count: 0,
                symbols_or_dict: 0,
                slice_pages: 0,
                slice_pages_count: 0,
            })
            .collect();

        let mut reader = match CsvSliceReader::new_with_cache_eviction(
            &self.source,
            start_offset,
            raw_hi,
            self.data_start,
            self.delimiter,
            DEFAULT_READ_WINDOW_BYTES,
            self.tier,
            self.evict_page_cache,
        ) {
            Ok(r) => r,
            Err(e) => {
                self.abort_fatal.store(true, Ordering::Relaxed);
                return WorkerSliceOutcome::Err {
                    err: io_or_csv_batch_err(e, start_offset),
                    rows_seen: 0,
                    actual_end: None,
                };
            }
        };

        let mut local_line = 0u64;
        let mut rows_valid = 0usize;
        let mut rows_seen = 0usize;
        let mut ts_errors = 0usize;
        let mut col_errors = 0usize;
        let mut deferred_col_err: Option<(CopyBatchError, u64, usize)> = None;

        loop {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    self.abort_fatal.store(true, Ordering::Relaxed);
                    return WorkerSliceOutcome::Err {
                        err: cancelled_batch_err(),
                        rows_seen,
                        actual_end: None,
                    };
                }
            }
            if self.abort_fatal.load(Ordering::Relaxed)
                || (is_confirmed_start
                    && w_idx > self.earliest_ts_err_worker.load(Ordering::Relaxed))
            {
                return WorkerSliceOutcome::Err {
                    err: cancelled_batch_err(),
                    rows_seen,
                    actual_end: None,
                };
            }

            let win = match reader.next_window() {
                Ok(Some(w)) => w,
                Ok(None) => break,
                Err(e) => {
                    if !e.is_fallback || is_confirmed_start {
                        self.abort_fatal.store(true, Ordering::Relaxed);
                    }
                    return WorkerSliceOutcome::Err {
                        err: io_or_csv_batch_err(e, start_offset),
                        rows_seen,
                        actual_end: None,
                    };
                }
            };

            let win_bytes = win.bytes;
            let win_abs_base = win.abs_base;
            let win_is_slice_end = win.is_slice_end;
            let win_has_quotes = win.has_quotes;
            let mut cursor = 0usize;

            while cursor < win_bytes.len() {
                if let Some(flag) = cancel_flag {
                    if flag.load(Ordering::Relaxed) {
                        self.abort_fatal.store(true, Ordering::Relaxed);
                        return WorkerSliceOutcome::Err {
                            err: cancelled_batch_err(),
                            rows_seen,
                            actual_end: None,
                        };
                    }
                }
                if self.abort_fatal.load(Ordering::Relaxed)
                    || (is_confirmed_start
                        && w_idx > self.earliest_ts_err_worker.load(Ordering::Relaxed))
                {
                    return WorkerSliceOutcome::Err {
                        err: cancelled_batch_err(),
                        rows_seen,
                        actual_end: None,
                    };
                }

                let copy_opts = CsvCopyOptions {
                    skip_bad_rows: self.skip_bad_rows,
                    designated_ts_proj_idx: self.designated_ts_proj_idx,
                    designated_ts_is_nano: self.is_nano_ts,
                    col_ts_modes: &self.proj_ts_modes,
                    start_line_num: local_line,
                    has_omitted_cols: self.has_omitted_cols,
                };

                let outcome = match bufs.parse_batch_copy(
                    win_bytes,
                    &mut cursor,
                    win_bytes.len(),
                    win_is_slice_end,
                    self.delimiter,
                    win_has_quotes,
                    self.num_file_cols,
                    COPY_BATCH_ROWS,
                    copy_opts,
                    self.tier,
                ) {
                    Ok(o) => o,
                    Err(mut e) => {
                        e.byte_offset = (win_abs_base as usize).saturating_add(e.byte_offset);
                        if e.is_oom {
                            self.abort_fatal.store(true, Ordering::Relaxed);
                            return WorkerSliceOutcome::Err { err: e, rows_seen, actual_end: None };
                        }
                        if e.is_fallback {
                            if is_confirmed_start {
                                self.abort_fatal.store(true, Ordering::Relaxed);
                            }
                            return WorkerSliceOutcome::Err { err: e, rows_seen, actual_end: None };
                        }
                        if e.is_ts_error {
                            if is_confirmed_start {
                                self.earliest_ts_err_worker
                                    .fetch_min(w_idx, Ordering::Relaxed);
                            }
                            return WorkerSliceOutcome::Err { err: e, rows_seen, actual_end: None };
                        }
                        let mut cur_line_scan = e.next_line_num;
                        let mut total_slice_rows = e.next_line_num as usize;
                        if let Some(ts_file_col) = self.specs[self.ts_col_idx].file_col_idx {
                            let ts_spec = CsvColumnSpec {
                                file_col_idx: ts_file_col,
                                col_type: self.specs[self.ts_col_idx].col_type,
                            };
                            match scan_window_timestamps_for_abort(
                                self.allocator.clone(),
                                ts_spec,
                                self.specs[self.ts_col_idx].ts_format_mode,
                                self.is_nano_ts,
                                self.has_omitted_cols,
                                win_bytes,
                                cursor,
                                win_abs_base,
                                win_is_slice_end,
                                win_has_quotes,
                                &mut cur_line_scan,
                                self.delimiter,
                                self.num_file_cols,
                                self.tier,
                                w_idx,
                                is_confirmed_start,
                                cancel_flag,
                                &self.abort_fatal,
                                &self.earliest_ts_err_worker,
                            ) {
                                Ok(extra) => {
                                    total_slice_rows += extra;
                                }
                                Err(higher_err) => {
                                    return WorkerSliceOutcome::Err {
                                        err: higher_err,
                                        rows_seen: total_slice_rows,
                                        actual_end: None,
                                    };
                                }
                            }
                        }
                        deferred_col_err = Some((e, cur_line_scan, total_slice_rows));
                        break;
                    }
                };

                rows_seen += outcome.rows_seen;
                ts_errors += outcome.ts_errors;
                col_errors += outcome.col_errors;
                local_line += outcome.rows_seen as u64;

                let n = outcome.rows_valid;
                if n == 0 {
                    continue;
                }
                rows_valid += n;

                // Intern SYMBOL slices into lock-free per-worker local keys and build ColumnDescs.
                for (c, spec) in self.specs.iter().enumerate() {
                    let desc = &mut descs[c];
                    let Some(p_idx) = self.target_to_proj[c] else {
                        desc.layout = LAYOUT_ABSENT;
                        desc.data_ptr = 0;
                        desc.data_size = 0;
                        desc.aux_ptr = 0;
                        desc.aux_size = 0;
                        continue;
                    };
                    match spec.col_type.tag() {
                        ColumnTypeTag::Symbol => {
                            let interner = sym_interners[c].as_mut().unwrap();
                            let keys = sym_key_bufs[c].as_mut().unwrap();
                            if let Err(e) = interner.intern_varchar_slice_batch(
                                bufs.column_aux_slice(p_idx),
                                n,
                                keys,
                            ) {
                                self.abort_fatal.store(true, Ordering::Relaxed);
                                return WorkerSliceOutcome::Err {
                                    err: csv_err_to_batch_err(e),
                                    rows_seen,
                                    actual_end: None,
                                };
                            }
                            desc.layout = LAYOUT_FIXED;
                            desc.data_ptr = keys.as_ptr() as u64;
                            desc.data_size = (n * 4) as u64;
                            desc.aux_ptr = 0;
                            desc.aux_size = 0;
                        }
                        ColumnTypeTag::Varchar | ColumnTypeTag::VarcharSlice => {
                            desc.layout = LAYOUT_VARCHAR_SLICE;
                            desc.data_ptr = 0;
                            desc.data_size = 0;
                            desc.aux_ptr = bufs.column_aux_ptr(p_idx) as u64;
                            desc.aux_size = bufs.column_aux_len(p_idx) as u64;
                        }
                        ColumnTypeTag::String => {
                            desc.layout = LAYOUT_STRING;
                            desc.data_ptr = bufs.column_data_ptr(p_idx) as u64;
                            desc.data_size = bufs.column_data_len(p_idx) as u64;
                            desc.aux_ptr = bufs.column_aux_ptr(p_idx) as u64;
                            desc.aux_size = bufs.column_aux_len(p_idx) as u64;
                        }
                        _ => {
                            desc.layout = LAYOUT_FIXED;
                            desc.data_ptr = bufs.column_data_ptr(p_idx) as u64;
                            desc.data_size = bufs.column_data_len(p_idx) as u64;
                            desc.aux_ptr = 0;
                            desc.aux_size = 0;
                        }
                    }
                }

                let status = match sink.append_batch(&descs, n) {
                    Ok(st) => st,
                    Err(e) => {
                        self.abort_fatal.store(true, Ordering::Relaxed);
                        return WorkerSliceOutcome::Err {
                            err: parquet_err_to_batch_err(e),
                            rows_seen,
                            actual_end: None,
                        };
                    }
                };
                if status != APPEND_OK {
                    if status == APPEND_INVALID_TS {
                        if is_confirmed_start {
                            self.earliest_ts_err_worker
                                .fetch_min(w_idx, Ordering::Relaxed);
                        }
                        return WorkerSliceOutcome::Err {
                            err: CopyBatchError {
                                is_oom: false,
                                is_fallback: false,
                                is_ts_error: true,
                                is_ts_oob: true,
                                line_num: local_line,
                                byte_offset: (win_abs_base as usize).saturating_add(cursor),
                                file_col_idx: self.specs[self.ts_col_idx].file_col_idx.unwrap_or(0),
                                next_line_num: local_line,
                                message: "designated timestamp out of bounds".to_string(),
                            },
                            rows_seen,
                            actual_end: None,
                        };
                    }
                    self.abort_fatal.store(true, Ordering::Relaxed);
                    return WorkerSliceOutcome::Err {
                        err: internal_batch_err(format!(
                            "DirectParquetSink rejected batch [status={status}]"
                        )),
                        rows_seen,
                        actual_end: None,
                    };
                }

                if let Err(e) = sink.maybe_spill(cancel_flag) {
                    self.abort_fatal.store(true, Ordering::Relaxed);
                    return WorkerSliceOutcome::Err {
                        err: parquet_err_to_batch_err(e),
                        rows_seen,
                        actual_end: None,
                    };
                }
            }

            if deferred_col_err.is_some() {
                break;
            }
        }

        if let Some((col_err, mut cur_line_scan, mut total_slice_rows)) = deferred_col_err {
            if let Some(ts_file_col) = self.specs[self.ts_col_idx].file_col_idx {
                let ts_spec = CsvColumnSpec {
                    file_col_idx: ts_file_col,
                    col_type: self.specs[self.ts_col_idx].col_type,
                };
                match scan_remaining_windows_timestamps_for_abort(
                    self.allocator.clone(),
                    ts_spec,
                    self.specs[self.ts_col_idx].ts_format_mode,
                    self.is_nano_ts,
                    self.has_omitted_cols,
                    &mut reader,
                    &mut cur_line_scan,
                    self.delimiter,
                    self.num_file_cols,
                    self.tier,
                    w_idx,
                    is_confirmed_start,
                    start_offset,
                    cancel_flag,
                    &self.abort_fatal,
                    &self.earliest_ts_err_worker,
                ) {
                    Ok(extra) => {
                        total_slice_rows += extra;
                    }
                    Err(higher_err) => {
                        return WorkerSliceOutcome::Err {
                            err: higher_err,
                            rows_seen: total_slice_rows,
                            actual_end: None,
                        };
                    }
                }
            }
            return WorkerSliceOutcome::Err {
                err: col_err,
                rows_seen: total_slice_rows,
                actual_end: reader.confirmed_actual_end(),
            };
        }

        if reader.had_fallback_syntax() {
            if is_confirmed_start {
                self.abort_fatal.store(true, Ordering::Relaxed);
            }
            return WorkerSliceOutcome::Err {
                err: fallback_batch_err(),
                rows_seen,
                actual_end: None,
            };
        }

        WorkerSliceOutcome::Ok(Box::new(WorkerStageOutput {
            sink,
            sym_interners,
            rows_valid,
            rows_seen,
            ts_errors,
            col_errors,
            actual_end: reader.actual_end(),
            end_quote_parity: reader.end_quote_parity(),
        }))
    }

    /// Runs Phase 2 after all slices complete: multiline-quote boundary verification & resync,
    /// deterministic error priority resolution, partition summary collection, and per-slice symbol
    /// dictionary unification. Consumes the plan unconditionally.
    pub fn reconcile(
        mut self,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<CopyIngestSession, CopyIngestStats> {
        if let Some(err) = self.preflight_err.take() {
            return Err(err);
        }
        if let Some(flag) = cancel_flag {
            if flag.load(Ordering::Relaxed) {
                return Err(Self::make_err_stats(COPY_ERR_CANCELLED, 0, 0, 0));
            }
        }
        let num_slices = self.spec_starts.len();
        if num_slices == 0 {
            return CopyIngestSession::empty(self.allocator, self.specs.len())
                .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, 0));
        }

        let mut worker_results: Vec<WorkerSliceOutcome> = self
            .slice_outputs
            .iter_mut()
            .map(|cell| {
                cell.get_mut()
                    .take()
                    .unwrap_or_else(|| WorkerSliceOutcome::Err {
                        err: cancelled_batch_err(),
                        rows_seen: 0,
                        actual_end: None,
                    })
            })
            .collect();

        // Phase 2: Verify exact boundary continuity (`actual_end[w-1] == spec_start[w]`).
        let mut prev_end = self.data_start;
        for w in 0..num_slices {
            if w > 0 && prev_end != self.spec_starts[w] {
                if self.abort_fatal.load(Ordering::Relaxed) {
                    break;
                }
                worker_results[w] = WorkerSliceOutcome::Err {
                    err: cancelled_batch_err(),
                    rows_seen: 0,
                    actual_end: None,
                };
                worker_results[w] =
                    self.run_worker(w, prev_end, self.raw_his[w], true, cancel_flag);
            }
            match &worker_results[w] {
                WorkerSliceOutcome::Ok(out) => {
                    prev_end = out.actual_end;
                }
                WorkerSliceOutcome::Err { actual_end: Some(end), .. } => {
                    prev_end = *end;
                }
                WorkerSliceOutcome::Err { actual_end: None, .. } => {
                    for later in &mut worker_results[w + 1..] {
                        if let WorkerSliceOutcome::Err { err, .. } = later {
                            if !err.is_oom && !is_io_err(err) && !is_cancelled_err(err) {
                                *later = WorkerSliceOutcome::Err {
                                    err: cancelled_batch_err(),
                                    rows_seen: 0,
                                    actual_end: None,
                                };
                            }
                        }
                    }
                    break;
                }
            }
        }

        let total_len = self.source.len();
        if worker_results
            .iter()
            .any(|r| matches!(r, WorkerSliceOutcome::Ok(out) if out.end_quote_parity != 0))
        {
            return Err(Self::make_err_stats(COPY_ERR_FALLBACK, 0, total_len, 0));
        }

        // Check for failures in deterministic priority order.
        let mut first_oom: Option<(u64, &CopyBatchError)> = None;
        let mut first_io: Option<(u64, &CopyBatchError)> = None;
        let mut first_fallback: Option<(u64, &CopyBatchError)> = None;
        let mut first_internal: Option<(u64, &CopyBatchError)> = None;
        let mut first_cancelled = false;
        let mut first_ts_err: Option<(u64, &CopyBatchError)> = None;
        let mut first_col_err: Option<(u64, &CopyBatchError)> = None;

        let mut line_base = self.start_line_num;
        for res in &worker_results {
            match res {
                WorkerSliceOutcome::Ok(out) => {
                    line_base += out.rows_seen as u64;
                }
                WorkerSliceOutcome::Err { err, rows_seen, .. } => {
                    let global_line = line_base + err.line_num;
                    if err.is_oom {
                        if first_oom.is_none() {
                            first_oom = Some((global_line, err));
                        }
                    } else if is_io_err(err) {
                        if first_io.is_none() {
                            first_io = Some((global_line, err));
                        }
                    } else if err.is_fallback {
                        if first_fallback.is_none() {
                            first_fallback = Some((global_line, err));
                        }
                    } else if is_internal_err(err) {
                        if first_internal.is_none() {
                            first_internal = Some((global_line, err));
                        }
                    } else if is_cancelled_err(err) {
                        first_cancelled = true;
                    } else if err.is_ts_error {
                        if first_ts_err.is_none() {
                            first_ts_err = Some((global_line, err));
                        }
                    } else if first_col_err.is_none() {
                        first_col_err = Some((global_line, err));
                    }
                    line_base += *rows_seen as u64;
                }
            }
        }

        if let Some((line, err)) = first_oom {
            return Err(Self::make_err_stats(
                COPY_ERR_OOM,
                line,
                err.byte_offset as u64,
                err.file_col_idx,
            ));
        }
        if let Some((line, err)) = first_io {
            return Err(Self::make_err_stats(
                COPY_ERR_IO,
                line,
                err.byte_offset as u64,
                err.file_col_idx,
            ));
        }
        if let Some((line, err)) = first_fallback {
            return Err(Self::make_err_stats(
                COPY_ERR_FALLBACK,
                line,
                err.byte_offset as u64,
                err.file_col_idx,
            ));
        }
        if let Some((line, err)) = first_internal {
            return Err(Self::make_err_stats(
                COPY_ERR_INTERNAL,
                line,
                err.byte_offset as u64,
                err.file_col_idx,
            ));
        }
        if let Some((line, err)) = first_ts_err {
            let kind = if err.is_ts_oob {
                COPY_ERR_TS_OOB
            } else {
                COPY_ERR_TS_PARSE
            };
            return Err(Self::make_err_stats(
                kind,
                line,
                err.byte_offset as u64,
                err.file_col_idx,
            ));
        }
        if let Some((line, err)) = first_col_err {
            return Err(Self::make_err_stats(
                COPY_ERR_COL_SYNTAX,
                line,
                err.byte_offset as u64,
                err.file_col_idx,
            ));
        }
        if first_cancelled {
            return Err(Self::make_err_stats(COPY_ERR_CANCELLED, 0, 0, 0));
        }

        // Unwrap all successful workers.
        let mut workers = Vec::with_capacity(worker_results.len());
        let mut worker_interners = Vec::with_capacity(worker_results.len());
        let mut total_rows_valid = 0usize;
        let mut total_rows_seen = 0usize;
        let mut total_ts_errors = 0usize;
        let mut total_col_errors = 0usize;

        for res in worker_results {
            let WorkerSliceOutcome::Ok(out) = res else {
                unreachable!("all worker errors were handled above");
            };
            total_rows_valid += out.rows_valid;
            total_rows_seen += out.rows_seen;
            total_ts_errors += out.ts_errors;
            total_col_errors += out.col_errors;
            workers.push(WorkerSinkSlot(UnsafeCell::new(out.sink)));
            worker_interners.push(out.sym_interners);
        }

        // Collect sorted distinct partition summaries across all workers.
        let mut part_rows_by_ts: BTreeMap<i64, usize> = BTreeMap::new();
        for w_slot in &mut workers {
            let w = w_slot.0.get_mut();
            for p_idx in 0..w.partition_count() {
                if let Some((pts, rows, _, _)) = w.partition_summary(p_idx) {
                    if rows > 0 {
                        *part_rows_by_ts.entry(pts).or_insert(0) += rows;
                    }
                }
            }
        }
        let partition_summaries: Vec<(i64, usize)> = part_rows_by_ts.into_iter().collect();

        // Merge per-worker symbol dictionaries into one unified dictionary per SYMBOL column.
        let target_col_count = self.specs.len();
        let num_workers = workers.len();
        let mut worker_to_unified: Vec<Vec<Option<AcVec<i32>>>> = (0..num_workers)
            .map(|_| (0..target_col_count).map(|_| None).collect())
            .collect();
        let mut unified_symbols_wire = AcVec::new_in(self.allocator.clone());
        let sym_col_count = self
            .specs
            .iter()
            .filter(|s| s.col_type.tag() == ColumnTypeTag::Symbol)
            .count();
        unified_symbols_wire
            .extend_from_slice(&(sym_col_count as u32).to_le_bytes())
            .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, 0))?;

        if total_rows_valid > 0 && sym_col_count > 0 {
            for (c, spec) in self.specs.iter().enumerate() {
                if spec.col_type.tag() != ColumnTypeTag::Symbol {
                    continue;
                }
                let mut unified = CopySymbolInterner::new(self.allocator.clone());
                let mut col_has_null = spec.file_col_idx.is_none();

                if spec.file_col_idx.is_some() {
                    for (w_idx, w_interners) in worker_interners.iter().enumerate() {
                        let Some(wi) = w_interners[c].as_ref() else {
                            continue;
                        };
                        col_has_null |= wi.has_null;
                        let count = wi.count();
                        if count == 0 {
                            continue;
                        }
                        let mut map = AcVec::new_in(self.allocator.clone());
                        map.reserve(count)
                            .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                        for k in 0..count {
                            let u_id = unified.intern(wi.value(k)).map_err(|e| {
                                Self::make_err_stats(
                                    if e.is_oom {
                                        COPY_ERR_OOM
                                    } else {
                                        COPY_ERR_COL_SYNTAX
                                    },
                                    0,
                                    0,
                                    c,
                                )
                            })?;
                            map.push(u_id)
                                .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                        }
                        worker_to_unified[w_idx][c] = Some(map);
                    }
                }

                unified_symbols_wire
                    .extend_from_slice(&(c as u32).to_le_bytes())
                    .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                unified_symbols_wire
                    .push(u8::from(col_has_null))
                    .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                unified_symbols_wire
                    .extend_from_slice(&[0u8; 3])
                    .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                let u_count = unified.count();
                unified_symbols_wire
                    .extend_from_slice(&(u_count as u32).to_le_bytes())
                    .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                for u in 0..u_count {
                    let bytes = unified.value(u);
                    unified_symbols_wire
                        .extend_from_slice(&(bytes.len() as u32).to_le_bytes())
                        .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                    unified_symbols_wire
                        .extend_from_slice(bytes)
                        .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                }
            }
        } else if sym_col_count > 0 {
            for (c, spec) in self.specs.iter().enumerate() {
                if spec.col_type.tag() != ColumnTypeTag::Symbol {
                    continue;
                }
                unified_symbols_wire
                    .extend_from_slice(&(c as u32).to_le_bytes())
                    .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                unified_symbols_wire
                    .extend_from_slice(&[0u8; 4])
                    .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
                unified_symbols_wire
                    .extend_from_slice(&0u32.to_le_bytes())
                    .map_err(|_| Self::make_err_stats(COPY_ERR_OOM, 0, 0, c))?;
            }
        }

        drop(worker_interners);

        let stats = CopyIngestStats {
            rows_valid: total_rows_valid as i64,
            rows_seen: total_rows_seen as i64,
            ts_errors: total_ts_errors as i64,
            col_errors: total_col_errors as i64,
            partition_count: partition_summaries.len() as i64,
            error_kind: COPY_ERR_NONE,
            error_line_num: 0,
            error_byte_offset: 0,
            error_file_col_idx: 0,
        };

        Ok(CopyIngestSession {
            allocator: self.allocator,
            target_col_count,
            workers,
            worker_to_unified,
            unified_symbols_wire,
            partition_summaries,
            #[cfg(test)]
            merged_sink: None,
            stats,
        })
    }
}

/// Owned `COPY ... FROM` session bridging Stage -> Symbol Merge -> Finalize (ZERO Rayon).
pub struct CopyIngestSession {
    allocator: QdbAllocator,
    target_col_count: usize,
    workers: Vec<WorkerSinkSlot>,
    /// `worker_to_unified[worker_idx][target_col_idx]`: local -> unified symbol key mapping.
    worker_to_unified: Vec<Vec<Option<AcVec<i32>>>>,
    /// Compact binary wire buffer of unified distinct symbols per `SYMBOL` column for Java.
    unified_symbols_wire: AcVec<u8>,
    /// Sorted ascending `(partition_ts, total_row_count)` across all workers.
    partition_summaries: Vec<(i64, usize)>,
    #[cfg(test)]
    merged_sink: Option<DirectParquetSink>,
    stats: CopyIngestStats,
}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<CopyIngestSession>;
};

impl CopyIngestSession {
    /// Single-threaded staging helper (used by Rust tests; delegates to [`CopyIngestPlan`]).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn stage(
        allocator: QdbAllocator,
        table_name: String,
        specs: Vec<CopyColSpec>,
        ts_col_idx: usize,
        partition_by: i32,
        is_nano_ts: bool,
        input: &[u8],
        data_start: usize,
        start_line_num: u64,
        delimiter: u8,
        num_file_cols: usize,
        skip_bad_rows: bool,
        worker_count: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<Self, CopyIngestStats> {
        // SAFETY: `plan` is strictly consumed & dropped before `input` borrow ends.
        let static_input: &'static [u8] =
            unsafe { slice::from_raw_parts(input.as_ptr(), input.len()) };
        let plan = CopyIngestPlan::create(
            allocator,
            table_name,
            specs,
            ts_col_idx,
            partition_by,
            is_nano_ts,
            CsvInputSource::Memory(static_input),
            data_start as u64,
            start_line_num,
            delimiter,
            num_file_cols,
            skip_bad_rows,
            worker_count,
            None,
            0,
            0,
        );
        for w in 0..plan.slice_count() {
            if plan.parse_slice(w, cancel_flag).is_err() {
                return Err(CopyIngestPlan::make_err_stats(COPY_ERR_INTERNAL, 0, 0, 0));
            }
        }
        plan.reconcile(cancel_flag)
    }

    fn empty(allocator: QdbAllocator, target_col_count: usize) -> CsvResult<Self> {
        let mut wire = AcVec::new_in(allocator.clone());
        wire.extend_from_slice(&0u32.to_le_bytes())?;
        Ok(Self {
            allocator,
            target_col_count,
            workers: Vec::new(),
            worker_to_unified: Vec::new(),
            unified_symbols_wire: wire,
            partition_summaries: Vec::new(),
            #[cfg(test)]
            merged_sink: None,
            stats: CopyIngestStats::default(),
        })
    }

    pub fn stats(&self) -> CopyIngestStats {
        self.stats
    }

    pub fn unified_symbols_wire(&self) -> &[u8] {
        &self.unified_symbols_wire
    }

    pub fn partition_summaries(&self) -> &[(i64, usize)] {
        &self.partition_summaries
    }

    pub fn worker_count(&self) -> usize {
        self.workers.len()
    }

    pub fn has_spilled(&self) -> bool {
        self.workers.iter().any(|w| {
            // SAFETY: called outside concurrent mutations to workers.
            unsafe { &*w.0.get() }.has_spilled()
        })
    }

    /// Flushes any remaining buffered partitions of worker `worker_idx` into its spill file
    /// and releases its scratch/column memory immediately.
    ///
    /// Thread-safe across distinct `worker_idx` values in `0..worker_count()`!
    pub fn flush_worker_to_spill(
        &self,
        worker_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> CsvResult<()> {
        let slot = self.workers.get(worker_idx).ok_or_else(|| {
            CsvError::invalid_config(format!(
                "worker_idx {} out of bounds ({})",
                worker_idx,
                self.workers.len()
            ))
        })?;
        // SAFETY: caller schedules at most one thread per distinct `worker_idx`.
        let sink = unsafe { &mut *slot.0.get() };
        sink.clear_batch_scratch();
        sink.spill_all_buffered_partitions(cancel_flag)
            .map_err(parquet_err_to_csv_err)
    }

    /// Composes `worker_to_unified` with Java's `unified_to_global` remaps into `worker_to_global[w][c]`.
    fn compose_worker_symbol_remaps(
        &self,
        unified_to_global: &[Option<&[i32]>],
    ) -> CsvResult<Vec<Vec<Option<AcVec<i32>>>>> {
        let num_workers = self.workers.len();
        let mut out: Vec<Vec<Option<AcVec<i32>>>> = (0..num_workers)
            .map(|_| (0..self.target_col_count).map(|_| None).collect())
            .collect();
        for w in 0..num_workers {
            for c in 0..self.target_col_count {
                let Some(w2u) = self.worker_to_unified[w][c].as_ref() else {
                    continue;
                };
                let Some(u2g) = unified_to_global.get(c).and_then(|x| *x) else {
                    return Err(CsvError::invalid_config(format!(
                        "missing global symbol remap for column {c}"
                    )));
                };
                let mut w2g = AcVec::new_in(self.allocator.clone());
                w2g.reserve(w2u.len())?;
                for &u_key in w2u.iter() {
                    let uk = u_key as usize;
                    if u_key < 0 || uk >= u2g.len() {
                        return Err(CsvError::invalid_config(format!(
                            "unified symbol key {u_key} out of remap bounds {}",
                            u2g.len()
                        )));
                    }
                    w2g.push(u2g[uk])?;
                }
                out[w][c] = Some(w2g);
            }
        }
        Ok(out)
    }

    /// Extracts all in-RAM worker sinks into a lock-free [`PartitionMergePlan`] ready for
    /// parallel per-partition merge, sort, Native `.d`/`.i` emission, Parquet window encoding,
    /// and zero-copy `PartitionIndexStreamBuilder` indexing on Java's `CopyImportParallelRunner`.
    pub fn create_merge_plan(
        &mut self,
        unified_to_global: &[Option<&[i32]>],
    ) -> CsvResult<PartitionMergePlan> {
        if self.has_spilled() {
            return Err(CsvError::invalid_config(
                "create_merge_plan called on spilled CopyIngestSession; use create_spill_run_set",
            ));
        }
        let worker_remaps = self.compose_worker_symbol_remaps(unified_to_global)?;
        let workers: Vec<DirectParquetSink> = std::mem::take(&mut self.workers)
            .into_iter()
            .map(|s| s.0.into_inner())
            .collect();
        self.worker_to_unified.clear();
        self.unified_symbols_wire = AcVec::new_in(self.allocator.clone());
        PartitionMergePlan::from_workers(workers, worker_remaps).map_err(parquet_err_to_csv_err)
    }

    /// Finalizes all worker spill files into an immutable [`SpillRunSet`] (flushing any remaining
    /// buffered worker tails if not already flushed via [`Self::flush_worker_to_spill`]) for
    /// parallel [`SpilledParquetPartitionMerger`] or [`SpilledNativePartitionMerger`] execution.
    pub fn create_spill_run_set(
        &mut self,
        unified_to_global: &[Option<&[i32]>],
        cancel_flag: Option<&AtomicBool>,
    ) -> CsvResult<SpillRunSet> {
        let worker_remaps = self.compose_worker_symbol_remaps(unified_to_global)?;
        let mut workers: Vec<DirectParquetSink> = std::mem::take(&mut self.workers)
            .into_iter()
            .map(|s| s.0.into_inner())
            .collect();
        self.worker_to_unified.clear();
        self.unified_symbols_wire = AcVec::new_in(self.allocator.clone());
        SpillRunSet::from_workers(&mut workers, Some(&worker_remaps), cancel_flag)
            .map_err(parquet_err_to_csv_err)
    }

    /// Single-threaded Native test helper (delegates to `DirectParquetSink::merge_worker_sinks`).
    #[cfg(test)]
    pub fn prepare_native(
        &mut self,
        unified_to_global: &[Option<&[i32]>],
        cancel_flag: Option<&AtomicBool>,
    ) -> CsvResult<()> {
        if self.partition_summaries.is_empty() || self.workers.is_empty() {
            return Ok(());
        }
        if self.has_spilled() {
            return Err(CsvError::invalid_config(
                "prepare_native called on spilled CopyIngestSession; use finalize_native_spilled",
            ));
        }
        let worker_remaps = self.compose_worker_symbol_remaps(unified_to_global)?;
        let workers: Vec<DirectParquetSink> = std::mem::take(&mut self.workers)
            .into_iter()
            .map(|s| s.0.into_inner())
            .collect();
        self.worker_to_unified.clear();
        self.unified_symbols_wire = AcVec::new_in(self.allocator.clone());

        let mut merged =
            DirectParquetSink::merge_worker_sinks(workers, &worker_remaps, cancel_flag)
                .map_err(parquet_err_to_csv_err)?;
        drop(worker_remaps);
        merged
            .sort_all_partitions(cancel_flag)
            .map_err(parquet_err_to_csv_err)?;
        self.merged_sink = Some(merged);
        Ok(())
    }

    #[cfg(test)]
    pub fn merged_column_buffer_ptrs(&self, part_idx: usize, col_idx: usize) -> Option<[u64; 4]> {
        self.merged_sink
            .as_ref()?
            .column_buffer_ptrs(part_idx, col_idx)
    }

    #[cfg(test)]
    pub fn release_merged_partition(&mut self, part_idx: usize) {
        if let Some(sink) = self.merged_sink.as_mut() {
            sink.release_partition_buffers(part_idx);
        }
    }

    /// Single-threaded Parquet test helper (delegates to `DirectParquetSink`).
    #[cfg(test)]
    pub fn finalize_parquet(
        &mut self,
        targets: &[PartitionEncodeTarget],
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        cancel_flag: Option<&AtomicBool>,
    ) -> CsvResult<Vec<PartitionEncodeResult>> {
        if self.partition_summaries.is_empty() || self.workers.is_empty() {
            return Ok(Vec::new());
        }
        let mut unified_to_global: Vec<Option<&[i32]>> = vec![None; self.target_col_count];
        let mut global_sym_descs = Vec::with_capacity(symbol_descs.len());
        for &sd in symbol_descs {
            if sd.col_idx < 0 || (sd.col_idx as usize) >= self.target_col_count {
                return Err(CsvError::invalid_config(format!(
                    "symbol desc col_idx {} out of bounds {}",
                    sd.col_idx, self.target_col_count
                )));
            }
            let ci = sd.col_idx as usize;
            if sd.remap_ptr != 0 && sd.remap_len > 0 {
                let slice = unsafe {
                    slice::from_raw_parts(sd.remap_ptr as *const i32, sd.remap_len as usize)
                };
                unified_to_global[ci] = Some(slice);
            } else {
                unified_to_global[ci] = Some(&[]);
            }
            let mut global_sd = sd;
            global_sd.remap_ptr = 0;
            global_sd.remap_len = 0;
            global_sym_descs.push(global_sd);
        }

        let is_spilled = self.has_spilled();
        let worker_remaps = self.compose_worker_symbol_remaps(&unified_to_global)?;
        let workers: Vec<DirectParquetSink> = std::mem::take(&mut self.workers)
            .into_iter()
            .map(|s| s.0.into_inner())
            .collect();
        self.worker_to_unified.clear();
        self.unified_symbols_wire = AcVec::new_in(self.allocator.clone());

        if is_spilled {
            let part_ts_order: Vec<i64> = self
                .partition_summaries
                .iter()
                .map(|&(pts, _)| pts)
                .collect();
            return DirectParquetSink::encode_merged_spilled_parquet(
                workers,
                &worker_remaps,
                &part_ts_order,
                targets,
                &global_sym_descs,
                opts,
                cancel_flag,
            )
            .map_err(parquet_err_to_csv_err);
        }

        let mut merged =
            DirectParquetSink::merge_worker_sinks(workers, &worker_remaps, cancel_flag)
                .map_err(parquet_err_to_csv_err)?;
        drop(worker_remaps);
        merged
            .encode_all_partitions(targets, &global_sym_descs, opts, cancel_flag)
            .map_err(parquet_err_to_csv_err)
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_window_timestamps_for_abort(
    allocator: QdbAllocator,
    ts_spec: CsvColumnSpec,
    ts_format_mode: u8,
    is_nano_ts: bool,
    has_omitted_cols: bool,
    win_bytes: &[u8],
    mut cursor: usize,
    abs_base: u64,
    is_end: bool,
    has_quotes: bool,
    cur_line: &mut u64,
    delimiter: u8,
    num_file_cols: usize,
    tier: Tier,
    w_idx: usize,
    is_confirmed_start: bool,
    cancel_flag: Option<&AtomicBool>,
    abort_fatal: &AtomicBool,
    earliest_ts_err_worker: &AtomicUsize,
) -> Result<usize, CopyBatchError> {
    if cursor >= win_bytes.len() {
        return Ok(0);
    }
    let mut ts_bufs = CsvBatchBuffers::new_for_copy(allocator, &[ts_spec])?;
    let ts_modes = [ts_format_mode];
    let mut extra_rows = 0usize;
    while cursor < win_bytes.len() {
        if let Some(flag) = cancel_flag {
            if flag.load(Ordering::Relaxed) {
                abort_fatal.store(true, Ordering::Relaxed);
                return Err(cancelled_batch_err());
            }
        }
        if abort_fatal.load(Ordering::Relaxed)
            || (is_confirmed_start && w_idx >= earliest_ts_err_worker.load(Ordering::Relaxed))
        {
            return Ok(extra_rows);
        }
        let opts = CsvCopyOptions {
            skip_bad_rows: false,
            designated_ts_proj_idx: Some(0),
            designated_ts_is_nano: is_nano_ts,
            col_ts_modes: &ts_modes,
            start_line_num: *cur_line,
            has_omitted_cols,
        };
        match ts_bufs.parse_batch_copy(
            win_bytes,
            &mut cursor,
            win_bytes.len(),
            is_end,
            delimiter,
            has_quotes,
            num_file_cols,
            COPY_BATCH_ROWS,
            opts,
            tier,
        ) {
            Ok(outcome) => {
                *cur_line += outcome.rows_seen as u64;
                extra_rows += outcome.rows_seen;
            }
            Err(mut err) => {
                let rel_err_off = err.byte_offset;
                err.byte_offset = (abs_base as usize).saturating_add(rel_err_off);
                if err.is_oom {
                    abort_fatal.store(true, Ordering::Relaxed);
                    return Err(err);
                }
                if err.is_fallback {
                    if is_confirmed_start {
                        abort_fatal.store(true, Ordering::Relaxed);
                    }
                    return Err(err);
                }
                if err.is_ts_error {
                    if is_confirmed_start {
                        earliest_ts_err_worker.fetch_min(w_idx, Ordering::Relaxed);
                    }
                    return Err(err);
                }
                // Non-timestamp column/structural error: jump to the failing row when
                // parse_batch_copy validated earlier rows without advancing cursor (e.g.
                // trailing unclosed quote at EOF) so scanning stays O(B), not O(B^2).
                if rel_err_off > cursor && rel_err_off <= win_bytes.len() {
                    let validated_before = err.line_num.saturating_sub(*cur_line) as usize;
                    cursor = rel_err_off;
                    *cur_line += validated_before as u64;
                    extra_rows += validated_before;
                }
                match find_first_unquoted_nl(&win_bytes[cursor..], false, has_quotes, tier) {
                    Some(rel) => {
                        cursor += rel + 1;
                        *cur_line += 1;
                        extra_rows += 1;
                    }
                    None => {
                        *cur_line += 1;
                        extra_rows += 1;
                        return Ok(extra_rows);
                    }
                }
            }
        }
    }
    Ok(extra_rows)
}

#[allow(clippy::too_many_arguments)]
fn scan_remaining_windows_timestamps_for_abort(
    allocator: QdbAllocator,
    ts_spec: CsvColumnSpec,
    ts_format_mode: u8,
    is_nano_ts: bool,
    has_omitted_cols: bool,
    reader: &mut CsvSliceReader<'_>,
    cur_line: &mut u64,
    delimiter: u8,
    num_file_cols: usize,
    tier: Tier,
    w_idx: usize,
    is_confirmed_start: bool,
    fallback_offset: u64,
    cancel_flag: Option<&AtomicBool>,
    abort_fatal: &AtomicBool,
    earliest_ts_err_worker: &AtomicUsize,
) -> Result<usize, CopyBatchError> {
    let mut ts_bufs = CsvBatchBuffers::new_for_copy(allocator, &[ts_spec])?;
    let ts_modes = [ts_format_mode];
    let mut extra_rows = 0usize;

    while let Some(win) = reader.next_window().map_err(|e| {
        if !e.is_fallback || is_confirmed_start {
            abort_fatal.store(true, Ordering::Relaxed);
        }
        io_or_csv_batch_err(e, fallback_offset)
    })? {
        let mut cursor = 0usize;
        while cursor < win.bytes.len() {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    abort_fatal.store(true, Ordering::Relaxed);
                    return Err(cancelled_batch_err());
                }
            }
            if abort_fatal.load(Ordering::Relaxed)
                || (is_confirmed_start && w_idx >= earliest_ts_err_worker.load(Ordering::Relaxed))
            {
                return Ok(extra_rows);
            }
            let opts = CsvCopyOptions {
                skip_bad_rows: false,
                designated_ts_proj_idx: Some(0),
                designated_ts_is_nano: is_nano_ts,
                col_ts_modes: &ts_modes,
                start_line_num: *cur_line,
                has_omitted_cols,
            };
            match ts_bufs.parse_batch_copy(
                win.bytes,
                &mut cursor,
                win.bytes.len(),
                win.is_slice_end,
                delimiter,
                win.has_quotes,
                num_file_cols,
                COPY_BATCH_ROWS,
                opts,
                tier,
            ) {
                Ok(outcome) => {
                    *cur_line += outcome.rows_seen as u64;
                    extra_rows += outcome.rows_seen;
                }
                Err(mut err) => {
                    let rel_err_off = err.byte_offset;
                    err.byte_offset = (win.abs_base as usize).saturating_add(rel_err_off);
                    if err.is_oom {
                        abort_fatal.store(true, Ordering::Relaxed);
                        return Err(err);
                    }
                    if err.is_fallback {
                        if is_confirmed_start {
                            abort_fatal.store(true, Ordering::Relaxed);
                        }
                        return Err(err);
                    }
                    if err.is_ts_error {
                        if is_confirmed_start {
                            earliest_ts_err_worker.fetch_min(w_idx, Ordering::Relaxed);
                        }
                        return Err(err);
                    }
                    // Non-timestamp structural error: jump directly to the failing row when
                    // parse_batch_copy validated earlier rows without advancing cursor (e.g.
                    // trailing unclosed quote at EOF) so scanning stays O(B), not O(B^2).
                    if rel_err_off > cursor && rel_err_off <= win.bytes.len() {
                        let validated_before = err.line_num.saturating_sub(*cur_line) as usize;
                        cursor = rel_err_off;
                        *cur_line += validated_before as u64;
                        extra_rows += validated_before;
                    }
                    match find_first_unquoted_nl(&win.bytes[cursor..], false, win.has_quotes, tier)
                    {
                        Some(rel) => {
                            cursor += rel + 1;
                            *cur_line += 1;
                            extra_rows += 1;
                        }
                        None => {
                            *cur_line += 1;
                            extra_rows += 1;
                            break;
                        }
                    }
                }
            }
        }
    }
    if reader.had_fallback_syntax() {
        if is_confirmed_start {
            abort_fatal.store(true, Ordering::Relaxed);
        }
        return Err(fallback_batch_err());
    }
    Ok(extra_rows)
}

const CANCELLED_SENTINEL: &str = "__qdb_copy_cancelled__";
const INTERNAL_SENTINEL: &str = "__qdb_copy_internal__: ";
const IO_SENTINEL: &str = "__qdb_copy_io__: ";

fn cancelled_batch_err() -> CopyBatchError {
    CopyBatchError {
        is_oom: false,
        is_fallback: false,
        is_ts_error: false,
        is_ts_oob: false,
        line_num: 0,
        byte_offset: 0,
        file_col_idx: 0,
        next_line_num: 0,
        message: CANCELLED_SENTINEL.to_string(),
    }
}

fn fallback_batch_err() -> CopyBatchError {
    CopyBatchError {
        is_oom: false,
        is_fallback: true,
        is_ts_error: false,
        is_ts_oob: false,
        line_num: 0,
        byte_offset: 0,
        file_col_idx: 0,
        next_line_num: 0,
        message: "RFC-4180 fallback syntax detected".to_string(),
    }
}

fn is_cancelled_err(err: &CopyBatchError) -> bool {
    err.message == CANCELLED_SENTINEL
}

fn internal_batch_err(detail: String) -> CopyBatchError {
    CopyBatchError {
        is_oom: false,
        is_fallback: false,
        is_ts_error: false,
        is_ts_oob: false,
        line_num: 0,
        byte_offset: 0,
        file_col_idx: 0,
        next_line_num: 0,
        message: format!("{INTERNAL_SENTINEL}{detail}"),
    }
}

fn is_internal_err(err: &CopyBatchError) -> bool {
    err.message.starts_with(INTERNAL_SENTINEL)
}

fn is_io_err(err: &CopyBatchError) -> bool {
    err.message.starts_with(IO_SENTINEL)
}

fn csv_err_to_batch_err(err: CsvError) -> CopyBatchError {
    CopyBatchError {
        is_oom: err.is_oom,
        is_fallback: err.is_fallback,
        is_ts_error: false,
        is_ts_oob: false,
        line_num: 0,
        byte_offset: 0,
        file_col_idx: 0,
        next_line_num: 0,
        message: if err.is_oom || err.is_fallback {
            err.message
        } else {
            format!("{INTERNAL_SENTINEL}{}", err.message)
        },
    }
}

fn io_or_csv_batch_err(err: CsvError, byte_offset: u64) -> CopyBatchError {
    CopyBatchError {
        is_oom: err.is_oom,
        is_fallback: err.is_fallback,
        is_ts_error: false,
        is_ts_oob: false,
        line_num: 0,
        byte_offset: byte_offset as usize,
        file_col_idx: 0,
        next_line_num: 0,
        message: if err.is_oom || err.is_fallback {
            err.message
        } else {
            format!("{IO_SENTINEL}{}", err.message)
        },
    }
}

fn parquet_err_to_csv_err(err: ParquetError) -> CsvError {
    if matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)) {
        CsvError {
            is_oom: true,
            is_fallback: false,
            message: err.to_string(),
        }
    } else {
        CsvError::parse(err.to_string())
    }
}

fn parquet_err_to_batch_err(err: ParquetError) -> CopyBatchError {
    let is_oom = matches!(err.reason(), ParquetErrorReason::OutOfMemory(_));
    CopyBatchError {
        is_oom,
        is_fallback: false,
        is_ts_error: false,
        is_ts_oob: false,
        line_num: 0,
        byte_offset: 0,
        file_col_idx: 0,
        next_line_num: 0,
        message: if is_oom {
            err.to_string()
        } else {
            format!("{INTERNAL_SENTINEL}{err}")
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet_write::direct_sink::{
        ColBufDesc, SpilledNativePartitionMerger, SpilledParquetPartitionMerger,
        META_FD_CREATE_BESIDE_DATA, PARTITION_BY_DAY,
    };

    fn decode_unified_symbols_first_col(wire: &[u8]) -> (usize, Vec<String>) {
        let sym_cols = u32::from_le_bytes(wire[0..4].try_into().unwrap()) as usize;
        assert_eq!(sym_cols, 1);
        let col_idx = u32::from_le_bytes(wire[4..8].try_into().unwrap()) as usize;
        let count = u32::from_le_bytes(wire[12..16].try_into().unwrap()) as usize;
        let mut pos = 16usize;
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let len = u32::from_le_bytes(wire[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            out.push(
                std::str::from_utf8(&wire[pos..pos + len])
                    .unwrap()
                    .to_string(),
            );
            pos += len;
        }
        (col_idx, out)
    }

    fn build_symbol_table_buffers(vals: &[&str]) -> (Vec<u8>, Vec<u64>) {
        let mut data = Vec::new();
        let mut offsets = Vec::with_capacity(vals.len());
        for s in vals {
            offsets.push(data.len() as u64);
            let utf16: Vec<u16> = s.encode_utf16().collect();
            data.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
            for ch in utf16 {
                data.extend_from_slice(&ch.to_le_bytes());
            }
        }
        (data, offsets)
    }

    #[test]
    fn test_zero_rayon_copy_plan_parallel_inram_and_spilled_multi_chunk() {
        let alloc_state = TestAllocatorState::new();
        let allocator = alloc_state.allocator();
        let tmp = tempfile::tempdir().unwrap();

        // Build >68k rows (~4.5 MiB) across 1 day with OOO timestamps, multiline-quoted VARCHAR,
        // inlined+spilled VARCHAR, STRING, and SYMBOL with NULLs so both multi-slice parsing and
        // multi-chunk (>65_536 rows) SpilledNativePartitionMerger are exercised!
        const TOTAL_ROWS: usize = 68_000;
        let mut csv = String::with_capacity(TOTAL_ROWS * 72);
        let syms = ["alpha", "beta", "gamma", ""];
        for i in 0..TOTAL_ROWS {
            // Interleave OOO timestamps within 2024-01-01 (day 19723).
            let sec = ((i ^ 0xFF) % 86_000) as u64;
            let hh = sec / 3600;
            let mm = (sec % 3600) / 60;
            let ss = sec % 60;
            let us = (i % 1_000_000) as u64;
            let sym = syms[i % syms.len()];
            let vc = if i % 1000 == 0 {
                format!("\"multi\nline_vc_{i:06}\"")
            } else if i % 2 == 0 {
                format!("short_{}", i % 9)
            } else {
                format!("spilled_varchar_payload_{i:06}")
            };
            let st = format!("str_val_{i:06}");
            csv.push_str(&format!(
                "2024-01-01T{hh:02}:{mm:02}:{ss:02}.{us:06}Z,{sym},{vc},{st}\n"
            ));
        }
        let csv_path = tmp.path().join("input.csv");
        std::fs::write(&csv_path, csv.as_bytes()).unwrap();
        let file_len = csv.len() as u64;

        let specs = vec![
            CopyColSpec {
                name: "ts".into(),
                col_id: 0,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
                file_col_idx: Some(0),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
            },
            CopyColSpec {
                name: "sym".into(),
                col_id: 1,
                col_type: ColumnType::new(ColumnTypeTag::Symbol, 0),
                file_col_idx: Some(1),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
            CopyColSpec {
                name: "vc".into(),
                col_id: 2,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
                file_col_idx: Some(2),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
            CopyColSpec {
                name: "st".into(),
                col_id: 3,
                col_type: ColumnType::new(ColumnTypeTag::String, 0),
                file_col_idx: Some(3),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
        ];

        // Global symbol dictionary deliberately assigns reversed IDs (gamma=0, beta=1, alpha=2).
        let global_syms = ["gamma", "beta", "alpha"];
        let (sym_data, sym_offsets) = build_symbol_table_buffers(&global_syms);

        let opts = DirectEncodeOptions {
            compression_codec: 7,
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(32_768),
            row_group_max_bytes: None,
            data_page_size: None,
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 1,
        };

        // --- 1) In-RAM parallel CopyIngestPlan -> PartitionMergePlan -> EncodeSession ---
        {
            let source = CsvInputSource::open_file(&csv_path, file_len).unwrap();
            let plan = CopyIngestPlan::create(
                allocator.clone(),
                "copy_inram".into(),
                specs.clone(),
                0,
                PARTITION_BY_DAY,
                false,
                source,
                0,
                1,
                b',',
                4,
                false,
                4,
                None,
                0,
                0,
            );
            let slices = plan.slice_count();
            assert!(slices >= 2, "expected multi-slice split, got {slices}");
            assert!(plan.parse_slice(slices, None).is_err());
            std::thread::scope(|s| {
                for w in 0..slices {
                    let plan_ref = &plan;
                    s.spawn(move || plan_ref.parse_slice(w, None).unwrap());
                }
            });
            let mut session = plan.reconcile(None).unwrap();
            assert_eq!(session.stats().rows_valid as usize, TOTAL_ROWS);
            assert_eq!(session.partition_summaries().len(), 1);
            assert!(!session.has_spilled());

            let (sym_col_idx, unified_vals) =
                decode_unified_symbols_first_col(session.unified_symbols_wire());
            assert_eq!(sym_col_idx, 1);
            let u2g: Vec<i32> = unified_vals
                .iter()
                .map(|v| global_syms.iter().position(|g| g == v).unwrap() as i32)
                .collect();
            let unified_to_global = [None, Some(u2g.as_slice()), None, None];

            let merge_plan = session.create_merge_plan(&unified_to_global).unwrap();
            assert_eq!(merge_plan.partition_count(), 1);
            merge_plan.merge_partition(0, false, None).unwrap();
            if merge_plan.prepare_sort(0, None).unwrap() {
                std::thread::scope(|s| {
                    for c in 1..4 {
                        let mp = &merge_plan;
                        s.spawn(move || mp.permute_column(0, c, None).unwrap());
                    }
                });
                merge_plan.finish_sort(0).unwrap();
            }

            let mut descs = [ColBufDesc::default(); 4];
            merge_plan.fill_col_descs(0, &mut descs).unwrap();
            for d in &descs {
                assert_eq!(d.col_top, 0);
            }
            // Verify timestamps are monotonically non-decreasing and symbols are globally remapped.
            let ts_slice =
                unsafe { slice::from_raw_parts(descs[0].data_addr as *const i64, TOTAL_ROWS) };
            for pair in ts_slice.windows(2) {
                assert!(pair[0] <= pair[1]);
            }
            let sym_slice =
                unsafe { slice::from_raw_parts(descs[1].data_addr as *const i32, TOTAL_ROWS) };
            assert!(sym_slice
                .iter()
                .all(|&k| k == nulls::INT || (0..3).contains(&k)));
            assert_eq!(
                sym_slice.iter().filter(|&&k| k == nulls::INT).count(),
                TOTAL_ROWS / 4
            );

            let sym_desc = [SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: sym_data.as_ptr() as u64,
                values_size: sym_data.len() as u64,
                offsets_ptr: sym_offsets.as_ptr() as u64,
                symbol_count: global_syms.len() as u64,
                remap_ptr: 0,
                remap_len: 0,
            }];
            let pq_path = tmp.path().join("inram.parquet");
            let mut enc = merge_plan
                .open_encode_session(
                    0,
                    pq_path.to_str().unwrap(),
                    META_FD_CREATE_BESIDE_DATA,
                    &sym_desc,
                    opts,
                    2,
                )
                .unwrap();
            let rg_count = enc.rg_count();
            let win = enc.window_rgs();
            let mut rg_start = 0;
            while rg_start < rg_count {
                let batch = (rg_count - rg_start).min(win);
                std::thread::scope(|s| {
                    for off in 0..batch {
                        for c in 0..4 {
                            let enc_ref = &*enc;
                            s.spawn(move || {
                                enc_ref
                                    .encode_column_chunk(rg_start + off, c, off * 4 + c, None)
                                    .unwrap();
                            });
                        }
                    }
                });
                enc.write_encoded_window(batch, None).unwrap();
                rg_start += batch;
            }
            let res = enc.finish(None).unwrap();
            assert_eq!(res.row_count as usize, TOTAL_ROWS);
            assert!(res.parquet_file_size > 0);
            merge_plan.release_partition(0);
        }

        // --- 2) Spilled parallel CopyIngestPlan -> SpillRunSet -> Parquet + Native Multi-Chunk ---
        {
            let build_spilled_run_set = |tag: &str| -> SpillRunSet {
                let spill_dir = tmp.path().join(format!("spill_{tag}"));
                std::fs::create_dir_all(&spill_dir).unwrap();
                let source = CsvInputSource::open_file(&csv_path, file_len).unwrap();
                let plan = CopyIngestPlan::create(
                    allocator.clone(),
                    "copy_spilled".into(),
                    specs.clone(),
                    0,
                    PARTITION_BY_DAY,
                    false,
                    source,
                    0,
                    1,
                    b',',
                    4,
                    false,
                    4,
                    Some(spill_dir),
                    512 * 1024, // Tiny budget forces spilling across workers!
                    0,
                );
                let slices = plan.slice_count();
                std::thread::scope(|s| {
                    for w in 0..slices {
                        let plan_ref = &plan;
                        s.spawn(move || plan_ref.parse_slice(w, None).unwrap());
                    }
                });
                let mut session = plan.reconcile(None).unwrap();
                assert!(session.has_spilled());
                assert_eq!(session.stats().rows_valid as usize, TOTAL_ROWS);

                let (_, unified_vals) =
                    decode_unified_symbols_first_col(session.unified_symbols_wire());
                let u2g: Vec<i32> = unified_vals
                    .iter()
                    .map(|v| global_syms.iter().position(|g| g == v).unwrap() as i32)
                    .collect();
                let unified_to_global = [None, Some(u2g.as_slice()), None, None];

                // Parallel tail flush across workers.
                let wc = session.worker_count();
                std::thread::scope(|s| {
                    for w in 0..wc {
                        let sess_ref = &session;
                        s.spawn(move || sess_ref.flush_worker_to_spill(w, None).unwrap());
                    }
                });

                session
                    .create_spill_run_set(&unified_to_global, None)
                    .unwrap()
            };

            let run_set = build_spilled_run_set("pq");
            assert_eq!(run_set.partition_count(), 1);
            assert!(run_set.partition_raw_bytes()[0] > 0);
            let part_ts = run_set.partition_summaries()[0].0;

            // 2a) SpilledParquetPartitionMerger with ColBufDesc validation
            let sym_desc = [SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: sym_data.as_ptr() as u64,
                values_size: sym_data.len() as u64,
                offsets_ptr: sym_offsets.as_ptr() as u64,
                symbol_count: global_syms.len() as u64,
                remap_ptr: 0,
                remap_len: 0,
            }];
            let sp_pq_path = tmp.path().join("spilled.parquet");
            let mut pq_merger = SpilledParquetPartitionMerger::open(
                &run_set,
                part_ts,
                sp_pq_path.to_str().unwrap(),
                META_FD_CREATE_BESIDE_DATA,
                &sym_desc,
                opts,
                None,
            )
            .unwrap();
            // Opening the same partition a second time on the same SpillRunSet must fail.
            let dup_dir = tmp.path().join("native_dup");
            std::fs::create_dir_all(&dup_dir).unwrap();
            assert!(SpilledNativePartitionMerger::open(&run_set, part_ts, dup_dir, None).is_err());

            let mut pq_seen = 0usize;
            let mut pq_chunks = 0usize;
            while {
                let n = pq_merger.next_chunk(None).unwrap();
                if n > 0 {
                    std::thread::scope(|s| {
                        for c in 0..4 {
                            let m = &*pq_merger;
                            s.spawn(move || m.materialize_column(c, None).unwrap());
                        }
                    });
                    let rgs = pq_merger.prepare_chunk_encode().unwrap();
                    let mut descs = [ColBufDesc::default(); 4];
                    pq_merger.fill_col_descs(&mut descs);
                    assert_eq!(descs[0].col_top, pq_seen as i64);
                    assert_eq!(descs[1].col_top, pq_seen as i64);
                    let sym_s =
                        unsafe { slice::from_raw_parts(descs[1].data_addr as *const i32, n) };
                    assert!(sym_s
                        .iter()
                        .all(|&k| k == nulls::INT || (0..3).contains(&k)));
                    std::thread::scope(|s| {
                        for rg in 0..rgs {
                            for c in 0..4 {
                                let m = &*pq_merger;
                                s.spawn(move || {
                                    m.encode_column(rg, c, rg * 4 + c, None).unwrap();
                                });
                            }
                        }
                    });
                    pq_merger.write_chunk(None).unwrap();
                    pq_seen += n;
                    pq_chunks += 1;
                    true
                } else {
                    false
                }
            } {}
            assert_eq!(pq_seen, TOTAL_ROWS);
            assert!(pq_chunks >= 2);
            let pq_res = pq_merger.finish(None).unwrap();
            assert_eq!(pq_res.row_count as usize, TOTAL_ROWS);
            drop(run_set);

            // 2b) SpilledNativePartitionMerger: >65_536 rows -> 2 chunks; verify 0-based RAM
            // ColBufDesc on chunk 1 AND cumulative-shifted `.i` on disk!
            let nat_run_set = build_spilled_run_set("nat");
            let native_dir = tmp.path().join("native_out");
            std::fs::create_dir_all(&native_dir).unwrap();
            let mut nat_merger =
                SpilledNativePartitionMerger::open(&nat_run_set, part_ts, native_dir.clone(), None)
                    .unwrap();
            let mut nat_seen = 0usize;
            let mut nat_chunks = 0usize;
            let mut nat_null_syms = 0usize;
            loop {
                let n = nat_merger.next_chunk(None).unwrap();
                if n == 0 {
                    break;
                }
                std::thread::scope(|s| {
                    for c in 0..4 {
                        let m = &*nat_merger;
                        s.spawn(move || m.materialize_and_write_column(c, None).unwrap());
                    }
                });
                let mut descs = [ColBufDesc::default(); 4];
                nat_merger.fill_col_descs(&mut descs);
                assert_eq!(descs[0].col_top, nat_seen as i64);
                assert_eq!(descs[1].col_top, nat_seen as i64);
                assert_eq!(descs[2].col_top, nat_seen as i64);
                assert_eq!(descs[3].col_top, nat_seen as i64);
                // STRING in-RAM aux MUST stay 0-based even on chunk 1+!
                let str_aux =
                    unsafe { slice::from_raw_parts(descs[3].aux_addr as *const i64, n + 1) };
                assert_eq!(str_aux[0], 0);
                assert_eq!(str_aux[n], descs[3].data_size);
                let sym_s = unsafe { slice::from_raw_parts(descs[1].data_addr as *const i32, n) };
                for &k in sym_s {
                    assert!(k == nulls::INT || (0..3).contains(&k));
                    if k == nulls::INT {
                        nat_null_syms += 1;
                    }
                }
                nat_merger.commit_chunk().unwrap();
                nat_seen += n;
                nat_chunks += 1;
            }
            assert_eq!(nat_seen, TOTAL_ROWS);
            assert!(nat_chunks >= 2, "expected multi-chunk native spill");
            assert_eq!(nat_null_syms, TOTAL_ROWS / 4);
            assert_eq!(nat_merger.finish().unwrap(), TOTAL_ROWS);

            // Verify on-disk native `.i` has monotonic cumulative offsets ending at `.d` size!
            let st_d_len = std::fs::metadata(native_dir.join("st.d")).unwrap().len();
            let st_i_bytes = std::fs::read(native_dir.join("st.i")).unwrap();
            assert_eq!(st_i_bytes.len(), (TOTAL_ROWS + 1) * 8);
            let first_off = i64::from_le_bytes(st_i_bytes[0..8].try_into().unwrap());
            let last_off = i64::from_le_bytes(
                st_i_bytes[TOTAL_ROWS * 8..(TOTAL_ROWS + 1) * 8]
                    .try_into()
                    .unwrap(),
            );
            assert_eq!(first_off, 0);
            assert_eq!(last_off as u64, st_d_len);

            let ts_d_len = std::fs::metadata(native_dir.join("ts.d")).unwrap().len();
            assert_eq!(ts_d_len as usize, TOTAL_ROWS * 8);
            let sym_d_len = std::fs::metadata(native_dir.join("sym.d")).unwrap().len();
            assert_eq!(sym_d_len as usize, TOTAL_ROWS * 4);
        }

        assert_eq!(alloc_state.rss_mem_used(), 0);
    }
}
