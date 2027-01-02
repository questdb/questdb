/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! Materialized timestamp-ordered side of a parallel SPLICE JOIN.
//!
//! When one or both sides of a SPLICE JOIN come from a non-table pipeline (subquery, CTE,
//! `UNION ALL`, `SAMPLE BY`, or an earlier join step), the input already arrives in ascending
//! timestamp order within each morsel ordinal. [`SpliceStore`] collects those batches across
//! drivers into chunked [`KeptRows`] without sorting rows: [`SpliceStore::finalize`] orders only
//! chunk headers by `(morsel_ordinal, batch_seq)` ($O(C \log C)$) and computes a row-offset prefix
//! sum. [`StoreSlices`] then slices any time range `(from_exclusive, to_inclusive]` in $O(\log C)$
//! so parallel range drivers sweep the materialized side just like a table.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::rounds::lock;
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::Tier;
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::kept::KeptRows;
use crate::kernel::BATCH_ROWS;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

/// Monotonic unique identifier for each [`SpliceStore`] instance to validate driver ownership.
static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);

/// Maximum rows appended into one [`StoreChunk`] before opening a new chunk.
const MAX_CHUNK_ROWS: usize = if cfg!(test) { 256 } else { 65_536 };

/// One contiguous, timestamp-ordered run of rows collected by a build driver.
struct StoreChunk {
    morsel_ordinal: u64,
    batch_seq: u32,
    /// Count of leading rows whose timestamp cell failed; patched in [`SpliceStore::finalize`].
    leading_failed_times: usize,
    /// True when this chunk ends on a row whose timestamp cell failed.
    has_failed_time: bool,
    /// True when a valid row within this chunk broke ascending timestamp order before any failed
    /// timestamp cell; validated in `(morsel_ordinal, batch_seq)` order during finalize.
    has_order_error: bool,
    min_ts: i64,
    max_ts: i64,
    rows: KeptRows,
}

// SAFETY: A build driver owns its chunks exclusively until `SpliceStore::finish` transfers them
// under `pending`'s mutex. After `SpliceStore::finalize`, chunks are immutable and readers only
// read row bytes, timestamps, layouts, and failed-cell metadata.
unsafe impl Send for StoreChunk {}
unsafe impl Sync for StoreChunk {}

/// Materialized non-table side of a parallel SPLICE JOIN, shared across build and sweep drivers.
pub struct SpliceStore {
    /// Unique identifier checked by [`SpliceStoreDriver::push`] and [`SpliceStore::finish`].
    id: u64,
    /// Column count of upstream batches; all indices in `stored_columns` are `< column_count`.
    column_count: usize,
    /// Deduplicated `(orig_column_index, SqlType)` stored in every [`StoreChunk`].
    stored_columns: AcVec<(u32, SqlType)>,
    /// `[0, 1, ..., stored_columns.len() - 1]` for [`RowBatch::gather`].
    fields: AcVec<u32>,
    /// Timestamp `(column_index, SqlType)` in upstream batches.
    time: (u32, SqlType),
    /// Chunks handed in by build drivers before [`SpliceStore::finalize`].
    pending: Mutex<AcVec<StoreChunk>>,
    /// Finalized non-empty chunks sorted by `(morsel_ordinal, batch_seq)`.
    chunks: AcVec<StoreChunk>,
    /// Prefix sum of finalized chunk row counts (`len == chunks.len() + 1`).
    row_offsets: AcVec<u64>,
    total_rows: u64,
    /// Widest dictionary pointer per stored field (`0` for non-SYMBOL fields).
    dictionaries: AcVec<u64>,
    /// True when the upstream build stopped with a row error right after the last finalized row.
    has_end_failure: bool,
    is_finalized: bool,
}

// SAFETY: `pending` synchronizes driver hand-in; once finalized, all state read by sweep drivers
// is immutable until the store is renewed or dropped.
unsafe impl Send for SpliceStore {}
unsafe impl Sync for SpliceStore {}

impl Renew for SpliceStore {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            id: _,
            column_count: _,
            stored_columns: _,
            fields: _,
            time: _,
            pending,
            chunks,
            row_offsets,
            total_rows,
            dictionaries,
            has_end_failure,
            is_finalized,
        } = self;
        *total_rows = 0;
        *has_end_failure = false;
        *is_finalized = false;
        pending.clear_poison();
        pending
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .renew(excess);
        renew_all(&mut [chunks, row_offsets, dictionaries], excess);
    }
}

impl SpliceStore {
    /// Creates an empty store retaining the deduplicated union of `columns` and `time`.
    pub fn new(
        columns: &[(u32, SqlType)],
        time: (u32, SqlType),
        column_count: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if time.1.tag() != tag::TIMESTAMP {
            return Err(KernelError::invalid(format!(
                "a splice store time column cannot be {}",
                time.1
            )));
        }
        if time.0 as usize >= column_count {
            return Err(KernelError::invalid(
                "splice store time column out of bounds",
            ));
        }
        let mut stored_columns = AcVec::with_capacity_in(columns.len() + 1, allocator.clone())?;
        for &(col, ty) in columns.iter().chain(std::iter::once(&time)) {
            if col as usize >= column_count {
                return Err(KernelError::invalid("splice store column out of bounds"));
            }
            if let Some(&(_, existing_ty)) = stored_columns.iter().find(|&&(c, _)| c == col) {
                if existing_ty != ty {
                    return Err(KernelError::invalid(
                        "conflicting types for splice store column",
                    ));
                }
                continue;
            }
            stored_columns.push((col, ty))?;
        }
        let mut fields = AcVec::with_capacity_in(stored_columns.len(), allocator.clone())?;
        fields.extend(0..stored_columns.len() as u32)?;
        Ok(Self {
            id: NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed),
            column_count,
            stored_columns,
            fields,
            time,
            pending: Mutex::new(AcVec::new_in(allocator.clone())),
            chunks: AcVec::new_in(allocator.clone()),
            row_offsets: AcVec::new_in(allocator.clone()),
            total_rows: 0,
            dictionaries: AcVec::new_in(allocator.clone()),
            has_end_failure: false,
            is_finalized: false,
        })
    }

    pub fn column_count(&self) -> usize {
        self.column_count
    }

    pub fn stored_columns(&self) -> &[(u32, SqlType)] {
        &self.stored_columns
    }

    pub fn time(&self) -> (u32, SqlType) {
        self.time
    }

    pub fn is_finalized(&self) -> bool {
        self.is_finalized
    }

    pub fn total_rows(&self) -> u64 {
        self.total_rows
    }

    pub fn is_empty(&self) -> bool {
        self.total_rows == 0
    }

    pub(crate) fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    pub(crate) fn chunk_rows(&self, idx: usize) -> &KeptRows {
        &self.chunks[idx].rows
    }

    pub(crate) fn dictionaries(&self) -> &[u64] {
        &self.dictionaries
    }

    pub(crate) fn field_of(&self, orig_col: u32) -> Option<usize> {
        self.stored_columns
            .iter()
            .position(|&(col, _)| col == orig_col)
    }

    pub(crate) fn time_field(&self) -> u32 {
        self.field_of(self.time.0).unwrap_or(0) as u32
    }

    pub(crate) fn has_time_error_through(&self, ts: i64) -> bool {
        self.chunks
            .last()
            .is_some_and(|c| c.has_failed_time && c.max_ts <= ts)
    }

    pub(crate) fn upper_bound_pub(&self, target: i64) -> (usize, usize) {
        self.upper_bound(target)
    }

    /// Moves a build driver's locally accumulated chunks into the store under a brief lock.
    pub fn finish(&self, driver: &mut SpliceStoreDriver) -> KernelResult<()> {
        if driver.store_id != self.id {
            return Err(KernelError::invalid(
                "splice store driver belongs to another store",
            ));
        }
        if self.is_finalized {
            return Err(KernelError::invalid("splice store is already finalized"));
        }
        if driver.chunks.is_empty() {
            return Ok(());
        }
        let mut pending = lock(&self.pending)?;
        pending.reserve(driver.chunks.len())?;
        while let Some(chunk) = crate::kernel::lists::pop(&mut driver.chunks) {
            if !chunk.rows.is_empty() || chunk.has_order_error {
                pending.push(chunk)?;
            }
        }
        Ok(())
    }

    /// Orders all collected chunk headers by `(morsel_ordinal, batch_seq)`, validates cross-chunk
    /// timestamp monotonicity, computes row-offset prefix sums, and records the widest `SYMBOL`
    /// dictionary per stored column.
    ///
    /// `dictionaries` may be empty (pure Rust tests fall back to chunk-recorded dictionaries) or
    /// hold one dictionary pointer per upstream column (`0` for non-SYMBOL columns).
    pub fn finalize(&mut self, dictionaries: &[u64]) -> KernelResult<()> {
        self.finalize_with_failure(dictionaries, None)
    }

    /// Finalizes the store, optionally truncating chunks after `failed_morsel` and recording that
    /// the upstream build stopped with a row error immediately after the last retained row.
    pub fn finalize_with_failure(
        &mut self,
        dictionaries: &[u64],
        failed_morsel: Option<u64>,
    ) -> KernelResult<()> {
        if self.is_finalized {
            return Err(KernelError::invalid("splice store is already finalized"));
        }
        self.chunks.clear();
        {
            let mut pending = lock(&self.pending)?;
            self.chunks.reserve(pending.len())?;
            while let Some(chunk) = crate::kernel::lists::pop(&mut pending) {
                if !chunk.rows.is_empty() || chunk.has_order_error {
                    self.chunks.push(chunk)?;
                }
            }
        }
        self.chunks
            .sort_unstable_by_key(|chunk| (chunk.morsel_ordinal, chunk.batch_seq));

        if let Some(max_ord) = failed_morsel {
            let cut = self
                .chunks
                .partition_point(|chunk| chunk.morsel_ordinal <= max_ord);
            self.chunks.truncate(cut);
        }
        self.has_end_failure = failed_morsel.is_some();

        let mut running_ts: Option<i64> = None;
        let mut keep_chunks = self.chunks.len();
        for (idx, chunk) in self.chunks.iter_mut().enumerate() {
            if chunk.leading_failed_times > 0 {
                let patch = running_ts.unwrap_or(NULL_TIME);
                let leading = chunk.leading_failed_times.min(chunk.rows.len());
                chunk.rows.times_mut()[..leading].fill(patch);
            }
            let times = chunk.rows.times();
            if chunk.leading_failed_times < times.len() {
                if let Some(prev) = running_ts {
                    if times[chunk.leading_failed_times] < prev {
                        return Err(KernelError::query(
                            "SPLICE JOIN input is not in ascending timestamp order",
                        ));
                    }
                }
            }
            if chunk.has_order_error {
                return Err(KernelError::query(
                    "SPLICE JOIN input is not in ascending timestamp order",
                ));
            }
            if !times.is_empty() {
                chunk.min_ts = times[0];
                chunk.max_ts = times[times.len() - 1];
                running_ts = Some(chunk.max_ts);
            }
            if chunk.has_failed_time {
                // Any row after the earliest failed timestamp cell is unreachable in SPLICE and
                // must not raise a spurious monotonicity error or end-failure.
                keep_chunks = idx + 1;
                self.has_end_failure = false;
                break;
            }
        }
        self.chunks.truncate(keep_chunks);

        self.row_offsets.clear();
        self.row_offsets.reserve(self.chunks.len() + 1)?;
        let mut offset = 0u64;
        self.row_offsets.push(0)?;
        for chunk in self.chunks.iter() {
            offset = offset
                .checked_add(chunk.rows.len() as u64)
                .ok_or_else(|| KernelError::query("splice store row count overflow"))?;
            self.row_offsets.push(offset)?;
        }
        self.total_rows = offset;

        self.dictionaries.clear();
        self.dictionaries.resize(self.stored_columns.len(), 0)?;
        for (field, &(orig_col, ty)) in self.stored_columns.iter().enumerate() {
            if ty != SqlType::SYMBOL {
                continue;
            }
            let provided = dictionaries.get(orig_col as usize).copied().unwrap_or(0);
            let symbol = if provided != 0 {
                provided
            } else {
                self.chunks
                    .iter()
                    .find_map(|chunk| {
                        let s = chunk.rows.symbols().get(field).copied().unwrap_or(0);
                        (s != 0).then_some(s)
                    })
                    .unwrap_or(0)
            };
            self.dictionaries[field] = symbol;
        }
        self.is_finalized = true;
        Ok(())
    }

    /// Returns the timestamp at `global_row` in `O(log C)` via binary search over chunk offsets.
    pub fn time_at_row(&self, global_row: u64) -> KernelResult<i64> {
        if !self.is_finalized {
            return Err(KernelError::invalid("splice store is not finalized"));
        }
        if global_row >= self.total_rows {
            return Err(KernelError::invalid("splice store row out of bounds"));
        }
        let chunk_idx = self.row_offsets.partition_point(|&off| off <= global_row) - 1;
        let local_row = (global_row - self.row_offsets[chunk_idx]) as usize;
        Ok(self.chunks[chunk_idx].rows.times()[local_row])
    }

    /// Returns `(chunk_idx, local_row)` of the first row with `ts > target`, or
    /// `(self.chunks.len(), 0)` when all rows have `ts <= target`.
    fn upper_bound(&self, target: i64) -> (usize, usize) {
        let chunk_idx = self.chunks.partition_point(|chunk| chunk.max_ts <= target);
        if chunk_idx == self.chunks.len() {
            return (chunk_idx, 0);
        }
        let local_row = self.chunks[chunk_idx]
            .rows
            .times()
            .partition_point(|&ts| ts <= target);
        (chunk_idx, local_row)
    }
}

/// Per-driver collector that appends timestamp-ordered batches into local [`StoreChunk`]s.
pub struct SpliceStoreDriver {
    store_id: u64,
    chunks: AcVec<StoreChunk>,
    time_reader: ColumnReader,
    scratch_times: AcVec<i64>,
    batch_seq: u32,
    tier: Tier,
    allocator: QdbAllocator,
}

// SAFETY: A driver belongs to one thread during collection and is only renewed or dropped when
// idle.
unsafe impl Send for SpliceStoreDriver {}

impl Renew for SpliceStoreDriver {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            store_id: _,
            chunks,
            time_reader,
            scratch_times,
            batch_seq,
            tier: _,
            allocator: _,
        } = self;
        *batch_seq = 0;
        renew_all(&mut [chunks, time_reader, scratch_times], excess);
    }
}

impl SpliceStoreDriver {
    pub fn new(store: &SpliceStore, allocator: &QdbAllocator) -> KernelResult<Self> {
        let time_reader = ColumnReader::new(store.time.1, allocator)?;
        Ok(Self {
            store_id: store.id,
            chunks: AcVec::new_in(allocator.clone()),
            time_reader,
            scratch_times: AcVec::new_in(allocator.clone()),
            batch_seq: 0,
            tier: Tier::detect(),
            allocator: allocator.clone(),
        })
    }

    /// Appends `rows` rows of `columns` tagged with `morsel_ordinal` into local chunks.
    ///
    /// Copies all variable-width texts into chunk-owned arenas (`lasting = &[]`) so upstream
    /// batches and page buffers can be freed or reused immediately after the build phase.
    ///
    /// # Safety
    /// `columns` describes readable memory for `rows` rows.
    pub unsafe fn push(
        &mut self,
        store: &SpliceStore,
        morsel_ordinal: u64,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        if self.store_id != store.id {
            return Err(KernelError::invalid(
                "splice store driver belongs to another store",
            ));
        }
        if store.is_finalized {
            return Err(KernelError::invalid("splice store is already finalized"));
        }
        if rows == 0 {
            return Ok(());
        }
        if columns.len() < store.column_count {
            return Err(KernelError::invalid(
                "batch has fewer columns than the splice store expects",
            ));
        }
        let time_desc = columns
            .get(store.time.0 as usize)
            .ok_or_else(|| KernelError::invalid("batch without its timestamp column"))?;
        // SAFETY: forwarded to the caller.
        unsafe {
            self.time_reader
                .read(time_desc, store.time.0, rows, self.tier)?;
        }
        let raw_times: &[i64] = self.time_reader.vector().values()?;
        let time_errors = self.time_reader.errors();

        let same_morsel = self
            .chunks
            .last()
            .is_some_and(|chunk| chunk.morsel_ordinal == morsel_ordinal);
        if same_morsel
            && self
                .chunks
                .last()
                .is_some_and(|chunk| chunk.has_failed_time || chunk.has_order_error)
        {
            // Later rows of the same morsel after a failed timestamp or order violation cannot be
            // reached during finalize/sweep.
            return Ok(());
        }

        let append_existing = same_morsel
            && self.chunks.last().is_some_and(|chunk| {
                !chunk.rows.is_empty() && chunk.rows.len().saturating_add(rows) <= MAX_CHUNK_ROWS
            });

        let has_valid_in_chunk = append_existing
            && self
                .chunks
                .last()
                .is_some_and(|c| c.rows.len() > c.leading_failed_times);
        let mut prev_ts = if has_valid_in_chunk {
            self.chunks.last().map(|c| c.max_ts)
        } else {
            None
        };

        self.scratch_times.clear();
        self.scratch_times.reserve(rows)?;
        let first_err_row = time_errors.iter().map(|e| e.row as usize).min();
        let mut new_leading_failed = 0usize;
        let mut hit_failed_time = false;
        let mut hit_order_error = false;
        for (r, &ts) in raw_times.iter().take(rows).enumerate() {
            if first_err_row == Some(r) {
                if let Some(prev) = prev_ts {
                    self.scratch_times.push(prev)?;
                } else {
                    self.scratch_times.push(NULL_TIME)?;
                    new_leading_failed += 1;
                }
                hit_failed_time = true;
                break;
            }
            if let Some(prev) = prev_ts {
                if ts < prev {
                    hit_order_error = true;
                    break;
                }
            }
            prev_ts = Some(ts);
            self.scratch_times.push(ts)?;
        }

        if append_existing {
            let chunk = self
                .chunks
                .last_mut()
                .ok_or_else(|| KernelError::invalid("missing active splice store chunk"))?;
            if !self.scratch_times.is_empty() {
                // SAFETY: forwarded to the caller; empty `lasting` forces text copies into the chunk.
                unsafe {
                    chunk
                        .rows
                        .push(columns, self.scratch_times.iter().copied(), &[])?;
                }
                if !has_valid_in_chunk {
                    chunk.leading_failed_times += new_leading_failed;
                }
                let times = chunk.rows.times();
                chunk.min_ts = times[0];
                chunk.max_ts = times[times.len() - 1];
            }
            chunk.has_failed_time |= hit_failed_time;
            chunk.has_order_error |= hit_order_error;
        } else {
            let seq = self.batch_seq;
            self.batch_seq = self
                .batch_seq
                .checked_add(1)
                .ok_or_else(|| KernelError::query("splice store driver batch sequence overflow"))?;
            let mut kept = KeptRows::new(&store.stored_columns, &[], &self.allocator)?;
            if !self.scratch_times.is_empty() {
                // SAFETY: forwarded to the caller; empty `lasting` forces text copies into the chunk.
                unsafe {
                    kept.push(columns, self.scratch_times.iter().copied(), &[])?;
                }
            }
            let times = kept.times();
            let (min_ts, max_ts) = if times.is_empty() {
                (NULL_TIME, NULL_TIME)
            } else {
                (times[0], times[times.len() - 1])
            };
            self.chunks.push(StoreChunk {
                morsel_ordinal,
                batch_seq: seq,
                leading_failed_times: new_leading_failed,
                has_failed_time: hit_failed_time,
                has_order_error: hit_order_error,
                min_ts,
                max_ts,
                rows: kept,
            })?;
        }
        Ok(())
    }
}

/// Cursor that emits batches from one time range of a finalized [`SpliceStore`].
pub struct StoreSlices {
    chunk: usize,
    row: usize,
    end_chunk: usize,
    end_row: usize,
    hits_end_failure: bool,
    addresses: AcVec<u64>,
}

impl Renew for StoreSlices {
    fn renew(&mut self, excess: &mut Excess) {
        (self.chunk, self.row, self.end_chunk, self.end_row) = (0, 0, 0, 0);
        self.hits_end_failure = false;
        self.addresses.renew(excess);
    }
}

impl StoreSlices {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            chunk: 0,
            row: 0,
            end_chunk: 0,
            end_row: 0,
            hits_end_failure: false,
            addresses: AcVec::new_in(allocator.clone()),
        }
    }

    /// Consumes whether this range owns the deferred upstream row failure after its last row.
    pub fn take_end_failure(&mut self) -> bool {
        std::mem::replace(&mut self.hits_end_failure, false)
    }

    /// Positions the cursor on rows in `(from_exclusive, to_inclusive]`.
    ///
    /// When `include_nulls` is true (range 0), starts from global row 0 so `NULL_TIME` (`i64::MIN`)
    /// rows belong exclusively to range 0 and never leak into range 1+.
    pub fn begin_range(
        &mut self,
        store: &SpliceStore,
        from_exclusive: i64,
        to_inclusive: i64,
        include_nulls: bool,
    ) -> KernelResult<()> {
        if !store.is_finalized {
            return Err(KernelError::invalid("splice store is not finalized"));
        }
        self.hits_end_failure = store.has_end_failure
            && match store.chunks.last() {
                None => include_nulls,
                Some(last) => {
                    (include_nulls || last.max_ts > from_exclusive) && last.max_ts <= to_inclusive
                }
            };
        if store.chunks.is_empty() || (!include_nulls && from_exclusive >= to_inclusive) {
            (self.chunk, self.row, self.end_chunk, self.end_row) = (0, 0, 0, 0);
            return Ok(());
        }
        let (start_chunk, start_row) = if include_nulls {
            (0, 0)
        } else {
            store.upper_bound(from_exclusive)
        };
        let (end_chunk, end_row) = store.upper_bound(to_inclusive);
        if (start_chunk, start_row) >= (end_chunk, end_row) {
            (self.chunk, self.row, self.end_chunk, self.end_row) = (0, 0, 0, 0);
        } else {
            (self.chunk, self.row, self.end_chunk, self.end_row) =
                (start_chunk, start_row, end_chunk, end_row);
        }
        Ok(())
    }

    /// Gathers the next batch (up to [`BATCH_ROWS`]) into `batch` and returns its row count, or `0`
    /// when the range is exhausted.
    pub fn next(&mut self, store: &SpliceStore, batch: &mut RowBatch) -> KernelResult<usize> {
        if !store.is_finalized {
            return Err(KernelError::invalid("splice store is not finalized"));
        }
        batch.clear();
        loop {
            if (self.chunk, self.row) >= (self.end_chunk, self.end_row) {
                return Ok(0);
            }
            let chunk = &store.chunks[self.chunk];
            let chunk_end = if self.chunk == self.end_chunk {
                self.end_row
            } else {
                chunk.rows.len()
            };
            if self.row >= chunk_end {
                self.chunk += 1;
                self.row = 0;
                continue;
            }
            let take = (chunk_end - self.row).min(BATCH_ROWS);
            self.addresses.clear();
            self.addresses.reserve(take)?;
            for r in self.row..self.row + take {
                self.addresses.push(chunk.rows.row(r as u32))?;
            }
            // SAFETY: `store` is finalized and immutable; its rows, texts, and dictionaries outlive
            // `batch`.
            unsafe {
                batch.gather(
                    chunk.rows.layout(),
                    &store.fields,
                    &self.addresses,
                    &store.dictionaries,
                    chunk.rows.failed(),
                    false,
                )?;
            }
            batch.end(take, None)?;
            self.row += take;
            if self.row == chunk.rows.len() && self.chunk < self.end_chunk {
                self.chunk += 1;
                self.row = 0;
            }
            return Ok(take);
        }
    }
}
