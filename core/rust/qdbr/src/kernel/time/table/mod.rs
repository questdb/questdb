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

//! ASOF and LT JOIN with a table on the right, which stays where it is: the rows of a table
//! lie in time order already, so the join looks up what each left batch needs.
//!
//! - [`frames`]: the table, and the frame that a driver has open.
//! - [`search`]: the search, which HORIZON JOIN uses, too.
//! - [`keys`]: the numbers of the keys, which its searches may share.
//! - [`pairs`]: a filter over both sides, for a WINDOW JOIN that takes the row that prevails.
//! - [`slices`]: the rows that a WINDOW JOIN or SPLICE JOIN reads, those of a time after another.
//! - [`held`]: the rows that a driver needs once their frame is gone.
//! - [`track`]: what a driver knows from the searches before.
//! - [`waiting`]: the left rows that have no match yet.

pub mod frames;
mod held;
pub(crate) mod keys;
pub(crate) mod morsel_slice;
pub(crate) mod pairs;
pub mod search;
pub(crate) mod slices;
mod track;
mod waiting;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::asof::{AsofParts, Bounds};
use crate::kernel::time::lookup::first_error;
use crate::kernel::time::table::frames::Table;
use crate::kernel::time::table::keys::{SearchKeys, READ_ROWS};
use crate::kernel::time::table::morsel_slice::{
    MorselBatchAction, MorselBatchStep, MorselDriver, MorselEndKind, MorselEndStep, MorselOpenStep,
    SliceKeyKind,
};
use crate::kernel::time::table::pairs::{PairColumns, PairFilter};
use crate::kernel::time::table::search::{TableSearch, TableSpec};
use std::sync::Arc;

/// The state of one driver of the join. Any number of them read one table.
pub struct TableAsofDriver {
    spec: Arc<TableSpec, QdbAllocator>,
    bounds: Bounds,
    keys: SearchKeys,
    search: TableSearch,
    /// The filter that a match has to pass, if any, and whether the search came to it.
    pairs: Option<Box<PairFilter, QdbAllocator>>,
    has_pairs: bool,
    /// The columns of the left batch, its rows before the one that failed, and the error of
    /// that one. The search is done with the rows before `part`, but for its last ones.
    columns: AcVec<ColumnDesc>,
    rows: usize,
    failure: Option<CellError>,
    part: usize,
    part_columns: AcVec<ColumnDesc>,
    addresses: AcVec<u64>,
    has_tolerance: bool,
    /// Optional contiguous morsel-slice driver for multi-driver keyed ASOF / LT joins.
    morsel: Option<Box<MorselDriver, QdbAllocator>>,
}

/// [`TableAsofDriver::begin`] forgets the rest.
impl Renew for TableAsofDriver {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            bounds,
            keys,
            search,
            pairs,
            columns,
            part_columns,
            addresses,
            morsel,
            ..
        } = self;
        renew_all(
            &mut [
                bounds,
                keys,
                search,
                pairs,
                columns,
                part_columns,
                addresses,
                morsel,
            ],
            excess,
        );
    }
}

impl TableAsofDriver {
    /// The check of `parts` is that of `spec`. A match has to pass a filter over the columns
    /// `pairs`, if any, which stands for that of `spec`, too.
    pub fn new(
        spec: &Arc<TableSpec, QdbAllocator>,
        parts: &AsofParts,
        pairs: Option<PairColumns>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if pairs.is_some() && parts.tolerance.is_some() {
            return Err(KernelError::invalid("a filter of pairs with a tolerance"));
        }
        let hidden = pairs.as_ref().map_or(&[][..], |columns| columns.right);
        let has_times = pairs.is_some() || parts.tolerance.is_some();
        let search = TableSearch::new(Arc::clone(spec), hidden, has_times, allocator)?;
        let pairs = pairs
            .map(|columns| {
                let filter = PairFilter::new(columns, &search, allocator)?;
                Ok::<_, KernelError>(Box::try_new_in(filter, allocator.clone())?)
            })
            .transpose()?;
        Ok(Self {
            spec: Arc::clone(spec),
            bounds: Bounds::new(parts, spec.time_type(), allocator)?,
            keys: SearchKeys::new_for_table(spec.keys(), allocator)?,
            search,
            pairs,
            has_pairs: false,
            columns: AcVec::new_in(allocator.clone()),
            rows: 0,
            failure: None,
            part: 0,
            part_columns: AcVec::new_in(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
            has_tolerance: parts.tolerance.is_some(),
            morsel: None,
        })
    }

    /// Aborts morsel-slice mode on `table` after an open-time OOM, releasing any local morsel
    /// driver state and returning `true` if sibling waiters must wake.
    pub fn abort_open_morsel(&mut self, table: &Table) -> bool {
        let mut needs_wake = self
            .morsel
            .as_deref_mut()
            .is_some_and(|m| m.leave_morsel(table));
        needs_wake |= table.morsels().abort();
        self.morsel = None;
        needs_wake
    }

    /// Opens morsel `ordinal` in contiguous morsel-slice mode when the join shape qualifies and
    /// slice mode has not been aborted.
    pub fn open_morsel(
        &mut self,
        table: &Table,
        ordinal: usize,
        master_cols: &[(u32, SqlType)],
    ) -> KernelResult<MorselOpenStep> {
        if self.pairs.is_some() || table.morsels().is_aborted() {
            let needs_wake = self
                .morsel
                .as_deref_mut()
                .is_some_and(|m| m.leave_morsel(table));
            if table.morsels().is_aborted() {
                self.morsel = None;
            }
            return Ok(MorselOpenStep::new(false, needs_wake));
        }
        let allocator = self.columns.allocator();
        if self.spec.has_variable_output()
            && allocator.query_limit().is_some()
            && !allocator.has_room(16 << 20)
        {
            let needs_wake = self.abort_open_morsel(table);
            return Ok(MorselOpenStep::new(false, needs_wake));
        }
        let Some(kind) = SliceKeyKind::from_spec(&self.spec, table) else {
            return Ok(MorselOpenStep::new(false, false));
        };
        let has_times = self.has_tolerance;
        let needs_new = self
            .morsel
            .as_deref()
            .is_none_or(|m| !m.matches_config(kind, has_times, master_cols));
        if needs_new {
            let alloc = self.columns.allocator().clone();
            let driver = match MorselDriver::new(kind, has_times, master_cols, &alloc) {
                Ok(d) => d,
                Err(err) if err.is_out_of_memory() => {
                    let _ = crate::allocator::take_last_alloc_error();
                    let needs_wake = self.abort_open_morsel(table);
                    return Ok(MorselOpenStep::new(false, needs_wake));
                }
                Err(err) => return Err(err),
            };
            match Box::try_new_in(driver, alloc) {
                Ok(boxed) => self.morsel = Some(boxed),
                Err(_) => {
                    let _ = crate::allocator::take_last_alloc_error();
                    let needs_wake = self.abort_open_morsel(table);
                    return Ok(MorselOpenStep::new(false, needs_wake));
                }
            }
        } else if let Some(m) = self.morsel.as_deref_mut() {
            m.set_kind(kind);
        }
        let Some(m) = self.morsel.as_deref_mut() else {
            return Ok(MorselOpenStep::new(false, false));
        };
        let prior_wake = m.take_pending_wake();
        let is_active = m.open_morsel(table, ordinal);
        if !is_active {
            self.morsel = None;
        }
        Ok(MorselOpenStep::new(is_active, prior_wake))
    }

    /// Begins a left batch in morsel-slice mode.
    ///
    /// # Safety
    /// As for [`TableAsofDriver::begin`].
    pub unsafe fn begin_morsel_batch(
        &mut self,
        table: &Table,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<MorselBatchAction> {
        let Some(m) = self.morsel.as_deref_mut().filter(|m| m.is_active()) else {
            return Ok(MorselBatchAction::Fallback);
        };
        // SAFETY: forwarded to the caller.
        unsafe { m.begin_batch(table, &mut self.bounds, &mut self.search, columns, rows) }
    }

    /// Steps the current batch (or flush-before-fallback) in morsel-slice mode.
    ///
    /// # Safety
    /// As for [`TableAsofDriver::next`].
    pub unsafe fn step_morsel_batch(
        &mut self,
        table: &Table,
        batch: &mut RowBatch,
    ) -> KernelResult<MorselBatchStep> {
        let Some(m) = self.morsel.as_deref_mut().filter(|m| m.is_active()) else {
            return Err(KernelError::invalid(
                "step_morsel_batch without active morsel",
            ));
        };
        // SAFETY: forwarded to the caller.
        unsafe { m.step_batch(table, &mut self.search, batch) }
    }

    /// Drives `endMorsel` (or `drainBeforeError` when `is_drain` is true) in morsel-slice mode.
    ///
    /// # Safety
    /// As for [`TableAsofDriver::next`].
    pub unsafe fn step_end_morsel(
        &mut self,
        table: &Table,
        batch: &mut RowBatch,
        is_drain: bool,
    ) -> KernelResult<MorselEndStep> {
        let Some(m) = self.morsel.as_deref_mut().filter(|m| m.is_active()) else {
            return Ok(MorselEndStep { kind: MorselEndKind::Done, needs_wake: false });
        };
        // SAFETY: forwarded to the caller.
        unsafe { m.step_end_morsel(table, &mut self.search, batch, is_drain) }
    }

    /// Consumes any pending wake signal recorded during `step_morsel_batch`.
    pub fn take_morsel_wake(&mut self) -> bool {
        self.morsel
            .as_deref_mut()
            .is_some_and(MorselDriver::take_pending_wake)
    }

    /// Leaves the active morsel, aborting the table's coordinator if it had not yet linked.
    /// Returns `true` if waiters must be woken.
    pub fn leave_morsel(&mut self, table: &Table) -> bool {
        self.morsel
            .as_deref_mut()
            .is_some_and(|m| m.leave_morsel(table))
    }

    /// The search, for its frames and its filter.
    pub fn search(&mut self) -> &mut TableSearch {
        &mut self.search
    }

    /// Read-only view of the search, for its wanted frame and row counts.
    pub fn search_ref(&self) -> &TableSearch {
        &self.search
    }

    /// Takes a left batch, at most [`BATCH_ROWS`](crate::kernel::BATCH_ROWS) rows. The rows
    /// may have any order; batches in time order are the fastest.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), until the batch is done and its
    /// output read.
    pub unsafe fn begin(
        &mut self,
        table: &Table,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        if table.morsels().is_aborted() && self.morsel.as_deref().is_some_and(|m| !m.is_active()) {
            self.morsel = None;
        }
        self.columns.clear();
        self.columns.extend_from_slice(columns)?;
        (self.rows, self.failure) = (rows, None);
        self.has_pairs = false;
        self.part = 0;
        // SAFETY: forwarded to the caller.
        unsafe { self.begin_part(table) }
    }

    /// Begins the search for the next rows of the left batch. Those that rise in time come in parts
    /// of [`READ_ROWS`], which takes less memory for what a search has to know of a row, and is as
    /// fast. Of others each part would read the rows of the one before again. A filter over both
    /// sides takes all rows at once.
    ///
    /// # Safety
    /// As for [`TableAsofDriver::begin`].
    unsafe fn begin_part(&mut self, table: &Table) -> KernelResult<()> {
        let allocator = self.columns.allocator();
        let is_mem_tight = allocator.query_limit().is_some_and(|limit| {
            let base = if self.spec.has_variable_output() {
                16 << 20
            } else {
                (limit / 4).min(16 << 20)
            };
            let need = base.max(self.rows.saturating_mul(256));
            !allocator.has_room(need)
        });
        let most = if self.pairs.is_none()
            && self.search.is_rising()
            && (self.search.is_keyed() || self.search.is_filtered())
            && is_mem_tight
        {
            READ_ROWS
        } else {
            self.rows
        };
        let first = self.part;
        let rows = most.min(self.rows - first);
        self.part += rows;
        let Self { spec, bounds, keys, search, .. } = self;
        let columns = if first == 0 {
            &self.columns[..]
        } else {
            columns_from(&self.columns, first, &mut self.part_columns)?
        };
        if keys.forget(search.rows_again()) {
            search.forget();
        }
        let (through, after) = search.bounds();
        // SAFETY: forwarded to the caller, here and below.
        let failure = unsafe { bounds.read(columns, rows, through, after) }?;
        let failed = unsafe { keys.read_left(spec.keys(), table, columns, rows, true) }?;
        let failure = first_error(failure, failed.as_slice());
        let failed = unsafe { search.read_check(columns, rows) }?;
        if let Some(error) = first_error(failure, failed.as_slice()) {
            search.bounds().0.truncate(error.row as usize);
            let row = first as u32 + error.row;
            self.end_at(Some(CellError { row, ..error }));
        }
        self.search.begin(&self.keys, table, 0, 1, first > 0)
    }

    /// Goes on with the left batch, see [`TableSearch::next`]. [`Progress::Evaluate`] is for
    /// [`TableAsofDriver::resolve`], and asks for the filter over both sides when
    /// [`TableAsofDriver::has_pairs`]. [`Progress::HasOutput`] ends the batch: the output has
    /// its columns as they are, and then those of the right side, all of which fail for a pair that
    /// the filter over both sides failed for. It ends before the first row whose time, key or check
    /// failed, or that needs a right row for which the filter of the table did, with the error.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    pub unsafe fn next(&mut self, table: &Table, batch: &mut RowBatch) -> KernelResult<Progress> {
        if !self.has_pairs {
            while self.pairs.is_none() || self.search.is_keyed() {
                let allow_direct = self.pairs.is_none() && self.part >= self.rows;
                // SAFETY: forwarded to the caller, here and below.
                let progress = unsafe {
                    self.search
                        .next_direct(&mut self.keys, table, batch, allow_direct)
                }?;
                if progress != Progress::HasOutput {
                    return Ok(progress);
                }
                let failure = self.search.failure().copied();
                self.end_at(failure);
                if self.part >= self.rows {
                    break;
                }
                unsafe { self.begin_part(table) }?;
            }
            if let Some(pairs) = &mut self.pairs {
                pairs.begin(&self.search, self.rows)?;
                self.has_pairs = true;
            }
        }
        if let Some(pairs) = &mut self.pairs {
            // SAFETY: as above.
            let progress = unsafe {
                let search = (&mut self.search, &mut self.keys);
                pairs.next(search, table, &self.columns, batch)
            }?;
            if progress != Progress::HasOutput {
                return Ok(progress);
            }
        }
        let write = (|| -> KernelResult<()> {
            for column in self.columns.iter() {
                batch.add(*column)?;
            }
            if self.search.is_direct() {
                // SAFETY: the open frame is still readable until `next` returns.
                unsafe { self.search.share_direct(0, self.rows, batch) }?;
            } else {
                let (kept, found) = (self.search.kept(), self.search.found());
                let (rows, count) = (found.iter().copied().take(self.rows), found.len());
                // SAFETY: the rows are kept ones, whose texts and dictionaries are still there.
                unsafe { kept.share(rows, count, &mut self.addresses, batch) }?;
            }
            batch.end(self.rows, self.failure.as_ref())
        })();
        if let Err(err) = write {
            self.search.abort_direct();
            return Err(err);
        }
        Ok(Progress::HasOutput)
    }

    /// Whether the rows of the last [`Progress::Evaluate`] are pairs of a left and a right row,
    /// with the columns of [`PairColumns`].
    pub fn has_pairs(&self) -> bool {
        self.has_pairs
    }

    /// Takes the value of the filter for each row of [`Progress::Evaluate`], a BOOLEAN column.
    ///
    /// # Safety
    /// As for [`TableSearch::resolve`].
    pub unsafe fn resolve(&mut self, column: &ColumnDesc) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below.
        match &mut self.pairs {
            Some(pairs) if self.has_pairs => unsafe {
                pairs.resolve(&mut self.search, &self.keys, column)
            },
            _ => unsafe { self.search.resolve(column) },
        }
    }

    /// Ends the batch before the row that failed, if one did. The search had none at or behind
    /// one that failed before.
    fn end_at(&mut self, failure: Option<CellError>) {
        if let Some(error) = failure {
            (self.rows, self.failure) = (error.row as usize, Some(error));
        }
    }
}
