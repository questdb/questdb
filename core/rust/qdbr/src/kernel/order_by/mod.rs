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

//! ORDER BY, with or without a LIMIT, over the rows of many drivers.
//!
//! [`sort`](crate::kernel::sort) has the keys of the rows and their order. This module adds
//! what a query needs around it: the rows themselves, the ranks of symbols, the slice that a
//! LIMIT keeps, and the rounds in which the threads of the query do the work.
//!
//! 1. [`OrderBy::push`] takes the batches of a driver, and [`OrderBy::finish`] ends them.
//!    Calls of different drivers may overlap.
//! 2. [`OrderBy::next_round`] runs alone and cuts the work left into parts, which any threads
//!    complete at once, each with [`OrderBy::merge`]. After the last part it runs again,
//!    until no part is left: a round ranks the symbols of each key that waits for them, and
//!    those of the [sort](crate::kernel::sort::Sort::run) follow.
//! 3. Any threads read the rows by their place in the order with [`OrderBy::read`].
//!
//! The sort leaves the order where its entries are, from where each read copies it.
//!
//! # Where the rows are
//!
//! The query finds the rows of a scan again by itself, see
//! [`RowFetch`](crate::kernel::row_store::RowFetch): the order is a list of locators, ids of rows
//! plus an offset. Or each driver copies the columns of its rows, see [`rows`], and the order
//! refers to them by a *reference*: a group in the high bits and a row of the group in the
//! [`ROW_BITS`] low ones.
//!
//! - Without a LIMIT a group is a morsel. References then rise with the rows of the input,
//!   whichever driver read them, and rows of equal keys keep the order of the input. So the
//!   entry of a row needs no key for that: that of a LONG key takes 16 bytes.
//! - With a LIMIT a group is a driver, whose rows change their number as it drops others.
//!   The place of a row in the input is a last key of its own.
//!
//! A key of a fixed size [tells its value](crate::kernel::sort::keys::Key::has_value), but for
//! some types. The driver then copies no such column, and a read takes it from the entries, which
//! it reads one after the other anyway: a row of a LONG key and another LONG takes 24 bytes in
//! all instead of 32.
//!
//! # LIMIT
//!
//! A driver holds at most twice the rows that the LIMIT keeps, and a batch. Then it drops all
//! but the best, and tells the others the first word of the last of them, see
//! [`Bar`](crate::kernel::sort::driver::Bar): each driver compares the first words of a whole
//! batch with the best of these words, and touches no other column of a row that lies past
//! it.
//!
//! # Rows in reverse
//!
//! The rows of a query that reads its last rows backward come in the reverse of their order,
//! see [`Spec::is_reversed`]. They need no sort: the operator keeps them and reads them from
//! the last one on.
//!
//! # Symbols
//!
//! A SYMBOL sorts by the rank of its text. A dictionary that is known when the query starts,
//! and small next to the rows, has its ranks from then on. Without a LIMIT the keys of
//! others wait in the entries until all rows are there, and a dictionary with many more
//! texts than the rows has ranks only the ones that occur. With a LIMIT, where every row
//! compares at once, or next to a key of text, which has no room for them, they compare as
//! texts.

mod rows;

#[cfg(feature = "jni-exports")]
pub(crate) mod ffi;
#[cfg(test)]
mod tests;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::non_negative;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::{Symbols, SymbolsDesc};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::held::{values_at, TypedColumn};
use crate::kernel::lists::Excess;
use crate::kernel::order_by::rows::{Places, Shape, StoredRows};
use crate::kernel::per_driver::PerDriver;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::{dispatch, has_any, RowList, Simd, SimdTask, Tier, WORD};
use crate::kernel::sort::driver::{Limit, Refs};
use crate::kernel::sort::encode::{Direction, Input};
use crate::kernel::sort::keys::{flags, Key, KeyDesc, Kind, SortKeys, GROWING};
use crate::kernel::sort::{Output, Sort};
use crate::kernel::BATCH_ROWS;
use crate::parquet_read::{
    FILTER_OP_GE, FILTER_OP_IS_NULL, FILTER_OP_LE, FILTER_OP_NULL_MATCHING_FLAG,
};
use std::mem::{replace, MaybeUninit};
use std::ops::Range;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{u16x32, u32x16, u64x8, u8x64, Select};
use std::slice;
use std::sync::OnceLock;

/// Return code of [`OrderBy::bar_prefilter_scan`] when the primary key type is unsupported or
/// incompatible with the scan column type. Matches `ScanPrefilter.UNSUPPORTED`.
pub const BAR_PREFILTER_UNSUPPORTED: i64 = -1;
/// Return code of [`OrderBy::bar_prefilter_scan`] when an absent column's canonical NULL survives
/// the Top-K bar so every row in the window matches. Matches `ScanPrefilter.MATCH_ALL`.
pub const BAR_PREFILTER_MATCH_ALL: i64 = -2;
/// Return code of [`OrderBy::bar_prefilter_scan`] when the atomic Top-K bar has not tightened yet.
pub const BAR_PREFILTER_INACTIVE: i64 = -3;

/// The bits of a reference that count the rows of a group.
const ROW_BITS: u32 = 36;
const ROW_MASK: u64 = (1 << ROW_BITS) - 1;

/// The rows that are worth another thread: with fewer, waking it costs more than it saves.
const ROWS_PER_WORKER: usize = 1 << 15;

/// Symbols get their ranks before the first row when the rows are at least this many times
/// as many.
const ROWS_PER_SYMBOL: u64 = 4;
/// Dictionaries at or below this size are cheap enough to pre-rank even under filters or small
/// LIMITs without a cached reader order.
const SMALL_PRE_RANK_SYMBOLS: u32 = 256;
/// Without a cached reader order, a LIMIT query only pre-ranks a large dictionary when the
/// dictionary is small relative to `limit * LIMIT_RANK_MULTIPLIER`.
const LIMIT_RANK_MULTIPLIER: u64 = 64;

/// The parts of the free memory, one of which is the most that the drivers make room for at a
/// time, all together.
const ROOMS: usize = 32;

/// The size of the rows from which on a read asks for them ahead: they outgrow the cache of
/// a core.
const FAR_BYTES: usize = 1 << 20;

/// The ids of rows that count up from a base.
const COUNTING: ColumnDesc = ColumnDesc {
    layout: layout::FIXED,
    ty: SqlType::LONG.code(),
    data: 0,
    data_size: 0,
    aux: 0,
    aux_size: 0,
    index: 0,
    identity_start: 0,
    identity_step: 1,
    errors: 0,
    error_count: 0,
    symbols: 0,
    slice_pages: 0,
    slice_pages_count: 0,
};

/// Per-key cached ascending symbol key permutation supplied by Java (e.g., from
/// `SymbolMapReader.copySortedKeysTo`), valid for the duration of `OrderBy::new` / `renew`.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct SortedOrderDesc {
    pub keys: *const i32,
    pub count: i64,
}

impl Default for SortedOrderDesc {
    fn default() -> Self {
        Self { keys: std::ptr::null(), count: 0 }
    }
}

/// What an ORDER BY does.
pub struct Spec<'a> {
    /// The keys, those of a SYMBOL without [`flags::IS_RANKED`].
    pub keys: &'a [KeyDesc],
    /// The address of the dictionary of each key, or 0 for one that is not known yet, and for
    /// a key of another type.
    pub dictionaries: &'a [u64],
    /// The columns of a batch, and their types, that the operator returns.
    pub columns: &'a [TypedColumn],
    /// What the locator of a row is above its id, for a query that finds rows by it. With
    /// columns it is the last value of a row that the operator returns.
    pub locator: Option<u64>,
    /// Whether rows of equal keys go by their ids, rather than in the order of the input.
    pub has_ids: bool,
    /// The bits, of an id or of a place in the input, that order rows of equal keys the other
    /// way round.
    pub tie_mask: u64,
    /// Whether the rows come in the reverse of the order, from one driver, and all are kept.
    pub is_reversed: bool,
    pub limit: Limit,
    /// The first and the last rows of those the LIMIT keeps that the query leaves out.
    pub skip_first: usize,
    pub skip_last: usize,
    pub drivers: usize,
    /// The rows of the input at most, or 0 when nothing tells.
    pub expected_rows: u64,
}

/// A batch of a driver.
#[derive(Copy, Clone)]
pub struct Batch<'a> {
    pub columns: &'a [ColumnDesc],
    pub rows: usize,
    /// See [`Input::ids`].
    pub ids: Option<&'a ColumnDesc>,
    pub id_base: u64,
}

/// What the order refers to a row by.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Naming {
    /// Its locator, which is this much above its id, where the keys tell every other value.
    Locator(u64),
    /// Its morsel, and its place there.
    Morsel,
    /// Its driver, and its number among the rows this keeps.
    Driver,
}

impl Naming {
    fn of(spec: &Spec, is_all_told: bool) -> Self {
        match spec.locator {
            _ if spec.is_reversed => Self::Driver,
            Some(offset) if is_all_told => Self::Locator(offset),
            _ if spec.limit.rows != u64::MAX || spec.has_ids => Self::Driver,
            _ => Self::Morsel,
        }
    }
}

/// The state of one driver.
struct Driver {
    /// The rows it holds.
    held: usize,
    /// Monotonic per-driver row number used for unique `Naming::Driver` references when `copies`
    /// is `None` (key-only ORDER BY), surviving compactions without colliding with kept entries.
    next_row: u64,
    morsel: Option<u64>,
    /// The rows of the morsel before the next batch.
    morsel_rows: u64,
    /// Those of the rows it holds, unless the query finds these by their locators, or the keys tell
    /// all of their columns.
    copies: Option<Box<Copies, QdbAllocator>>,
    failure: CellErrors,
    /// Whether a push failed halfway, which leaves entries without rows.
    is_broken: bool,
}

/// The columns of the rows that a driver holds.
struct Copies {
    rows: StoredRows,
    /// The number of the first row of each morsel, where the order refers to it.
    morsels: AcVec<(usize, usize)>,
    /// What becomes of the numbers of the rows, and the new rows that stay.
    numbers: AcVec<i32>,
    kept: AcVec<i32>,
}

/// What the parts of a round do.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Step {
    Push,
    Rank,
    Sort,
    Done,
    Trimmed,
    Failed,
}

/// A key that waits for its ranks.
struct Pending {
    key: usize,
    symbols: Symbols,
    ranks: OnceLock<AcVec<u32>>,
}

/// One execution of an ORDER BY.
pub struct OrderBy {
    tier: Tier,
    keys: SortKeys,
    has_ids: bool,
    tie_mask: u64,
    /// See [`Spec::is_reversed`]. The sort then gets no row.
    is_reversed: bool,
    sort: Sort,
    limit: Limit,
    skip_first: usize,
    skip_last: usize,
    naming: Naming,
    shape: Shape,
    /// Each driver is used by one call at a time.
    drivers: PerDriver<Driver>,
    step: Step,
    /// The threads that the rounds use.
    workers: usize,
    pending: AcVec<Pending>,
    places: Places,
    rows: usize,
    /// The rows that the drivers held when the input ended.
    held_rows: usize,
}

impl OrderBy {
    /// # Safety
    /// Each address of a dictionary is 0 or as for [`Symbols::at`].
    pub unsafe fn new(spec: &Spec, allocator: &QdbAllocator) -> KernelResult<Self> {
        // SAFETY: forwarded to the caller.
        unsafe { Self::new_with_sorted_orders(spec, &[], allocator) }
    }

    /// Creates an [`OrderBy`] using optional per-key cached ascending symbol key permutations
    /// (valid for the duration of this call only).
    ///
    /// # Safety
    /// As for [`OrderBy::new`], and each non-null [`SortedOrderDesc`] points to `count` valid keys.
    pub unsafe fn new_with_sorted_orders(
        spec: &Spec,
        sorted_orders: &[SortedOrderDesc],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        check_spec(spec)?;
        // SAFETY: forwarded to the caller.
        let (naming, keys) = unsafe { plan_keys(spec, sorted_orders, allocator) }?;
        // rows that need no sort have no entries
        let told = (!spec.is_reversed).then_some(&keys);
        let shape = Shape::new(spec.columns, spec.locator, told, allocator)?;
        let mut sort = Sort::new(allocator.clone(), &keys, spec.drivers, spec.limit, 0)?;
        if spec.drivers > 1 {
            sort.limit_chunks(ROOMS * spec.drivers);
        }
        let mut new = Self {
            tier: Tier::detect(),
            sort,
            keys,
            has_ids: spec.has_ids,
            tie_mask: spec.tie_mask,
            is_reversed: spec.is_reversed,
            limit: spec.limit,
            skip_first: 0,
            skip_last: 0,
            naming,
            places: Places::new(&shape, allocator),
            shape,
            drivers: PerDriver::new(spec.drivers, allocator)?,
            step: Step::Push,
            workers: 1,
            pending: AcVec::new_in(allocator.clone()),
            rows: 0,
            held_rows: 0,
        };
        new.begin(spec);
        Ok(new)
    }

    /// Ends the last execution, unless it failed, and begins one of `spec`, which has the same
    /// keys but for their dictionaries. It goes on with the memory that the last one took.
    ///
    /// # Safety
    /// As for [`OrderBy::new`], and no other call uses the operator.
    pub unsafe fn renew(&mut self, spec: &Spec) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.renew_with_sorted_orders(spec, &[]) }
    }

    /// Renews the operator using optional per-key cached ascending symbol key permutations.
    ///
    /// # Safety
    /// As for [`OrderBy::new_with_sorted_orders`], and no other call uses the operator.
    pub unsafe fn renew_with_sorted_orders(
        &mut self,
        spec: &Spec,
        sorted_orders: &[SortedOrderDesc],
    ) -> KernelResult<()> {
        check_spec(spec)?;
        let expected_naming = match self.naming {
            Naming::Locator(_) if !spec.is_reversed => match spec.locator {
                Some(offset) => Naming::Locator(offset),
                None => Naming::of(spec, false),
            },
            _ => Naming::of(spec, false),
        };
        let mut is_same = self.naming == expected_naming
            && self.has_ids == spec.has_ids
            && self.tie_mask == spec.tie_mask
            && self.is_reversed == spec.is_reversed
            && self.shape.is_of(spec.columns, spec.locator)
            && self.drivers.drivers() == spec.drivers
            && self.keys.matches_descs(spec.keys);
        let allocator = self.sort.allocator().clone();
        let mut new_keys = None;
        let mut keys = spec.keys.iter();
        if is_same && keys.any(|key| SqlType::of(key.ty) == SqlType::SYMBOL) {
            // SAFETY: forwarded to the caller, here and below.
            let (naming, keys) = unsafe { plan_keys(spec, sorted_orders, &allocator) }?;
            // the size of the entries and choice of naming depend on the number of symbols
            is_same = naming == self.naming && keys.words() == self.keys.words();
            if is_same {
                new_keys = Some(keys);
            }
        }
        if is_same {
            if let Some(keys) = new_keys {
                self.keys = keys;
            }
            self.begin(spec);
        } else {
            *self = unsafe { Self::new_with_sorted_orders(spec, sorted_orders, &allocator) }?;
        }
        Ok(())
    }

    /// Takes from `spec` what differs from one execution to the next, and has no row.
    fn begin(&mut self, spec: &Spec) {
        let drivers = spec.drivers.max(1);
        let share = spec.expected_rows.div_ceil(drivers as u64);
        let kept = spec.limit.rows.saturating_mul(2);
        let most = kept.saturating_add(BATCH_ROWS as u64);
        self.sort.renew(spec.limit, share.min(most));
        self.drivers
            .iter_mut()
            .for_each(|(_, driver)| driver.clear());
        self.places.clear();
        self.pending.clear();
        self.limit = spec.limit;
        (self.skip_first, self.skip_last) = (spec.skip_first, spec.skip_last);
        (self.step, self.workers) = (Step::Push, 1);
        (self.rows, self.held_rows) = (0, 0);
    }

    /// Drops driver slots that did not push any rows in the finished execution (or all but
    /// driver `0` after a zero-row execution) and clears `places` so no chunk pointer outlives
    /// a dropped driver. May only be called after the execution finishes (`Step::Done`).
    pub fn trim_idle(&mut self) -> KernelResult<()> {
        if self.step == Step::Trimmed {
            return Ok(());
        }
        if self.step != Step::Done {
            return Err(KernelError::invalid("trim_idle before the sort is done"));
        }
        self.places.clear();
        self.rows = 0;
        self.held_rows = 0;
        self.step = Step::Trimmed;
        let has_active = self
            .drivers
            .iter_mut()
            .any(|(_, driver)| driver.morsel.is_some());
        if has_active {
            let drivers = &self.drivers;
            self.sort.retain_drivers(&|driver| {
                // SAFETY: `&mut self` grants exclusive access to `self.drivers`.
                unsafe { drivers.get(driver) }
                    .ok()
                    .flatten()
                    .is_some_and(|state| state.morsel.is_some())
            });
            self.drivers.retain(|state| state.morsel.is_some());
        } else {
            self.sort.retain_drivers(&|driver| driver == 0);
            self.drivers.retain_by_index(|driver| driver == 0);
        }
        Ok(())
    }

    /// Drops all driver slots except driver `0` after [`OrderBy::trim_idle`] when idle memory
    /// exceeds the kept-object budget, charging `excess` for each dropped driver slot.
    pub fn trim_extra_drivers(&mut self, excess: &mut Excess) {
        if self.step != Step::Trimmed || !excess.has_more() {
            return;
        }
        let extra = self
            .drivers
            .iter_mut()
            .filter(|&(driver, _)| driver != 0)
            .count();
        if extra == 0 {
            return;
        }
        self.sort.retain_drivers(&|driver| driver == 0);
        self.drivers.retain_by_index(|driver| driver == 0);
        excess.takes(extra.saturating_mul(size_of::<Driver>()));
    }

    /// Takes a batch of the morsel `morsel`, whose batches come one after the other in their
    /// order. It tells whether to go on: [`Progress::DoneEarly`] when no row after those of
    /// the batch is among the rows that the LIMIT keeps, or [`Progress::Failed`] for a key
    /// that failed, see [`OrderBy::failure`]. The operator then goes on without some rows.
    ///
    /// # Safety
    /// No other call uses the driver, and no round began. The columns are as for
    /// [`Encoder::load`](crate::kernel::sort::encode::Encoder::load).
    pub unsafe fn push(&self, driver: usize, morsel: u64, batch: &Batch) -> KernelResult<Progress> {
        // SAFETY: forwarded to the caller, here and below.
        let state = unsafe { self.drivers.get_or_make(driver, || self.new_driver()) }?;
        if replace(&mut state.is_broken, true) {
            return Err(broken());
        }
        if self.limit.rows == 0 {
            state.is_broken = false;
            return Ok(Progress::DoneEarly);
        }
        if state.morsel != Some(morsel) {
            (state.morsel, state.morsel_rows) = (Some(morsel), 0);
            if let (Naming::Morsel, Some(copies)) = (self.naming, &mut state.copies) {
                let first = copies.rows.len();
                copies.morsels.push((morsel as usize, first))?;
            }
        }
        let place = reference(morsel, state.morsel_rows, batch.rows)?;
        let mut progress = Progress::NeedsInput;
        let mut parts = (0..batch.rows).step_by(BATCH_ROWS);
        while let (Progress::NeedsInput, Some(from)) = (progress, parts.next()) {
            let part = Input {
                columns: batch.columns,
                batch_rows: batch.rows,
                from,
                rows: (batch.rows - from).min(BATCH_ROWS),
                ordinals: None,
                ids: batch.ids,
                id_base: batch.id_base,
            };
            progress = unsafe { self.push_part(state, driver, place, part) }?;
        }
        state.is_broken = false;
        Ok(progress)
    }

    /// Takes the rows of `source`, a part of a batch whose first row has the place `place` in its
    /// morsel, and tells whether to go on, as [`OrderBy::push`] does.
    ///
    /// # Safety
    /// As for [`OrderBy::push`].
    unsafe fn push_part(
        &self,
        state: &mut Driver,
        driver: usize,
        place: u64,
        source: Input,
    ) -> KernelResult<Progress> {
        if self.limit.rows == 0 {
            return Ok(Progress::DoneEarly);
        }
        if let (true, Some(copies)) = (self.is_reversed, &mut state.copies) {
            unsafe { copies.rows.add(&self.shape, &source) }?;
            return Ok(Progress::NeedsInput);
        }
        let (refs, mut keyed) = match self.naming {
            Naming::Locator(offset) => (Refs::Ids(offset), source),
            Naming::Morsel => (Refs::Rows(place), source),
            Naming::Driver => {
                let stored = state
                    .copies
                    .as_ref()
                    .map_or(state.next_row, |copies| copies.rows.len() as u64);
                let base = reference(driver as u64, stored, source.rows)?;
                (Refs::Accepted(base), source)
            }
        };
        let is_by_place = match self.naming {
            Naming::Locator(_) => false,
            Naming::Morsel => self.tie_mask != 0,
            Naming::Driver => !self.has_ids,
        };
        if is_by_place {
            (keyed.ids, keyed.id_base) = (Some(&COUNTING), place);
        }
        // SAFETY: forwarded to the caller, here and below.
        let pushed = unsafe { *self.sort.push(&self.keys, driver, &keyed, refs)? };
        let accepted = pushed.accepted as usize;
        state.held += accepted;
        if state.copies.is_none() {
            state.next_row += accepted as u64;
        }
        // a morsel that lost rows still names the others by their place
        state.morsel_rows += match self.naming {
            Naming::Morsel => pushed.accepted,
            _ => source.rows as u64,
        };
        let mut taken = Input { rows: accepted, ..source };
        if pushed.rows != 0 {
            // SAFETY: the push left as many rows there, which last until the next one.
            let rows = unsafe { slice::from_raw_parts(pushed.rows as *const i32, accepted) };
            taken.from = 0;
            taken.ordinals = Some(rows);
        }
        if accepted > 0 && state.held as u64 / 2 >= self.limit.rows {
            match state.copies.as_deref_mut() {
                Some(copies) => {
                    let group = (driver as u64) << ROW_BITS;
                    unsafe { self.replace_rows(copies, driver, group, &mut taken) }?;
                }
                None => unsafe { self.sort.compact(&self.keys, driver, None) }?,
            }
            state.held = self.limit.rows as usize;
        }
        if let Some(copies) = state.copies.as_deref_mut() {
            let Copies { rows, kept, .. } = copies;
            if taken.rows < accepted {
                taken.from = 0;
                taken.ordinals = Some(kept);
            }
            unsafe { rows.add(&self.shape, &taken) }?;
        }
        if pushed.error != 0 {
            state.failure.clear();
            // SAFETY: the sort leaves the address of an error of the batch.
            unsafe { state.failure.push(*(pushed.error as *const CellError)) }?;
            return Ok(Progress::Failed);
        }
        Ok(if pushed.consumed < source.rows as u64 {
            Progress::DoneEarly
        } else {
            Progress::NeedsInput
        })
    }

    /// Drops the rows of the driver that the LIMIT does not keep, and leaves in `taken` those
    /// of the new ones that stay, as [`Copies::kept`] lists them.
    ///
    /// # Safety
    /// As for [`OrderBy::push`].
    unsafe fn replace_rows(
        &self,
        copies: &mut Copies,
        driver: usize,
        group: u64,
        taken: &mut Input,
    ) -> KernelResult<()> {
        let Copies { rows, numbers, kept, .. } = copies;
        let stored = rows.len();
        numbers.resize(stored + taken.rows, 0)?;
        // SAFETY: forwarded to the caller.
        unsafe {
            self.sort
                .compact(&self.keys, driver, Some((group, numbers)))
        }?;
        let (old, new) = numbers.split_at(stored);
        rows.retain(&self.shape, old)?;
        kept.clear();
        kept.resize(new.len(), 0)?;
        // no branch, as any row may be one that stays: each writes to the place of the next one
        let mut count = 0;
        for (at, &number) in new.iter().enumerate() {
            kept[count] = taken
                .ordinals
                .map_or((taken.from + at) as i32, |rows| rows[at]);
            count += (number >= 0) as usize;
        }
        kept.truncate(count);
        taken.rows = count;
        Ok(())
    }

    /// The error of the key for which [`OrderBy::push`] returned [`Progress::Failed`].
    ///
    /// # Safety
    /// No other call uses the driver.
    pub unsafe fn failure(&self, driver: usize) -> KernelResult<Option<&CellError>> {
        // SAFETY: forwarded to the caller.
        let state = unsafe { self.drivers.get(driver) }?;
        Ok(state.and_then(|state| state.failure.records().first()))
    }

    /// Ends the input of a driver.
    ///
    /// # Safety
    /// As for [`OrderBy::push`].
    pub unsafe fn finish(&self, driver: usize) -> KernelResult<()> {
        if self.limit.rows == u64::MAX {
            return Ok(());
        }
        // the rows it drops stay where they are, as the others keep their numbers
        // SAFETY: forwarded to the caller.
        unsafe { self.sort.compact(&self.keys, driver, None) }
    }

    /// Returns `(op_flags, bound_bits)` describing the current atomic Top-K bar on the first sort
    /// key for Parquet row-group pruning, or `None` when no driver has tightened the bar yet or
    /// the first key type cannot be pruned safely via min/max statistics.
    ///
    /// Pruning is strictly conservative: ties equal to `bound_bits` are always retained (`<=`/`>=`),
    /// and SQL NULL placement (`NULLS FIRST` / `NULLS LAST`, `ASC` / `DESC`, positive / negative
    /// `LIMIT`) is respected via `FILTER_OP_NULL_MATCHING_FLAG` and `FILTER_OP_IS_NULL`.
    pub fn bar_bound(&self) -> Option<(u8, u64)> {
        if self.is_reversed || self.limit.rows == u64::MAX || self.limit.rows == 0 {
            return None;
        }
        let word = self.sort.bar_word()?;
        let key = self.keys.keys().first()?;
        if key.offset != 0 {
            return None;
        }
        let is_first = self.limit.is_first;
        let nulls_go_first = !key.is_desc ^ key.is_null_moved;
        let keep_le = key.is_desc != is_first;
        let nulls_survive = nulls_go_first == is_first;
        let range_op = |with_nulls: bool| {
            (if keep_le { FILTER_OP_LE } else { FILTER_OP_GE })
                | if with_nulls {
                    FILTER_OP_NULL_MATCHING_FLAG
                } else {
                    0
                }
        };
        match (key.kind, key.ty.tag()) {
            (Kind::Signed, tag::LONG | tag::TIMESTAMP | tag::DATE) => {
                let raw = Direction::of(key, 64, 1 << 63).value(word) as i64;
                if raw == i64::MIN {
                    nulls_survive.then_some((FILTER_OP_IS_NULL, 0))
                } else {
                    Some((range_op(nulls_survive), raw as u64))
                }
            }
            (Kind::Signed, tag::INT) => {
                let raw = Direction::of(key, 32, 1 << 31).value(word >> 32) as i32;
                if raw == i32::MIN {
                    nulls_survive.then_some((FILTER_OP_IS_NULL, 0))
                } else {
                    Some((range_op(nulls_survive), raw as u32 as u64))
                }
            }
            (Kind::Signed, tag::SHORT) => {
                let raw = Direction::of(key, 16, 1 << 15).value(word >> 48) as i16 as i32;
                Some((range_op(false), raw as u32 as u64))
            }
            (Kind::Signed, tag::BYTE) => {
                let raw = Direction::of(key, 8, 1 << 7).value(word >> 56) as i8 as i32;
                Some((range_op(false), raw as u32 as u64))
            }
            (Kind::Unsigned, tag::IPV4) => {
                let raw = Direction::of(key, 32, 0).value(word >> 32) as i32;
                if raw == 0 {
                    nulls_survive.then_some((FILTER_OP_IS_NULL, 0))
                } else {
                    Some((range_op(nulls_survive), raw as u32 as u64))
                }
            }
            (Kind::Float, tag::FLOAT) => {
                let encoded = Direction::of(key, 32, 0).value(word >> 32) as u32;
                if encoded == 0 {
                    nulls_survive.then_some((FILTER_OP_IS_NULL, 0))
                } else {
                    const SIGN_F32: u32 = 1 << 31;
                    let raw = encoded ^ ((!((encoded as i32) >> 31)) as u32 | SIGN_F32);
                    f32::from_bits(raw)
                        .is_finite()
                        .then_some((range_op(nulls_survive), raw as u64))
                }
            }
            (Kind::Double, tag::DOUBLE) => {
                let encoded = Direction::of(key, 64, 0).value(word);
                if encoded == 0 {
                    nulls_survive.then_some((FILTER_OP_IS_NULL, 0))
                } else {
                    const SIGN_F64: u64 = 1 << 63;
                    let raw = encoded ^ ((!((encoded as i64) >> 63)) as u64 | SIGN_F64);
                    f64::from_bits(raw)
                        .is_finite()
                        .then_some((range_op(nulls_survive), raw))
                }
            }
            _ => None,
        }
    }

    /// Returns the current atomic primary-key Top-K bar word (shifted to the primary key's bit
    /// width) when the bar can actually eliminate rows on the first sort key, or `None` when no
    /// driver has tightened the bar yet, the key type is unsupported, or the inclusive bound spans
    /// the entire domain of the primary key.
    pub fn active_bar_word(&self) -> Option<u64> {
        if self.is_reversed || self.limit.rows == u64::MAX || self.limit.rows == 0 {
            return None;
        }
        let word = self.sort.bar_word()?;
        let key = self.keys.keys().first()?;
        let spec = BarPrefilterSpec::from_key(key)?;
        let bar_key = word >> (64 - spec.bits);
        let field = u64::MAX >> (64 - spec.bits);
        if (self.limit.is_first && bar_key == field) || (!self.limit.is_first && bar_key == 0) {
            return None;
        }
        Some(bar_key)
    }

    /// Evaluates the current atomic Top-K bar predicate inclusively (`<=` for `LIMIT K`, `>=` for
    /// `LIMIT -K`) over `rows` contiguous fixed-width values of the primary `ORDER BY` key (or
    /// canonical NULL for every row when `is_absent` is true), writing strictly ascending
    /// surviving row offsets `0..rows` into `out`.
    ///
    /// Uses the exact same key encoding as [`crate::kernel::sort::encode`] so `ASC`/`DESC`,
    /// `NULLS FIRST`/`NULLS LAST`, `LIMIT K`/`LIMIT -K`, multi-key ties, `-0.0`, `NaN`, and
    /// `+/-Infinity` match SQL `ORDER BY` semantics bit for bit.
    pub fn bar_prefilter_scan(
        &self,
        bytes: &[u8],
        col_type: i32,
        rows: usize,
        is_absent: bool,
        out: &mut [u32],
    ) -> KernelResult<i64> {
        self.bar_prefilter_scan_with_tier(self.tier, bytes, col_type, rows, is_absent, out)
    }

    pub(crate) fn bar_prefilter_scan_with_tier(
        &self,
        tier: Tier,
        bytes: &[u8],
        col_type: i32,
        rows: usize,
        is_absent: bool,
        out: &mut [u32],
    ) -> KernelResult<i64> {
        if self.is_reversed || self.limit.rows == u64::MAX || self.limit.rows == 0 {
            return Ok(BAR_PREFILTER_INACTIVE);
        }
        let Some(key) = self.keys.keys().first() else {
            return Ok(BAR_PREFILTER_UNSUPPORTED);
        };
        let Some(spec) = BarPrefilterSpec::from_key(key) else {
            return Ok(BAR_PREFILTER_UNSUPPORTED);
        };
        if !spec.is_compatible_col_type(key.ty, SqlType::of(col_type)) {
            return Ok(BAR_PREFILTER_UNSUPPORTED);
        }
        let Some(bar_key) = self.active_bar_word() else {
            return Ok(BAR_PREFILTER_INACTIVE);
        };
        if rows == 0 {
            return Ok(0);
        }
        if rows > u32::MAX as usize {
            return Err(KernelError::invalid(
                "bar prefilter row count overflows u32",
            ));
        }
        let is_first = self.limit.is_first;
        if is_absent {
            let encoded = spec.encode_absent();
            let survives = if is_first {
                encoded <= bar_key
            } else {
                encoded >= bar_key
            };
            return Ok(if survives { BAR_PREFILTER_MATCH_ALL } else { 0 });
        }
        let width = spec.bits / 8;
        let needed_bytes = rows
            .checked_mul(width)
            .ok_or_else(|| KernelError::invalid("bar prefilter byte count overflow"))?;
        if bytes.len() < needed_bytes {
            return Err(KernelError::invalid(
                "bar prefilter data buffer shorter than rows * width",
            ));
        }
        let required_out = rows
            .checked_add(WORD)
            .ok_or_else(|| KernelError::invalid("bar prefilter output capacity overflow"))?;
        if out.len() < required_out {
            return Err(KernelError::invalid(
                "bar prefilter output buffer smaller than rows + WORD",
            ));
        }
        let (flip, step, _) = spec.dir.parts();
        let data = &bytes[..needed_bytes];
        let matched = if is_first {
            dispatch(
                tier,
                BarPrefilterScan::<true> {
                    kind: spec.kind,
                    bytes: data,
                    rows,
                    flip,
                    step,
                    bar_key,
                    out,
                },
            )
        } else {
            dispatch(
                tier,
                BarPrefilterScan::<false> {
                    kind: spec.kind,
                    bytes: data,
                    rows,
                    flip,
                    step,
                    bar_key,
                    out,
                },
            )
        };
        Ok(matched as i64)
    }

    /// Whether the order may need a row of the morsel `morsel`, or of a later one, that no driver
    /// pushed, once each driver ended its input: not where the LIMIT ends an input in the order
    /// of the first key before it. A row whose key failed was not pushed.
    ///
    /// # Safety
    /// No other call uses the operator, and no round began.
    pub unsafe fn needs(&self, morsel: u64) -> KernelResult<bool> {
        if self.limit.rows == 0 {
            return Ok(false);
        }
        if !self.limit.ends_input() {
            return Ok(true);
        }
        for driver in 0..self.drivers.drivers() {
            // SAFETY: forwarded to the caller, here and below.
            let last = unsafe { self.drivers.get(driver) }?.and_then(|state| state.morsel);
            if last.is_some_and(|last| last <= morsel) && unsafe { self.sort.is_past(driver) }? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Cuts the next round into parts, and returns their number, 0 when the order is there.
    /// `dictionaries` has the address of the dictionary of each key that is a SYMBOL, which
    /// lasts for the round, or 0 where the key is NULL in every row.
    ///
    /// # Safety
    /// As for [`Symbols::at`].
    pub unsafe fn next_round(&mut self, dictionaries: &[u64]) -> KernelResult<usize> {
        loop {
            let (step, parts) = match replace(&mut self.step, Step::Failed) {
                Step::Push if self.is_reversed => {
                    self.end_input()?;
                    self.rows = self.held_rows;
                    (Step::Done, 0)
                }
                Step::Push => {
                    self.end_input()?;
                    // SAFETY: forwarded to the caller.
                    (Step::Rank, unsafe { self.begin_ranks(dictionaries) }?)
                }
                Step::Rank => {
                    for Pending { key, ranks, .. } in self.pending.iter_mut() {
                        let ranks = ranks.take().ok_or_else(|| {
                            KernelError::invalid("a round before the end of the last one")
                        })?;
                        self.keys.set_ranks(*key, ranks)?;
                    }
                    let slice = self.slice();
                    self.rows = slice.len();
                    let (keys, workers) = (&self.keys, self.workers);
                    let output = if self.shape.has_keys() {
                        Output::WithKeys
                    } else {
                        Output::Anywhere
                    };
                    let calls = self.sort.begin(keys, slice, workers, output)?;
                    (Step::Sort, calls)
                }
                Step::Sort => match self.sort.next_round()? {
                    0 => {
                        self.sort.finish()?;
                        (Step::Done, 0)
                    }
                    calls => (Step::Sort, calls),
                },
                Step::Done => (Step::Done, 0),
                Step::Trimmed => {
                    return Err(KernelError::invalid("a round after the execution ended"));
                }
                Step::Failed => {
                    return Err(KernelError::invalid("a round after one that failed"));
                }
            };
            self.step = step;
            if parts > 0 || step == Step::Done {
                return Ok(parts);
            }
        }
    }

    /// Completes part `part` of the round.
    ///
    /// # Safety
    /// No other call completes the part, and no more calls overlap than there are drivers.
    pub unsafe fn merge(&self, part: usize) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in every call.
        unsafe {
            match self.step {
                Step::Rank => {
                    let pending = self.pending.get(part);
                    let Pending { key, symbols, ranks } =
                        pending.ok_or_else(|| KernelError::invalid("no such part"))?;
                    // a part that ran before leaves what it ranked
                    let _ = ranks.set(self.sort.rank(&self.keys, *key, symbols)?);
                    Ok(())
                }
                Step::Sort => self.sort.run(&self.keys, part),
                _ => Err(KernelError::invalid("a part of no round")),
            }
        }
    }

    /// The number of rows of the order.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Whether the LIMIT keeps zero rows.
    pub(crate) fn is_limit_zero(&self) -> bool {
        self.limit.rows == 0
    }

    /// The rows that the drivers kept until the input ended: all of them, or with a LIMIT those
    /// that none dropped.
    pub fn held_rows(&self) -> usize {
        self.held_rows
    }

    /// The bytes that the drivers copied of the values whose size varies, each with its view.
    pub fn text_bytes(&self) -> usize {
        self.places.text_bytes
    }

    /// Writes the references of as many rows of the order as `to` has place for, from row `from`
    /// on.
    fn references(&self, from: usize, to: &mut [u64]) -> KernelResult<()> {
        if self.step != Step::Done {
            return Err(KernelError::invalid("an order before its last round"));
        }
        let rows = to.len();
        if from.saturating_add(rows) > self.rows {
            return Err(KernelError::invalid(format!(
                "{rows} rows from {from} on of an order of {}",
                self.rows
            )));
        }
        if self.is_reversed {
            // the references of the one driver are the numbers of its rows
            for (to, row) in to.iter_mut().zip((0..self.rows - from).rev()) {
                *to = row as u64;
            }
            return Ok(());
        }
        self.sort.read(from, to)
    }

    /// Writes the locators of as many rows of the order as `to` has place for, from row `from` on.
    pub fn read_locators(&self, from: usize, to: &mut [u64]) -> KernelResult<()> {
        self.references(from, to)?;
        if matches!(self.naming, Naming::Locator(_)) {
            return Ok(());
        }
        let offset = self.shape.locator_offset();
        let offset = offset.ok_or_else(|| KernelError::invalid("rows without a locator"))?;
        self.places.find(to)?;
        for to in to {
            // SAFETY: it is the address of a stored row, which has its locator there.
            *to = unsafe { ((*to + offset as u64) as *const u64).read_unaligned() };
        }
        Ok(())
    }

    /// Writes the rows `from..from + rows` of the order, at most [`BATCH_ROWS`], to `batch`: the
    /// columns, and then the locator if they have one. The dictionaries of its SYMBOL columns stay
    /// unknown.
    pub fn read(&self, from: usize, rows: usize, batch: &mut RowBatch) -> KernelResult<()> {
        let mut places = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        let places = places
            .get_mut(..rows)
            .ok_or_else(|| KernelError::invalid(format!("a read of {rows} rows")))?
            .write_filled(0);
        self.references(from, places)?;
        batch.clear();
        if matches!(self.naming, Naming::Locator(_)) {
            for (_, ty, key) in self.shape.told() {
                batch.compute(ty, 0, |values, _| {
                    self.sort
                        .read_key(&self.keys, key, from..from + rows, self.tier, values)
                })?;
            }
            batch.compute(SqlType::LONG, 0, |locators, _| {
                locators.dense::<u64>(rows)?.copy_from_slice(places);
                Ok(())
            })?;
            return batch.end(rows, None);
        }
        if !self.shape.fields.is_empty() {
            self.places.find(places)?;
        }
        let mut fields = &self.shape.fields[..];
        let mut gather = |batch: &mut RowBatch, count: usize| {
            let (own, rest) = fields.split_at(count);
            fields = rest;
            // SAFETY: as above, and nobody changes the rows after the first round.
            unsafe {
                batch.gather(
                    &self.shape.layout,
                    own,
                    places,
                    &[],
                    &self.places.failed,
                    self.places.bytes() > FAR_BYTES,
                )
            }
        };
        let mut stored = self.shape.fields.len();
        for (count, ty, key) in self.shape.told() {
            gather(batch, count)?;
            stored -= count;
            batch.compute(ty, 0, |values, _| {
                self.sort
                    .read_key(&self.keys, key, from..from + rows, self.tier, values)
            })?;
        }
        gather(batch, stored)?;
        batch.end(rows, None)
    }

    fn new_driver(&self) -> KernelResult<Driver> {
        let allocator = self.sort.allocator();
        Ok(Driver {
            held: 0,
            next_row: 0,
            morsel: None,
            morsel_rows: 0,
            copies: match self.naming {
                Naming::Locator(_) => None,
                _ if self.shape.fields.is_empty() => None,
                _ => {
                    let rooms = ROOMS * self.drivers.drivers();
                    Some(Box::try_new_in(
                        Copies::new(&self.shape, rooms, allocator)?,
                        allocator.clone(),
                    )?)
                }
            },
            failure: CellErrors::new(allocator.clone()),
            is_broken: false,
        })
    }

    /// Finds out where the rows are, and how many threads their number is worth.
    fn end_input(&mut self) -> KernelResult<()> {
        self.held_rows = self.sort.row_count();
        for (driver, state) in self.drivers.iter_mut() {
            if state.is_broken {
                return Err(broken());
            }
            if state.morsel.is_none() {
                continue;
            }
            let Some(Copies { rows, morsels, .. }) = state.copies.as_deref_mut() else {
                continue;
            };
            rows.release_spare();
            if self.is_reversed {
                self.held_rows += rows.len();
            }
            match self.naming {
                Naming::Morsel => self
                    .places
                    .add(&self.shape, rows, morsels.iter().copied())?,
                _ => self
                    .places
                    .add(&self.shape, rows, std::iter::once((driver, 0)))?,
            }
        }
        self.workers = self
            .held_rows
            .div_ceil(ROWS_PER_WORKER)
            .min(self.drivers.drivers());
        Ok(())
    }

    /// Plans to rank the symbols of each key that waits for it.
    ///
    /// # Safety
    /// As for [`OrderBy::next_round`].
    unsafe fn begin_ranks(&mut self, dictionaries: &[u64]) -> KernelResult<usize> {
        for (key, desc) in self.keys.keys().iter().enumerate() {
            if !desc.is_pending() {
                continue;
            }
            let address = dictionaries.get(key).copied().unwrap_or(0);
            // SAFETY: forwarded to the caller.
            let symbols = match unsafe { Symbols::at(address) }? {
                Some(symbols) => symbols,
                None => Symbols::new(SymbolsDesc::default())?,
            };
            self.pending
                .push(Pending { key, symbols, ranks: OnceLock::new() })?;
        }
        Ok(self.pending.len())
    }

    /// The rows of the order of all rows that the drivers hold which the query returns.
    fn slice(&self) -> Range<usize> {
        let held = self.held_rows;
        let kept = held.min(usize::try_from(self.limit.rows).unwrap_or(usize::MAX));
        let start = if self.limit.is_first { 0 } else { held - kept };
        let lo = self.skip_first.min(kept);
        let hi = lo.max(kept - self.skip_last.min(kept));
        start + lo..start + hi
    }
}

impl Driver {
    /// Forgets its rows.
    fn clear(&mut self) {
        (self.held, self.next_row, self.morsel, self.is_broken) = (0, 0, None, false);
        self.failure.clear();
        if let Some(copies) = &mut self.copies {
            copies.rows.clear();
            copies.morsels.clear();
        }
    }
}

impl Copies {
    fn new(shape: &Shape, rooms: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            rows: StoredRows::new(shape, rooms, allocator)?,
            morsels: AcVec::new_in(allocator.clone()),
            numbers: AcVec::new_in(allocator.clone()),
            kept: AcVec::new_in(allocator.clone()),
        })
    }
}

/// Chooses [`Naming`] and builds [`SortKeys`] for `spec`. When a locator is present and every
/// requested column is told by fixed-size sort entries, [`Naming::Locator`] avoids allocating a
/// row store for locators while decoding the told key columns straight from the entries.
///
/// # Safety
/// As for [`OrderBy::new`].
unsafe fn plan_keys(
    spec: &Spec,
    sorted_orders: &[SortedOrderDesc],
    allocator: &QdbAllocator,
) -> KernelResult<(Naming, SortKeys)> {
    if !spec.is_reversed {
        if let Some(offset) = spec.locator {
            let locator_naming = Naming::Locator(offset);
            // SAFETY: forwarded to the caller.
            let keys = unsafe { keys_of(spec, sorted_orders, locator_naming, allocator) }?;
            let is_all_told = spec.columns.iter().all(|column| {
                let (col, ty) = column.parts();
                keys.value_key(col as usize, ty).is_some()
            });
            if is_all_told {
                return Ok((locator_naming, keys));
            }
            let naming = Naming::of(spec, false);
            // `Naming::Morsel` and `Naming::Locator` both pass `is_ordered = spec.tie_mask != 0`,
            // and `Naming::Driver` matches them whenever `spec.tie_mask != 0`.
            if naming == Naming::Morsel || spec.tie_mask != 0 {
                return Ok((naming, keys));
            }
            // SAFETY: forwarded to the caller.
            return Ok((naming, unsafe {
                keys_of(spec, sorted_orders, naming, allocator)
            }?));
        }
    }
    let naming = Naming::of(spec, false);
    // SAFETY: forwarded to the caller.
    Ok((naming, unsafe {
        keys_of(spec, sorted_orders, naming, allocator)
    }?))
}

/// The keys of `spec`, with the ranks of the symbols of the dictionaries that are known and
/// small. `is_ordered` tells that the ids of the rows, or their places in the input, are the
/// last key.
///
/// # Safety
/// As for [`OrderBy::new_with_sorted_orders`].
unsafe fn keys_of(
    spec: &Spec,
    sorted_orders: &[SortedOrderDesc],
    naming: Naming,
    allocator: &QdbAllocator,
) -> KernelResult<SortKeys> {
    // what names the rows otherwise orders those of equal keys too
    let is_ordered = naming == Naming::Driver || spec.tie_mask != 0;
    let keys_of = |descs: &[KeyDesc]| {
        let keys = SortKeys::new(allocator.clone(), descs, is_ordered)?;
        KernelResult::Ok(keys.with_row_mask(spec.tie_mask))
    };
    let is_symbol = |desc: &KeyDesc| SqlType::of(desc.ty) == SqlType::SYMBOL;
    if !spec.keys.iter().any(is_symbol) {
        return keys_of(spec.keys);
    }
    let mut descs = AcVec::with_capacity_in(spec.keys.len(), allocator.clone())?;
    let mut ranked = AcVec::new_in(allocator.clone());
    for (at, desc) in spec.keys.iter().enumerate() {
        let mut desc = *desc;
        if is_symbol(&desc) {
            let address = spec.dictionaries.get(at).copied().unwrap_or(0);
            // SAFETY: forwarded to the caller.
            let sym = unsafe { Symbols::at(address) }?.filter(|symbols| !symbols.is_shared());
            let cached = match (sym, sorted_orders.get(at)) {
                (Some(symbols), Some(order))
                    if symbols.is_unique()
                        && symbols.count() > 0
                        && order.count > 0
                        && !order.keys.is_null() =>
                {
                    // SAFETY: forwarded to the caller.
                    let slice =
                        unsafe { values_at(order.keys, order.count, "sorted symbol keys") }?;
                    (slice.len() == symbols.count() as usize).then_some(slice)
                }
                _ => None,
            };
            let should_rank = match sym {
                Some(_) if cached.is_some() => true,
                Some(symbols) => {
                    let count = symbols.count();
                    if count <= SMALL_PRE_RANK_SYMBOLS {
                        true
                    } else if spec.expected_rows == 0 {
                        // Filtered or unknown-row input without cached reader order: defer to
                        // `Step::Rank` so only occurring symbols are ranked (or unranked under LIMIT).
                        false
                    } else if spec.limit.rows != u64::MAX {
                        let budget = spec
                            .expected_rows
                            .min(spec.limit.rows.saturating_mul(LIMIT_RANK_MULTIPLIER));
                        (count as u64).saturating_mul(ROWS_PER_SYMBOL) <= budget
                    } else {
                        (count as u64).saturating_mul(ROWS_PER_SYMBOL) <= spec.expected_rows
                    }
                }
                None => false,
            };
            let symbols = sym.filter(|_| should_rank);
            desc.flags |= flags::IS_RANKED;
            desc.symbol_count = symbols.map_or(GROWING, |symbols| symbols.count() as i32);
            if let Some(symbols) = symbols.filter(|symbols| symbols.count() > 0) {
                ranked.push((at, symbols, cached))?;
            }
        }
        descs.push(desc)?;
    }
    let mut keys = keys_of(&descs)?;
    if spec.limit.rows != u64::MAX || keys.words().is_none() {
        // no entry can hold symbols until their ranks are there
        for desc in descs.iter_mut().filter(|desc| desc.symbol_count == GROWING) {
            (desc.flags, desc.symbol_count) = (desc.flags & !flags::IS_RANKED, 0);
        }
        keys = keys_of(&descs)?;
    }
    for (at, symbols, cached) in ranked.iter() {
        if let Some(sorted_keys) = cached {
            if keys.rank_from_sorted_order(*at, sorted_keys, symbols.count() as usize)? {
                continue;
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { keys.rank(*at, symbols, None) }?;
    }
    Ok(keys)
}

/// Rejects unsupported `Spec` combinations before creating or renewing an operator.
fn check_spec(spec: &Spec) -> KernelResult<()> {
    if spec.is_reversed
        && (spec.drivers > 1
            || spec.limit.rows != u64::MAX
            || spec.skip_first > 0
            || spec.skip_last > 0)
    {
        return Err(KernelError::invalid(
            "reversed rows of drivers, or under a LIMIT",
        ));
    }
    for column in spec.columns {
        non_negative(column.column as i64, "column")?;
    }
    Ok(())
}

/// The reference of row `row` of `group`, after which `rows` more may follow.
fn reference(group: u64, row: u64, rows: usize) -> KernelResult<u64> {
    if group >> (u64::BITS - ROW_BITS) != 0 || row.saturating_add(rows as u64) > ROW_MASK {
        return Err(KernelError::invalid(format!(
            "a sort refers to no row {row} of group {group}"
        )));
    }
    Ok(group << ROW_BITS | row)
}

#[cold]
fn broken() -> KernelError {
    KernelError::invalid("a sort goes on after a push that failed halfway")
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum BarPrefilterKind {
    Int64,
    Int32,
    Int16,
    Int8,
    Float32,
    Float64,
}

#[derive(Copy, Clone)]
struct BarPrefilterSpec {
    kind: BarPrefilterKind,
    bits: usize,
    dir: Direction,
    absent_raw: u64,
}

impl BarPrefilterSpec {
    fn from_key(key: &Key) -> Option<Self> {
        if key.offset != 0 {
            return None;
        }
        match (key.kind, key.ty.tag()) {
            (Kind::Signed, tag::LONG | tag::TIMESTAMP | tag::DATE) => Some(Self {
                kind: BarPrefilterKind::Int64,
                bits: 64,
                dir: Direction::of(key, 64, 1 << 63),
                absent_raw: i64::MIN as u64,
            }),
            (Kind::Signed, tag::INT) => Some(Self {
                kind: BarPrefilterKind::Int32,
                bits: 32,
                dir: Direction::of(key, 32, 1 << 31),
                absent_raw: i32::MIN as u32 as u64,
            }),
            (Kind::Signed, tag::SHORT) => Some(Self {
                kind: BarPrefilterKind::Int16,
                bits: 16,
                dir: Direction::of(key, 16, 1 << 15),
                absent_raw: 0,
            }),
            (Kind::Signed, tag::BYTE) => Some(Self {
                kind: BarPrefilterKind::Int8,
                bits: 8,
                dir: Direction::of(key, 8, 1 << 7),
                absent_raw: 0,
            }),
            (Kind::Unsigned, tag::IPV4) => Some(Self {
                kind: BarPrefilterKind::Int32,
                bits: 32,
                dir: Direction::of(key, 32, 0),
                absent_raw: 0,
            }),
            (Kind::Float, tag::FLOAT) => Some(Self {
                kind: BarPrefilterKind::Float32,
                bits: 32,
                dir: Direction::of(key, 32, 0),
                absent_raw: 0,
            }),
            (Kind::Double, tag::DOUBLE) => Some(Self {
                kind: BarPrefilterKind::Float64,
                bits: 64,
                dir: Direction::of(key, 64, 0),
                absent_raw: 0,
            }),
            _ => None,
        }
    }

    fn is_compatible_col_type(self, key_ty: SqlType, col_ty: SqlType) -> bool {
        if col_ty == key_ty {
            return true;
        }
        matches!(
            (col_ty.tag(), key_ty.tag()),
            (tag::LONG, tag::TIMESTAMP | tag::DATE) | (tag::TIMESTAMP | tag::DATE, tag::LONG)
        )
    }

    fn encode_absent(self) -> u64 {
        // For Float32/Float64, NaN maps to pre-direction key 0 (matching `sort/encode.rs`).
        self.dir.word(self.absent_raw)
    }
}

#[inline(always)]
unsafe fn read_u64x8_unaligned(ptr: *const u8) -> u64x8 {
    // SAFETY: caller guarantees at least 64 readable bytes at `ptr`.
    u64x8::from_array(unsafe { (ptr as *const [u64; 8]).read_unaligned() })
}

#[inline(always)]
unsafe fn read_u32x16_unaligned(ptr: *const u8) -> u32x16 {
    // SAFETY: caller guarantees at least 64 readable bytes at `ptr`.
    u32x16::from_array(unsafe { (ptr as *const [u32; 16]).read_unaligned() })
}

#[inline(always)]
unsafe fn read_u16x32_unaligned(ptr: *const u8) -> u16x32 {
    // SAFETY: caller guarantees at least 64 readable bytes at `ptr`.
    u16x32::from_array(unsafe { (ptr as *const [u16; 32]).read_unaligned() })
}

#[inline(always)]
unsafe fn read_u8x64_unaligned(ptr: *const u8) -> u8x64 {
    // SAFETY: caller guarantees at least 64 readable bytes at `ptr`.
    u8x64::from_array(unsafe { (ptr as *const [u8; 64]).read_unaligned() })
}

#[inline(always)]
fn encode_f32_scalar(v: u32) -> u32 {
    const EXPONENT: u32 = 0x7F80_0000;
    const SIGN_F32: u32 = 1 << 31;
    let v = if v == SIGN_F32 { 0 } else { v };
    let key = v ^ (((v as i32) >> 31) as u32 | SIGN_F32);
    if v & EXPONENT == EXPONENT {
        0
    } else {
        key
    }
}

#[inline(always)]
fn encode_f64_scalar(v: u64) -> u64 {
    const EXPONENT: u64 = 0x7FF0_0000_0000_0000;
    const SIGN_F64: u64 = 1 << 63;
    let v = if v == SIGN_F64 { 0 } else { v };
    let key = v ^ (((v as i64) >> 63) as u64 | SIGN_F64);
    if v & EXPONENT == EXPONENT {
        0
    } else {
        key
    }
}

#[inline(always)]
fn encode_f32_simd(x: u32x16) -> u32x16 {
    let v_zero = u32x16::splat(0);
    let v_sign = u32x16::splat(1u32 << 31);
    let v_exp = u32x16::splat(0x7F80_0000);
    let v_shift = std::simd::i32x16::splat(31);
    let v = x.simd_eq(v_sign).select(v_zero, x);
    let mask = (v.cast::<i32>() >> v_shift).cast::<u32>() | v_sign;
    let enc = v ^ mask;
    (v & v_exp).simd_eq(v_exp).select(v_zero, enc)
}

#[inline(always)]
fn encode_f64_simd(x: u64x8) -> u64x8 {
    let v_zero = u64x8::splat(0);
    let v_sign = u64x8::splat(1u64 << 63);
    let v_exp = u64x8::splat(0x7FF0_0000_0000_0000);
    let v_shift = std::simd::i64x8::splat(63);
    let v = x.simd_eq(v_sign).select(v_zero, x);
    let mask = (v.cast::<i64>() >> v_shift).cast::<u64>() | v_sign;
    let enc = v ^ mask;
    (v & v_exp).simd_eq(v_exp).select(v_zero, enc)
}

struct BarPrefilterScan<'a, const IS_FIRST: bool> {
    kind: BarPrefilterKind,
    bytes: &'a [u8],
    rows: usize,
    flip: u64,
    step: u64,
    bar_key: u64,
    out: &'a mut [u32],
}

impl<const IS_FIRST: bool> SimdTask for BarPrefilterScan<'_, IS_FIRST> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { kind, bytes, rows, flip, step, bar_key, out } = self;
        let ptr = bytes.as_ptr();
        let mut list = RowList::from_row(0, out);
        let full = rows & !31;

        match kind {
            BarPrefilterKind::Int64 => {
                let v_flip = u64x8::splat(flip);
                let v_step = u64x8::splat(step);
                let v_bar = u64x8::splat(bar_key);
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 8`.
                    let (x0, x1, x2, x3) = unsafe {
                        let b = ptr.add(i * 8);
                        (
                            read_u64x8_unaligned(b),
                            read_u64x8_unaligned(b.add(64)),
                            read_u64x8_unaligned(b.add(128)),
                            read_u64x8_unaligned(b.add(192)),
                        )
                    };
                    let k0 = (x0 ^ v_flip) + v_step;
                    let k1 = (x1 ^ v_flip) + v_step;
                    let k2 = (x2 ^ v_flip) + v_step;
                    let k3 = (x3 ^ v_flip) + v_step;
                    let (m0, m1, m2, m3) = if IS_FIRST {
                        (
                            k0.simd_le(v_bar),
                            k1.simd_le(v_bar),
                            k2.simd_le(v_bar),
                            k3.simd_le(v_bar),
                        )
                    } else {
                        (
                            k0.simd_ge(v_bar),
                            k1.simd_ge(v_bar),
                            k2.simd_ge(v_bar),
                            k3.simd_ge(v_bar),
                        )
                    };
                    if has_any((m0 | m1) | (m2 | m3)) {
                        let bits = m0.to_bitmask()
                            | (m1.to_bitmask() << 8)
                            | (m2.to_bitmask() << 16)
                            | (m3.to_bitmask() << 24);
                        list.put(simd, bits, i);
                    }
                    i += 32;
                }
                if full < rows {
                    let mut tail_bits = 0u64;
                    let mut r = full;
                    while r < rows {
                        // SAFETY: `r < rows` and `bytes.len() >= rows * 8`.
                        let v = unsafe { (ptr.add(r * 8) as *const u64).read_unaligned() };
                        let k = (v ^ flip).wrapping_add(step);
                        let hit = if IS_FIRST { k <= bar_key } else { k >= bar_key };
                        tail_bits |= (hit as u64) << (r - full);
                        r += 1;
                    }
                    if tail_bits != 0 {
                        list.put(simd, tail_bits, full);
                    }
                }
            }
            BarPrefilterKind::Int32 => {
                let f32_mask = flip as u32;
                let s32_mask = step as u32;
                let b32 = bar_key as u32;
                let v_flip = u32x16::splat(f32_mask);
                let v_step = u32x16::splat(s32_mask);
                let v_bar = u32x16::splat(b32);
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 4`.
                    let (x0, x1) = unsafe {
                        let b = ptr.add(i * 4);
                        (read_u32x16_unaligned(b), read_u32x16_unaligned(b.add(64)))
                    };
                    let k0 = (x0 ^ v_flip) + v_step;
                    let k1 = (x1 ^ v_flip) + v_step;
                    let (m0, m1) = if IS_FIRST {
                        (k0.simd_le(v_bar), k1.simd_le(v_bar))
                    } else {
                        (k0.simd_ge(v_bar), k1.simd_ge(v_bar))
                    };
                    if has_any(m0 | m1) {
                        let bits = m0.to_bitmask() | (m1.to_bitmask() << 16);
                        list.put(simd, bits, i);
                    }
                    i += 32;
                }
                if full < rows {
                    let mut tail_bits = 0u64;
                    let mut r = full;
                    while r < rows {
                        // SAFETY: `r < rows` and `bytes.len() >= rows * 4`.
                        let v = unsafe { (ptr.add(r * 4) as *const u32).read_unaligned() };
                        let k = (v ^ f32_mask).wrapping_add(s32_mask);
                        let hit = if IS_FIRST { k <= b32 } else { k >= b32 };
                        tail_bits |= (hit as u64) << (r - full);
                        r += 1;
                    }
                    if tail_bits != 0 {
                        list.put(simd, tail_bits, full);
                    }
                }
            }
            BarPrefilterKind::Int16 => {
                let f16_mask = flip as u16;
                let s16_mask = step as u16;
                let b16 = bar_key as u16;
                let v_flip = u16x32::splat(f16_mask);
                let v_step = u16x32::splat(s16_mask);
                let v_bar = u16x32::splat(b16);
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 2`.
                    let x0 = unsafe { read_u16x32_unaligned(ptr.add(i * 2)) };
                    let k0 = (x0 ^ v_flip) + v_step;
                    let m0 = if IS_FIRST {
                        k0.simd_le(v_bar)
                    } else {
                        k0.simd_ge(v_bar)
                    };
                    if has_any(m0) {
                        list.put(simd, m0.to_bitmask(), i);
                    }
                    i += 32;
                }
                if full < rows {
                    let mut tail_bits = 0u64;
                    let mut r = full;
                    while r < rows {
                        // SAFETY: `r < rows` and `bytes.len() >= rows * 2`.
                        let v = unsafe { (ptr.add(r * 2) as *const u16).read_unaligned() };
                        let k = (v ^ f16_mask).wrapping_add(s16_mask);
                        let hit = if IS_FIRST { k <= b16 } else { k >= b16 };
                        tail_bits |= (hit as u64) << (r - full);
                        r += 1;
                    }
                    if tail_bits != 0 {
                        list.put(simd, tail_bits, full);
                    }
                }
            }
            BarPrefilterKind::Int8 => {
                let f8_mask = flip as u8;
                let s8_mask = step as u8;
                let b8 = bar_key as u8;
                let v_flip = u8x64::splat(f8_mask);
                let v_step = u8x64::splat(s8_mask);
                let v_bar = u8x64::splat(b8);
                let full64 = rows & !63;
                let mut i = 0usize;
                while i < full64 {
                    // SAFETY: `i + 64 <= rows` and `bytes.len() >= rows`.
                    let x0 = unsafe { read_u8x64_unaligned(ptr.add(i)) };
                    let k0 = (x0 ^ v_flip) + v_step;
                    let m0 = if IS_FIRST {
                        k0.simd_le(v_bar)
                    } else {
                        k0.simd_ge(v_bar)
                    };
                    if has_any(m0) {
                        list.put(simd, m0.to_bitmask(), i);
                    }
                    i += 64;
                }
                if full64 < rows {
                    let mut tail_bits = 0u64;
                    let mut r = full64;
                    while r < rows {
                        // SAFETY: `r < rows` and `bytes.len() >= rows`.
                        let v = unsafe { *ptr.add(r) };
                        let k = (v ^ f8_mask).wrapping_add(s8_mask);
                        let hit = if IS_FIRST { k <= b8 } else { k >= b8 };
                        tail_bits |= (hit as u64) << (r - full64);
                        r += 1;
                    }
                    if tail_bits != 0 {
                        list.put(simd, tail_bits, full64);
                    }
                }
            }
            BarPrefilterKind::Float32 => {
                let f32_mask = flip as u32;
                let s32_mask = step as u32;
                let b32 = bar_key as u32;
                let v_flip = u32x16::splat(f32_mask);
                let v_step = u32x16::splat(s32_mask);
                let v_bar = u32x16::splat(b32);
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 4`.
                    let (x0, x1) = unsafe {
                        let b = ptr.add(i * 4);
                        (read_u32x16_unaligned(b), read_u32x16_unaligned(b.add(64)))
                    };
                    let k0 = (encode_f32_simd(x0) ^ v_flip) + v_step;
                    let k1 = (encode_f32_simd(x1) ^ v_flip) + v_step;
                    let (m0, m1) = if IS_FIRST {
                        (k0.simd_le(v_bar), k1.simd_le(v_bar))
                    } else {
                        (k0.simd_ge(v_bar), k1.simd_ge(v_bar))
                    };
                    if has_any(m0 | m1) {
                        let bits = m0.to_bitmask() | (m1.to_bitmask() << 16);
                        list.put(simd, bits, i);
                    }
                    i += 32;
                }
                if full < rows {
                    let mut tail_bits = 0u64;
                    let mut r = full;
                    while r < rows {
                        // SAFETY: `r < rows` and `bytes.len() >= rows * 4`.
                        let v = unsafe { (ptr.add(r * 4) as *const u32).read_unaligned() };
                        let k = (encode_f32_scalar(v) ^ f32_mask).wrapping_add(s32_mask);
                        let hit = if IS_FIRST { k <= b32 } else { k >= b32 };
                        tail_bits |= (hit as u64) << (r - full);
                        r += 1;
                    }
                    if tail_bits != 0 {
                        list.put(simd, tail_bits, full);
                    }
                }
            }
            BarPrefilterKind::Float64 => {
                let v_flip = u64x8::splat(flip);
                let v_step = u64x8::splat(step);
                let v_bar = u64x8::splat(bar_key);
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 8`.
                    let (x0, x1, x2, x3) = unsafe {
                        let b = ptr.add(i * 8);
                        (
                            read_u64x8_unaligned(b),
                            read_u64x8_unaligned(b.add(64)),
                            read_u64x8_unaligned(b.add(128)),
                            read_u64x8_unaligned(b.add(192)),
                        )
                    };
                    let k0 = (encode_f64_simd(x0) ^ v_flip) + v_step;
                    let k1 = (encode_f64_simd(x1) ^ v_flip) + v_step;
                    let k2 = (encode_f64_simd(x2) ^ v_flip) + v_step;
                    let k3 = (encode_f64_simd(x3) ^ v_flip) + v_step;
                    let (m0, m1, m2, m3) = if IS_FIRST {
                        (
                            k0.simd_le(v_bar),
                            k1.simd_le(v_bar),
                            k2.simd_le(v_bar),
                            k3.simd_le(v_bar),
                        )
                    } else {
                        (
                            k0.simd_ge(v_bar),
                            k1.simd_ge(v_bar),
                            k2.simd_ge(v_bar),
                            k3.simd_ge(v_bar),
                        )
                    };
                    if has_any((m0 | m1) | (m2 | m3)) {
                        let bits = m0.to_bitmask()
                            | (m1.to_bitmask() << 8)
                            | (m2.to_bitmask() << 16)
                            | (m3.to_bitmask() << 24);
                        list.put(simd, bits, i);
                    }
                    i += 32;
                }
                if full < rows {
                    let mut tail_bits = 0u64;
                    let mut r = full;
                    while r < rows {
                        // SAFETY: `r < rows` and `bytes.len() >= rows * 8`.
                        let v = unsafe { (ptr.add(r * 8) as *const u64).read_unaligned() };
                        let k = (encode_f64_scalar(v) ^ flip).wrapping_add(step);
                        let hit = if IS_FIRST { k <= bar_key } else { k >= bar_key };
                        tail_bits |= (hit as u64) << (r - full);
                        r += 1;
                    }
                    if tail_bits != 0 {
                        list.put(simd, tail_bits, full);
                    }
                }
            }
        }
        list.count()
    }
}
