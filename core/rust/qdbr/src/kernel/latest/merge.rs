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

//! What the drivers of a LATEST ON found, made one: threads bring the keys together by
//! partition and order the rows of the output.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::held::shared;
use crate::kernel::key_columns::{hash_rows, StoredKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::latest::driver::LatestDriver;
use crate::kernel::latest::order::{merged, sorted, OutputRow, Run};
use crate::kernel::latest::shared::SharedTable;
use crate::kernel::latest::spec::{LatestSpec, Newness, Order};
use crate::kernel::latest::symbols::{Keys, Symbols};
use crate::kernel::latest::table::{key_size, rank_of, Found, Head, HeadLayout, SymbolHead, Table};
use crate::kernel::lists::{pop, Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::progress::Progress;
use crate::kernel::rounds::{lock, Next, Round, Rounds};
use crate::kernel::row_store::{
    copy_row, FailedCells, Kept, RowArray, RowBatch, RowBuffer, RowLayout, RowRun,
};
use crate::kernel::simd::{Tier, CHUNK};
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::mem::offset_of;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// The rows that a task orders, and the most that a part of the output has.
const TASK_ROWS: usize = 16 * BATCH_ROWS;
/// The rows of an ordered run for each of which the plan of a round reads one.
const SAMPLE_ROWS: usize = TASK_ROWS / 16;
/// How many times the bytes that the drivers hold in tables of their own have to be free before
/// one of them adds more: twice for all of these to grow at once, see [`Table::size`], and three
/// times for the table that takes their rows, which grows while it still has its old memory.
const ROOM: usize = 5;
/// The part of the query's memory limit that the tables may take for texts and in arrays of keys
/// before they need it, and as much for the windows of the drivers.
const AHEAD_SHARE: usize = 16;
/// What a driver has for each row of its window besides the values.
const DRIVER_ROW_BYTES: usize = 120;
/// The bytes of kept rows from which they lie outside the caches.
const FAR_BYTES: usize = 1 << 20;
/// Per-driver soft memory budget (unlimited mode) before switching multi-driver hash LATEST ON
/// to [`SharedTable`], preventing `W * G` table duplication while keeping low-cardinality local.
const SOFT_LOCAL_PER_DRIVER_BYTES: usize = 512 << 10;
const SOFT_LOCAL_MIN_BYTES: usize = 2 << 20;
const SOFT_LOCAL_MAX_BYTES: usize = 8 << 20;

/// The rows that a driver found: `None` once they are elsewhere, or an error that left them
/// broken.
pub(super) type Place = Mutex<KernelResult<Option<Found>>>;

/// What a driver leaves for the merge.
struct Source {
    found: Found,
    /// Where the rows lie: in one run, when they have keys.
    runs: AcVec<RowRun>,
}

/// The row of a key. On the way to its partition it lies behind the key: the bytes of the head, and
/// then the address.
#[derive(Copy, Clone)]
struct Entry {
    head: Head,
    /// The address of the row.
    row: u64,
}

impl Claim for Entry {}

/// What a thread needs to bring the keys of a partition together.
pub(super) struct Merger {
    keys: KeyMap,
    stored: StoredKeys,
    numbers: AcVec<u32>,
    /// By the number of a key.
    latest: AcVec<Entry>,
}

/// What the tasks of the rounds do.
enum Task {
    /// Spreads the keys of the driver, each with its [`Entry`], over the partitions.
    Spread(usize),
    /// Finds the latest row of each key of a partition.
    Group(AcVec<RowBuffer>),
    /// Orders some of the rows that a driver found.
    Sort(AcVec<RowRun>),
    /// Extracts and sorts `(!rank, order)` pairs for `self.runs[at]` under `Order::Listed`.
    RankListed(usize),
    /// Filters `self.runs[at]` in-place order to rows with `(!rank, order) <= cutoff`.
    FilterListed(usize, (u64, u64)),
    /// Orders the rows of all runs whose place in the output lies in the range.
    Order(Option<u64>, Option<u64>),
}

/// What a task returns.
enum Done {
    Spread(Spread),
    Run(Run),
    Ranked(AcVec<(u64, u64)>),
}

#[derive(Copy, Clone)]
enum Step {
    Spread,
    Sort,
    RankListed,
    FilterListed,
    Order,
}

/// Reusable merge scratch buffers kept across executions of a kept [`Latest`].
struct MergeScratch {
    source_runs: AcVec<RowRun>,
    run: Run,
    runs: AcVec<Run>,
    parts: AcVec<(usize, Range<usize>)>,
}

impl MergeScratch {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            source_runs: AcVec::new_in(allocator.clone()),
            run: AcVec::new_in(allocator.clone()),
            runs: AcVec::new_in(allocator.clone()),
            parts: AcVec::new_in(allocator.clone()),
        }
    }
}

impl Renew for MergeScratch {
    fn renew(&mut self, excess: &mut Excess) {
        self.source_runs.renew(excess);
        self.run.renew(excess);
        self.runs.renew(excess);
        self.parts.renew(excess);
    }
}

/// The merge between its first round and the last one.
struct Merge {
    /// The steps that are left, each of which may need a round.
    steps: std::array::IntoIter<Step, 5>,
    round: Round<Task, Done>,
    partitioning: Partitioning,
    sources: AcVec<Source>,
    spreads: AcVec<Spread>,
    runs: AcVec<Run>,
    ranked: AcVec<AcVec<(u64, u64)>>,
    spare_run: Run,
    spare_parts: AcVec<(usize, Range<usize>)>,
}

/// The rows of the output.
struct Merged {
    runs: AcVec<Run>,
    /// The rows of each part: some of a run.
    parts: AcVec<(usize, Range<usize>)>,
    rows: usize,
    /// The cells of all rows that failed, and what the rows point at.
    failed: FailedCells,
    sources: AcVec<Source>,
}

/// The memory of the tables that the drivers of a query with a limit have of their own. A driver
/// asks for it before it takes any: when all of them grow at the same moment, it is too late to
/// find out that there is none.
struct Room {
    allocator: QdbAllocator,
    /// The most drivers that the execution has.
    drivers: usize,
    /// What they take besides at most.
    spare: usize,
    /// Whether this tracks a hard `query_limit` (requiring pre-write `reserve`) vs an unlimited
    /// soft cap that switches high-cardinality multi-driver runs to `SharedTable`.
    is_hard_limit: bool,
    /// Total local-table byte cap across all drivers before switching to `SharedTable` when
    /// `!is_hard_limit`.
    soft_limit: usize,
    /// The bytes that they hold, see [`Table::size`], or are about to write.
    held: AtomicUsize,
}

#[cfg(test)]
type Hook = Box<dyn Fn(&Latest) + Send + Sync>;

/// A LATEST ON in one execution. Its drivers keep the latest row of each key that they get,
/// see [`LatestDriver`]; then threads run the tasks of each round, and then any thread reads
/// any part with a [`LatestReader`].
pub struct Latest {
    pub(super) spec: Arc<LatestSpec, QdbAllocator>,
    /// The rows that the drivers keep.
    pub(super) layout: RowLayout,
    /// The most drivers that the execution has.
    drivers: usize,
    /// The rows of a batch that a driver takes through its steps at once.
    pub(super) window: usize,
    /// For keys that are symbols of a table which comes newest first.
    pub(super) symbols: Option<Symbols>,
    rounds: Rounds<Source, Merge, Merged>,
    /// What each driver found.
    places: Mutex<AcVec<Arc<Place, QdbAllocator>>>,
    /// Reusable place handle for the kept first driver across executions.
    spare_place: Mutex<Option<Arc<Place, QdbAllocator>>>,
    /// Reusable merge/output buffers kept across executions.
    scratch: Mutex<MergeScratch>,
    /// The table that all drivers write to, once they do.
    shared: OnceLock<Box<SharedTable, QdbAllocator>>,
    /// Why a driver has not all of its rows.
    failure: OnceLock<KernelError>,
    /// `None` when they never do.
    room: Option<Room>,
    /// Allocator of this execution.
    allocator: QdbAllocator,
    /// Runs before a driver writes to its own table, which has the memory for that.
    #[cfg(test)]
    pub(super) before_write: Option<Hook>,
}

// SAFETY: raw pointers of the parts lead into memory they own, and the methods say which
// calls may overlap.
unsafe impl Send for Latest {}
// SAFETY: as above.
unsafe impl Sync for Latest {}

impl Room {
    fn new(
        spec: &LatestSpec,
        layout: &RowLayout,
        drivers: usize,
        window: usize,
        limit: usize,
        allocator: &QdbAllocator,
    ) -> Self {
        let row = DRIVER_ROW_BYTES + key_size(spec, layout);
        Self {
            allocator: allocator.clone(),
            drivers,
            spare: drivers * window * row + limit / AHEAD_SHARE,
            is_hard_limit: true,
            soft_limit: usize::MAX,
            held: AtomicUsize::new(0),
        }
    }

    fn soft(drivers: usize, allocator: &QdbAllocator) -> Self {
        let soft_limit = drivers
            .saturating_mul(SOFT_LOCAL_PER_DRIVER_BYTES)
            .clamp(SOFT_LOCAL_MIN_BYTES, SOFT_LOCAL_MAX_BYTES);
        Self {
            allocator: allocator.clone(),
            drivers,
            spare: 0,
            is_hard_limit: false,
            soft_limit,
            held: AtomicUsize::new(0),
        }
    }

    /// Counts `bytes` for a driver, for which `counted` stands until now.
    fn count(&self, counted: &mut usize, bytes: usize) -> usize {
        // the sum wraps around as the difference does
        let more = bytes.wrapping_sub(std::mem::replace(counted, bytes));
        self.held
            .fetch_add(more, Ordering::Relaxed)
            .wrapping_add(more)
    }
}

impl Renew for Latest {
    fn renew(&mut self, excess: &mut Excess) {
        self.shared.take();
        self.failure.take();
        self.room = None;
        if let Ok(places) = self.places.get_mut() {
            places.clear();
            places.renew(excess);
        }
        if let Ok(spare) = self.spare_place.get_mut() {
            if excess.takes(size_of::<Place>()) {
                *spare = None;
            }
        }
        if let Ok(scratch) = self.scratch.get_mut() {
            scratch.renew(excess);
        }
        self.rounds.renew_sources(excess, &self.allocator);
        if let Some(symbols) = &mut self.symbols {
            symbols.renew(excess);
        }
    }
}

impl Latest {
    /// A LATEST ON over rows of any keys, with at most `drivers` drivers.
    pub fn new(
        spec: Arc<LatestSpec, QdbAllocator>,
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let head = HeadLayout::of(&spec).size();
        let mut latest = Self::with_head(spec, head, None, drivers, allocator)?;
        latest.configure_room(drivers);
        Ok(latest)
    }

    /// A LATEST ON over an input that comes newest first and whose keys are symbols, or pairs
    /// and more of them. The input ends as soon as all of `keys` have a row.
    pub fn of_symbols(
        spec: Arc<LatestSpec, QdbAllocator>,
        keys: &Keys,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        validate_symbols(&spec, keys)?;
        let symbols = Some(Symbols::new(keys, spec.order, allocator)?);
        Self::with_head(spec, size_of::<SymbolHead>(), symbols, 1, allocator)
    }

    /// Reopens a kept execution for another run, reusing its layout, symbol array, and places.
    pub fn reopen(
        &mut self,
        spec: Arc<LatestSpec, QdbAllocator>,
        keys: Option<&Keys>,
        drivers: usize,
    ) -> KernelResult<()> {
        let allocator = self.allocator.clone();
        self.shared.take();
        self.failure.take();
        self.rounds.renew_sources(&mut Excess::new(0), &allocator);
        self.drivers = drivers.max(1);
        if let Ok(places) = self.places.get_mut() {
            places.clear();
        }
        let same_spec = Arc::ptr_eq(&self.spec, &spec);
        match keys {
            Some(keys) => {
                validate_symbols(&spec, keys)?;
                if !same_spec || self.symbols.is_none() {
                    self.layout = spec.layout(size_of::<SymbolHead>(), &allocator)?;
                }
                self.spec = spec;
                self.window = BATCH_ROWS;
                self.room = None;
                match &mut self.symbols {
                    Some(symbols) => symbols.reopen(keys, self.spec.order)?,
                    none => *none = Some(Symbols::new(keys, self.spec.order, &allocator)?),
                }
            }
            None => {
                if !same_spec || self.symbols.is_some() {
                    self.layout = spec.layout(HeadLayout::of(&spec).size(), &allocator)?;
                }
                self.spec = spec;
                self.symbols = None;
                self.configure_room(drivers);
            }
        }
        Ok(())
    }

    /// Gives the kept driver's rows back and clears execution state at release time.
    pub fn recycle(&mut self, driver: Option<&mut LatestDriver>) {
        let mut kept_sources = AcVec::new_in(self.allocator.clone());
        let mut driver_spare = None;
        let driver_alloc = driver.as_ref().map(|d| d.allocator().clone());
        let is_shared = self.shared.get().is_some();
        if let Some(mut merged) = self.rounds.renew(AcVec::new_in(self.allocator.clone())) {
            if let Ok(scratch) = self.scratch.get_mut() {
                if merged.parts.allocator().shares_accounts(&self.allocator)
                    && merged.parts.capacity() > scratch.parts.capacity()
                {
                    merged.parts.clear();
                    scratch.parts = merged.parts;
                }
                while let Some(mut run) = pop(&mut merged.runs) {
                    if run.allocator().shares_accounts(&self.allocator)
                        && run.capacity() > scratch.run.capacity()
                    {
                        run.clear();
                        scratch.run = run;
                    }
                }
                if merged.runs.allocator().shares_accounts(&self.allocator)
                    && merged.runs.capacity() > scratch.runs.capacity()
                {
                    scratch.runs = merged.runs;
                }
                while let Some(mut source) = pop(&mut merged.sources) {
                    if source.runs.allocator().shares_accounts(&self.allocator)
                        && source.runs.capacity() > scratch.source_runs.capacity()
                    {
                        source.runs.clear();
                        scratch.source_runs = source.runs;
                    }
                    if !is_shared
                        && driver_spare.is_none()
                        && driver_alloc.as_ref().is_some_and(|alloc| {
                            source
                                .found
                                .kept()
                                .failed
                                .allocator()
                                .shares_accounts(alloc)
                        })
                    {
                        driver_spare = Some(source.found);
                    }
                }
                if merged.sources.allocator().shares_accounts(&self.allocator) {
                    kept_sources = merged.sources;
                }
            }
        }
        if let Some(driver) = driver {
            driver.take_recycled(&self.spec, driver_spare);
        }
        self.shared.take();
        self.failure.take();
        self.room = None;
        if let Ok(places) = self.places.get_mut() {
            if let Ok(spare) = self.spare_place.get_mut() {
                if spare.is_none() {
                    while let Some(place) = pop(places) {
                        if Arc::strong_count(&place) == 1
                            && Arc::allocator(&place).shares_accounts(&self.allocator)
                        {
                            if let Ok(mut guard) = place.lock() {
                                *guard = Ok(None);
                            }
                            *spare = Some(place);
                            break;
                        }
                    }
                }
            }
            places.clear();
        }
        drop(self.rounds.renew(kept_sources));
    }

    fn configure_room(&mut self, drivers: usize) {
        let limit = self.allocator.query_limit();
        let window = limit.map_or(BATCH_ROWS, |limit| {
            let rows = limit / AHEAD_SHARE / drivers.max(1) / DRIVER_ROW_BYTES;
            rows.next_multiple_of(CHUNK).clamp(CHUNK, BATCH_ROWS)
        });
        let room = if drivers <= 1 {
            None
        } else {
            match limit {
                Some(limit) => Some(Room::new(
                    &self.spec,
                    &self.layout,
                    drivers,
                    window,
                    limit,
                    &self.allocator,
                )),
                None => Some(Room::soft(drivers, &self.allocator)),
            }
        };
        self.window = window;
        self.room = room;
    }

    fn with_head(
        spec: Arc<LatestSpec, QdbAllocator>,
        head: usize,
        symbols: Option<Symbols>,
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            layout: spec.layout(head, allocator)?,
            drivers: drivers.max(1),
            window: BATCH_ROWS,
            symbols,
            rounds: Rounds::new(allocator),
            places: Mutex::new(AcVec::new_in(allocator.clone())),
            spare_place: Mutex::new(None),
            scratch: Mutex::new(MergeScratch::new(allocator)),
            shared: OnceLock::new(),
            failure: OnceLock::new(),
            room: None,
            allocator: allocator.clone(),
            #[cfg(test)]
            before_write: None,
            spec,
        })
    }

    /// A place for what another driver finds. `spare`: what an execution before had there, see
    /// [`Latest::take_spare`].
    pub(super) fn add_place(
        &self,
        spare: Option<(Arc<LatestSpec, QdbAllocator>, Found)>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Arc<Place, QdbAllocator>> {
        let mut places = lock(&self.places)?;
        let tables = self
            .room
            .as_ref()
            .filter(|room| room.is_hard_limit)
            .map_or(1, |room| room.drivers);
        let spare = spare.and_then(|(spec, found)| {
            let is_same_mode = self.symbols.is_some() == matches!(found, Found::Symbols { .. });
            (Arc::ptr_eq(&spec, &self.spec) && is_same_mode).then_some(found)
        });
        let found = match (&self.symbols, self.shared.get(), spare) {
            (None, Some(_), _) => None,
            (.., Some(mut found)) => {
                if let Found::Keys(table) = &mut found {
                    table.share_limit(tables);
                }
                Some(found)
            }
            (Some(_), ..) => Some(Found::Symbols {
                rows: RowBuffer::new(allocator),
                kept: Kept::new(allocator),
            }),
            (None, ..) => {
                let table = Table::new(&self.spec, &self.layout, tables, allocator)?;
                Some(Found::Keys(Box::try_new_in(table, allocator.clone())?))
            }
        };
        let place = match lock(&self.spare_place)?.take() {
            Some(place) => {
                *lock(&place)? = Ok(found);
                place
            }
            None => shared(Mutex::new(Ok(found)), &self.allocator)?,
        };
        places.push(Arc::clone(&place))?;
        Ok(place)
    }

    /// What the driver with `allocator` had in its place, once the execution ended.
    pub(super) fn take_spare(&mut self, allocator: &QdbAllocator) -> Option<Found> {
        if self.shared.get().is_some() {
            return None;
        }
        let merged = self.rounds.renew(AcVec::new_in(self.allocator.clone()))?;
        let is_own = |own: &Source| {
            own.found
                .kept()
                .failed
                .allocator()
                .shares_accounts(allocator)
        };
        let mut sources = merged.sources;
        while let Some(source) = pop(&mut sources) {
            if is_own(&source) {
                return Some(source.found);
            }
        }
        None
    }

    /// Whether a driver has to [`reserve`](Latest::reserve) memory before writing under a hard
    /// query memory limit. Unlimited runs skip `most_bytes()` and check the soft cap after write.
    pub(super) fn has_hard_limit(&self) -> bool {
        self.room.as_ref().is_some_and(|room| room.is_hard_limit)
    }

    fn activate_shared(&self, room: &Room) -> KernelResult<()> {
        let _places = lock(&self.places)?;
        if self.shared.get().is_none() {
            let shared = Box::try_new_in(
                SharedTable::new(self, room.drivers, room.spare, &room.allocator)?,
                room.allocator.clone(),
            )?;
            // no one else sets it, for want of the lock
            let _ = self.shared.set(shared);
        }
        Ok(())
    }

    /// Whether a driver may add rows of at most `more` bytes to its own, of which the execution
    /// counts `counted`. Otherwise all drivers share a table from now on, as all may have the
    /// same keys.
    pub(super) fn reserve(&self, counted: &mut usize, more: usize) -> KernelResult<bool> {
        let Some(room) = self.room.as_ref().filter(|r| r.is_hard_limit) else {
            return Ok(true);
        };
        let bytes = *counted + more;
        let held = room.count(counted, bytes);
        if room.allocator.has_room(ROOM * held + room.spare) {
            return Ok(true);
        }
        self.activate_shared(room)?;
        Ok(false)
    }

    /// Has `write` add the rows of a batch to those at `place`, that of the driver, or returns
    /// `None` when all drivers share a table. An error of `write` breaks the rows, and with them
    /// the query.
    pub(super) fn write<T>(
        &self,
        place: &Place,
        counted: &mut usize,
        write: impl FnOnce(&mut Found) -> KernelResult<T>,
    ) -> KernelResult<Option<T>> {
        #[cfg(test)]
        self.before_write.iter().for_each(|hook| hook(self));
        let mut should_share = false;
        let result = {
            let mut own = lock(place)?;
            let result = match &mut *own {
                Ok(Some(found)) => write(found).map(Some),
                Ok(None) => return Ok(None),
                Err(error) => Err(error.clone()),
            };
            if let Err(error) = &result {
                *own = Err(error.clone());
            }
            if let (Some(room), Ok(Some(Found::Keys(table)))) = (&self.room, &*own) {
                let bytes = table.size();
                if bytes != *counted {
                    let held = room.count(counted, bytes);
                    if !room.is_hard_limit && held > room.soft_limit {
                        should_share = true;
                    }
                }
            }
            result
        };
        if should_share {
            if let Some(room) = &self.room {
                // Soft cap is a pure performance/memory optimization: ignore transient OOM.
                let _ = self.activate_shared(room);
            }
        }
        result
    }

    #[cfg(test)]
    pub(super) fn is_shared(&self) -> bool {
        self.shared.get().is_some()
    }

    /// Where a row has its rank.
    fn rank_at(&self) -> u64 {
        match self.symbols {
            Some(_) => offset_of!(SymbolHead, rank) as u64,
            None => 0,
        }
    }

    /// See [`Room`].
    #[cfg(test)]
    pub(super) fn spare(&self) -> usize {
        self.room.as_ref().map_or(0, |room| room.spare)
    }

    /// The table that all drivers share, once they do.
    pub(super) fn shared(&self) -> KernelResult<Option<&SharedTable>> {
        let shared = self.shared.get().map(Box::as_ref);
        if let Some(shared) = shared {
            shared.gather(self, &self.places)?;
        }
        Ok(shared)
    }

    /// Has the query fail with `error`, as a driver lost rows of its input.
    pub(super) fn fail(&self, error: &KernelError) {
        // the first error is as good as any
        let _ = self.failure.set(error.clone());
    }

    /// Plans the next round, once every driver finished and every task of the last round
    /// ended, and returns its number of tasks, or 0 when the output is ready.
    pub fn next_round(&self) -> KernelResult<usize> {
        if let Some(error) = self.failure.get() {
            return Err(error.clone());
        }
        self.rounds.next(
            |mut sources| {
                let shared = self.shared()?;
                let places = lock(&self.places)?;
                let mut scratch = lock(&self.scratch)?;
                let mut spare_source_runs = std::mem::replace(
                    &mut scratch.source_runs,
                    AcVec::new_in(self.allocator.clone()),
                );
                let spare_runs =
                    std::mem::replace(&mut scratch.runs, AcVec::new_in(self.allocator.clone()));
                let spare_run =
                    std::mem::replace(&mut scratch.run, AcVec::new_in(self.allocator.clone()));
                let spare_parts =
                    std::mem::replace(&mut scratch.parts, AcVec::new_in(self.allocator.clone()));
                drop(scratch);
                let mut add = |found: Found| {
                    let runs = if spare_source_runs.capacity() > 0
                        && found
                            .kept()
                            .failed
                            .allocator()
                            .shares_accounts(spare_source_runs.allocator())
                    {
                        std::mem::replace(
                            &mut spare_source_runs,
                            AcVec::new_in(self.allocator.clone()),
                        )
                    } else {
                        AcVec::new_in(found.kept().failed.allocator().clone())
                    };
                    Ok(sources.push(Source::new_with_runs(found, self.layout.stride(), runs)?)?)
                };
                for place in places.iter() {
                    if let Some(found) = take(place)? {
                        add(found)?;
                    }
                }
                if let Some(shared) = shared {
                    shared.take(add)?;
                }
                Merge::new(
                    &self.spec,
                    sources,
                    shared.is_some(),
                    self.drivers,
                    spare_runs,
                    spare_run,
                    spare_parts,
                )
            },
            |merge| merge.next_round(self),
        )
    }

    /// Runs the task `task` of the round with the memory of `driver`. All tasks may run at
    /// once, each runs once, and an error ends the merge.
    pub fn merge(&self, driver: &mut LatestDriver, task: usize) -> KernelResult<()> {
        self.rounds.run(|merge| merge.run(self, task, driver))
    }

    /// The number of parts of the output, which follow each other, once it is ready.
    pub fn parts(&self) -> KernelResult<usize> {
        Ok(self.rounds.result()?.parts.len())
    }
}

fn validate_symbols(spec: &LatestSpec, keys: &Keys) -> KernelResult<()> {
    let count = spec.key.columns.len();
    let mut types = spec.key.shape.columns().iter().take(count);
    if spec.newness != Newness::First
        || spec.order == Order::Keys
        || keys.symbols.len() != count
        || types.any(|part| part.ty.tag() != tag::SYMBOL)
    {
        return Err(KernelError::invalid(
            "a LATEST ON that has no array of symbols",
        ));
    }
    Ok(())
}

/// The bytes of a key and its entry on the way to a partition.
fn entry_size(spec: &LatestSpec) -> usize {
    spec.key.layout.stride() + HeadLayout::of(spec).size() + size_of::<u64>()
}

/// Takes the rows away from a place.
fn take(place: &Place) -> KernelResult<Option<Found>> {
    match &mut *lock(place)? {
        Ok(found) => Ok(found.take()),
        Err(error) => Err(error.clone()),
    }
}

impl Source {
    fn new_with_runs(
        mut found: Found,
        stride: usize,
        mut runs: AcVec<RowRun>,
    ) -> KernelResult<Self> {
        let is_limited = found.kept().failed.allocator().query_limit().is_some();
        runs.clear();
        match &mut found {
            Found::Symbols { rows, .. } => rows.runs(stride, &mut runs)?,
            Found::Keys(table) => {
                if is_limited {
                    // the merge needs memory for each row as well
                    table.rows.trim()?;
                }
                if is_limited || table.rows.len() > BATCH_ROWS {
                    table.keys.free_index();
                }
                table.name_failed()?;
                if !table.rows.is_empty() {
                    let start = table.rows.row(0) as *const u8;
                    runs.push(RowRun { start, rows: table.rows.len() })?;
                }
            }
        }
        Ok(Self { found, runs })
    }

    /// The key of each row.
    fn keys(&self) -> Option<&RowArray> {
        match &self.found {
            Found::Keys(table) => Some(table.keys.keys()).filter(|keys| !keys.is_empty()),
            Found::Symbols { .. } => None,
        }
    }

    /// Frees the keys of the rows, but not their texts.
    fn free_keys(&mut self) {
        if let Found::Keys(table) = &mut self.found {
            table.keys.free_keys();
        }
    }

    fn rows(&self) -> usize {
        self.runs.iter().map(|run| run.rows).sum()
    }
}

/// Those of the rows of `runs` that are still the latest of their keys, in their order.
///
/// # Safety
/// The drivers wrote the rows, whose layout is that of `latest`.
unsafe fn sort(latest: &Latest, runs: &[RowRun], allocator: &QdbAllocator) -> KernelResult<Run> {
    let own = AcVec::with_capacity_in(runs.iter().map(|run| run.rows).sum(), allocator.clone())?;
    // SAFETY: forwarded to the caller.
    unsafe { sort_into(latest, runs, own) }
}

/// As [`sort`], reusing `own`'s buffer.
///
/// # Safety
/// The drivers wrote the rows, whose layout is that of `latest`.
unsafe fn sort_into(latest: &Latest, runs: &[RowRun], mut own: Run) -> KernelResult<Run> {
    let (stride, heads) = (latest.layout.stride(), HeadLayout::of(&latest.spec));
    own.clear();
    own.reserve(runs.iter().map(|run| run.rows).sum())?;
    for run in runs {
        let rows = (0..run.rows).map(|at| run.start as u64 + (at * stride) as u64);
        match &latest.symbols {
            Some(symbols) => own.extend(rows.filter_map(|row| {
                // SAFETY: a row starts with a head, here and below.
                let head = unsafe { (row as *const SymbolHead).read() };
                let order = match latest.spec.order {
                    Order::Listed => symbols.rank(head.place) as u64,
                    _ => head.rank,
                };
                let is_newest = symbols.is_newest(head.place, head.newness);
                is_newest.then_some(OutputRow { order, row })
            }))?,
            None => own.extend(rows.map(|row| {
                let head = unsafe { heads.read(row) };
                OutputRow { order: head.order, row }
            }))?,
        }
    }
    Ok(sorted(own))
}

impl Merge {
    /// `is_apart`: no two sources have the same key.
    fn new(
        spec: &LatestSpec,
        mut sources: AcVec<Source>,
        is_apart: bool,
        drivers: usize,
        mut runs: AcVec<Run>,
        mut spare_run: Run,
        mut spare_parts: AcVec<(usize, Range<usize>)>,
    ) -> KernelResult<Self> {
        let allocator = sources.allocator().clone();
        runs.clear();
        spare_run.clear();
        spare_parts.clear();
        let mut steps = [
            Step::Spread,
            Step::Sort,
            Step::RankListed,
            Step::FilterListed,
            Step::Order,
        ]
        .into_iter();
        let count = sources.iter().filter_map(Source::keys).count();
        if is_apart || count < 2 {
            steps.next();
            let is_limited = allocator.query_limit().is_some();
            for source in sources.iter_mut() {
                if is_limited || source.rows() > BATCH_ROWS {
                    source.free_keys();
                }
            }
        }
        let keys = sources.iter().filter_map(Source::keys);
        let keys: usize = keys.map(RowArray::len).sum();
        let entry = entry_size(spec);
        let mut partitioning = Partitioning::new(keys as u64, entry, 0)?.for_rows(keys);
        if partitioning.bits > 0 {
            let bytes = (keys as u64).saturating_mul(entry as u64);
            let want = (bytes.div_ceil(1 << 18) as usize).max(drivers.next_power_of_two() * 2);
            let bits = (usize::BITS - want.saturating_sub(1).leading_zeros()).clamp(3, 10);
            partitioning.bits = partitioning.bits.min(bits);
        }
        Ok(Self {
            steps,
            round: Round::new(&allocator),
            partitioning,
            sources,
            spreads: AcVec::new_in(allocator.clone()),
            runs,
            ranked: AcVec::new_in(allocator),
            spare_run,
            spare_parts,
        })
    }

    /// Takes what the last round made, and plans the next one that has tasks.
    fn next_round(mut self, latest: &Latest) -> KernelResult<Next<Self, Merged>> {
        let Self { round, spreads, runs, ranked, .. } = &mut self;
        // the runs of the last step are cut from those before
        let mut ordered = AcVec::new_in(runs.allocator().clone());
        let mut any_filtered_runs = false;
        round.end(|done| {
            match done {
                Done::Spread(spread) => spreads.push(spread)?,
                Done::Run(run) if run.is_empty() => {
                    any_filtered_runs = true;
                }
                Done::Run(run) => {
                    any_filtered_runs = true;
                    ordered.push(run)?;
                }
                Done::Ranked(pairs) => {
                    if !pairs.is_empty() {
                        ranked.push(pairs)?;
                    }
                }
            }
            Ok(())
        })?;
        if any_filtered_runs {
            *runs = ordered;
        }
        while self.round.tasks() == 0 {
            match self.steps.next() {
                Some(Step::Spread) => self.plan_spread()?,
                Some(Step::Sort) if self.spreads.is_empty() => self.plan_sort(latest)?,
                Some(Step::Sort) => self.plan_group(&latest.spec)?,
                Some(Step::RankListed) => self.plan_rank_listed(latest)?,
                Some(Step::FilterListed) => self.plan_filter_listed(latest)?,
                Some(Step::Order) => self.plan_order()?,
                None => {
                    let most = latest.symbols.as_ref().map_or(usize::MAX, Symbols::count);
                    return Ok(Next::Result(Merged::new(
                        self.sources,
                        self.runs,
                        most,
                        self.spare_parts,
                    )?));
                }
            }
        }
        Ok(Next::Tasks(self.round.tasks(), self))
    }

    /// Trims `Order::Listed` runs to the newest `most` rows *before* `Step::Order` without
    /// re-sorting: filtering each already-`order`-sorted run preserves `order` in place, and large
    /// multi-run inputs rank + filter in parallel across workers.
    fn plan_rank_listed(&mut self, latest: &Latest) -> KernelResult<()> {
        if latest.spec.order != Order::Listed {
            return Ok(());
        }
        let most = latest.symbols.as_ref().map_or(usize::MAX, Symbols::count);
        let total: usize = self.runs.iter().map(|run| run.len()).sum();
        if total <= most {
            return Ok(());
        }
        if most == 0 {
            self.runs.clear();
            return Ok(());
        }
        if self.runs.len() == 1 || total <= TASK_ROWS {
            let allocator = self.runs.allocator().clone();
            let mut keys = AcVec::with_capacity_in(total, allocator)?;
            for run in self.runs.iter() {
                for r in run.iter() {
                    // SAFETY: rows in `Symbols` mode start with a `SymbolHead`.
                    let rank = unsafe { (r.row as *const SymbolHead).read().rank };
                    keys.push((!rank, r.order))?;
                }
            }
            let cutoff = *keys.select_nth_unstable(most - 1).1;
            let mut keep_runs = 0usize;
            for r_idx in 0..self.runs.len() {
                let run = &mut self.runs[r_idx];
                let mut write = 0usize;
                for i in 0..run.len() {
                    let r = run[i];
                    // SAFETY: rows in `Symbols` mode start with a `SymbolHead`.
                    let rank = unsafe { (r.row as *const SymbolHead).read().rank };
                    if (!rank, r.order) <= cutoff {
                        run[write] = r;
                        write += 1;
                    }
                }
                run.truncate(write);
                if write > 0 {
                    if keep_runs != r_idx {
                        self.runs.swap(keep_runs, r_idx);
                    }
                    keep_runs += 1;
                }
            }
            self.runs.truncate(keep_runs);
            return Ok(());
        }
        self.ranked.clear();
        for idx in 0..self.runs.len() {
            if !self.runs[idx].is_empty() {
                self.round.push(Task::RankListed(idx))?;
            }
        }
        Ok(())
    }

    fn plan_filter_listed(&mut self, latest: &Latest) -> KernelResult<()> {
        if self.ranked.is_empty() {
            return Ok(());
        }
        let most = latest.symbols.as_ref().map_or(usize::MAX, Symbols::count);
        let cutoff = kth_across_sorted(&self.ranked, most - 1)?;
        self.ranked.clear();
        for idx in 0..self.runs.len() {
            if !self.runs[idx].is_empty() {
                self.round.push(Task::FilterListed(idx, cutoff))?;
            }
        }
        Ok(())
    }

    /// Two drivers may have the same key.
    fn plan_spread(&mut self) -> KernelResult<()> {
        for (at, source) in self.sources.iter().enumerate() {
            if source.keys().is_some() {
                self.round.push(Task::Spread(at))?;
            }
        }
        Ok(())
    }

    fn plan_group(&mut self, spec: &LatestSpec) -> KernelResult<()> {
        // the partitions have them now
        self.sources.iter_mut().for_each(Source::free_keys);
        for partition in 0..self.partitioning.count() {
            let mut buffers = AcVec::new_in(self.sources.allocator().clone());
            for spread in self.spreads.iter_mut() {
                spread.take(self.partitioning, partition, entry_size(spec), &mut buffers)?;
            }
            if !buffers.is_empty() {
                self.round.push(Task::Group(buffers))?;
            }
        }
        Ok(())
    }

    fn plan_sort(&mut self, latest: &Latest) -> KernelResult<()> {
        let allocator = self.runs.allocator().clone();
        let total: usize = self.sources.iter().map(Source::rows).sum();
        let run_bytes = total.saturating_mul(size_of::<OutputRow>());
        // Parallel sort + order holds `self.runs`, completed `Done::Run` outputs, and the
        // `merged()` `from` + `to` scratch buffers simultaneously (~3-4x); fall back to a
        // single in-place sorted run when headroom below `query_limit` is tight.
        let fits_parallel_order = allocator.has_room(run_bytes.saturating_mul(4));
        if total <= BATCH_ROWS
            || (self.sources.len() == 1 && latest.drivers == 1)
            || !fits_parallel_order
        {
            // so few rows (or a single driver) are in order before another thread starts
            let spare = std::mem::replace(&mut self.spare_run, AcVec::new_in(allocator.clone()));
            let run = if let [only] = &self.sources[..] {
                // SAFETY: the driver wrote the rows that it found.
                unsafe { sort_into(latest, &only.runs, spare) }?
            } else {
                let mut rows = AcVec::new_in(allocator);
                for source in self.sources.iter() {
                    rows.extend(source.runs.iter().copied())?;
                }
                // SAFETY: the drivers wrote the rows that they found.
                unsafe { sort_into(latest, &rows, spare) }?
            };
            if !run.is_empty() {
                self.runs.push(run)?;
            } else {
                self.spare_run = run;
            }
            return Ok(());
        }
        for source in self.sources.iter() {
            let (mut own, mut count) = (AcVec::new_in(allocator.clone()), 0);
            for run in source.runs.iter() {
                for first in (0..run.rows).step_by(TASK_ROWS) {
                    let rows = TASK_ROWS.min(run.rows - first);
                    if count + rows > TASK_ROWS {
                        let full = std::mem::replace(&mut own, AcVec::new_in(allocator.clone()));
                        self.round.push(Task::Sort(full))?;
                        count = 0;
                    }
                    let start = run.start.wrapping_add(first * latest.layout.stride());
                    own.push(RowRun { start, rows })?;
                    count += rows;
                }
            }
            if !own.is_empty() {
                self.round.push(Task::Sort(own))?;
            }
        }
        Ok(())
    }

    /// Cuts the output at some rows of the runs, so that each task gets about as many.
    fn plan_order(&mut self) -> KernelResult<()> {
        if self.runs.len() < 2 {
            return Ok(());
        }
        let mut samples = AcVec::new_in(self.runs.allocator().clone());
        for run in self.runs.iter() {
            samples.extend(run.iter().step_by(SAMPLE_ROWS).map(|row| row.order))?;
        }
        samples.sort_unstable();
        let rows: usize = self.runs.iter().map(|run| run.len()).sum();
        let tasks = rows.div_ceil(TASK_ROWS);
        let mut from = None;
        for task in 1..=tasks {
            let to = match task == tasks {
                true => None,
                false => samples.get(samples.len() * task / tasks).copied(),
            };
            self.round.push(Task::Order(from, to))?;
            from = to;
        }
        Ok(())
    }

    fn run(&self, latest: &Latest, task: usize, driver: &mut LatestDriver) -> KernelResult<()> {
        let spec = &*latest.spec;
        let source = |at: usize| {
            let source = self.sources.get(at);
            source.ok_or_else(|| KernelError::invalid("a task without its driver"))
        };
        self.round.run(task, |task| match task {
            Task::Spread(at) => {
                let (source, stride) = (source(at)?, latest.layout.stride());
                let spread = spread(
                    spec,
                    source,
                    stride,
                    self.partitioning,
                    driver.tier,
                    self.sources.allocator(),
                )?;
                Ok(Done::Spread(spread))
            }
            Task::Group(buffers) => {
                let driver_alloc = driver.allocator().clone();
                let merger = match &mut driver.merger {
                    Some(merger) => merger,
                    none => none.insert(Box::try_new_in(
                        Merger::new(spec, driver.tier, &driver_alloc)?,
                        driver_alloc,
                    )?),
                };
                Ok(Done::Run(merger.group(
                    spec,
                    buffers,
                    self.runs.allocator(),
                )?))
            }
            // SAFETY: the drivers wrote the rows that they found.
            Task::Sort(rows) => {
                let run = unsafe { sort(latest, &rows, self.runs.allocator()) }?;
                Ok(Done::Run(run))
            }
            Task::RankListed(idx) => {
                let run = self
                    .runs
                    .get(idx)
                    .ok_or_else(|| KernelError::invalid("missing run for RankListed"))?;
                let mut pairs = AcVec::with_capacity_in(run.len(), self.runs.allocator().clone())?;
                for r in run.iter() {
                    // SAFETY: rows in `Symbols` mode start with a `SymbolHead`.
                    let rank = unsafe { (r.row as *const SymbolHead).read().rank };
                    pairs.push((!rank, r.order))?;
                }
                pairs.sort_unstable();
                Ok(Done::Ranked(pairs))
            }
            Task::FilterListed(idx, cutoff) => {
                let run = self
                    .runs
                    .get(idx)
                    .ok_or_else(|| KernelError::invalid("missing run for FilterListed"))?;
                let mut out = AcVec::new_in(self.runs.allocator().clone());
                for &r in run.iter() {
                    // SAFETY: rows in `Symbols` mode start with a `SymbolHead`.
                    let rank = unsafe { (r.row as *const SymbolHead).read().rank };
                    if (!rank, r.order) <= cutoff {
                        out.push(r)?;
                    }
                }
                Ok(Done::Run(out))
            }
            Task::Order(from, to) => {
                let allocator = self.runs.allocator();
                let mut runs = AcVec::new_in(allocator.clone());
                for run in self.runs.iter() {
                    let place = |order| run.partition_point(|row| row.order < order);
                    let own = from.map_or(0, place)..to.map_or(run.len(), place);
                    if let Some(rows @ [_, ..]) = run.get(own) {
                        runs.push(rows)?;
                    }
                }
                Ok(Done::Run(merged(&mut runs, allocator)?))
            }
        })
    }
}

/// Finds the exact `k`-th smallest `(u64, u64)` element across `R` sorted slices in
/// `O(R log^2(N / R))` time using weighted-midpoint pivot elimination.
fn kth_across_sorted(slices: &[AcVec<(u64, u64)>], mut k: usize) -> KernelResult<(u64, u64)> {
    let alloc = slices
        .first()
        .ok_or_else(|| KernelError::invalid("no ranked runs"))?
        .allocator()
        .clone();
    let mut bounds = AcVec::with_capacity_in(slices.len(), alloc)?;
    for s in slices {
        bounds.push((0usize, s.len()))?;
    }
    loop {
        let mut best_idx = 0usize;
        let mut best_len = 0usize;
        for (i, &(lo, hi)) in bounds.iter().enumerate() {
            let len = hi - lo;
            if len > best_len {
                best_len = len;
                best_idx = i;
            }
        }
        if best_len == 0 {
            return Err(KernelError::invalid("Order::Listed selection out of range"));
        }
        let (blo, bhi) = bounds[best_idx];
        let pivot = slices[best_idx][blo + (bhi - blo) / 2];
        let mut total_less = 0usize;
        let mut total_le = 0usize;
        for (s, &(lo, hi)) in slices.iter().zip(bounds.iter()) {
            let active = &s[lo..hi];
            total_less += active.partition_point(|&x| x < pivot);
            total_le += active.partition_point(|&x| x <= pivot);
        }
        if k < total_less {
            for (s, (lo, hi)) in slices.iter().zip(bounds.iter_mut()) {
                let active = &s[*lo..*hi];
                *hi = *lo + active.partition_point(|&x| x < pivot);
            }
        } else if k < total_le {
            return Ok(pivot);
        } else {
            k -= total_le;
            for (s, (lo, hi)) in slices.iter().zip(bounds.iter_mut()) {
                let active = &s[*lo..*hi];
                *lo += active.partition_point(|&x| x <= pivot);
            }
        }
    }
}

/// The keys that a driver met, each with its entry behind it, by partition.
fn spread(
    spec: &LatestSpec,
    source: &Source,
    stride: usize,
    partitioning: Partitioning,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<Spread> {
    let (Some(keys), [run]) = (source.keys(), &source.runs[..]) else {
        return Err(KernelError::invalid("a driver without keys"));
    };
    let form = spec.key.shape.form();
    let (key_size, head_size) = (spec.key.layout.stride(), HeadLayout::of(spec).size());
    let all = RowRun { start: keys.row(0) as *const u8, rows: keys.len() };
    let sizes = (key_size, entry_size(spec));
    // SAFETY: the source has a key for each row.
    let mut spread = unsafe { Spread::of_keys(partitioning, form, tier, all, sizes, allocator) }?;
    let mut hashes = [0; CHUNK];
    let mut targets = [0; CHUNK];
    for from in (0..keys.len()).step_by(CHUNK) {
        let count = CHUNK.min(keys.len() - from);
        let start = keys.row(from);
        // SAFETY: the source has a key for each row.
        unsafe { hash_rows(form, tier, start, key_size, count, &mut hashes) };
        let hashes = hashes.get(..count).unwrap_or_default();
        let targets = targets.get_mut(..count).unwrap_or_default();
        spread.place(partitioning, hashes, entry_size(spec), targets)?;
        for (number, &target) in (from..).zip(targets.iter()) {
            // SAFETY: as above, and the spread made room for a key and its entry.
            unsafe {
                copy_row(keys.row(number), target, key_size);
                let row = run.start as u64 + (number * stride) as u64;
                let target = target + key_size as u64;
                copy_row(row, target, head_size);
                ((target as usize + head_size) as *mut u64).write(row);
            }
        }
    }
    Ok(spread)
}

impl Merger {
    fn new(spec: &LatestSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let shape = &spec.key.shape;
        Ok(Self {
            keys: KeyMap::of_partition(shape, tier, allocator)?,
            stored: StoredKeys::new(shape.form(), allocator),
            numbers: AcVec::new_in(allocator.clone()),
            latest: AcVec::new_in(allocator.clone()),
        })
    }

    /// The latest row of each key in `buffers`, in order.
    fn group(
        &mut self,
        spec: &LatestSpec,
        mut buffers: AcVec<RowBuffer>,
        out_allocator: &QdbAllocator,
    ) -> KernelResult<Run> {
        let Self { keys, stored, numbers, latest } = self;
        let (stride, key_size) = (entry_size(spec), spec.key.layout.stride());
        let (heads, is_by_key) = (HeadLayout::of(spec), spec.order != Order::Rows);
        let mut runs = AcVec::new_in(latest.allocator().clone());
        let mut total_entries = 0usize;
        for buffer in buffers.iter_mut() {
            let before = runs.len();
            buffer.runs(stride, &mut runs)?;
            for run in &runs[before..] {
                total_entries += run.rows;
            }
        }
        keys.clear();
        latest.clear();
        if keys.allocator().query_limit().is_none() && total_entries > 64 {
            let cap = (total_entries / 2).clamp(64, 1 << 16);
            keys.reserve(cap)?;
            latest.reserve(cap)?;
        }
        for run in runs.iter() {
            let run: &RowRun = run;
            for from in (0..run.rows).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(run.rows - from);
                let start = run.start as u64 + (from * stride) as u64;
                numbers.resize(len, 0)?;
                // SAFETY: a driver wrote the entries, whose texts its source keeps.
                unsafe {
                    stored.read(start, stride, len)?;
                    keys.number(stored, numbers)?;
                }
                let first = start + key_size as u64;
                for (at, &number) in numbers.iter().enumerate() {
                    // SAFETY: an entry lies behind the key.
                    let new = unsafe {
                        let head = first + (at * stride) as u64;
                        let row = ((head as usize + heads.size()) as *const u64).read();
                        Entry { head: heads.read(head), row }
                    };
                    match latest.get_mut(number as usize) {
                        None => latest.push(new)?,
                        Some(known) => {
                            let order = known.head.order.min(new.head.order);
                            if (new.head.time, new.head.rank) > (known.head.time, known.head.rank) {
                                *known = new;
                            }
                            if is_by_key {
                                known.head.order = order;
                            }
                        }
                    }
                }
            }
        }
        let mut run = AcVec::with_capacity_in(latest.len(), out_allocator.clone())?;
        run.extend(
            latest
                .iter()
                .map(|it| OutputRow { order: it.head.order, row: it.row }),
        )?;
        Ok(sorted(run))
    }
}

impl Merged {
    /// Of the rows of all runs in their order, the last `most`.
    fn new(
        sources: AcVec<Source>,
        runs: AcVec<Run>,
        most: usize,
        mut parts: AcVec<(usize, Range<usize>)>,
    ) -> KernelResult<Self> {
        let allocator = sources.allocator().clone();
        let mut failed = FailedCells::new(&allocator);
        for source in sources.iter() {
            failed.append(&source.found.kept().failed)?;
        }
        failed.sort();
        parts.clear();
        let rows: usize = runs.iter().map(|run| run.len()).sum();
        let mut left_out = rows.saturating_sub(most);
        for (at, run) in runs.iter().enumerate() {
            let own = left_out.min(run.len());
            left_out -= own;
            for first in (own..run.len()).step_by(TASK_ROWS) {
                parts.push((at, first..run.len().min(first + TASK_ROWS)))?;
            }
        }
        Ok(Self { runs, parts, rows, failed, sources })
    }
}

/// What a thread needs to read parts of the output of a [`Latest`].
pub struct LatestReader {
    /// The address of the dictionary of each value, 0 for one that is no SYMBOL.
    symbols: AcVec<u64>,
    run: usize,
    /// The rows of the part that are left.
    rows: Range<usize>,
    addresses: AcVec<u64>,
}

impl Renew for LatestReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.rows = 0..0;
        self.addresses.renew(excess);
    }
}

impl LatestReader {
    /// `symbols` has the address of the dictionary of each column of the output, or 0; the
    /// rest have none.
    pub fn new(symbols: &[u64], allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut own = AcVec::with_capacity_in(symbols.len(), allocator.clone())?;
        own.extend_from_slice(symbols)?;
        Ok(Self {
            symbols: own,
            run: 0,
            rows: 0..0,
            addresses: AcVec::new_in(allocator.clone()),
        })
    }

    /// Goes to the part `part` of the output.
    pub fn begin(&mut self, latest: &Latest, part: usize) -> KernelResult<()> {
        let part = latest.rounds.result()?.parts.get(part);
        let part = part.ok_or_else(|| KernelError::invalid("no such part of a LATEST ON"))?;
        (self.run, self.rows) = part.clone();
        Ok(())
    }

    /// Writes the next rows of the part, at most `max_rows`, to `batch`.
    /// [`Progress::NeedsInput`]: they are the last ones.
    pub fn next(
        &mut self,
        latest: &Latest,
        max_rows: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let merged = latest.rounds.result()?;
        let spec = &*latest.spec;
        let first = self.rows.start;
        let end = self.rows.end.min(first + max_rows.clamp(1, BATCH_ROWS));
        self.rows.start = end;
        let run = merged
            .runs
            .get(self.run)
            .and_then(|run| run.get(first..end));
        self.addresses.clear();
        self.addresses
            .extend(run.unwrap_or_default().iter().map(|row| row.row))?;
        batch.clear();
        let is_far = merged.rows * latest.layout.stride() > FAR_BYTES;
        // SAFETY: the drivers wrote the rows, and the merge keeps them and their texts.
        unsafe {
            batch.gather(
                &latest.layout,
                &spec.fields,
                &self.addresses,
                &self.symbols,
                &merged.failed,
                is_far,
            )
        }?;
        if spec.has_ids {
            let (addresses, flip) = (&self.addresses, spec.flip());
            let rank_at = latest.rank_at();
            batch.compute(SqlType::LONG, 0, |ids, _| {
                let ids = ids.dense::<u64>(addresses.len())?;
                for (id, &row) in ids.iter_mut().zip(addresses.iter()) {
                    // SAFETY: as above.
                    *id = unsafe { rank_of(row + rank_at) } ^ flip;
                }
                Ok(())
            })?;
        }
        batch.end(self.addresses.len(), None)?;
        Ok(match self.rows.is_empty() {
            true => Progress::NeedsInput,
            false => Progress::HasOutput,
        })
    }
}

#[cfg(test)]
mod scaling_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::latest::spec::{Input, Rank};
    use crate::kernel::latest::symbols::Listed;
    use std::sync::atomic::AtomicUsize;
    use std::thread;

    fn dense_col<T>(ty: SqlType, slice: &[T]) -> ColumnDesc {
        ColumnDesc {
            layout: layout::FIXED,
            ty: ty.code(),
            data: slice.as_ptr() as u64,
            data_size: std::mem::size_of_val(slice) as u64,
            identity_start: 0,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    fn drain_latest_longs(latest: &Latest, alloc: &QdbAllocator) -> Vec<(i64, i64, i64)> {
        let mut reader = LatestReader::new(&[], alloc).unwrap();
        let mut out_batch = RowBatch::new(alloc);
        let mut rows = Vec::new();
        for part in 0..latest.parts().unwrap() {
            reader.begin(latest, part).unwrap();
            loop {
                let p = reader.next(latest, BATCH_ROWS, &mut out_batch).unwrap();
                let n = out_batch.rows();
                if n > 0 {
                    let c0 = unsafe {
                        std::slice::from_raw_parts(out_batch.columns()[0].data as *const i64, n)
                    };
                    let c1 = unsafe {
                        std::slice::from_raw_parts(out_batch.columns()[1].data as *const i64, n)
                    };
                    let c2 = unsafe {
                        std::slice::from_raw_parts(out_batch.columns()[2].data as *const i64, n)
                    };
                    for i in 0..n {
                        rows.push((c0[i], c1[i], c2[i]));
                    }
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        rows
    }

    #[test]
    fn unlimited_soft_cap_switches_high_card_to_shared_and_keeps_low_card_local() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let mut kept = AcVec::new_in(alloc.clone());
            kept.push((0, SqlType::TIMESTAMP_MICRO)).unwrap();
            kept.push((1, SqlType::LONG)).unwrap();
            kept.push((2, SqlType::LONG)).unwrap();
            let spec = shared(
                LatestSpec::new(
                    &[(1, SqlType::LONG)],
                    Newness::Time(0, SqlType::TIMESTAMP_MICRO),
                    Rank::Token,
                    kept,
                    false,
                    Order::Rows,
                    &alloc,
                )
                .unwrap(),
                &alloc,
            )
            .unwrap();

            // 1. Low-cardinality (100 keys, 4 drivers): stays strictly local (`!is_shared`).
            {
                let n_rows = 4_000usize;
                let ts: Vec<i64> = (0..n_rows as i64).collect();
                let keys: Vec<i64> = (0..n_rows).map(|i| (i % 100) as i64).collect();
                let vals: Vec<i64> = (0..n_rows as i64).map(|i| i * 3).collect();
                let latest = Latest::new(Arc::clone(&spec), 4, &alloc).unwrap();
                let chunk = n_rows / 4;
                thread::scope(|s| {
                    let latest = &latest;
                    for t in 0..4 {
                        let alloc = alloc.clone();
                        let (ts, keys, vals) = (&ts, &keys, &vals);
                        s.spawn(move || {
                            let mut d = LatestDriver::new(&alloc);
                            let start = t * chunk;
                            let cols = [
                                dense_col(SqlType::TIMESTAMP_MICRO, &ts[start..start + chunk]),
                                dense_col(SqlType::LONG, &keys[start..start + chunk]),
                                dense_col(SqlType::LONG, &vals[start..start + chunk]),
                            ];
                            let inp = Input {
                                columns: &cols,
                                rows: chunk,
                                first_token: (t as u64) << 32,
                                ids: None,
                            };
                            let _ = unsafe { d.push(latest, &inp).unwrap() };
                            d.finish();
                        });
                    }
                });
                assert!(!latest.is_shared(), "low-cardinality must remain local");
                loop {
                    let tasks = latest.next_round().unwrap();
                    if tasks == 0 {
                        break;
                    }
                    let mut d = LatestDriver::new(&alloc);
                    for task in 0..tasks {
                        latest.merge(&mut d, task).unwrap();
                    }
                }
                assert_eq!(drain_latest_longs(&latest, &alloc).len(), 100);
            }

            // 2. High-cardinality (80,000 keys across 4 drivers -> > 2 MiB soft cap -> `is_shared`):
            //    verify exact row-for-row parity against 1-driver oracle.
            {
                let n_keys = 80_000usize;
                let n_rows = 160_000usize;
                let ts: Vec<i64> = (0..n_rows as i64).collect();
                let keys: Vec<i64> = (0..n_rows).map(|i| ((i * 7919) % n_keys) as i64).collect();
                let vals: Vec<i64> = (0..n_rows as i64).map(|i| i * 5 + 1).collect();

                let run = |drivers: usize| -> (Vec<(i64, i64, i64)>, bool) {
                    let latest = Latest::new(Arc::clone(&spec), drivers, &alloc).unwrap();
                    let chunk = n_rows / drivers;
                    thread::scope(|s| {
                        let latest = &latest;
                        for t in 0..drivers {
                            let alloc = alloc.clone();
                            let (ts, keys, vals) = (&ts, &keys, &vals);
                            s.spawn(move || {
                                let mut d = LatestDriver::new(&alloc);
                                let start = t * chunk;
                                let end = start + chunk;
                                let mut off = start;
                                while off < end {
                                    let take = (end - off).min(2048);
                                    let cols = [
                                        dense_col(SqlType::TIMESTAMP_MICRO, &ts[off..off + take]),
                                        dense_col(SqlType::LONG, &keys[off..off + take]),
                                        dense_col(SqlType::LONG, &vals[off..off + take]),
                                    ];
                                    let inp = Input {
                                        columns: &cols,
                                        rows: take,
                                        first_token: ((t as u64) << 32) | (off - start) as u64,
                                        ids: None,
                                    };
                                    let _ = unsafe { d.push(latest, &inp).unwrap() };
                                    off += take;
                                }
                                d.finish();
                            });
                        }
                    });
                    let shared_flag = latest.is_shared();
                    loop {
                        let tasks = latest.next_round().unwrap();
                        if tasks == 0 {
                            break;
                        }
                        let next = AtomicUsize::new(0);
                        thread::scope(|s| {
                            let latest = &latest;
                            let next = &next;
                            for _ in 0..drivers {
                                let alloc = alloc.clone();
                                s.spawn(move || {
                                    let mut d = LatestDriver::new(&alloc);
                                    loop {
                                        let task = next.fetch_add(1, Ordering::Relaxed);
                                        if task >= tasks {
                                            break;
                                        }
                                        latest.merge(&mut d, task).unwrap();
                                    }
                                });
                            }
                        });
                    }
                    (drain_latest_longs(&latest, &alloc), shared_flag)
                };

                let (exp, exp_shared) = run(1);
                let (got, got_shared) = run(4);
                assert!(!exp_shared);
                assert!(
                    got_shared,
                    "high-card unlimited 4T must switch to SharedTable"
                );
                assert_eq!(got, exp);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn order_listed_parallel_and_inline_trimming_match_oracle() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let mut kept = AcVec::new_in(alloc.clone());
            kept.push((0, SqlType::SYMBOL)).unwrap();
            kept.push((1, SqlType::LONG)).unwrap();
            let spec = shared(
                LatestSpec::new(
                    &[(0, SqlType::SYMBOL)],
                    Newness::First,
                    Rank::Token,
                    kept,
                    false,
                    Order::Listed,
                    &alloc,
                )
                .unwrap(),
                &alloc,
            )
            .unwrap();

            for (n_syms, most) in [(128usize, 0usize), (4_000, 1_500), (40_000, 18_000)] {
                let listed_syms: Vec<i32> = (0..n_syms as i32).rev().collect();
                let keys_desc = Keys {
                    symbols: &[n_syms as u32],
                    count: most as u64,
                    listed: Some(Listed { symbols: &listed_syms, is_excluded: false }),
                };
                let n_rows = n_syms * 2;
                let syms: Vec<i32> = (0..n_rows).map(|i| ((i * 17) % n_syms) as i32).collect();
                let vals: Vec<i64> = (0..n_rows as i64).collect();

                let latest = Latest::of_symbols(Arc::clone(&spec), &keys_desc, &alloc).unwrap();
                let drivers = 4usize;
                let chunk = n_rows / drivers;
                thread::scope(|s| {
                    let latest = &latest;
                    let (syms, vals) = (&syms, &vals);
                    for t in 0..drivers {
                        let alloc = alloc.clone();
                        s.spawn(move || {
                            let mut d = LatestDriver::new(&alloc);
                            let start = t * chunk;
                            let end = start + chunk;
                            let mut off = start;
                            while off < end {
                                let take = (end - off).min(2048);
                                let cols = [
                                    dense_col(SqlType::SYMBOL, &syms[off..off + take]),
                                    dense_col(SqlType::LONG, &vals[off..off + take]),
                                ];
                                let inp = Input {
                                    columns: &cols,
                                    rows: take,
                                    first_token: ((t as u64) << 32) | (off - start) as u64,
                                    ids: None,
                                };
                                let _ = unsafe { d.push(latest, &inp).unwrap() };
                                off += take;
                            }
                            d.finish();
                        });
                    }
                });
                loop {
                    let tasks = latest.next_round().unwrap();
                    if tasks == 0 {
                        break;
                    }
                    let next = AtomicUsize::new(0);
                    thread::scope(|s| {
                        let latest = &latest;
                        let next = &next;
                        for _ in 0..drivers {
                            let alloc = alloc.clone();
                            s.spawn(move || {
                                let mut d = LatestDriver::new(&alloc);
                                loop {
                                    let task = next.fetch_add(1, Ordering::Relaxed);
                                    if task >= tasks {
                                        break;
                                    }
                                    latest.merge(&mut d, task).unwrap();
                                }
                            });
                        }
                    });
                }

                let mut first_seen = vec![usize::MAX; n_syms];
                for (pos, &s) in syms.iter().enumerate() {
                    let su = s as usize;
                    if first_seen[su] == usize::MAX {
                        first_seen[su] = pos;
                    }
                }
                let mut pairs: Vec<(usize, i32)> = first_seen
                    .iter()
                    .enumerate()
                    .filter(|&(_, &p)| p != usize::MAX)
                    .map(|(s, &p)| (p, s as i32))
                    .collect();
                pairs.sort_by_key(|&(p, s)| (p, std::cmp::Reverse(s)));
                pairs.truncate(most);
                pairs.sort_by_key(|&(_, s)| std::cmp::Reverse(s));
                let expected: Vec<(i32, i64)> =
                    pairs.into_iter().map(|(p, s)| (s, p as i64)).collect();

                let mut reader = LatestReader::new(&[0], &alloc).unwrap();
                let mut out_batch = RowBatch::new(&alloc);
                let mut actual = Vec::new();
                for part in 0..latest.parts().unwrap() {
                    reader.begin(&latest, part).unwrap();
                    loop {
                        let p = reader.next(&latest, BATCH_ROWS, &mut out_batch).unwrap();
                        let n = out_batch.rows();
                        if n > 0 {
                            let c0 = unsafe {
                                std::slice::from_raw_parts(
                                    out_batch.columns()[0].data as *const i32,
                                    n,
                                )
                            };
                            let c1 = unsafe {
                                std::slice::from_raw_parts(
                                    out_batch.columns()[1].data as *const i64,
                                    n,
                                )
                            };
                            for i in 0..n {
                                actual.push((c0[i], c1[i]));
                            }
                        }
                        if p == Progress::NeedsInput {
                            break;
                        }
                    }
                }
                assert_eq!(
                    actual, expected,
                    "mismatch for n_syms={n_syms}, most={most}"
                );
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
