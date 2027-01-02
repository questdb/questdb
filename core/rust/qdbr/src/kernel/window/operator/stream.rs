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

//! A window over input that comes in its order: the results of a batch leave before the next
//! batch comes, so a LIMIT ends the input early, and no row stays longer than a function
//! needs it.
//!
//! The rows keep the order in which they came, so the output of a batch has the columns of the
//! batch as they are, and those of the results next to them. A map numbers the partitions, and
//! a [`Lane`] has the states of all functions for each, one after another, see
//! [`stream`](crate::kernel::window::stream).
//!
//! # Drivers
//!
//! Any number of threads run a [`WindowStream`] together, each as one of its drivers. The input
//! comes in *morsels*, numbered in its order, and a driver reads one after another. It finds the
//! partitions of the rows and the values of the arguments next to the others. A lane takes the
//! morsels in their order:
//!
//! - The driver whose morsel [has the turn](WindowStream::has_turn) computes the results of each
//!   batch as it comes, see [`WindowStream::push`]. One driver alone always has it.
//! - The others [keep](WindowStream::keep) their batches. A driver that ended its morsel does not
//!   wait for the turn: the one that has it goes on with the morsels behind its own, which costs
//!   less than a thread that wakes up for each, see [`WindowStream::run`].
//!
//! # Lanes
//!
//! One lane has all partitions while a row costs it no more than it costs the driver: their
//! states lie in the cache of a core, and no frame slides. The drivers find the numbers of the
//! partitions in one map, to which they hardly add while there are few.
//!
//! Else several lanes have a share of the partitions each, by the hash of the key, and threads run
//! them side by side. A driver cuts its batches into a piece for each lane, and the results go
//! back to the places of their rows. A lane has a map of its keys, so that nobody waits for one
//! that others add to, and both the map and the states lie in the cache of a core.
//!
//! Nanoseconds per row with 4 / 8 threads for a scan of a key and a value, the window and two
//! maxima, the best of 7 runs of a prototype over 10 million rows on an M4 Pro under load: the
//! time in all threads by their number, or that of the lane with the most rows if it is longer.
//!
//! | call                | partitions | one lane    | lanes, one map | lanes with maps |
//! |---------------------|------------|-------------|----------------|-----------------|
//! | `row_number`        | 10         | 0.9 / 0.8   | 2.0 / 1.0      | 2.4 / 1.1       |
//! |                     | 10,000     | 1.2 / 0.8   | 1.8 / 0.9      | 1.5 / 0.9       |
//! |                     | 1,000,000  | 4.2 / 3.0   | 4.9 / 2.6      | 3.4 / 1.9       |
//! |                     | 10,000,000 | 10.8 / 10.6 | 10.3 / 11.1    | 7.1 / 4.1       |
//! | running sum         | 10,000     | 1.5 / 1.4   | 1.9 / 0.8      | 1.7 / 1.0       |
//! |                     | 1,000,000  | 4.6 / 4.1   | 5.2 / 2.9      | 4.0 / 2.1       |
//! | average of 10 rows  | 10         | 1.5 / 1.5   | 1.7 / 0.9      | 2.1 / 0.9       |
//! |                     | 10,000     | 2.3 / 2.6   | 1.9 / 0.9      | 1.8 / 1.1       |
//! |                     | 1,000,000  | 16.7 / 14.5 | 8.8 / 4.3      | 9.8 / 3.7       |

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::key_columns::KeyReader;
use crate::kernel::key_map::{KeyMap, NO_NUMBER};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::partition::Partitioning;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::window::operator::arrived::{Arrived, Division, PartitionReader, MOST_LANES};
use crate::kernel::window::operator::collect::WindowInput;
use crate::kernel::window::operator::lane::{Lane, Shares};
use crate::kernel::window::operator::lanes::{Lanes, Turn, MAX_DRIVERS};
use crate::kernel::window::operator::spec::WindowSpec;
use std::cell::UnsafeCell;
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

/// The lanes for each driver, so that one that looks for a lane finds one, while others run
/// lanes with more work.
const LANES_PER_DRIVER: usize = 2;

/// Partition count above which multi-driver streams split into hash-partitioned lanes even when
/// state bytes are still below `most_bytes`. Below this threshold a single lane avoids per-row
/// lane scatter overhead; above it, splitting eliminates single-lane serialization and shared
/// `RwLock<KeyMap>` write contention.
///
/// Strictly above 998 so ~1K-partition queries with small states stay on one lane.
const SPLIT_PARTITIONS: usize = 1_024;

pub struct WindowStream {
    spec: Arc<WindowSpec, QdbAllocator>,
    tier: Tier,
    allocator: QdbAllocator,
    /// The numbers of the partitions, or the error of a driver that added some: the states go by
    /// these numbers, so nobody goes on with others.
    map: Option<RwLock<KernelResult<KeyMap>>>,
    lanes: Lanes,
    /// How a key names the lane of its partition.
    partitioning: Partitioning,
    /// The bytes of states above which several lanes share the partitions.
    most_bytes: usize,
    /// The partition count at or above which several lanes share the partitions.
    most_partitions: usize,
    has_before: AtomicBool,
    before: RwLock<Option<Before>>,
    drivers: AcVec<Driver>,
}

/// The lane that had all partitions, until each other one took its share of them.
struct Before {
    lane: Lane,
    /// Which partitions a lane takes, once the first one asked.
    shares: Option<Shares>,
    /// How many lanes have yet to take theirs.
    left: usize,
}

/// What a thread has of its own.
struct Driver {
    own: UnsafeCell<Own>,
    /// The driver's while it reads the morsel, and once it [is done](WindowStream::is_done). In
    /// between threads only read it.
    morsel: UnsafeCell<Morsel>,
    /// How many lanes have yet to run the morsel.
    left: AtomicUsize,
    /// Why one of them did not run it to its end.
    failure: Mutex<Option<KernelError>>,
    /// Whether the driver waits for its results, and may run other lanes.
    is_resting: AtomicBool,
}

struct Own {
    keys: Option<PartitionReader>,
    /// The number of the morsel.
    morsel: u64,
    is_ended: bool,
    /// Whether a call failed, and left the driver anywhere.
    is_broken: bool,
    /// How many morsels of lanes the driver ran since the end of its own, and the last lane.
    turns: usize,
    lane: usize,
    /// Whether the driver goes on with its own results.
    is_through: bool,
    /// The drivers to wake before it goes on: one whose turn has come, and one whose results are
    /// there.
    called: Option<usize>,
    finished: Option<usize>,
}

/// The batches of a morsel.
struct Morsel {
    /// The first `kept` have rows, whose results are there for the first `computed`, and the
    /// driver took the first `taken`.
    batches: AcVec<Arrived>,
    kept: usize,
    computed: usize,
    taken: usize,
    /// The bytes of the memory of all of them.
    size: usize,
}

// SAFETY: `Lanes` guards the lanes, and a driver is that of one thread, but for its morsel, which
// threads hand to one another through `Lanes` and `left`. The pointers lead to memory of the
// stream, or to that of batches, which their driver keeps until it took the results.
unsafe impl Send for WindowStream {}
// SAFETY: as above.
unsafe impl Sync for WindowStream {}

impl WindowStream {
    /// A stream for a window that [`WindowSpec::is_stream`], which `drivers` threads run. Several
    /// lanes share the partitions once their states take more than `most_bytes`, for which
    /// [`FAR_BYTES`] is best, or from the start when frames slide.
    pub fn new(
        spec: Arc<WindowSpec, QdbAllocator>,
        drivers: usize,
        most_bytes: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if drivers == 0 || drivers > MAX_DRIVERS {
            return Err(KernelError::invalid(format!(
                "window stream driver count {drivers} out of range 1..={MAX_DRIVERS}"
            )));
        }
        if !spec.is_stream() {
            return Err(KernelError::invalid(
                "a stream of a window that needs all rows",
            ));
        }
        let tier = Tier::detect();
        let map = match &spec.keys {
            None => None,
            Some(own) => Some(RwLock::new(Ok(KeyMap::new(&own.shape, tier, allocator)?))),
        };
        let lanes = if drivers == 1 || map.is_none() {
            1
        } else {
            (LANES_PER_DRIVER * drivers)
                .next_power_of_two()
                .min(MOST_LANES)
        };
        let is_split = lanes > 1 && spec.has_sliding_frames();
        let most_partitions = if most_bytes == usize::MAX {
            usize::MAX
        } else if most_bytes == 0 {
            2
        } else {
            SPLIT_PARTITIONS
        };
        let mut own = AcVec::with_capacity_in(drivers, allocator.clone())?;
        for driver in 0..drivers {
            own.push(Driver::new(driver * lanes / drivers, allocator))?;
        }
        Ok(Self {
            tier,
            allocator: allocator.clone(),
            map,
            lanes: Lanes::new(lanes, drivers, is_split, allocator)?,
            partitioning: Partitioning { prior_bits: 0, bits: lanes.trailing_zeros() },
            most_bytes,
            most_partitions,
            has_before: AtomicBool::new(false),
            before: RwLock::new(None),
            drivers: own,
            spec,
        })
    }

    /// Makes the stream of a single driver as new, with the memory that it has. Returns whether it
    /// did: a stream that others ran too, or that ended with an error, is of no more use.
    pub fn renew(&mut self) -> bool {
        let [driver] = &mut self.drivers[..] else {
            return false;
        };
        let has_failed = driver.failure().is_some();
        let (own, morsel) = (driver.own.get_mut(), driver.morsel.get_mut());
        if has_failed || own.is_broken || morsel.has_failed() {
            return false;
        }
        if let Some(map) = &mut self.map {
            let Ok(Ok(map)) = map.get_mut() else {
                return false;
            };
            map.clear();
        }
        if let Some(keys) = &mut own.keys {
            keys.renew(&mut Excess::new(0));
        }
        morsel.clear();
        (own.is_ended, own.is_through, own.turns) = (true, true, 0);
        (own.called, own.finished) = (None, None);
        self.lanes.clear();
        true
    }

    /// `driver` begins to read the morsel `morsel`. The drivers begin each number once, from 0
    /// on without a gap, each driver after it took the results of its last morsel.
    ///
    /// # Safety
    /// One thread at a time calls the stream as `driver`, here and below.
    pub unsafe fn begin(&self, driver: usize, morsel: u64) -> KernelResult<()> {
        let this = self.driver(driver)?;
        // SAFETY: the driver is the caller, and has no morsel that another thread runs.
        let (own, last) = unsafe { (self.own(driver)?, &mut *this.morsel.get()) };
        (own.morsel, own.is_ended) = (morsel, false);
        *this.failure() = None;
        last.clear();
        Ok(())
    }

    /// Whether the morsel that `driver` reads has the turn, and so keeps it to its end.
    ///
    /// Once a multi-driver stream has split into hash-partitioned lanes, morsels after morsel 0
    /// return `false` here so every driver finishes keeping its morsel and all workers execute
    /// all lanes in parallel instead of one driver running every lane serially in `run_all`.
    /// When memory pressure triggers [`WindowStream::await_turn`], `await_turn` still grants the
    /// turn and [`WindowStream::push`] accepts the batch.
    ///
    /// # Safety
    /// See [`WindowStream::begin`].
    pub unsafe fn has_turn(&self, driver: usize) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller.
        let own = unsafe { self.own(driver) }?;
        Ok(!own.is_ended
            && !(own.morsel > 0 && self.lanes.is_split(own.morsel))
            && self.lanes.are_at(own.morsel))
    }

    /// Whether the morsel that `driver` reads has the turn. If not, a call of
    /// [`WindowStream::run`] will name the driver once it has.
    ///
    /// # Safety
    /// See [`WindowStream::begin`].
    pub unsafe fn await_turn(&self, driver: usize) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller.
        let own = unsafe { self.own(driver) }?;
        Ok(self.lanes.await_all(own.morsel, driver))
    }

    /// Writes the rows of `input` with their results to `batch`: the kept columns, which are
    /// those of the input, and after them the results of the calls. The morsel of `driver` has
    /// the turn, and it keeps no batch. Returns what [`WindowStream::next`] does.
    ///
    /// # Safety
    /// See [`WindowStream::begin`]. The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), as long as anyone reads the batch.
    pub unsafe fn push(
        &self,
        driver: usize,
        input: &WindowInput,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        // SAFETY: forwarded to the caller.
        unsafe {
            let own = self.own(driver)?;
            if own.is_ended || !self.lanes.are_at(own.morsel) {
                return Err(KernelError::invalid("a batch before its turn"));
            }
            self.keep(driver, input, batch)?;
            self.run(driver)?;
            self.next(driver, batch)
        }
    }

    /// Keeps the rows of `input`, whose results will be in `batch`, as for
    /// [`WindowStream::push`]. Returns [`Progress::NeedsInput`], or [`Progress::HasOutput`] when
    /// a cell of them ends the input.
    ///
    /// # Safety
    /// As for [`WindowStream::push`]. The memory of the input and the batch stay as they are until
    /// [`WindowStream::next`] returned the rows.
    pub unsafe fn keep(
        &self,
        driver: usize,
        input: &WindowInput,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        input.check()?;
        let after_end = || KernelError::invalid("a batch after the end of the input");
        // SAFETY: the driver is the caller.
        let own = unsafe { self.own(driver) }?;
        // it stays broken if this fails
        if own.is_ended || std::mem::replace(&mut own.is_broken, true) {
            return Err(after_end());
        }
        // SAFETY: the driver did not end its morsel.
        let morsel = unsafe { &mut *self.driver(driver)?.morsel.get() };
        if morsel.has_failed() {
            return Err(after_end());
        }
        if morsel.taken == morsel.kept {
            morsel.clear();
        }
        if morsel.kept == morsel.batches.len() {
            morsel
                .batches
                .push(Arrived::new(&self.spec, &self.allocator)?)?;
        }
        if let (None, Some(keys)) = (&own.keys, &self.spec.keys) {
            own.keys = Some(PartitionReader::new(keys, &self.allocator)?);
        }
        let number = |reader: &mut KeyReader, numbers: &mut [u32]| {
            // SAFETY: the reader read the batch, whose memory is readable.
            unsafe { self.number(reader, numbers) }
        };
        let division = if self.lanes.is_split(own.morsel) {
            Division::Spread(self.partitioning)
        } else {
            Division::Numbered(&number)
        };
        let keys = own.keys.as_mut().map(|reader| (reader, division));
        let (spec, arrived) = (&*self.spec, &mut morsel.batches[morsel.kept]);
        let size = arrived.size();
        // SAFETY: forwarded to the caller.
        unsafe { arrived.read(spec, self.tier, input, keys, batch) }?;
        morsel.size = morsel.size + arrived.size() - size;
        morsel.kept += 1;
        own.is_broken = false;
        Ok(if morsel.has_failed() {
            Progress::HasOutput
        } else {
            Progress::NeedsInput
        })
    }

    /// The bytes that the stream has for the batches of `driver`, which reads its morsel: for those
    /// it keeps now, and the most that it kept of an earlier one.
    ///
    /// # Safety
    /// See [`WindowStream::begin`].
    pub unsafe fn kept_size(&self, driver: usize) -> KernelResult<usize> {
        // SAFETY: the driver is the caller, and did not end its morsel.
        Ok(unsafe { &*self.driver(driver)?.morsel.get() }.size)
    }

    /// Writes the number of each row's partition to `numbers`, and returns how many partitions
    /// there are.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    unsafe fn number(&self, keys: &mut KeyReader, numbers: &mut [u32]) -> KernelResult<usize> {
        let Some(map) = &self.map else {
            return Ok(1);
        };
        let is_alone = self.drivers.len() == 1;
        if !is_alone {
            let map = map.read().map_err(|_| panicked())?;
            let map = map.as_ref().map_err(Clone::clone)?;
            let found_fast = keys
                .integers()
                .is_some_and(|ints| map.find_integers_any(ints, numbers));
            if !found_fast {
                // SAFETY: forwarded to the caller, here and below.
                unsafe { map.find(keys, numbers) }?;
            }
            if !has_missing(self.tier, numbers) {
                return Ok(map.len());
            }
        }
        let mut shared = map.write().map_err(|_| panicked())?;
        let map = shared.as_mut().map_err(|error| error.clone())?;
        let result = match is_alone {
            true => unsafe { map.number(keys, numbers) },
            false => unsafe { map.number_missing(keys, numbers) },
        };
        let partitions = map.len();
        result.inspect_err(|error| *shared = Err(error.clone()))?;
        Ok(partitions)
    }

    /// `driver` read its morsel to the end, and calls [`WindowStream::run`] next.
    ///
    /// # Safety
    /// See [`WindowStream::begin`].
    pub unsafe fn end(&self, driver: usize) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        let own = unsafe { self.own(driver) }?;
        (own.is_ended, own.is_through, own.turns) = (true, false, 0);
        let lanes = self.lanes.count(own.morsel);
        self.driver(driver)?.left.store(lanes, Ordering::Relaxed);
        self.lanes.end(own.morsel, driver);
        Ok(())
    }

    /// Computes what `driver` can: the results of the batches it kept while its morsel has the
    /// turn, and after the end of that what any lane has to do, until its own results are there.
    /// Returns a driver that waits, and has the turn, its results or a lane to run now: the caller
    /// wakes it, and calls again.
    ///
    /// # Safety
    /// See [`WindowStream::begin`].
    pub unsafe fn run(&self, driver: usize) -> KernelResult<Option<usize>> {
        // SAFETY: forwarded to the caller, here and below.
        let own = unsafe { self.own(driver) }?;
        if !own.is_ended {
            if self.lanes.are_at(own.morsel) {
                // it stays broken if this fails, as the lanes stopped anywhere
                own.is_broken = true;
                // SAFETY: the lanes stay at the morsel, which the driver did not end.
                unsafe { self.run_all(driver, own.morsel) }?;
                own.is_broken = false;
            }
            return Ok(None);
        }
        let this = self.driver(driver)?;
        this.stop_resting();
        loop {
            if let Some(woken) = own.called.take().or_else(|| own.finished.take()) {
                return Ok(Some(woken));
            }
            let is_done = self.is_done(driver)?;
            if own.is_through && is_done {
                return Ok(None);
            }
            if is_done && own.turns >= self.drivers.len() {
                // others go on with the lane, and first the one that waits for it
                own.is_through = true;
                return Ok(self.lanes.turn_of(own.lane).map(|turn| turn.driver));
            }
            if self.lanes.ready(own.lane).nth(1).is_some() {
                if let Some(woken) = self.drivers.iter().position(Driver::stop_resting) {
                    return Ok(Some(woken));
                }
            }
            if let Some(turn) = self.lanes.take(own.lane) {
                // SAFETY: the driver took the lane.
                unsafe { self.run_turn(driver, own, turn) }?;
            } else if is_done {
                own.is_through = true;
            } else {
                this.is_resting.store(true, Ordering::SeqCst);
                // from here on others wake it, but not for what happened before
                if self.lanes.ready(own.lane).next().is_none() && !self.is_done(driver)? {
                    return Ok(None);
                }
                this.stop_resting();
            }
        }
    }

    /// Runs the next morsel of a lane, and passes the lane on. An error is that of the morsel, whose
    /// driver may be another one, see [`WindowStream::next`].
    ///
    /// # Safety
    /// `driver`, whose `own` this is, took the lane.
    unsafe fn run_turn(&self, driver: usize, own: &mut Own, turn: Turn) -> KernelResult<()> {
        own.lane = turn.lane;
        own.turns += 1;
        let owner = self.driver(turn.driver)?;
        // SAFETY: the owner of the morsel ended it, and has it back once no lane is left.
        let morsel = unsafe { &*owner.morsel.get() };
        let batches = &morsel.batches[morsel.computed..morsel.kept];
        crate::kernel::boundary::check_test_panic("native window:run_turn");
        // no morsel follows one with an error: the lane stays the driver's
        // SAFETY: forwarded to the caller.
        match unsafe { self.run_pieces(turn, batches) } {
            Ok(false) => {
                // SAFETY: as above.
                unsafe { self.look_ahead(turn) };
                own.called = self.lanes.pass(turn);
            }
            Ok(true) => {}
            Err(error) => *owner.failure() = Some(error),
        }
        if owner.left.fetch_sub(1, Ordering::AcqRel) == 1 && turn.driver != driver {
            own.finished = Some(turn.driver);
        }
        Ok(())
    }

    /// Computes the results of the rows of `batches`, those of a morsel, that are of the lane of
    /// `turn`. Returns whether one failed, which ends the morsel.
    ///
    /// # Safety
    /// The caller took the lane.
    unsafe fn run_pieces(&self, turn: Turn, batches: &[Arrived]) -> KernelResult<bool> {
        if self.lanes.is_split(turn.morsel) && self.has_before.load(Ordering::Acquire) {
            // Ensure lanes with 0 rows in this morsel still claim their pre-split share so
            // `before` and the pre-split shared `KeyMap` are freed as soon as split completes.
            // SAFETY: forwarded to the caller.
            let own = unsafe { self.lanes.lane(turn.lane) };
            if own.is_none() {
                let _ = own.insert(self.new_lane(turn.lane, turn.morsel)?);
            }
        }
        for batch in batches {
            // SAFETY: forwarded to the caller.
            if unsafe { self.run_piece(turn.lane, turn.morsel, batch) }? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Computes the results of the batches of `morsel` that have none, whose driver `driver` reads
    /// it.
    ///
    /// # Safety
    /// The caller is the driver, and all lanes have come to the morsel.
    unsafe fn run_all(&self, driver: usize, morsel: u64) -> KernelResult<()> {
        if self.lanes.is_split(morsel) && self.has_before.load(Ordering::Acquire) {
            for lane in 0..self.lanes.count(morsel) {
                // SAFETY: all lanes have come to `morsel`.
                let slot = unsafe { self.lanes.lane(lane) };
                if slot.is_none() {
                    let _ = slot.insert(self.new_lane(lane, morsel)?);
                }
            }
        }
        // SAFETY: the driver did not end its morsel.
        let own = unsafe { &mut *self.driver(driver)?.morsel.get() };
        while own.computed < own.kept {
            let batch = &own.batches[own.computed];
            own.computed += 1;
            let mut has_failed = false;
            for lane in 0..self.lanes.count(morsel) {
                // SAFETY: forwarded to the caller.
                has_failed |= unsafe { self.run_piece(lane, morsel, batch) }?;
            }
            if has_failed {
                own.kept = own.computed;
            }
        }
        Ok(())
    }

    /// Computes the results of the rows of `batch`, one of `morsel`, that are of the lane `lane`.
    /// Returns whether one failed.
    ///
    /// # Safety
    /// The caller took the lane, or reads the morsel that all lanes have come to.
    unsafe fn run_piece(&self, lane: usize, morsel: u64, batch: &Arrived) -> KernelResult<bool> {
        if batch.piece(lane).is_empty() {
            return Ok(false);
        }
        // SAFETY: forwarded to the caller.
        let own = unsafe { self.lanes.lane(lane) };
        let own = match own {
            Some(own) => own,
            None => own.insert(self.new_lane(lane, morsel)?),
        };
        // SAFETY: the memory of the batch is there until its driver took the results.
        unsafe { own.run(&self.spec, self.tier, batch, lane) }
    }

    /// The lane `lane` before `morsel`, the first one whose rows it gets.
    fn new_lane(&self, lane: usize, morsel: u64) -> KernelResult<Lane> {
        let (spec, tier, allocator) = (&self.spec, self.tier, &self.allocator);
        if !self.lanes.is_split(morsel) {
            return Lane::new(spec, tier, allocator);
        }
        let mut own = Lane::of_share(spec, tier, self.lanes.len(), allocator)?;
        let Some(numbers) = &self.map else {
            return Ok(own);
        };
        {
            let mut before = self.before.write().map_err(|_| panicked())?;
            let Some(Before { lane: all, shares, left }) = &mut *before else {
                // the lanes had their shares from the start
                return Ok(own);
            };
            if *left == 0 {
                return Ok(own);
            }
            if shares.is_none() {
                let map = numbers.read().map_err(|_| panicked())?;
                let map = map.as_ref().map_err(Clone::clone)?;
                *shares = Some(all.shares(map, self.partitioning, tier)?);
            }
        }
        if let Some(Before { lane: all, shares: Some(shares), .. }) =
            &*self.before.read().map_err(|_| panicked())?
        {
            let map = numbers.read().map_err(|_| panicked())?;
            own.take_share(
                all,
                map.as_ref().map_err(Clone::clone)?,
                shares.of(lane),
                self.tier,
            )?;
        }
        let mut guard = self.before.write().map_err(|_| panicked())?;
        if let Some(before) = &mut *guard {
            before.left -= 1;
            if before.left == 0 {
                before.lane.drop_states();
                before.shares = None;
                if !before.lane.has_heap_state() {
                    *guard = None;
                }
                self.has_before.store(false, Ordering::Release);
                let mut map = numbers.write().map_err(|_| panicked())?;
                *map = Err(KernelError::invalid("a number for a partition of a lane"));
            }
        }
        Ok(own)
    }

    /// Decides whether the lanes share the partitions, after the first one ran the morsel of
    /// `turn` for all, which then ends before the first morsel that they share.
    ///
    /// # Safety
    /// The caller took the lane.
    unsafe fn look_ahead(&self, turn: Turn) {
        let drivers = self.drivers.len() as u64;
        if self.lanes.len() == 1 || self.lanes.is_split(turn.morsel) {
            return;
        }
        // SAFETY: forwarded to the caller.
        let lane = unsafe { self.lanes.lane(turn.lane) };
        let size = lane.as_ref().map_or(0, Lane::size_of_states);
        let partitions = lane.as_ref().map_or(0, Lane::partitions);
        if !self.is_split() && (size > self.most_bytes || partitions >= self.most_partitions) {
            // no driver has begun a morsel that far ahead while this one is not done
            self.lanes.split_at(turn.morsel + drivers);
        }
        if turn.morsel + 1 == self.lanes.split() {
            let left = self.lanes.len();
            let all = lane.take();
            let has = all.is_some();
            // no lane looks for it before the caller passed on this one
            *self.before.write().unwrap_or_else(PoisonError::into_inner) =
                all.map(|lane| Before { lane, shares: None, left });
            if has {
                self.has_before.store(true, Ordering::Release);
            }
        }
    }

    /// Whether several lanes share the partitions, or will.
    pub fn is_split(&self) -> bool {
        self.lanes.split() != u64::MAX
    }

    /// Whether the results of the morsel that `driver` ended are there.
    pub fn is_done(&self, driver: usize) -> KernelResult<bool> {
        Ok(self.driver(driver)?.left.load(Ordering::Acquire) == 0)
    }

    /// Ends `batch`, that of the first rows of `driver` whose results nobody took, once
    /// they are there. Returns [`Progress::NeedsInput`]. A cell that failed and that a call or a
    /// key reads, or a result that did, ends the input: `batch` has the rows before it, if there
    /// are any, and [`Progress::HasOutput`] asks for another call, which returns no rows but the
    /// error, as [`Progress::Failed`] tells. Fails with the error of a lane that did not run the
    /// morsel to its end, whichever thread that was.
    ///
    /// # Safety
    /// See [`WindowStream::begin`]. `batch` is the one for these rows.
    pub unsafe fn next(&self, driver: usize, batch: &mut RowBatch) -> KernelResult<Progress> {
        let too_early = || KernelError::invalid("results that nobody computed");
        // SAFETY: the driver is the caller.
        let is_ended = unsafe { self.own(driver) }?.is_ended;
        if is_ended && !self.is_done(driver)? {
            return Err(too_early());
        }
        let this = self.driver(driver)?;
        if let Some(error) = &*this.failure() {
            return Err(error.clone());
        }
        // SAFETY: the driver did not end its morsel, or it is done.
        let morsel = unsafe { &mut *this.morsel.get() };
        if morsel.taken
            >= if is_ended {
                morsel.kept
            } else {
                morsel.computed
            }
        {
            return Err(too_early());
        }
        let arrived = &mut morsel.batches[morsel.taken];
        let rows = arrived.take_rows();
        match arrived.failure() {
            None => {
                morsel.taken += 1;
                batch.end(rows, None)?;
                Ok(Progress::NeedsInput)
            }
            Some(_) if rows > 0 => {
                batch.end(rows, None)?;
                Ok(Progress::HasOutput)
            }
            failure => {
                batch.clear();
                batch.end(0, failure)?;
                Ok(Progress::Failed)
            }
        }
    }

    fn driver(&self, driver: usize) -> KernelResult<&Driver> {
        let driver = self.drivers.get(driver);
        driver.ok_or_else(|| KernelError::invalid("no such driver of a stream"))
    }

    /// # Safety
    /// See [`WindowStream::begin`]. The caller lets go of what an earlier call returned.
    #[allow(clippy::mut_from_ref)]
    unsafe fn own(&self, driver: usize) -> KernelResult<&mut Own> {
        // SAFETY: forwarded to the caller.
        Ok(unsafe { &mut *self.driver(driver)?.own.get() })
    }
}

impl Driver {
    /// A driver that looks for lanes from `lane` on.
    fn new(lane: usize, allocator: &QdbAllocator) -> Self {
        let own = Own {
            keys: None,
            morsel: 0,
            is_ended: true,
            is_broken: false,
            turns: 0,
            lane,
            is_through: true,
            called: None,
            finished: None,
        };
        let morsel = Morsel {
            batches: AcVec::new_in(allocator.clone()),
            kept: 0,
            computed: 0,
            taken: 0,
            size: 0,
        };
        Self {
            own: UnsafeCell::new(own),
            morsel: UnsafeCell::new(morsel),
            left: AtomicUsize::new(0),
            failure: Mutex::new(None),
            is_resting: AtomicBool::new(false),
        }
    }

    fn failure(&self) -> MutexGuard<'_, Option<KernelError>> {
        self.failure.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the driver rested, which it no longer does: the caller wakes it, or is the driver.
    fn stop_resting(&self) -> bool {
        self.is_resting.load(Ordering::SeqCst) && self.is_resting.swap(false, Ordering::SeqCst)
    }
}

impl Morsel {
    fn clear(&mut self) {
        (self.kept, self.computed, self.taken) = (0, 0, 0);
    }

    /// Whether an error ends the input in the morsel.
    fn has_failed(&mut self) -> bool {
        let last = self.batches[..self.kept].last_mut();
        last.is_some_and(|batch| batch.failure().is_some())
    }
}

struct HasMissingTask<'a> {
    numbers: &'a [u32],
}

impl SimdTask for HasMissingTask<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> bool {
        let no = Simd::<u32, 8>::splat(NO_NUMBER);
        let (chunks32, rest) = self.numbers.as_chunks::<32>();
        for block in chunks32 {
            let v0 = Simd::<u32, 8>::from_slice(&block[0..8]);
            let v1 = Simd::<u32, 8>::from_slice(&block[8..16]);
            let v2 = Simd::<u32, 8>::from_slice(&block[16..24]);
            let v3 = Simd::<u32, 8>::from_slice(&block[24..32]);
            let hit = v0.simd_eq(no) | v1.simd_eq(no) | v2.simd_eq(no) | v3.simd_eq(no);
            if hit.any() {
                return true;
            }
        }
        let (chunks8, tail) = rest.as_chunks::<8>();
        for block in chunks8 {
            if Simd::<u32, 8>::from_array(*block).simd_eq(no).any() {
                return true;
            }
        }
        for &v in tail {
            if v == NO_NUMBER {
                return true;
            }
        }
        false
    }
}

/// Whether a row has no number.
fn has_missing(tier: Tier, numbers: &[u32]) -> bool {
    dispatch(tier, HasMissingTask { numbers })
}

#[cold]
fn panicked() -> KernelError {
    KernelError::invalid("a stream whose partitions a thread left in the middle of a change")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::simd::Isa;
    use crate::kernel::sort::keys::KeyDesc;
    use crate::kernel::window::create::Family;
    use crate::kernel::window::frame::{Bound, Exclusion, Frame};
    use crate::kernel::window::operator::lane::FAR_BYTES;
    use crate::kernel::window::operator::spec::{CallOver, Kept, Order, WindowSpec};
    use std::collections::{HashMap, VecDeque};
    use std::sync::Condvar;

    #[test]
    fn has_missing_simd_matches_scalar_across_tiers_and_lengths() {
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            for len in 0..=70 {
                let mut v = vec![7u32; len];
                assert!(!has_missing(tier, &v), "tier {tier:?} len {len}");
                for pos in 0..len {
                    v[pos] = NO_NUMBER;
                    assert!(has_missing(tier, &v), "tier {tier:?} len {len} pos {pos}");
                    v[pos] = 7;
                }
            }
        }
    }

    #[test]
    fn stream_split_threshold_and_parallel_output_parity() {
        #[derive(Default)]
        struct Sig {
            set: Mutex<bool>,
            cv: Condvar,
        }
        impl Sig {
            fn wake(&self) {
                *self.set.lock().unwrap() = true;
                self.cv.notify_one();
            }
            fn wait(&self) {
                let mut g = self.set.lock().unwrap();
                while !*g {
                    g = self.cv.wait(g).unwrap();
                }
                *g = false;
            }
        }

        fn run_stream(
            keys: &[i32],
            drivers: usize,
            most_bytes: usize,
        ) -> (Vec<i64>, Vec<f64>, bool) {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let n = keys.len();
            let ts: Vec<i64> = (0..n as i64).map(|i| i * 5).collect();
            let vals: Vec<f64> = (0..n).map(|i| ((i % 31) as f64) * 0.5 + 1.0).collect();

            let order_keys = [KeyDesc {
                column: 1,
                ty: SqlType::TIMESTAMP_MICRO.code(),
                flags: 0,
                symbol_count: 0,
            }];
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    &[(0, SqlType::INT)],
                    &[
                        Kept { column: 0, ty: SqlType::INT, is_output: true },
                        Kept {
                            column: 1,
                            ty: SqlType::TIMESTAMP_MICRO,
                            is_output: false,
                        },
                        Kept { column: 2, ty: SqlType::DOUBLE, is_output: false },
                    ],
                    &[Order {
                        keys: &order_keys,
                        delivered_keys: 1,
                        has_exact_peers: false,
                    }],
                    &[
                        CallOver {
                            family: Family::RowNumber,
                            args: &[],
                            result: SqlType::LONG,
                            frame: Frame::rows(
                                Bound::UNBOUNDED_PRECEDING,
                                Bound::CURRENT_ROW,
                                Exclusion::NoOthers,
                            )
                            .unwrap(),
                            is_ignoring_nulls: false,
                            params: &[],
                            position: 0,
                            order: 0,
                        },
                        CallOver {
                            family: Family::Sum,
                            args: &[2],
                            result: SqlType::DOUBLE,
                            frame: Frame::rows(
                                Bound::UNBOUNDED_PRECEDING,
                                Bound::CURRENT_ROW,
                                Exclusion::NoOthers,
                            )
                            .unwrap(),
                            is_ignoring_nulls: false,
                            params: &[],
                            position: 0,
                            order: 0,
                        },
                    ],
                    Some(1),
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();

            let stream = WindowStream::new(Arc::clone(&spec), drivers, most_bytes, &alloc).unwrap();
            let morsel_rows = 2_048;
            let batch_rows = 512;
            let num_morsels = n.div_ceil(morsel_rows);
            let next_morsel = AtomicUsize::new(0);
            let sigs: Vec<Sig> = (0..drivers).map(|_| Sig::default()).collect();
            type MorselOut = (usize, Vec<i64>, Vec<f64>);
            let out_morsels: Mutex<Vec<MorselOut>> = Mutex::new(Vec::new());

            std::thread::scope(|s| {
                for drv in 0..drivers {
                    let stream = &stream;
                    let next_morsel = &next_morsel;
                    let sigs = &sigs;
                    let out_morsels = &out_morsels;
                    let alloc = &alloc;
                    let ts = &ts;
                    let vals = &vals;
                    s.spawn(move || {
                        let mut kept: VecDeque<RowBatch> = VecDeque::new();
                        loop {
                            let m = next_morsel.fetch_add(1, Ordering::Relaxed);
                            if m >= num_morsels {
                                break;
                            }
                            let lo = m * morsel_rows;
                            let hi = (lo + morsel_rows).min(n);
                            unsafe { stream.begin(drv, m as u64) }.unwrap();
                            let mut rn_out = Vec::with_capacity(hi - lo);
                            let mut sum_out = Vec::with_capacity(hi - lo);
                            let mut pos = lo;
                            while pos < hi {
                                let len = batch_rows.min(hi - pos);
                                let descs = [
                                    ColumnDesc {
                                        layout: layout::FIXED,
                                        ty: SqlType::INT.code(),
                                        data: keys[pos..pos + len].as_ptr() as u64,
                                        data_size: (len * 4) as u64,
                                        identity_step: 1,
                                        ..ColumnDesc::default()
                                    },
                                    ColumnDesc {
                                        layout: layout::FIXED,
                                        ty: SqlType::TIMESTAMP_MICRO.code(),
                                        data: ts[pos..pos + len].as_ptr() as u64,
                                        data_size: (len * 8) as u64,
                                        identity_step: 1,
                                        ..ColumnDesc::default()
                                    },
                                    ColumnDesc {
                                        layout: layout::FIXED,
                                        ty: SqlType::DOUBLE.code(),
                                        data: vals[pos..pos + len].as_ptr() as u64,
                                        data_size: (len * 8) as u64,
                                        identity_step: 1,
                                        ..ColumnDesc::default()
                                    },
                                ];
                                let input = WindowInput {
                                    columns: &descs,
                                    rows: len,
                                    first_token: pos as u64,
                                    lasting: &[],
                                    owners: &[],
                                };
                                let mut b = RowBatch::new(alloc);
                                if kept.is_empty() && unsafe { stream.has_turn(drv) }.unwrap() {
                                    unsafe { stream.push(drv, &input, &mut b) }.unwrap();
                                    let c1 = &b.columns()[3];
                                    let c2 = &b.columns()[4];
                                    rn_out.extend_from_slice(unsafe {
                                        std::slice::from_raw_parts(c1.data as *const i64, b.rows())
                                    });
                                    sum_out.extend_from_slice(unsafe {
                                        std::slice::from_raw_parts(c2.data as *const f64, b.rows())
                                    });
                                } else {
                                    unsafe { stream.keep(drv, &input, &mut b) }.unwrap();
                                    kept.push_back(b);
                                }
                                pos += len;
                            }
                            unsafe { stream.end(drv) }.unwrap();
                            loop {
                                while let Some(w) = unsafe { stream.run(drv) }.unwrap() {
                                    sigs[w].wake();
                                }
                                if stream.is_done(drv).unwrap() {
                                    break;
                                }
                                sigs[drv].wait();
                            }
                            while let Some(mut b) = kept.pop_front() {
                                unsafe { stream.next(drv, &mut b) }.unwrap();
                                let c1 = &b.columns()[3];
                                let c2 = &b.columns()[4];
                                rn_out.extend_from_slice(unsafe {
                                    std::slice::from_raw_parts(c1.data as *const i64, b.rows())
                                });
                                sum_out.extend_from_slice(unsafe {
                                    std::slice::from_raw_parts(c2.data as *const f64, b.rows())
                                });
                            }
                            out_morsels.lock().unwrap().push((m, rn_out, sum_out));
                        }
                    });
                }
            });

            let was_split = stream.is_split();
            if was_split {
                assert!(
                    stream.lanes.split() < num_morsels as u64,
                    "split stream must execute at least one post-split morsel"
                );
                assert!(
                    !stream.has_before.load(Ordering::Relaxed),
                    "pre-split state must be freed even when some lanes receive 0 post-split rows"
                );
                assert!(
                    stream.before.read().unwrap().is_none(),
                    "before slot must be cleared once split finishes"
                );
            }
            let mut results = out_morsels.into_inner().unwrap();
            results.sort_by_key(|(m, _, _)| *m);
            let mut all_rn = Vec::with_capacity(n);
            let mut all_sum = Vec::with_capacity(n);
            for (_, r, s) in results {
                all_rn.extend_from_slice(&r);
                all_sum.extend_from_slice(&s);
            }
            drop((stream, spec, alloc));
            assert_eq!(tas.rss_mem_used(), 0);
            (all_rn, all_sum, was_split)
        }

        fn check_oracle(keys: &[i32], rn: &[i64], sums: &[f64]) {
            let mut state: HashMap<i32, (i64, f64)> = HashMap::new();
            for (i, &k) in keys.iter().enumerate() {
                let val = ((i % 31) as f64) * 0.5 + 1.0;
                let entry = state.entry(k).or_insert((0, 0.0));
                entry.0 += 1;
                entry.1 += val;
                assert_eq!(rn[i], entry.0, "row_number mismatch at row {i}");
                assert!(
                    (sums[i] - entry.1).abs() <= 1e-9 * entry.1.abs().max(1.0),
                    "sum mismatch at row {i}: got {} exp {}",
                    sums[i],
                    entry.1
                );
            }
        }

        // 1. 10 partitions: stays unsplit (`false`) with FAR_BYTES.
        let k10: Vec<i32> = (0..12_000).map(|i| i % 10).collect();
        let (rn, sm, sp) = run_stream(&k10, 4, FAR_BYTES);
        assert!(!sp, "10 partitions must stay unsplit");
        check_oracle(&k10, &rn, &sm);

        // 2. 998 partitions (matching WindowInParallelTest): stays unsplit (`false`) with FAR_BYTES.
        let k998: Vec<i32> = (0..16_000)
            .map(|i| {
                if i % 101 == 0 {
                    i32::MIN
                } else {
                    (i * 7_919) % 997
                }
            })
            .collect();
        let (rn, sm, sp) = run_stream(&k998, 4, FAR_BYTES);
        assert!(!sp, "998 partitions must stay unsplit");
        check_oracle(&k998, &rn, &sm);

        // 3. 2,500 partitions with NULLs + late-arriving keys after split: splits (`true`) with FAR_BYTES!
        let k2500: Vec<i32> = (0..24_000)
            .map(|i| {
                if i % 53 == 0 {
                    i32::MIN
                } else if i < 8_000 {
                    i % 1_500
                } else {
                    i % 2_500
                }
            })
            .collect();
        let (rn, sm, sp) = run_stream(&k2500, 4, FAR_BYTES);
        assert!(sp, "2,500 partitions must split into parallel lanes");
        check_oracle(&k2500, &rn, &sm);

        // 4. `most_bytes = usize::MAX` forces unsplit even with 2,500 partitions.
        let (rn, sm, sp) = run_stream(&k2500, 4, usize::MAX);
        assert!(!sp, "usize::MAX must prevent splitting");
        check_oracle(&k2500, &rn, &sm);

        // 5. `most_bytes = 0` forces split at 2 partitions across 8 morsels (morsels 4..8 run
        //    post-split across all 8 lanes with at least 6 lanes receiving 0 rows, exercising
        //    `before` / shared `KeyMap` release on empty lanes).
        let k2: Vec<i32> = (0..16_000).map(|i| i & 1).collect();
        let (rn, sm, sp) = run_stream(&k2, 4, 0);
        assert!(sp, "most_bytes = 0 must split at 2 partitions");
        check_oracle(&k2, &rn, &sm);
    }

    #[test]
    fn mid_stream_split_nth_value_ignore_nulls_current_row_and_heap_state_retention() {
        #[derive(Default)]
        struct Sig {
            set: Mutex<bool>,
            cv: Condvar,
        }
        impl Sig {
            fn wake(&self) {
                *self.set.lock().unwrap() = true;
                self.cv.notify_one();
            }
            fn wait(&self) {
                let mut g = self.set.lock().unwrap();
                while !*g {
                    g = self.cv.wait(g).unwrap();
                }
                *g = false;
            }
        }

        fn run_nth_stream(
            keys: &[i32],
            vals: &[f64],
            frame: Frame,
            force_mid_stream_split: bool,
        ) -> (Vec<f64>, bool, bool) {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let n = keys.len();
            let drivers = 4usize;
            let ts: Vec<i64> = (0..n as i64).map(|i| i * 5).collect();
            let order_keys = [KeyDesc {
                column: 1,
                ty: SqlType::TIMESTAMP_MICRO.code(),
                flags: 0,
                symbol_count: 0,
            }];
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    &[(0, SqlType::INT)],
                    &[
                        Kept { column: 0, ty: SqlType::INT, is_output: true },
                        Kept {
                            column: 1,
                            ty: SqlType::TIMESTAMP_MICRO,
                            is_output: false,
                        },
                        Kept { column: 2, ty: SqlType::DOUBLE, is_output: false },
                    ],
                    &[Order {
                        keys: &order_keys,
                        delivered_keys: 1,
                        has_exact_peers: false,
                    }],
                    &[CallOver {
                        family: Family::NthValue,
                        args: &[2],
                        result: SqlType::DOUBLE,
                        frame,
                        is_ignoring_nulls: true,
                        params: &[2],
                        position: 0,
                        order: 0,
                    }],
                    Some(1),
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();

            let mut stream = WindowStream::new(Arc::clone(&spec), drivers, 0, &alloc).unwrap();
            if force_mid_stream_split {
                let lanes = stream.lanes.len();
                stream.lanes = Lanes::new(lanes, drivers, false, &alloc).unwrap();
            }
            let morsel_rows = 2_048;
            let batch_rows = 512;
            let num_morsels = n.div_ceil(morsel_rows);
            let next_morsel = AtomicUsize::new(0);
            let sigs: Vec<Sig> = (0..drivers).map(|_| Sig::default()).collect();
            let out_morsels: Mutex<Vec<(usize, Vec<f64>)>> = Mutex::new(Vec::new());

            std::thread::scope(|s| {
                for drv in 0..drivers {
                    let stream = &stream;
                    let next_morsel = &next_morsel;
                    let sigs = &sigs;
                    let out_morsels = &out_morsels;
                    let alloc = &alloc;
                    let ts = &ts;
                    s.spawn(move || {
                        let mut kept: VecDeque<RowBatch> = VecDeque::new();
                        loop {
                            let m = next_morsel.fetch_add(1, Ordering::Relaxed);
                            if m >= num_morsels {
                                break;
                            }
                            let lo = m * morsel_rows;
                            let hi = (lo + morsel_rows).min(n);
                            unsafe { stream.begin(drv, m as u64) }.unwrap();
                            let mut nth_out = Vec::with_capacity(hi - lo);
                            let mut pos = lo;
                            while pos < hi {
                                let len = batch_rows.min(hi - pos);
                                let descs = [
                                    ColumnDesc {
                                        layout: layout::FIXED,
                                        ty: SqlType::INT.code(),
                                        data: keys[pos..pos + len].as_ptr() as u64,
                                        data_size: (len * 4) as u64,
                                        identity_step: 1,
                                        ..ColumnDesc::default()
                                    },
                                    ColumnDesc {
                                        layout: layout::FIXED,
                                        ty: SqlType::TIMESTAMP_MICRO.code(),
                                        data: ts[pos..pos + len].as_ptr() as u64,
                                        data_size: (len * 8) as u64,
                                        identity_step: 1,
                                        ..ColumnDesc::default()
                                    },
                                    ColumnDesc {
                                        layout: layout::FIXED,
                                        ty: SqlType::DOUBLE.code(),
                                        data: vals[pos..pos + len].as_ptr() as u64,
                                        data_size: (len * 8) as u64,
                                        identity_step: 1,
                                        ..ColumnDesc::default()
                                    },
                                ];
                                let input = WindowInput {
                                    columns: &descs,
                                    rows: len,
                                    first_token: pos as u64,
                                    lasting: &[],
                                    owners: &[],
                                };
                                let mut b = RowBatch::new(alloc);
                                if kept.is_empty() && unsafe { stream.has_turn(drv) }.unwrap() {
                                    unsafe { stream.push(drv, &input, &mut b) }.unwrap();
                                    let c = &b.columns()[3];
                                    nth_out.extend_from_slice(unsafe {
                                        std::slice::from_raw_parts(c.data as *const f64, b.rows())
                                    });
                                } else {
                                    unsafe { stream.keep(drv, &input, &mut b) }.unwrap();
                                    kept.push_back(b);
                                }
                                pos += len;
                            }
                            unsafe { stream.end(drv) }.unwrap();
                            loop {
                                while let Some(w) = unsafe { stream.run(drv) }.unwrap() {
                                    sigs[w].wake();
                                }
                                if stream.is_done(drv).unwrap() {
                                    break;
                                }
                                sigs[drv].wait();
                            }
                            while let Some(mut b) = kept.pop_front() {
                                unsafe { stream.next(drv, &mut b) }.unwrap();
                                let c = &b.columns()[3];
                                nth_out.extend_from_slice(unsafe {
                                    std::slice::from_raw_parts(c.data as *const f64, b.rows())
                                });
                            }
                            out_morsels.lock().unwrap().push((m, nth_out));
                        }
                    });
                }
            });

            let split_at = stream.lanes.split();
            let split_mid_stream = split_at > 0 && split_at < num_morsels as u64;
            assert!(
                !stream.has_before.load(Ordering::Relaxed),
                "all lanes must claim their shares after split"
            );
            let retained_before = stream.before.read().unwrap().is_some();

            let mut results = out_morsels.into_inner().unwrap();
            results.sort_by_key(|(m, _)| *m);
            let mut all_out = Vec::with_capacity(n);
            for (_, v) in results {
                all_out.extend_from_slice(&v);
            }
            drop((stream, spec, alloc));
            assert_eq!(tas.rss_mem_used(), 0);
            (all_out, split_mid_stream, retained_before)
        }

        let n = 16_384;
        let keys: Vec<i32> = (0..n)
            .map(|i| if i % 29 == 0 { i32::MIN } else { i % 64 })
            .collect();
        let vals: Vec<f64> = (0..n)
            .map(|i| {
                if i % 5 == 0 {
                    f64::NAN
                } else {
                    (i as f64) * 0.25 + 1.0
                }
            })
            .collect();

        // 1. NTH_VALUE(x, 2) IGNORE NULLS OVER (PARTITION BY p ROWS BETWEEN CURRENT ROW AND CURRENT ROW):
        //    starts unsplit, splits mid-stream, short-circuits to Keep::Null without allocating
        //    heap state, releases `before`, and emits NULL for every row.
        let current_row =
            Frame::rows(Bound::CURRENT_ROW, Bound::CURRENT_ROW, Exclusion::NoOthers).unwrap();
        let (out_cr, split_mid, retained_cr) = run_nth_stream(&keys, &vals, current_row, false);
        assert!(split_mid, "CURRENT ROW stream must split mid-stream");
        assert!(
            !retained_cr,
            "non-heap lane must release before after split completes"
        );
        assert!(out_cr.iter().all(|v| v.is_nan()));

        // 2. Heap-backed Keep::Frame lane forced through a mid-stream split: `before.lane` must
        //    be retained until `WindowStream` drops so copied `Queue` pointers stay valid, and
        //    every post-split row must match the exact sliding NTH_VALUE(x, 2) IGNORE NULLS oracle.
        let sliding =
            Frame::rows(Bound::preceding(5), Bound::CURRENT_ROW, Exclusion::NoOthers).unwrap();
        let (out_slid, split_mid, retained_slid) = run_nth_stream(&keys, &vals, sliding, true);
        assert!(split_mid, "forced sliding stream must split mid-stream");
        assert!(
            retained_slid,
            "heap-backed lane must retain before.lane until stream drop"
        );
        let mut history: HashMap<i32, VecDeque<f64>> = HashMap::new();
        for (i, (&k, &v)) in keys.iter().zip(&vals).enumerate() {
            let h = history.entry(k).or_default();
            h.push_back(v);
            if h.len() > 6 {
                h.pop_front();
            }
            let expected = h.iter().copied().filter(|x| !x.is_nan()).nth(1);
            match expected {
                Some(exp) => assert_eq!(out_slid[i].to_bits(), exp.to_bits(), "row {i}"),
                None => assert!(out_slid[i].is_nan(), "row {i}: got {}", out_slid[i]),
            }
        }
    }
}
