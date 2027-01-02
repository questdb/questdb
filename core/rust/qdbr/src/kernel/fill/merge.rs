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
//! What the drivers of a FILL with keys kept, brought into the order of the output.
//!
//! The rounds give the keys their numbers, split the rows into ranges of the output that fit into
//! the caches, order those of each range, and lead lines from range to range. A small input needs
//! no other thread: the one that plans runs all of it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::fill::columns::Data;
use crate::kernel::fill::keyed::{key_of, Filling, Merged};
use crate::kernel::fill::keys::{DriverKeys, KeyNumbers, Numberer, Place};
use crate::kernel::fill::link::{link, Linked};
use crate::kernel::fill::order::{
    cut_runs, is_by_bucket, place_runs, sample, split, Edge, Index, Orderer, Piece, Plan, Slice,
};
use crate::kernel::fill::ranges::Ranges;
use crate::kernel::fill::rows::{Chunk, DriverRows};
use crate::kernel::fill::shape::{Cut, Shape};
use crate::kernel::held::shared;
use crate::kernel::lists::{pop, Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::rounds::{Next, Round};
use crate::kernel::row_store::{FailedCells, Kept, RowBatch, RowBuffer};
use crate::kernel::simd::Tier;
use std::sync::Arc;

/// The bytes of rows that one thread brings into order faster than several.
const SMALL_BYTES: usize = 1 << 17;

/// What a driver leaves.
pub(super) struct Source {
    pub keys: Option<DriverKeys>,
    pub rows: DriverRows,
    pub is_ordered: bool,
}

impl Renew for Source {
    fn renew(&mut self, excess: &mut Excess) {
        if let Some(keys) = &mut self.keys {
            keys.renew(excess);
        }
        self.rows.renew(excess);
        self.is_ordered = true;
    }
}

/// What a thread needs to run tasks.
pub(super) struct Worker {
    orderer: Orderer,
    numberer: Option<Numberer>,
    tier: Tier,
}

impl Renew for Worker {
    fn renew(&mut self, excess: &mut Excess) {
        self.orderer.renew(excess);
        self.numberer.iter_mut().for_each(|own| own.renew(excess));
    }
}

impl Worker {
    pub fn new(allocator: &QdbAllocator) -> Self {
        let tier = Tier::detect();
        Self {
            orderer: Orderer::new(tier, allocator),
            numberer: None,
            tier,
        }
    }
}

/// What the tasks of the rounds do.
enum Task {
    /// Takes the keys of the driver to their partitions.
    Spread(usize),
    /// Numbers the keys of the partition.
    Number(usize, AcVec<RowBuffer>),
    /// Finds the ranges of the rows of the piece.
    Split(usize),
    /// Joins the rows of a range, which are in order.
    Join(AcVec<Slice>),
    /// Orders the rows of the range.
    Sort(usize),
    /// Copies the keys of a block.
    Keys(u32),
    /// Leads the lines of the keys of a block from range to range.
    Link(u32),
}

/// What a task returns.
#[allow(clippy::large_enum_variant)] // there are few, as there is one for each range
enum Done {
    Spread(Spread, AcVec<Place>),
    Number(AcVec<u64>),
    Split(Index),
    Order(Data, AcVec<Edge>, Option<Chunk>),
    Keys(RowBatch),
    Link(Linked),
}

#[derive(Copy, Clone)]
enum Step {
    Spread,
    Number,
    Split,
    Order,
    Link,
}

/// The keys and the ranges of the output.
struct Layout {
    numbers: KeyNumbers,
    shape: Shape,
    cuts: AcVec<Cut>,
}

/// The merge between its first round and the last one.
pub(super) struct Merge {
    /// The steps that are left, each of which may need a round.
    steps: std::array::IntoIter<Step, 5>,
    round: Round<Task, Done>,
    is_small: bool,
    is_ordered: bool,
    source_count: usize,
    drivers: AcVec<DriverKeys>,
    /// The rows of all drivers, until they are ordered.
    pieces: AcVec<Piece>,
    rows: usize,
    kept: AcVec<Kept>,
    failed: FailedCells,
    /// For keys that several threads number.
    partitioning: Option<Partitioning>,
    spreads: AcVec<Spread>,
    places: AcVec<AcVec<Place>>,
    partitions: AcVec<AcVec<u64>>,
    numbers: Option<KeyNumbers>,
    layout: Option<Layout>,
    /// By range its rows, when they are in order.
    slices: AcVec<AcVec<Slice>>,
    /// By piece the ranges of its rows, when they are not, and there are several.
    indexes: AcVec<Index>,
    data: AcVec<Arc<Data, QdbAllocator>>,
    edges: AcVec<AcVec<Edge>>,
    keys: AcVec<Arc<RowBatch, QdbAllocator>>,
    linked: AcVec<Linked>,
    /// Recycled back to a kept driver when there is one driver and one range.
    spare_keys: Option<DriverKeys>,
    spare_chunk: Option<Chunk>,
}

impl Merge {
    pub fn new(filling: &Filling, mut sources: AcVec<Option<Source>>) -> KernelResult<Self> {
        let allocator = sources.allocator().clone();
        let mut own = Self {
            steps: [
                Step::Spread,
                Step::Number,
                Step::Split,
                Step::Order,
                Step::Link,
            ]
            .into_iter(),
            round: Round::new(&allocator),
            is_small: false,
            is_ordered: true,
            source_count: 0,
            drivers: AcVec::new_in(allocator.clone()),
            pieces: AcVec::new_in(allocator.clone()),
            rows: 0,
            kept: AcVec::new_in(allocator.clone()),
            failed: FailedCells::new(&allocator),
            partitioning: None,
            spreads: AcVec::new_in(allocator.clone()),
            places: AcVec::new_in(allocator.clone()),
            partitions: AcVec::new_in(allocator.clone()),
            numbers: None,
            layout: None,
            slices: AcVec::new_in(allocator.clone()),
            indexes: AcVec::new_in(allocator.clone()),
            data: AcVec::new_in(allocator.clone()),
            edges: AcVec::new_in(allocator.clone()),
            keys: AcVec::new_in(allocator.clone()),
            linked: AcVec::new_in(allocator.clone()),
            spare_keys: None,
            spare_chunk: None,
        };
        let sources = sources.iter_mut().filter_map(Option::take);
        for (driver, Source { keys, rows, is_ordered }) in sources.enumerate() {
            own.source_count += 1;
            own.is_ordered &= is_ordered;
            own.rows += rows.len();
            let (mut chunks, kept) = rows.end()?;
            chunks.reverse();
            while let Some(chunk) = pop(&mut chunks) {
                let places = AcVec::new_in(allocator.clone());
                own.pieces.push(Piece { chunk, driver, places })?;
            }
            if let Some(keys) = keys {
                own.drivers.push(keys)?;
            }
            own.failed.append(&kept.failed)?;
            own.kept.push(kept)?;
        }
        own.failed.sort();
        own.is_small = own.rows * filling.spec.row_bytes() <= SMALL_BYTES;
        Ok(own)
    }

    /// Takes what the last round made, and plans the next one that has tasks for several threads.
    pub fn next_round(
        mut self,
        filling: &Filling,
        mut kept_worker: Option<&mut Worker>,
    ) -> KernelResult<Next<Self, Merged>> {
        let mut local_worker = None;
        loop {
            self.take()?;
            let Some(step) = self.steps.next() else {
                return Ok(Next::Result(self.finish(filling)?));
            };
            self.plan_step(filling, step)?;
            match self.round.tasks() {
                0 => {}
                tasks if tasks > 1 && !self.is_small => return Ok(Next::Tasks(tasks, self)),
                tasks => {
                    let worker = match &mut kept_worker {
                        Some(worker) => &mut **worker,
                        None => {
                            local_worker.get_or_insert_with(|| Worker::new(self.kept.allocator()))
                        }
                    };
                    (0..tasks).try_for_each(|task| self.run(filling, task, worker))?;
                }
            }
        }
    }

    fn take(&mut self) -> KernelResult<()> {
        let Self {
            round,
            spreads,
            places,
            partitions,
            indexes,
            data,
            edges,
            keys,
            linked,
            spare_chunk,
            ..
        } = self;
        round.end(|done| {
            match done {
                Done::Spread(spread, own) => {
                    spreads.push(spread)?;
                    places.push(own)?;
                }
                Done::Number(own) => partitions.push(own)?,
                Done::Split(own) => indexes.push(own)?,
                Done::Order(own, own_edges, spare) => {
                    data.push(shared(own, edges.allocator())?)?;
                    edges.push(own_edges)?;
                    if spare_chunk.is_none() && spare.is_some() {
                        *spare_chunk = spare;
                    }
                }
                Done::Keys(own) => keys.push(shared(own, edges.allocator())?)?,
                Done::Link(own) => linked.push(own)?,
            }
            Ok(())
        })
    }

    fn plan<'a>(&'a self, filling: &'a Filling) -> KernelResult<Plan<'a>> {
        let layout = self.layout.as_ref();
        let layout = layout.ok_or_else(|| KernelError::invalid("a FILL without its keys"))?;
        Ok(Plan {
            spec: &filling.spec,
            grid: filling.grid()?,
            shape: &layout.shape,
            numbers: &layout.numbers,
            has_failed: !self.failed.is_empty(),
            copies_texts: layout.cuts.len() > 1,
        })
    }

    fn cuts(&self) -> &[Cut] {
        self.layout.as_ref().map_or(&[], |layout| &layout.cuts)
    }

    fn plan_step(&mut self, filling: &Filling, step: Step) -> KernelResult<()> {
        let allocator = self.kept.allocator().clone();
        let spec = &*filling.spec;
        match step {
            Step::Spread => {
                let Some(key_spec) = &spec.key else {
                    return Ok(());
                };
                let drivers = &self.drivers;
                self.numbers =
                    KeyNumbers::new(&key_spec.shape, drivers, !self.is_small, &allocator)?;
                if self.numbers.is_none() {
                    self.partitioning = Some(KeyNumbers::partitioning(drivers)?);
                    (0..drivers.len()).try_for_each(|at| self.round.push(Task::Spread(at)))?;
                }
            }
            Step::Number => {
                let Some(partitioning) = self.partitioning else {
                    return Ok(());
                };
                let size = self.drivers.first().map_or(0, DriverKeys::entry_size);
                for at in 0..partitioning.count() {
                    let mut buffers = AcVec::new_in(allocator.clone());
                    for spread in self.spreads.iter_mut() {
                        spread.take(partitioning, at, size, &mut buffers)?;
                    }
                    self.round.push(Task::Number(at, buffers))?;
                }
            }
            Step::Split => {
                self.spreads.clear();
                let (numbers, key_count) = if spec.key.is_some() {
                    let numbers = match self.numbers.take() {
                        Some(numbers) => numbers,
                        None => {
                            let empty = AcVec::new_in(allocator.clone());
                            let places = std::mem::replace(&mut self.places, empty);
                            KeyNumbers::join(&self.drivers, places, &self.partitions, &allocator)?
                        }
                    };
                    let key_count = numbers.keys.len();
                    (numbers, key_count)
                } else {
                    // Unkeyed FILL: 1 virtual key 0, empty KeyNumbers maps driver key 0 -> 0 with 0 allocs.
                    let numbers =
                        KeyNumbers::join(&[], AcVec::new_in(allocator.clone()), &[], &allocator)?;
                    (numbers, 1)
                };
                self.partitions.clear();
                let grid = filling.grid()?;
                let shape = Shape::new(grid, key_count, filling.output_drivers())?;
                let cuts = shape.cut(
                    grid,
                    self.rows,
                    spec.row_bytes(),
                    &allocator,
                    |every, take| sample(&self.pieces, &numbers, every, take),
                )?;
                let runs = place_runs(&mut self.pieces, &allocator)?;
                let is_by_bucket = self.is_ordered && is_by_bucket(&self.pieces, &runs)?;
                if is_by_bucket && shape.blocks == 1 {
                    self.slices = cut_runs(&self.pieces, &runs, &cuts, &allocator)?;
                    // so each goes with the last range that reads it
                    self.pieces.clear();
                } else if cuts.len() > 1 {
                    (0..self.pieces.len()).try_for_each(|at| self.round.push(Task::Split(at)))?;
                }
                self.layout = Some(Layout { numbers, shape, cuts });
            }
            Step::Order => {
                if self.slices.is_empty() {
                    let ranges = self.cuts().len();
                    (0..ranges).try_for_each(|range| self.round.push(Task::Sort(range)))?;
                }
                for slices in self.slices.iter_mut() {
                    let slices = std::mem::replace(slices, AcVec::new_in(allocator.clone()));
                    self.round.push(Task::Join(slices))?;
                }
                if spec.key.is_some() {
                    self.plan_blocks(Task::Keys)?;
                }
            }
            Step::Link => {
                if self.cuts().len() == 1 && self.source_count == 1 {
                    self.spare_keys = pop(&mut self.drivers);
                    if self.spare_chunk.is_none() && self.pieces.len() == 1 {
                        self.spare_chunk = pop(&mut self.pieces)
                            .and_then(|piece| Arc::try_unwrap(piece.chunk).ok());
                    }
                } else {
                    self.spare_chunk = None;
                }
                self.drivers.clear();
                self.pieces.clear();
                self.indexes.clear();
                if self.cuts().len() > 1 && self.failed.is_empty() {
                    self.kept.clear();
                }
                if spec.has_lines() {
                    self.plan_blocks(Task::Link)?;
                }
            }
        }
        Ok(())
    }

    fn plan_blocks(&mut self, task: impl Fn(u32) -> Task) -> KernelResult<()> {
        let blocks = self.layout.as_ref().map_or(0, |layout| layout.shape.blocks);
        (0..blocks).try_for_each(|block| self.round.push(task(block)))
    }

    /// Runs a task of the round.
    pub fn run(&self, filling: &Filling, task: usize, worker: &mut Worker) -> KernelResult<()> {
        let allocator = self.kept.allocator();
        let Worker { orderer, numberer, tier } = worker;
        self.round.run(task, |task| match task {
            Task::Spread(at) => {
                let driver = self.drivers.get(at).zip(self.partitioning);
                let (driver, partitioning) =
                    driver.ok_or_else(|| KernelError::invalid("no keys to spread"))?;
                let (spread, places) = KeyNumbers::spread(driver, partitioning, *tier, allocator)?;
                Ok(Done::Spread(spread, places))
            }
            // SAFETY: the last round made the buffers, a partition has the places of its own
            // keys, and the drivers keep the keys.
            Task::Number(at, buffers) => {
                let numberer = match numberer {
                    Some(numberer) => numberer,
                    none => none.insert(Numberer::new(
                        &key_of(&filling.spec)?.shape,
                        *tier,
                        orderer.allocator(),
                    )?),
                };
                Ok(Done::Number(unsafe { numberer.number(at, buffers) }?))
            }
            Task::Split(at) => {
                let piece = self.pieces.get(at);
                let piece = piece.ok_or_else(|| KernelError::invalid("no rows to split"))?;
                Ok(Done::Split(split(self.plan(filling)?, self.cuts(), piece)?))
            }
            // SAFETY: the drivers keep what the rows point at, here and below.
            Task::Join(slices) => {
                let (data, edges, spare) = unsafe { orderer.join(self.plan(filling)?, slices) }?;
                Ok(Done::Order(data, edges, spare))
            }
            Task::Sort(range) => {
                let (plan, pieces, indexes) = (self.plan(filling)?, &self.pieces, &self.indexes);
                let (data, edges) =
                    unsafe { orderer.sort(plan, pieces, indexes, range, allocator) }?;
                Ok(Done::Order(data, edges, None))
            }
            Task::Keys(block) => Ok(Done::Keys(unsafe {
                copy_keys(self.plan(filling)?, block, allocator)
            }?)),
            // SAFETY: each task has a block of its own, and all rows are in order.
            Task::Link(block) => Ok(Done::Link(unsafe {
                link(
                    self.plan(filling)?,
                    &self.data,
                    &self.edges,
                    block,
                    allocator,
                )
            }?)),
        })
    }

    fn finish(mut self, filling: &Filling) -> KernelResult<Merged> {
        let allocator = self.kept.allocator().clone();
        let linked = std::mem::replace(&mut self.linked, AcVec::new_in(allocator));
        let ranges = Ranges::new(
            self.plan(filling)?,
            self.cuts(),
            &self.data,
            linked,
            filling.output_drivers(),
        )?;
        let Self {
            layout,
            keys,
            failed,
            kept,
            spare_keys,
            spare_chunk,
            ..
        } = self;
        let layout = layout.ok_or_else(|| KernelError::invalid("a FILL without its keys"))?;
        Ok(Merged {
            shape: layout.shape,
            keys,
            ranges,
            failed,
            _kept: kept,
            spare_keys,
            spare_chunk,
        })
    }
}

/// The columns of the keys of a block, with copies of their texts.
///
/// # Safety
/// The drivers have the keys.
unsafe fn copy_keys(plan: Plan, block: u32, allocator: &QdbAllocator) -> KernelResult<RowBatch> {
    let key = key_of(plan.spec)?;
    let keys = plan.shape.keys_of(block);
    let rows = plan
        .numbers
        .keys
        .get(keys.first as usize..(keys.first + keys.len) as usize);
    let fields = plan
        .spec
        .fields
        .get(..key.columns.len())
        .unwrap_or_default();
    let mut batch = RowBatch::new(allocator);
    // no key failed: its row did
    let no_errors = FailedCells::new(allocator);
    // SAFETY: forwarded to the caller.
    unsafe {
        batch.gather(
            &key.layout,
            fields,
            rows.unwrap_or_default(),
            &[],
            &no_errors,
            false,
        )?;
        batch.keep_texts()?;
    }
    batch.end(keys.len as usize, None)?;
    Ok(batch)
}
