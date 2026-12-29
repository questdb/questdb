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

//! A join by keys or one without an equality, behind one set of calls, so a caller plans,
//! schedules and reads both alike.
//!
//! The calls are those of [`crate::kernel::join`]. The build of a join without an equality is
//! ready after one round without a task, and its units have a batch of rows each.
//!
//! A join that counts returns batches without a column, whose rows are those it would
//! return.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::state::State;
use crate::kernel::held::shared;
use crate::kernel::join::block::{
    BlockDriver, BlockParts, BlockSpec, Side, SideDriver, SideReader, SideSpec,
};
use crate::kernel::join::build::Build;
use crate::kernel::join::collect::BuildDriver;
use crate::kernel::join::numbers::NumberedReader;
use crate::kernel::join::probe::{BuildReader, ProbeDriver};
use crate::kernel::join::spec::{JoinKind, JoinSpec, SpecParts};
use crate::kernel::lists::{copied, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::runtime_filter::RuntimeFilter;
use crate::kernel::symbol_map::SymbolMapDesc;
use std::sync::Arc;

/// A join as its plan knows it, which every execution shares.
pub enum EitherSpec {
    Keyed(Arc<JoinSpec, QdbAllocator>),
    Block(Arc<BlockJoin, QdbAllocator>),
}

/// A join without an equality.
pub struct BlockJoin {
    build: Arc<SideSpec, QdbAllocator>,
    probe: Arc<BlockSpec, QdbAllocator>,
    kind: JoinKind,
    /// The build columns of the output, by their index in the build side.
    output: AcVec<u32>,
    is_paired: bool,
}

impl EitherSpec {
    /// See [`NumberedReader::new`].
    pub fn numbered_reader(
        &self,
        columns: &[u32],
        allocator: &QdbAllocator,
    ) -> KernelResult<NumberedReader> {
        match self {
            Self::Keyed(spec) => NumberedReader::new(Arc::clone(spec), columns, allocator),
            Self::Block(_) => Err(other_join()),
        }
    }

    /// A join without a key in `parts` is one without an equality, whose `paired` and
    /// `is_ordered` are those of [`BlockParts`]. The output of one with keys always follows
    /// the probing batch.
    pub fn new(
        parts: SpecParts,
        paired: Option<u32>,
        is_ordered: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if !parts.keys.is_empty() {
            if paired.is_some() {
                return Err(KernelError::invalid(
                    "a join by keys of rows that pair with none",
                ));
            }
            return Ok(Self::Keyed(shared(
                JoinSpec::new(parts, allocator)?,
                allocator,
            )?));
        }
        if parts.deferred.is_some() {
            return Err(KernelError::invalid(
                "a join without a key by the numbers of its rows",
            ));
        }
        let SpecParts {
            kind,
            stored,
            residual,
            is_marked,
            is_counting,
            extremes,
            ..
        } = parts;
        let extremes = if let Some(col) = extremes {
            if !matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                return Err(KernelError::invalid(
                    "a join that returns pairs cannot fold to extremes",
                ));
            }
            let &(_, ty) = stored.get(col as usize).ok_or_else(|| {
                KernelError::invalid(format!("a join stores no build column {col}"))
            })?;
            crate::kernel::join::fold::Fold::extremes(0, ty)?;
            Some((col, ty))
        } else {
            None
        };
        let build = SideSpec::with_extremes(stored, kind.marks_build(), extremes, allocator)?;
        let probe = BlockParts {
            kind,
            output: parts.output,
            residual,
            paired,
            is_marked,
            is_counting,
            is_ordered,
        };
        let output = copied(parts.output, allocator)?;
        let join = BlockJoin {
            build: shared(build, allocator)?,
            probe: shared(BlockSpec::new(probe, allocator)?, allocator)?,
            kind,
            output,
            is_paired: paired.is_some(),
        };
        Ok(Self::Block(shared(join, allocator)?))
    }
}

/// The build side of one execution.
#[allow(clippy::large_enum_variant)] // a query has one per join, in the memory it is charged for
pub enum EitherBuild {
    Keyed(Build),
    Block {
        join: Arc<BlockJoin, QdbAllocator>,
        side: Side,
    },
}

impl EitherBuild {
    /// See [`Build::row_numbers`].
    pub fn row_numbers(&self) -> KernelResult<Option<u32>> {
        match self {
            Self::Keyed(build) => build.row_numbers(),
            Self::Block { .. } => Ok(None),
        }
    }

    /// See [`Build::has_unique_keys`]. The rows of a block have none.
    pub fn has_unique_keys(&self) -> KernelResult<bool> {
        match self {
            Self::Keyed(build) => build.has_unique_keys(),
            Self::Block { .. } => Ok(false),
        }
    }

    /// See [`Build::drop_row_numbers`]. The rows of a block have none.
    pub fn drop_row_numbers(&self) -> KernelResult<()> {
        match self {
            Self::Keyed(build) => build.drop_row_numbers(),
            Self::Block { .. } => Ok(()),
        }
    }

    /// See [`NumberedReader::read`].
    ///
    /// # Safety
    /// As for [`NumberedReader::read`].
    pub unsafe fn read_numbered(
        &self,
        reader: &mut NumberedReader,
        batch: &mut RowBatch,
        column: usize,
    ) -> KernelResult<()> {
        match self {
            // SAFETY: forwarded to the caller.
            Self::Keyed(build) => unsafe { reader.read(build, batch, column) },
            Self::Block { .. } => Err(other_join()),
        }
    }

    /// See [`Build::new`].
    pub fn new(
        spec: &EitherSpec,
        expected_rows: u64,
        prior_bits: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(match spec {
            EitherSpec::Keyed(spec) => {
                let spec = Arc::clone(spec);
                Self::Keyed(Build::new(spec, expected_rows, prior_bits, allocator)?)
            }
            EitherSpec::Block(join) => Self::Block {
                join: Arc::clone(join),
                side: Side::new(Arc::clone(&join.build), allocator),
            },
        })
    }

    /// See [`Build::renew`]. The rows of a block join leave nothing.
    pub fn renew(&mut self, expected_rows: u64, excess: &mut Excess) -> KernelResult<()> {
        match self {
            Self::Keyed(build) => build.renew(expected_rows, excess),
            Self::Block { side, .. } => {
                side.renew(excess);
                Ok(())
            }
        }
    }

    /// See [`Build::finish`].
    pub fn finish(&self, driver: &mut EitherBuildDriver) -> KernelResult<()> {
        match (self, driver) {
            (Self::Keyed(build), EitherBuildDriver::Keyed(driver)) => build.finish(driver),
            (Self::Block { side, .. }, EitherBuildDriver::Block(driver)) => side.finish(driver),
            _ => Err(other_join()),
        }
    }

    /// See [`Build::next_round`].
    ///
    /// # Safety
    /// As for [`Build::next_round`].
    pub unsafe fn next_round(&self, symbols: &[u64], drivers: usize) -> KernelResult<usize> {
        // SAFETY: forwarded to the caller.
        unsafe { self.next_round_with_maps(symbols, &[], drivers) }
    }

    /// See [`Build::next_round_with_maps`].
    ///
    /// # Safety
    /// As for [`Build::next_round_with_maps`].
    pub unsafe fn next_round_with_maps(
        &self,
        symbols: &[u64],
        symbol_maps: &[SymbolMapDesc],
        drivers: usize,
    ) -> KernelResult<usize> {
        match self {
            // SAFETY: forwarded to the caller.
            Self::Keyed(build) => unsafe {
                build.next_round_with_maps(symbols, symbol_maps, drivers)
            },
            Self::Block { side, .. } => side.seal(symbols).map(|()| 0),
        }
    }

    /// Bounded cooperative step of [`EitherBuild::next_round_with_maps`].
    ///
    /// # Safety
    /// As for [`Build::next_round_with_maps_step`].
    pub unsafe fn next_round_with_maps_step(
        &self,
        symbols: &[u64],
        symbol_maps: &[SymbolMapDesc],
        drivers: usize,
    ) -> KernelResult<Option<usize>> {
        match self {
            // SAFETY: forwarded to the caller.
            Self::Keyed(build) => unsafe {
                build.next_round_with_maps_step(symbols, symbol_maps, drivers)
            },
            Self::Block { side, .. } => side.seal(symbols).map(|()| Some(0)),
        }
    }

    /// See [`Build::merge`].
    pub fn merge(&self, driver: &mut EitherBuildDriver, task: usize) -> KernelResult<()> {
        match (self, driver) {
            (Self::Keyed(build), EitherBuildDriver::Keyed(driver)) => build.merge(driver, task),
            _ => Err(KernelError::invalid("no such task of the build")),
        }
    }

    pub fn rows(&self) -> KernelResult<usize> {
        match self {
            Self::Keyed(build) => build.rows(),
            Self::Block { side, .. } => side.rows(),
        }
    }

    /// See [`Build::is_done_early`].
    pub fn is_done_early(&self) -> KernelResult<bool> {
        match self {
            Self::Keyed(build) => build.is_done_early(),
            Self::Block { join, side } => {
                Ok(side.rows()? == 0 && join.kind.ends_without_build() && !join.is_paired)
            }
        }
    }

    /// See [`Build::units`].
    pub fn units(&self) -> KernelResult<usize> {
        match self {
            Self::Keyed(build) => build.units(),
            Self::Block { side, .. } => side.units(),
        }
    }

    /// See [`Build::free_parts`].
    pub fn free_parts(&self) -> usize {
        match self {
            Self::Keyed(build) => build.free_parts(),
            Self::Block { .. } => 0,
        }
    }

    /// See [`Build::part_bytes`].
    pub fn part_bytes(&self) -> usize {
        match self {
            Self::Keyed(build) => build.part_bytes(),
            Self::Block { .. } => 0,
        }
    }

    /// See [`Build::free_part`].
    ///
    /// # Safety
    /// As for [`Build::free_part`].
    pub unsafe fn free_part(&self, part: usize) -> KernelResult<()> {
        match self {
            // SAFETY: forwarded to the caller.
            Self::Keyed(build) => unsafe { build.free_part(part) },
            Self::Block { .. } => Err(KernelError::invalid("no free part of a block join")),
        }
    }

    /// See [`Build::attach_runtime_filter`].
    pub fn attach_runtime_filter(
        &self,
        filter: Arc<RuntimeFilter, QdbAllocator>,
        key_indices: &[usize],
    ) -> KernelResult<()> {
        match self {
            Self::Keyed(build) => build.attach_runtime_filter(filter, key_indices),
            Self::Block { .. } => Err(KernelError::invalid(
                "runtime filters cannot attach to a join without equality keys",
            )),
        }
    }
}

/// The build rows that one driver collects.
#[allow(clippy::large_enum_variant)]
pub enum EitherBuildDriver {
    Keyed(BuildDriver),
    Block(SideDriver),
}

impl EitherBuildDriver {
    pub fn new(spec: &EitherSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(match spec {
            EitherSpec::Keyed(spec) => Self::Keyed(BuildDriver::new(Arc::clone(spec), allocator)?),
            EitherSpec::Block(join) => {
                Self::Block(SideDriver::new(Arc::clone(&join.build), allocator)?)
            }
        })
    }

    /// See [`BuildDriver::renew`].
    pub fn renew(&mut self, build: &mut EitherBuild, excess: &mut Excess) -> KernelResult<()> {
        match (self, build) {
            (Self::Keyed(driver), EitherBuild::Keyed(build)) => {
                if !Arc::ptr_eq(driver.spec(), build.spec())
                    && !driver.spec().is_compatible_with(build.spec())
                {
                    return Err(other_join());
                }
                driver.renew(build, excess);
                Ok(())
            }
            (Self::Block(driver), EitherBuild::Block { side, .. }) => {
                if !Arc::ptr_eq(driver.spec(), side.spec())
                    && !driver.spec().is_compatible_with(side.spec())
                {
                    return Err(other_join());
                }
                driver.renew(excess);
                Ok(())
            }
            _ => Err(other_join()),
        }
    }

    /// See [`BuildDriver::push`].
    ///
    /// # Safety
    /// As for [`BuildDriver::push`].
    pub unsafe fn push(
        &mut self,
        build: &EitherBuild,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            match (self, build) {
                (Self::Keyed(driver), EitherBuild::Keyed(build)) => {
                    if !Arc::ptr_eq(driver.spec(), build.spec())
                        && !driver.spec().is_compatible_with(build.spec())
                    {
                        return Err(other_join());
                    }
                    driver.push(build.partitioning(), columns, rows, lasting)
                }
                (Self::Block(driver), EitherBuild::Block { side, .. }) => {
                    if !Arc::ptr_eq(driver.spec(), side.spec())
                        && !driver.spec().is_compatible_with(side.spec())
                    {
                        return Err(other_join());
                    }
                    driver.push(columns, rows, lasting).map(|()| true)
                }
                _ => Err(other_join()),
            }
        }
    }

    /// See [`BuildDriver::failure`].
    pub fn failure(&self) -> Option<&CellError> {
        match self {
            Self::Keyed(driver) => driver.failure(),
            Self::Block(_) => None,
        }
    }
}

/// Rows that a join counted and has not returned yet.
#[derive(Default)]
pub(super) struct Counted {
    pub(super) rows: u64,
}

impl Counted {
    /// Ends `batch`, which has no column, with as many of the rows as one has at most, once
    /// the caller has nothing to evaluate.
    pub(super) fn give(
        &mut self,
        progress: Progress,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if progress == Progress::Evaluate {
            return Ok(progress);
        }
        let rows = self.rows.min(i32::MAX as u64);
        self.rows -= rows;
        batch.end(rows as usize, None)?;
        let has_more = self.rows > 0 || rows > 0 && progress == Progress::NotDone;
        Ok(if has_more {
            Progress::HasOutput
        } else {
            progress
        })
    }
}

/// The state of one driver of the probing side.
pub struct EitherProbe {
    probe: Prober,
    /// What the driver counted, or `None` for a join that returns rows.
    counted: Option<Counted>,
}

#[allow(clippy::large_enum_variant)]
enum Prober {
    Keyed(ProbeDriver),
    Block(BlockDriver),
}

impl Renew for EitherProbe {
    fn renew(&mut self, excess: &mut Excess) {
        match &mut self.probe {
            Prober::Keyed(probe) => probe.renew(excess),
            Prober::Block(probe) => probe.renew(excess),
        }
        self.counted = self.counted.is_some().then(Counted::default);
    }
}

impl EitherProbe {
    pub fn new(spec: &EitherSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let (probe, is_counting) = match spec {
            EitherSpec::Keyed(spec) => {
                let probe = ProbeDriver::new(Arc::clone(spec), allocator)?;
                (Prober::Keyed(probe), spec.is_counting())
            }
            EitherSpec::Block(join) => {
                let probe = BlockDriver::new(Arc::clone(&join.probe), allocator)?;
                (Prober::Block(probe), join.probe.is_counting())
            }
        };
        Ok(Self { probe, counted: is_counting.then(Counted::default) })
    }

    /// See [`ProbeDriver::begin`].
    ///
    /// # Safety
    /// As for [`ProbeDriver::begin`].
    pub unsafe fn begin(
        &mut self,
        build: &EitherBuild,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            match (&mut self.probe, build) {
                (Prober::Keyed(probe), EitherBuild::Keyed(build)) => {
                    probe.begin(build, columns, rows)
                }
                (Prober::Block(probe), EitherBuild::Block { side, .. }) => {
                    probe.begin(side, columns, rows)
                }
                _ => Err(other_join()),
            }
        }
    }

    /// See [`ProbeDriver::limit_tests`].
    pub fn limit_tests(&mut self) {
        match &mut self.probe {
            Prober::Keyed(probe) => probe.limit_tests(),
            Prober::Block(probe) => probe.limit_tests(),
        }
    }

    /// See [`ProbeDriver::next`].
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    pub unsafe fn next(
        &mut self,
        build: &EitherBuild,
        residual: Option<&mut State>,
        wanted: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        // SAFETY: forwarded to the caller, in this block.
        let (progress, count) = unsafe {
            match (&mut self.probe, build) {
                (Prober::Keyed(probe), EitherBuild::Keyed(build)) => (
                    probe.next(build, residual, wanted, batch)?,
                    probe.take_count(),
                ),
                (Prober::Block(probe), EitherBuild::Block { side, .. }) => (
                    probe.next(side, residual, wanted, batch)?,
                    probe.take_count(),
                ),
                _ => return Err(other_join()),
            }
        };
        match &mut self.counted {
            // the error fails the count, whatever it is
            Some(counted) if progress != Progress::Failed => {
                counted.rows += count;
                counted.give(progress, batch)
            }
            _ => Ok(progress),
        }
    }

    /// See [`ProbeDriver::pairs`].
    pub fn pairs(&self) -> &RowBatch {
        match &self.probe {
            Prober::Keyed(probe) => probe.pairs(),
            Prober::Block(probe) => probe.pairs(),
        }
    }

    /// See [`ProbeDriver::resolve`].
    ///
    /// # Safety
    /// As for [`ProbeDriver::resolve`].
    pub unsafe fn resolve(
        &mut self,
        build: &EitherBuild,
        passing: &[u32],
        errors: &[CellError],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            match (&mut self.probe, build) {
                (Prober::Keyed(probe), EitherBuild::Keyed(build)) => {
                    probe.resolve(build, passing, errors)
                }
                (Prober::Block(probe), EitherBuild::Block { side, .. }) => {
                    probe.resolve(side, passing, errors)
                }
                _ => Err(other_join()),
            }
        }
    }
}

/// Reads the build rows that the join returns by whether they matched, once every probe
/// ended. Each driver takes units of them, see [`EitherBuild::units`].
pub struct EitherReader {
    reader: Reader,
    /// See [`EitherProbe`].
    counted: Option<Counted>,
}

enum Reader {
    Keyed(BuildReader),
    /// With the unit to read next, or `None` once the unit is read.
    Block(SideReader, Option<usize>),
}

impl Renew for EitherReader {
    fn renew(&mut self, excess: &mut Excess) {
        match &mut self.reader {
            Reader::Keyed(reader) => reader.renew(excess),
            Reader::Block(reader, next) => {
                reader.renew(excess);
                *next = None;
            }
        }
        if let Some(counted) = &mut self.counted {
            counted.rows = 0;
        }
    }
}

impl EitherReader {
    pub fn new(spec: &EitherSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(match spec {
            EitherSpec::Keyed(spec) => Self {
                reader: Reader::Keyed(BuildReader::new(Arc::clone(spec), allocator)?),
                counted: spec.is_counting().then(Counted::default),
            },
            EitherSpec::Block(join) => {
                if !join.kind.marks_build() {
                    return Err(KernelError::invalid("a join that marks no build rows"));
                }
                let wants_matched = join.kind == JoinKind::BuildSemi;
                let reader = SideReader::new(&join.output, wants_matched, allocator)?;
                Self { reader: Reader::Block(reader, None), counted: None }
            }
        })
    }

    /// See [`BuildReader::begin`].
    pub fn begin(&mut self, build: &EitherBuild, unit: usize) -> KernelResult<()> {
        match (&mut self.reader, build) {
            (Reader::Keyed(reader), EitherBuild::Keyed(build)) => reader.begin(build, unit),
            (Reader::Block(_, next), EitherBuild::Block { side, .. }) => {
                if unit >= side.units()? {
                    return Err(KernelError::invalid("no such unit of build rows"));
                }
                *next = Some(unit);
                Ok(())
            }
            _ => Err(other_join()),
        }
    }

    /// See [`BuildReader::next`].
    ///
    /// # Safety
    /// As for [`BuildReader::next`].
    pub unsafe fn next(
        &mut self,
        build: &EitherBuild,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        match (&mut self.reader, build) {
            (Reader::Keyed(reader), EitherBuild::Keyed(build)) => {
                // SAFETY: forwarded to the caller.
                let progress = unsafe { reader.next(build, batch) }?;
                let Some(counted) = &mut self.counted else {
                    return Ok(progress);
                };
                counted.rows += reader.take_count();
                counted.give(progress, batch)
            }
            (Reader::Block(reader, next), EitherBuild::Block { side, .. }) => {
                match next.take() {
                    Some(unit) => reader.read(side, unit, batch)?,
                    None => {
                        batch.clear();
                        batch.end(0, None)?;
                    }
                }
                Ok(Progress::NeedsInput)
            }
            _ => Err(other_join()),
        }
    }
}

#[cold]
fn other_join() -> KernelError {
    KernelError::invalid("a part of another join")
}
