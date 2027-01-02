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

//! WINDOW JOIN: each left row with aggregates of the right rows of its key whose times lie
//! around its own.
//!
//! The rows of a window are neighbours: the right side has its values by position, key after
//! key and in time order ([`Positions`](crate::kernel::time::positions::Positions)), so a window
//! is a range of positions. Threads together put a sub-query in this order
//! ([`right`](crate::kernel::time::right)), and each driver a slice of a table at a time. The row
//! that prevails when the window begins is the one before it, or with a table, of which a slice
//! has the rows of the windows alone, a row of its own.
//!
//! - [`frames`]: the window of each row of a left batch.
//! - [`blocks`]: aggregates of blocks of rows, which [`summary`] makes.
//! - [`ranges`]: adds windows up whose aggregates read the right side alone.
//! - [`pairs`]: adds windows up whose filter or aggregates read both sides.
//! - [`prevailing`]: the rows that prevail, when a table is on the right.
//! - [`totals`]: the states of the aggregates of a left batch, and their results.
//! - [`driver`]: the driver of the join.
//! - [`slice_rows`]: what a driver does with the rows of a table that it reads for its next
//!   batches, a slice at a time ([`slices`](crate::kernel::time::table::slices)).

pub(crate) mod blocks;
pub mod driver;
pub mod frames;
mod os_btree;
pub(crate) mod pairs;
pub(crate) mod prefix;
pub(crate) mod prevailing;
mod ranges;
pub mod slice_rows;
mod sliding;
pub(crate) mod summary;
mod totals;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::create::{aggregate, Call, Function};
use crate::kernel::agg::ranges::OverRanges;
use crate::kernel::agg::types::Views;
use crate::kernel::agg::Aggregate;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Vector;
use crate::kernel::simd::Tier;
use crate::kernel::time::right::RightSpec;
use frames::{FrameParts, FrameSpec, Prevailing};
use pairs::{PairParts, PairSpec};
use prefix::{PrefixKind, PrefixPlan};
use prevailing::{PrevailingParts, PrevailingSpec};
use slice_rows::SliceSpec;
use sliding::GrowingFast;
use std::sync::Arc;

/// An aggregate call of the join.
#[derive(Copy, Clone)]
pub struct WindowCall<'a> {
    pub function: Function,
    /// The arguments, by their index in the columns that the right side keeps by position, or
    /// in [`PairParts::args`] when the join has pairs.
    pub args: &'a [u32],
    /// The BOOLEAN of [`PairParts::args`] without which the call leaves a pair out.
    pub condition: Option<u32>,
    pub result: SqlType,
    /// The constants of the call, see [`aggregate`].
    pub params: &'a [i64],
    /// Where the query has the call, for an error of its rows.
    pub position: i32,
}

/// An aggregate call as the join runs it.
struct Planned {
    aggregate: Box<dyn Aggregate>,
    args: AcVec<u32>,
    condition: Option<u32>,
    types: AcVec<SqlType>,
    /// Whether the aggregate reads the order token of each row after its arguments.
    has_tokens: bool,
    /// Exact `O(1)` prefix-sum evaluation mode for invertible non-paired calls.
    prefix: Option<PrefixKind>,
    /// Incremental sliding-window plan for eligible non-paired growing calls.
    growing_fast: Option<GrowingFast>,
    result: SqlType,
    /// Where the state of the call lies among those of a left row.
    offset: usize,
    position: i32,
}

impl Planned {
    /// `result` of the aggregate, whose error, if any, points at the call.
    #[inline(always)]
    fn located<T>(&self, result: KernelResult<T>) -> KernelResult<T> {
        result.map_err(|error| error.at(self.position))
    }

    /// Whether this fixed-size call evaluates directly in `O(1)` when `has_prefixes` indicates
    /// whether precomputed prefix arrays are available on `Positions`.
    #[inline(always)]
    fn is_prefixed(&self, has_prefixes: bool) -> bool {
        match self.prefix {
            Some(PrefixKind::CountAll) => true,
            Some(_) => has_prefixes,
            None => false,
        }
    }

    /// Whether this call participates in segment-tree [`blocks::Blocks`] states.
    #[inline(always)]
    fn uses_blocks(&self) -> bool {
        !self.aggregate.grows() && self.prefix.is_none()
    }

    /// The way of the aggregate to add up many windows in one call, if it has one.
    #[inline]
    fn over_ranges(&self) -> Option<&dyn OverRanges> {
        // a token is that of a row and lies in no array
        match self.has_tokens {
            true => None,
            false => self.aggregate.over_ranges(),
        }
    }

    /// Vectors for the arguments, and for the tokens if the aggregate reads them.
    fn vectors(&self, allocator: &QdbAllocator) -> KernelResult<AcVec<Vector>> {
        let mut vectors = AcVec::with_capacity_in(self.types.len() + 1, allocator.clone())?;
        for &ty in self.types.iter() {
            vectors.push(Vector::new(width_of(ty)?))?;
        }
        if self.has_tokens {
            vectors.push(Vector::new(size_of::<i64>()))?;
        }
        Ok(vectors)
    }

    /// The error that the call meets at a row, if any. `error_of` is the error of an
    /// argument, and `is_first_read` tells whether the call reads the first one, which it
    /// leaves out when the rows before have settled its result.
    fn failure(
        &self,
        error_of: impl Fn(u32) -> Option<CellError>,
        is_first_read: impl FnOnce() -> KernelResult<bool>,
    ) -> KernelResult<Option<CellError>> {
        let mut errors = self.args.iter().map(|&arg| error_of(arg));
        match errors.next().flatten() {
            Some(error) if is_first_read()? => Ok(Some(error)),
            _ => Ok(errors.flatten().next()),
        }
    }
}

fn width_of(ty: SqlType) -> KernelResult<usize> {
    let width = ty.vector_width();
    width.ok_or_else(|| KernelError::invalid(format!("no value is a {ty}")))
}

/// Where the rows of the right side come from.
pub enum Source {
    /// Threads collect them before the join begins.
    Collected(Arc<RightSpec, QdbAllocator>),
    /// Each driver reads slices of a table.
    Table(SliceSpec),
}

impl Source {
    fn time_type(&self) -> SqlType {
        match self {
            Self::Collected(right) => right.time_type(),
            Self::Table(slices) => slices.time_type(),
        }
    }

    /// Whether windows have the rows of a key alone.
    fn is_keyed(&self) -> bool {
        match self {
            Self::Collected(right) => right.is_keyed(),
            Self::Table(slices) => slices.is_keyed(),
        }
    }

    /// The types of the columns that the right side has by position.
    fn types(&self, allocator: &QdbAllocator) -> KernelResult<AcVec<SqlType>> {
        let mut types = AcVec::new_in(allocator.clone());
        match self {
            Self::Collected(right) => {
                for at in 0..right.dense().len() {
                    types.push(right.dense_type(at)?)?;
                }
            }
            Self::Table(slices) => types.extend(slices.types())?,
        }
        Ok(types)
    }
}

/// A WINDOW JOIN as its plan knows it, which every execution shares.
pub struct WindowSpec {
    source: Source,
    /// The types of the columns that the right side has by position.
    columns: AcVec<SqlType>,
    frames: FrameSpec,
    /// What the join evaluates for pairs of rows, if its aggregates or its filter need it.
    pairs: Option<PairSpec>,
    prevailing: Option<PrevailingSpec>,
    calls: AcVec<Planned>,
    /// Deduplicated prefix-sum plan for invertible non-paired calls.
    prefixes: PrefixPlan,
    /// The bytes of the states of a left row:
    /// - `0..block_size`: fixed-size calls that use segment-tree blocks (when `pairs.is_none()`)
    /// - `block_size..fixed_size`: prefix-array fixed-size calls (fallback state when prefixes are skipped)
    /// - `fixed_size..size`: growing calls (used on paired joins)
    size: usize,
    fixed_size: usize,
    block_size: usize,
    /// Number of aggregate calls whose states grow.
    growing_count: usize,
}

impl WindowSpec {
    pub fn new(
        source: Source,
        frames: FrameParts,
        prevailing: Option<PrevailingParts>,
        pairs: Option<PairParts>,
        calls: &[WindowCall],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let is_in_left = frames.prevailing == Prevailing::InLeft;
        if is_in_left != prevailing.is_some() {
            return Err(KernelError::invalid(
                "windows without the rows that prevail",
            ));
        }
        if matches!(&source, Source::Collected(right) if !right.has_all_times()) {
            return Err(KernelError::invalid(
                "WINDOW JOIN requires a right side that keeps all timestamps",
            ));
        }
        let has_filter = pairs.is_some_and(|pairs| pairs.has_filter);
        let time = source.time_type();
        let frames = FrameSpec::new(frames, time, has_filter)?;
        let columns = source.types(allocator)?;
        let args = pairs.map_or(&columns[..], |pairs| pairs.args);
        let type_of = |arg: u32| args.get(arg as usize).copied().ok_or_else(no_argument);
        let mut planned = AcVec::with_capacity_in(calls.len(), allocator.clone())?;
        let mut prefixes = PrefixPlan::new(allocator);
        for call in calls {
            let is_boolean = |arg| Ok::<_, KernelError>(type_of(arg)? == SqlType::BOOLEAN);
            if pairs.is_none() && call.condition.is_some()
                || !call.condition.map_or(Ok(true), is_boolean)?
            {
                return Err(KernelError::invalid(
                    "a condition that is no BOOLEAN of pairs",
                ));
            }
            let mut args = AcVec::with_capacity_in(call.args.len(), allocator.clone())?;
            let mut types = AcVec::with_capacity_in(call.args.len(), allocator.clone())?;
            for &arg in call.args {
                args.push(arg)?;
                types.push(type_of(arg)?)?;
            }
            let own = Call {
                function: call.function,
                args: &types,
                result: call.result,
                params: call.params,
                allocator,
            };
            let agg = aggregate::<Views>(&own, Tier::detect())?;
            let prefix = if pairs.is_none() && !agg.grows() {
                prefixes.register(call.function, &args, &types, call.result)?
            } else {
                None
            };
            let growing_fast = if pairs.is_none() && agg.grows() {
                GrowingFast::new(
                    call.function,
                    &args,
                    &types,
                    call.result,
                    call.params,
                    allocator,
                )?
            } else {
                None
            };
            planned.push(Planned {
                aggregate: agg,
                has_tokens: own.reads_tokens(),
                prefix,
                growing_fast,
                result: call.result,
                offset: 0,
                position: call.position,
                condition: call.condition,
                args,
                types,
            })?;
        }
        let (mut size, mut block_size) = (0, 0);
        // 1. Block-backed fixed calls (or all fixed calls on paired joins) come first at 0..block_size.
        for call in planned
            .iter_mut()
            .filter(|call| !call.aggregate.grows() && (pairs.is_some() || call.prefix.is_none()))
        {
            call.offset = size;
            size += call.aggregate.state_size();
        }
        if pairs.is_none() {
            block_size = size;
        }
        // 2. Prefix-array fixed calls follow (fallback state when prefix arrays are skipped).
        // `CountAll` never needs per-row state bytes.
        for call in planned.iter_mut().filter(|call| {
            !call.aggregate.grows()
                && pairs.is_none()
                && call.prefix.is_some_and(PrefixKind::needs_arrays)
        }) {
            call.offset = size;
            size += call.aggregate.state_size();
        }
        let fixed_size = size;
        // 3. Growing calls come last.
        let mut growing_count = 0usize;
        for call in planned.iter_mut().filter(|call| call.aggregate.grows()) {
            call.offset = size;
            size += call.aggregate.state_size();
            growing_count += 1;
        }
        let prevailing = prevailing
            .map(|parts| PrevailingSpec::new(parts, time, &columns, pairs.is_some(), allocator));
        let pairs = pairs.map(|pairs| PairSpec::new(pairs, allocator));
        Ok(Self {
            source,
            columns,
            frames,
            pairs: pairs.transpose()?,
            prevailing: prevailing.transpose()?,
            calls: planned,
            prefixes,
            size,
            fixed_size,
            block_size,
            growing_count,
        })
    }

    /// The right side whose rows the windows hold, when threads collect it.
    pub fn right(&self) -> KernelResult<&Arc<RightSpec, QdbAllocator>> {
        match &self.source {
            Source::Collected(right) => Ok(right),
            Source::Table(_) => Err(KernelError::invalid("a table that no one collects")),
        }
    }

    /// The slices of the table on the right.
    fn slices(&self) -> KernelResult<&SliceSpec> {
        match &self.source {
            Source::Collected(_) => Err(KernelError::invalid("a right side without slices")),
            Source::Table(slices) => Ok(slices),
        }
    }

    fn pairs(&self) -> KernelResult<&PairSpec> {
        let pairs = self.pairs.as_ref();
        pairs.ok_or_else(|| KernelError::invalid("a join without pairs"))
    }

    /// The calls whose states grow, or the others, each with its index.
    fn calls(&self, grows: bool) -> impl Iterator<Item = (usize, &Planned)> + Clone {
        let calls = self.calls.iter().enumerate();
        calls.filter(move |(_, call)| call.aggregate.grows() == grows)
    }

    /// Fixed-size calls that participate in segment-tree [`blocks::Blocks`] states (never growing,
    /// never prefix-evaluated, and empty for paired joins).
    fn block_calls(&self) -> impl Iterator<Item = (usize, &Planned)> + Clone {
        let is_range = self.pairs.is_none();
        self.calls
            .iter()
            .enumerate()
            .filter(move |(_, call)| is_range && call.uses_blocks())
    }

    /// Fixed-size calls that must be scanned by [`ranges::Ranges`] given `has_prefixes`.
    fn fixed_scan_calls(
        &self,
        has_prefixes: bool,
    ) -> impl Iterator<Item = (usize, &Planned)> + Clone {
        self.calls
            .iter()
            .enumerate()
            .filter(move |(_, call)| !call.aggregate.grows() && !call.is_prefixed(has_prefixes))
    }

    /// Whether any aggregate call has a growing heap-backed state.
    pub(super) fn has_growing(&self) -> bool {
        self.growing_count > 0
    }

    /// Number of growing calls in this join.
    pub(super) fn growing_count(&self) -> usize {
        self.growing_count
    }

    /// Whether growing aggregates stream incrementally per master row on the range-join path.
    pub(super) fn streams_growing(&self) -> bool {
        self.pairs.is_none() && self.has_growing()
    }

    /// Whether a paired join processes one master row at a time to bound growing aggregate states.
    pub(super) fn streams_paired_growing(&self) -> bool {
        self.pairs.is_some() && self.has_growing()
    }

    /// The bytes of the states that blocks of rows have, 0 for a join without block-backed calls.
    fn block_size(&self) -> usize {
        self.block_size
    }

    /// Deduplicated prefix-array build plan for this join.
    pub(super) fn prefix_plan(&self) -> &PrefixPlan {
        &self.prefixes
    }

    /// Whether any call benefits from precomputed prefix arrays on `Positions`.
    pub(super) fn has_prefix_arrays(&self) -> bool {
        !self.prefixes.is_empty()
    }

    /// Whether constant frame bounds guarantee every window is empty.
    pub(super) fn is_always_empty(&self) -> bool {
        self.frames.is_always_empty()
    }
}

#[cold]
fn no_argument() -> KernelError {
    KernelError::invalid("an aggregate call without its argument")
}
