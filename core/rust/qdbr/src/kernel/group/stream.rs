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
//! Stream GROUP BY: the groups of an input whose rows come ordered by the first keys.
//!
//! Rows with equal values of these keys are a *bucket*, such as an hour of a table in the
//! order of its timestamp, and lie side by side. So nothing but the open bucket can get more
//! rows, and the groups of all buckets before it are complete: they go out, in order, while
//! the input is still read. The other keys tell the groups of a bucket apart. They have a
//! [`KeyMap`] that outlives the buckets, and an array from its numbers to the group of the
//! open bucket, which a new bucket need not clear.
//!
//! Where the input lies in a few buckets, each of them long, the driver works on their runs of
//! rows and not on each row: it finds where an ordered key that an expression computes
//! changes from few of its values, see [`bucket`](crate::kernel::group::bucket), and without
//! other keys it adds the rows of a bucket to its only group at once.
//!
//! # Morsels
//!
//! The input is cut into morsels, numbered in the order of its rows, and any driver takes any
//! of them. Only the first and the last bucket of a morsel can go on in its neighbours, which
//! [`edges`](crate::kernel::group::edges) joins. All others go out with the morsel.
//!
//! # Memory
//!
//! The groups that are not out, and what their states point at, stay in memory. So the driver
//! reads its input in parts, and stops within an input once it has the groups of an output or
//! more memory than it keeps: the caller takes the output and hands in the same input again.
//! A part has fewer rows where the states of its groups are large.
//!
//! # Order
//!
//! The output of the morsels, one after the other in their order, has the groups in the order
//! of the input. So a gather that keeps the order of the morsels is all that ORDER BY needs,
//! and a LIMIT stops the input as soon as the first morsels have enough. Only the last bucket
//! of the input follows when all morsels ended, see [`StreamDriver::seal`]. The first output of
//! a driver has one group, and the next ones twice as many each up to a full batch: a query
//! that needs few groups of a long morsel reads little more than their rows.
//!
//! The groups of a bucket go out in the order of their first rows. An input that is read
//! backward has the reverse of the output that it has forward: the groups of a bucket then go
//! out in the order of their last rows, as these are the first ones of the table. So the last
//! groups of a query, found from the end of the table, are those at the end of its result.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::fold::{Fold, FoldKernel};
use crate::kernel::agg::Aggregate;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::state::State;
use crate::kernel::expr::types::SqlType;
use crate::kernel::group::bucket::{ComputedKey, Source};
use crate::kernel::group::edges::{
    BucketKey, Exchange, Held, InlineBytes, Piece, Run, StreamGrouping, INLINE_KEY_BYTES,
    INLINE_STATE_BYTES,
};
use crate::kernel::group::inputs::{GroupInput, Inputs, Runs, Target};
use crate::kernel::group::read::GroupColumns;
use crate::kernel::group::spec::{AggregateCall, GroupSpec};
use crate::kernel::group::table::{add_empty, address_run, StoredGroups};
use crate::kernel::key_columns::{with_word, KeyForm, KeyReader, Keys, StoredWord, SymbolKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{copy_row, FailedCells, RowArray, RowBatch};
use crate::kernel::sample_by::Sampler;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use crate::kernel::BATCH_ROWS;
use std::hint::select_unpredictable;
use std::ops::Range;
use std::sync::Arc;

/// The keys from which a driver drops those that no group of its window has.
const KEPT_KEYS: usize = 1 << 16;
/// The bytes from which a driver lets go of what only groups that went out point at.
const KEPT_BYTES: usize = 1 << 18;
/// The part of the memory limit of the query that the keys and the bytes are at most.
const LIMIT_SHARE: usize = 64;
/// The rows of the first part of an input, and the fewest of one, see [`StreamDriver::step`].
const MIN_STEP: usize = 64;
/// The bytes of that limit for each row that a driver takes at once: for all drivers together
/// the lists of a batch, the groups that its rows make and the output that waits.
const ROW_SHARE: usize = 1 << 11;
/// The rows per bucket of a batch from which the driver adds those of a bucket at once.
const RUN_ROWS: usize = 32;
/// The most groups that the places of the other keys count, see [`Others::places`].
const MOST_PLACES: usize = if cfg!(test) {
    1 << 16
} else {
    u32::MAX as usize
};

/// The keys and the aggregates of a stream GROUP BY. One per plan, for any number of
/// executions.
pub struct StreamSpec {
    /// The first keys, by which the input is ordered.
    pub(super) bucket: KeySpec,
    /// The other keys, and the aggregates.
    pub(super) groups: GroupSpec,
    /// Whether the groups of a bucket go out in the order of their last rows. Their states begin
    /// with that of [`LastRow`] then.
    is_mirrored: bool,
    /// Whether any aggregate allocates variable-size state in the driver's heaps.
    has_growing: bool,
}

impl StreamSpec {
    /// The groups of rows with equal values in the columns `ordered` and `keys`, where NULL
    /// equals NULL and rows with equal values in `ordered` follow each other. `keys` and
    /// `calls` may be empty. With `is_backward` the rows come from the last one of the table on.
    pub fn new(
        ordered: &[(u32, SqlType)],
        keys: &[(u32, SqlType)],
        calls: &[AggregateCall],
        is_backward: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if ordered.is_empty() {
            return Err(KernelError::invalid("a key without a column"));
        }
        let is_mirrored = is_backward && !keys.is_empty();
        let own = is_mirrored
            .then(|| Box::new(FoldKernel::new(LastRow, Tier::detect())) as Box<dyn Aggregate>);
        let groups = GroupSpec::with_own(own, keys, calls, allocator)?;
        let has_growing = groups
            .aggregations
            .iter()
            .any(|call| call.aggregate.grows());
        Ok(Self {
            bucket: KeySpec::new(ordered, allocator)?,
            groups,
            is_mirrored,
            has_growing,
        })
    }

    /// The number of columns of the result: the ordered keys, the other keys, then the
    /// aggregates.
    pub fn columns(&self) -> usize {
        self.bucket.columns.len() + self.groups.columns()
    }
}

/// The order token of the last row that a group got.
#[derive(Copy, Clone)]
struct LastRow;

impl Fold for LastRow {
    type State = i64;
    type Row = i64;
    type Out = i64;

    const HAS_RUNS: bool = true;

    fn empty(self) -> i64 {
        i64::MIN
    }

    #[inline(always)]
    fn add(self, _state: i64, token: i64) -> i64 {
        token
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, _simd: S, state: i64, tokens: &[i64]) -> i64 {
        tokens.last().copied().unwrap_or(state)
    }

    /// The rows of `from` come after the others, see [`Exchange`].
    #[inline(always)]
    fn merge(self, _into: i64, from: i64) -> i64 {
        from
    }

    #[inline(always)]
    fn finish(self, state: i64) -> i64 {
        state
    }
}

/// Finds the turns of the groups of buckets in a [mirrored](StreamSpec::is_mirrored) output.
struct Turns {
    /// The groups in the order in which they go out, by whole buckets.
    order: AcVec<u32>,
    /// The groups of a bucket, each behind a number that rises with its turn.
    keyed: AcVec<(u64, u32)>,
}

impl Turns {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            order: AcVec::new_in(allocator.clone()),
            keyed: AcVec::new_in(allocator.clone()),
        }
    }

    /// Adds the next `groups`, those of a bucket. `states_of` returns the address of the states
    /// of a group.
    fn add(&mut self, groups: Range<usize>, states_of: impl Fn(usize) -> u64) -> KernelResult<()> {
        if groups.len() == 1 {
            return Ok(self.order.push(groups.start as u32)?);
        }
        self.keyed.clear();
        self.keyed.extend(groups.map(|group| {
            // SAFETY: the states of a group begin with that of `LastRow`.
            let token = unsafe { (states_of(group) as *const u64).read_unaligned() };
            // the tokens go down from row to row
            (!token, group as u32)
        }))?;
        self.keyed.sort_unstable();
        self.order
            .extend(self.keyed.iter().map(|&(_, group)| group))?;
        Ok(())
    }
}

/// The groups of a morsel that are not out yet, in the order of their buckets. A group and a
/// bucket have the number of the row that holds them.
struct Window {
    /// The keys of the buckets.
    buckets: RowArray,
    states: RowArray,
    /// Whether each bucket has one group, that of its number, for want of other keys.
    is_single: bool,
    /// The first group of each bucket, unless `is_single`.
    firsts: AcVec<u32>,
    /// The number of each group's other keys, unless `is_single`.
    key_of: AcVec<u32>,
    /// The turns of the first groups, for a [mirrored](StreamSpec::is_mirrored) output.
    turns: Option<Box<Turns, QdbAllocator>>,
    /// The number of groups that went out: the first ones, or those with the first turns.
    gone: usize,
    /// The groups before the open bucket.
    complete: usize,
    /// The groups of the morsel that the window dropped.
    dropped: usize,
}

impl Renew for Window {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        self.buckets.renew(excess);
        self.states.renew(excess);
        self.firsts.renew(excess);
        self.key_of.renew(excess);
        if let Some(turns) = &mut self.turns {
            turns.order.renew(excess);
            turns.keyed.renew(excess);
        }
    }
}

impl Window {
    fn new(spec: &StreamSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            buckets: RowArray::new(spec.bucket.layout.stride(), allocator)?,
            states: RowArray::new(spec.groups.state_size, allocator)?,
            is_single: spec.groups.keys.is_none(),
            firsts: AcVec::new_in(allocator.clone()),
            key_of: AcVec::new_in(allocator.clone()),
            turns: spec
                .is_mirrored
                .then(|| Box::try_new_in(Turns::new(allocator), allocator.clone()))
                .transpose()?,
            gone: 0,
            complete: 0,
            dropped: 0,
        })
    }

    /// The number of groups.
    fn len(&self) -> usize {
        match self.is_single {
            true => self.buckets.len(),
            false => self.key_of.len(),
        }
    }

    fn clear(&mut self) {
        self.buckets.clear();
        self.states.clear();
        self.firsts.clear();
        self.key_of.clear();
        if let Some(turns) = &mut self.turns {
            turns.order.clear();
        }
        self.gone = 0;
        self.complete = 0;
        self.dropped = 0;
    }

    /// Copies the states of `groups` into `states`.
    fn copy_states_into(&self, groups: Range<usize>, states: &mut RowArray) -> KernelResult<()> {
        states.clear();
        states.extend(groups.len())?;
        // SAFETY: both arrays have the rows, of the same size.
        unsafe {
            let size = groups.len() * states.stride();
            copy_row(self.states.row(groups.start), states.row(0), size);
        }
        Ok(())
    }

    /// Drops the groups that went out, and the buckets that have no other. Those of a bucket
    /// that go out in turns stay until all of them are out.
    fn drop_gone(&mut self) {
        let mut gone = self.gone;
        if self.turns.is_some() && gone < self.complete {
            let first = self.firsts.get(self.buckets_up_to(gone) - 1);
            gone = first.map_or(0, |&first| first as usize);
        }
        if gone == 0 {
            return;
        }
        self.gone -= gone;
        let groups = self.len();
        self.states.drop_first(gone);
        self.complete -= gone;
        self.dropped += gone;
        if self.is_single {
            self.buckets.drop_first(gone);
            return;
        }
        let buckets = match gone == groups {
            true => self.buckets.len(),
            false => self.buckets_up_to(gone) - 1,
        };
        self.buckets.drop_first(buckets);
        drop_first(&mut self.firsts, buckets);
        for first in self.firsts.iter_mut() {
            *first = first.saturating_sub(gone as u32);
        }
        drop_first(&mut self.key_of, gone);
        if let Some(turns) = &mut self.turns {
            let order = &mut turns.order;
            drop_first(order, gone.min(order.len()));
            for group in order.iter_mut() {
                *group -= gone as u32;
            }
        }
    }

    /// Finds the turns of the groups before `end`, all of which are complete.
    fn find_turns(&mut self, end: usize) -> KernelResult<()> {
        let Self { turns, firsts, states, gone, complete, .. } = self;
        let Some(turns) = turns else {
            return Ok(());
        };
        // the first bucket left as a piece
        let left = turns.order.len() as u32..*gone as u32;
        turns.order.extend(left)?;
        while turns.order.len() < end {
            let first = turns.order.len();
            let next = firsts.partition_point(|&own| own as usize <= first);
            let next = firsts.get(next).map_or(*complete, |&next| next as usize);
            turns.add(first..next, |group| states.row(group))?;
        }
        Ok(())
    }

    /// The number of buckets up to the one of `group`, unless `is_single`.
    fn buckets_up_to(&self, group: usize) -> usize {
        self.firsts
            .partition_point(|&first| first as usize <= group)
    }

    /// Writes the addresses of the buckets of the groups from `group` on.
    fn address_buckets(&self, mut group: usize, mut addresses: &mut [u64]) {
        if self.is_single {
            return address_run(self.buckets.row(group), self.buckets.stride(), addresses);
        }
        let mut next = self.buckets_up_to(group);
        while !addresses.is_empty() {
            let end = self
                .firsts
                .get(next)
                .map_or(usize::MAX, |&end| end as usize);
            let (own, others) = addresses.split_at_mut(addresses.len().min(end - group));
            own.fill(self.buckets.row(next - 1));
            (addresses, group, next) = (others, end, next + 1);
        }
    }
}

fn drop_first(list: &mut AcVec<u32>, count: usize) {
    list.copy_within(count.., 0);
    list.truncate(list.len() - count);
}

/// The other keys of a stream GROUP BY.
struct Others {
    keys: KeyReader,
    map: KeyMap,
    /// The number of the key of each row of the batch.
    numbers: AcVec<u32>,
    /// For each number of the map the last group with this key, by its place among the groups of
    /// the morsel after the first `counted_from`, from 1 on, or 0. A place after all groups
    /// before the open bucket is that of its group.
    places: AcVec<u32>,
    counted_from: usize,
    /// The keys from which the map drops those without a group.
    kept: usize,
}

impl Renew for Others {
    fn renew(&mut self, excess: &mut Excess) {
        self.keys.renew(excess);
        self.map.renew(excess);
        self.numbers.renew(excess);
        self.places.renew(excess);
        self.counted_from = 0;
    }
}

impl Others {
    /// Gets ready for the next morsel, which has the keys of the last one if they are few.
    fn begin(&mut self, window: &mut Window) -> KernelResult<()> {
        self.places.clear();
        self.counted_from = 0;
        self.drop_unused(window)
    }

    /// Makes room for the places of the groups of the next batch, behind those of `window`.
    fn reserve_places(&mut self, window: &Window) {
        let dropped = window.dropped - self.counted_from;
        if dropped > 0 && dropped + window.len() + BATCH_ROWS > MOST_PLACES {
            for place in self.places.iter_mut() {
                *place = place.saturating_sub(dropped as u32);
            }
            self.counted_from = window.dropped;
        }
    }

    /// Drops the keys that no group of `window` has, once most are such: the keys that it drops
    /// pay for it.
    fn drop_unused(&mut self, window: &mut Window) -> KernelResult<()> {
        let keys = self.map.len();
        if keys < self.kept.max(2 * window.len()) {
            return Ok(());
        }
        let mut is_used = AcVec::new_in(self.places.allocator().clone());
        is_used.resize(keys, false)?;
        for &key in window.key_of.iter() {
            if let Some(is_used) = is_used.get_mut(key as usize) {
                *is_used = true;
            }
        }
        self.map.retain(&is_used)?;
        let mut used = 0;
        let numbers = &mut self.places;
        for (number, &is_used) in numbers.iter_mut().zip(is_used.iter()) {
            *number = used;
            used += is_used as u32;
        }
        for key in window.key_of.iter_mut() {
            *key = numbers.get(*key as usize).copied().unwrap_or(0);
        }
        self.places.clear();
        self.places.resize(self.map.len(), 0)?;
        self.counted_from = window.dropped;
        for (place, &key) in (1..).zip(window.key_of.iter()) {
            if let Some(last) = self.places.get_mut(key as usize) {
                *last = place;
            }
        }
        Ok(())
    }
}

/// What a driver does.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Stage {
    /// It has no morsel.
    Idle,
    /// It reads the rows of its morsel.
    Reads,
    /// The input of the morsel ended: the groups of the window go out.
    Drains,
    /// The last bucket met its neighbours: what is ready goes out.
    Leaves,
    /// A cell failed: the groups before it go out, then the error.
    Fails,
}

/// How far a driver is in an input.
#[derive(Copy, Clone, Default)]
struct Place {
    row: usize,
    /// The next one of the `runs` runs of rows that the computed key found in the input. There
    /// are none when the rows go in batches.
    run: usize,
    runs: usize,
}

/// A bucket that goes out before the groups of the window.
struct Ready {
    piece: Piece,
    /// The turns of its groups, for a [mirrored](StreamSpec::is_mirrored) output.
    turns: Option<Box<Turns, QdbAllocator>>,
}

/// The state of one driver of a stream GROUP BY.
pub struct StreamDriver {
    spec: Arc<StreamSpec, QdbAllocator>,
    tier: Tier,
    /// Computes the ordered key, unless it is a column of the input.
    computed: Option<Box<ComputedKey, QdbAllocator>>,
    /// Reads bucket keys on paths that do not take direct computed runs; `ensure_keys` allocates it lazily.
    keys: Option<Box<KeyReader, QdbAllocator>>,
    others: Option<Box<Others, QdbAllocator>>,
    inputs: Inputs,
    stage: Stage,
    /// The number of the morsel, and once it ended that of the one behind it, if one follows.
    morsel: usize,
    next_morsel: Option<usize>,
    /// Whether the first bucket of the morsel has yet to meet the morsel before.
    is_open: bool,
    place: Place,
    /// The rows of the next part of an input, or its runs of rows: twice as many as before,
    /// until their groups take more memory than the driver keeps.
    step: usize,
    /// The columns of a part, in memory for the next ones.
    part: AcVec<ColumnDesc>,
    /// Scratch column descriptors used when splitting a batch across an open bucket boundary.
    split_part: AcVec<ColumnDesc>,
    window: Window,
    /// Buckets that go out before the rest of the window, the first group of them that is
    /// not out, and their number of groups.
    ready: AcVec<Ready>,
    ready_gone: usize,
    ready_groups: usize,
    exchange: Exchange,
    /// The texts of the keys of the buckets, and the bytes from which those of buckets that
    /// went out are dropped.
    bucket_texts: Arena,
    texts_limit: usize,
    /// The bytes that the driver keeps for groups that went out.
    kept_bytes: usize,
    /// The rows, and the groups that go out, of a batch: fewer for a query with little memory.
    batch_rows: usize,
    /// The rows of the batch that begin a bucket.
    starts: AcVec<u32>,
    /// The number of keys that `keys` read: one for each row, or for each run of rows with
    /// equal keys, whose first rows `key_runs` has then.
    key_count: usize,
    key_runs: AcVec<u32>,
    /// The bucket and the group of each row, and the address of its states.
    buckets: AcVec<u32>,
    groups: AcVec<u32>,
    addresses: AcVec<u64>,
    /// Row ranges for batched bucket updates in [`StreamDriver::add_runs`].
    run_ranges: AcVec<Range<usize>>,
    /// 0, 1, 2 and so on: the rows of a batch.
    all_rows: AcVec<u32>,
    is_equal: AcVec<bool>,
    /// Whether a call failed half way, which leaves rows out.
    is_broken: bool,
    failure: CellErrors,
    /// Query error deferred until every earlier complete group went out.
    query_error: Option<KernelError>,
    output: StreamOutput,
    /// The number of complete groups that go out while rows of the morsel follow.
    output_rows: usize,
}

impl Renew for StreamDriver {
    /// Makes the driver as it was when it was new, for the next execution or for one that
    /// starts over, whose grouping is renewed as well.
    fn renew(&mut self, excess: &mut Excess) {
        if let Some(computed) = &mut self.computed {
            computed.renew(excess);
        }
        if let Some(keys) = &mut self.keys {
            keys.renew(excess);
        }
        if let Some(others) = &mut self.others {
            others.renew(excess);
        }
        self.inputs.renew(excess);
        self.stage = Stage::Idle;
        self.morsel = 0;
        self.next_morsel = None;
        (self.is_open, self.is_broken) = (false, false);
        self.place = Place::default();
        self.step = MIN_STEP;
        self.part.renew(excess);
        self.split_part.renew(excess);
        self.window.renew(excess);
        self.ready.renew(excess);
        (self.ready_gone, self.ready_groups) = (0, 0);
        self.exchange.renew(excess);
        self.bucket_texts.renew(excess);
        self.starts.renew(excess);
        self.key_runs.renew(excess);
        self.buckets.renew(excess);
        self.groups.renew(excess);
        self.addresses.renew(excess);
        self.run_ranges.renew(excess);
        self.all_rows.renew(excess);
        self.is_equal.renew(excess);
        self.failure.renew(excess);
        self.query_error = None;
        self.output.renew(excess);
        self.output_rows = 1;
        if let Some(keys) = &self.keys {
            if excess.takes(keys.base_bytes()) {
                self.keys = None;
            }
        }
        if self.computed.is_some() && excess.takes(size_of::<ComputedKey>()) {
            self.computed = None;
        }
    }
}

impl StreamDriver {
    pub fn new(
        spec: Arc<StreamSpec, QdbAllocator>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let tier = Tier::detect();
        let others = match &spec.groups.keys {
            None => None,
            Some(key) => Some(Box::try_new_in(
                Others {
                    keys: KeyReader::new(&key.shape, allocator)?,
                    map: KeyMap::new(&key.shape, tier, allocator)?,
                    numbers: AcVec::new_in(allocator.clone()),
                    places: AcVec::new_in(allocator.clone()),
                    counted_from: 0,
                    kept: KEPT_KEYS,
                },
                allocator.clone(),
            )?),
        };
        Ok(Self {
            tier,
            computed: None,
            keys: None,
            others,
            inputs: Inputs::new(&spec.groups, tier, allocator)?,
            stage: Stage::Idle,
            morsel: 0,
            next_morsel: None,
            is_open: false,
            place: Place::default(),
            step: MIN_STEP,
            part: AcVec::new_in(allocator.clone()),
            split_part: AcVec::new_in(allocator.clone()),
            window: Window::new(&spec, allocator)?,
            ready: AcVec::new_in(allocator.clone()),
            ready_gone: 0,
            ready_groups: 0,
            exchange: Exchange::new(&spec.groups, tier, allocator)?,
            bucket_texts: Arena::new(allocator.clone()),
            texts_limit: KEPT_BYTES,
            kept_bytes: KEPT_BYTES,
            batch_rows: BATCH_ROWS,
            starts: AcVec::new_in(allocator.clone()),
            key_count: 0,
            key_runs: AcVec::new_in(allocator.clone()),
            buckets: AcVec::new_in(allocator.clone()),
            groups: AcVec::new_in(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
            run_ranges: AcVec::new_in(allocator.clone()),
            all_rows: AcVec::new_in(allocator.clone()),
            is_equal: AcVec::new_in(allocator.clone()),
            is_broken: false,
            failure: CellErrors::new(allocator.clone()),
            query_error: None,
            output: StreamOutput::new(&spec, allocator)?,
            output_rows: 1,
            spec,
        })
    }

    /// Has the driver compute its only ordered key with the expression of `state` from the
    /// column that the specification has for the key. Along the rows, the key never decreases,
    /// or never increases.
    ///
    /// # Safety
    /// The state is open until the driver goes, and nobody else uses it during a call. Its
    /// expression reads no other column, and does not fail. A driver of a further execution gets
    /// the state that the expression has then.
    pub unsafe fn compute_key(&mut self, state: *mut State) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.set_source(Source::Expression(state)) }
    }

    /// Has the driver compute its only ordered key, a timestamp, as the bucket that `sampler`
    /// has for the timestamp which the specification has for the key. The rows arrive in the
    /// order of their timestamps.
    ///
    /// # Safety
    /// As for [`StreamDriver::compute_key`], with the sampler for the state.
    pub unsafe fn sample_key(&mut self, sampler: *mut Sampler) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.set_source(Source::Sampler(sampler)) }
    }

    /// # Safety
    /// As for [`ComputedKey::new`].
    unsafe fn set_source(&mut self, source: Source) -> KernelResult<()> {
        match &mut self.computed {
            // SAFETY: forwarded to the caller, in both arms.
            Some(computed) => unsafe { computed.set_source(source) },
            None => {
                let (key, allocator) = (&self.spec.bucket, self.starts.allocator());
                let computed = unsafe { ComputedKey::new(source, key, self.tier, allocator) }?;
                self.computed = Some(Box::try_new_in(computed, allocator.clone())?);
            }
        }
        Ok(())
    }

    /// Begins the morsel `morsel`, which no driver had yet. The output of the last one goes
    /// out before.
    pub fn begin(&mut self, morsel: usize) -> KernelResult<()> {
        self.start()?;
        self.exchange.clear();
        self.bucket_texts.clear();
        self.texts_limit = self.kept_bytes;
        if let Some(others) = &mut self.others {
            others.begin(&mut self.window)?;
        }
        self.morsel = morsel;
        self.is_open = morsel > 0;
        if let Some(computed) = &mut self.computed {
            computed.restore_sample(crate::kernel::expr::types::nulls::LONG);
        }
        self.place = Place::default();
        self.stage = Stage::Reads;
        Ok(())
    }

    /// Leaves the last morsel, and takes the memory limit of the execution into account.
    fn start(&mut self) -> KernelResult<()> {
        self.expect(Stage::Idle)?;
        self.window.clear();
        self.drop_written();
        self.query_error = None;
        let limit = self.starts.allocator().query_limit();
        let share = limit.map_or(usize::MAX, |limit| limit / LIMIT_SHARE);
        self.kept_bytes = KEPT_BYTES.min(share);
        let batch_rows = limit.map_or(BATCH_ROWS, |limit| limit / ROW_SHARE);
        self.batch_rows = batch_rows.clamp(CHUNK, BATCH_ROWS);
        self.output.batch_rows = self.batch_rows;
        if let (Some(others), Some(key)) = (&mut self.others, &self.spec.groups.keys) {
            others.kept = (share / key.layout.stride()).clamp(BATCH_ROWS, KEPT_KEYS);
        }
        Ok(())
    }

    fn expect(&self, stage: Stage) -> KernelResult<()> {
        if self.is_broken {
            return Err(KernelError::invalid(
                "a driver of a GROUP BY goes on after it failed",
            ));
        }
        if self.stage != stage {
            return Err(KernelError::invalid(format!(
                "a driver of a GROUP BY that {:?} instead of {stage:?}",
                self.stage
            )));
        }
        Ok(())
    }

    /// Adds the next rows of the morsel, any number, and goes on as [`StreamDriver::next`]. With
    /// [`Progress::HasOutput`] the next call has the same input, of which the driver may have
    /// rows to read.
    ///
    /// After a cell failed that the result needs, or a query error occurs in a bucket, the
    /// groups of the buckets that ended before it go out, then the error follows: a query that
    /// has enough rows with these does not fail. When the first bucket of a morsel fails,
    /// `StreamGrouping::meet` still closes and emits an earlier different bucket from the
    /// previous morsel while suppressing a matching open bucket.
    ///
    /// # Safety
    /// The columns and the tokens of `input` describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call. The memory of the texts
    /// that the aggregates kept the address of is there until the output was read.
    pub unsafe fn push(
        &mut self,
        grouping: &StreamGrouping,
        input: &GroupInput,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        // SAFETY: forwarded to the caller.
        unsafe { self.push_mode(grouping, input, batch, false) }
    }

    /// As [`StreamDriver::push`]; when `full_batch` is set, fills outputs up to `batch_rows`
    /// without ramping from 1, avoiding micro-batches in unbounded parallel executions.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    pub unsafe fn push_mode(
        &mut self,
        grouping: &StreamGrouping,
        input: &GroupInput,
        batch: &mut RowBatch,
        full_batch: bool,
    ) -> KernelResult<Progress> {
        if self.stage != Stage::Fails {
            self.expect(Stage::Reads)?;
        }
        self.exchange.set_hash_seed(grouping.hash_seed);
        if input.rows == 0 {
            batch.clear();
            return Ok(Progress::NeedsInput);
        }
        self.spec_of(grouping)?;
        if full_batch {
            self.output_rows = self.batch_rows;
        }
        self.is_broken = true;
        self.drop_gone()?;
        while self.stage == Stage::Reads && self.place.row < input.rows && !self.is_full() {
            // SAFETY: forwarded to the caller.
            unsafe { self.push_part(grouping, input) }?;
        }
        self.is_broken = false;
        // SAFETY: forwarded to the caller.
        let progress = unsafe { self.put_out(grouping, batch, false) }?;
        if progress != Progress::NeedsInput {
            return Ok(progress);
        }
        if self.place.row < input.rows {
            return Ok(Progress::HasOutput);
        }
        self.place = Place::default();
        Ok(progress)
    }

    /// The spec, which all drivers share: one that counted its references for each batch would
    /// keep the others waiting.
    fn spec_of<'a>(&self, grouping: &'a StreamGrouping) -> KernelResult<&'a StreamSpec> {
        if !std::ptr::eq(&*grouping.spec, &*self.spec) {
            return Err(KernelError::invalid("a driver of another GROUP BY"));
        }
        Ok(&grouping.spec)
    }

    /// Whether the driver stops reading for its output.
    fn is_full(&self) -> bool {
        let left = self.left();
        left >= self.output_rows || left > 0 && self.exchange.allocated() >= self.kept_bytes
    }

    /// Adds the next part of `input`.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    unsafe fn push_part(
        &mut self,
        grouping: &StreamGrouping,
        input: &GroupInput,
    ) -> KernelResult<()> {
        let spec = &*grouping.spec;
        // SAFETY: forwarded to the caller, in the whole function.
        if self.place.row == 0 {
            self.place.runs = unsafe { self.find_runs(input) }?;
        }
        if self.place.runs > 0 {
            unsafe { self.push_runs(spec, grouping, input) }?;
        } else {
            let rows = self.step.min(input.rows - self.place.row);
            let none = AcVec::new_in(self.starts.allocator().clone());
            let mut columns = std::mem::replace(&mut self.part, none);
            let part = input.part(self.place.row, rows, &mut columns)?;
            unsafe { self.push_batch(spec, grouping, &part) }?;
            self.place.row += rows;
            self.part = columns;
        }
        self.close_first(spec, grouping)?;
        self.step = if self.window.complete > 0 && self.exchange.allocated() > self.kept_bytes {
            (self.step / 2).max(MIN_STEP)
        } else {
            (self.step * 2).min(self.batch_rows)
        };
        Ok(())
    }

    /// Drops the groups that went out, and once it is worth it what else the driver has for
    /// them: the heaps, the keys and the texts that no other group needs. So a morsel of any
    /// length takes the memory of the groups that are not out.
    fn drop_gone(&mut self) -> KernelResult<()> {
        let Self { spec, window, exchange, .. } = self;
        window.drop_gone();
        exchange.drop_former(window.dropped);
        let has_complete = exchange.has_complete(window.dropped + window.complete);
        if has_complete && exchange.allocated() >= self.kept_bytes {
            exchange.change_heaps(&spec.groups, window.dropped + window.len())?;
        }
        if self.bucket_texts.taken() >= self.texts_limit {
            let mut texts = Arena::new(self.starts.allocator().clone());
            for bucket in 0..window.buckets.len() {
                let row = window.buckets.row(bucket);
                // SAFETY: the row is a key of the layout, whose texts the driver has.
                unsafe { spec.bucket.layout.copy_texts(row, &mut texts) }?;
            }
            self.texts_limit = self.kept_bytes.max(2 * texts.taken());
            self.bucket_texts = texts;
        }
        match &mut self.others {
            Some(others) => others.drop_unused(window),
            None => Ok(()),
        }
    }

    /// Finds the runs of rows with equal keys that the key which the driver computes has in
    /// `input`, and returns their number, or 0 where the rows go in batches.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    unsafe fn find_runs(&mut self, input: &GroupInput) -> KernelResult<usize> {
        match &mut self.computed {
            Some(computed)
                if self.window.is_single
                    && input.columns.iter().all(|column| column.error_count == 0) =>
            {
                // SAFETY: forwarded to the caller.
                unsafe { computed.find_runs(input) }
            }
            _ => Ok(0),
        }
    }

    /// The end of the runs that [`StreamDriver::push_runs`] takes next, from `first` of `runs`,
    /// which starts at `from`: at most `self.step` runs, and where an aggregate's state grows in
    /// the heap, at most those whose rows start within `self.step` rows of `from` (always at least
    /// one) so the heaps stay bounded and reset between buckets.
    fn end_run(&self, spec: &StreamSpec, first: usize, runs: usize, from: usize) -> usize {
        let max = runs.min(first + self.step);
        if max <= first + 1 || !spec.has_growing {
            return max;
        }
        let Some(computed) = &self.computed else {
            return max;
        };
        let limit = from.saturating_add(self.step).min(u32::MAX as usize) as u32;
        let next = computed.runs(first + 1..max).runs;
        first + 1 + next.partition_point(|run| run.first < limit)
    }

    /// Allocates the bucket [`KeyReader`] on first use for paths that read keys through it.
    fn ensure_keys(&mut self, spec: &StreamSpec) -> KernelResult<()> {
        if self.keys.is_none() {
            let allocator = self.starts.allocator();
            let reader = KeyReader::new(&spec.bucket.shape, allocator)?;
            self.keys = Some(Box::try_new_in(reader, allocator.clone())?);
        }
        Ok(())
    }

    /// Adds the next runs of rows, each to the only group of its bucket.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`], after [`StreamDriver::find_runs`] found them.
    unsafe fn push_runs(
        &mut self,
        spec: &StreamSpec,
        grouping: &StreamGrouping,
        input: &GroupInput,
    ) -> KernelResult<()> {
        let Place { row: from, run: first, runs } = self.place;
        let end = self.end_run(spec, first, runs, from);
        let stride = self.window.buckets.stride();
        if stride != size_of::<u32>() && stride != size_of::<u64>() {
            return Err(KernelError::invalid("unexpected computed bucket key width"));
        }
        let was_empty = self.window.buckets.is_empty();
        let to = {
            let Some(computed) = &self.computed else {
                return Err(KernelError::invalid("missing computed bucket key"));
            };
            let found = computed.runs(first..end);
            let run_count = found.runs.len();
            if self.window.len() + run_count > u32::MAX as usize {
                return Err(KernelError::query("too many groups in memory"));
            }
            self.starts.clear();
            self.starts.reserve(run_count)?;
            let known = self.window.buckets.len();
            let mut prev = if known == 0 {
                None
            } else {
                let open = self.window.buckets.row(known - 1);
                // SAFETY: `window.buckets` holds fixed-width 4- or 8-byte keys (`ComputedKey`).
                Some(unsafe {
                    if stride == size_of::<u32>() {
                        (open as *const u32).read_unaligned() as u64
                    } else {
                        (open as *const u64).read_unaligned()
                    }
                })
            };
            self.window.buckets.extend(run_count)?;
            let mut added = 0;
            for run in found.runs {
                let key = if stride == size_of::<u32>() {
                    (run.key as u32) as u64
                } else {
                    run.key
                };
                if prev != Some(key) {
                    self.starts.push(run.first - from as u32)?;
                    let dst = self.window.buckets.row(known + added);
                    // SAFETY: `extend(run_count)` reserved `run_count` rows in `window.buckets`,
                    // and `added < run_count`.
                    unsafe {
                        if stride == size_of::<u32>() {
                            (dst as *mut u32).write_unaligned(key as u32);
                        } else {
                            (dst as *mut u64).write_unaligned(key);
                        }
                    }
                    added += 1;
                    prev = Some(key);
                }
            }
            self.window.buckets.truncate(known + added);
            let next = computed.runs(end..end + 1);
            next.runs.first().map(|run| run.first as usize)
        };
        let rows = to.unwrap_or(input.rows) - from;
        self.add_groups(spec)?;
        if was_empty {
            self.try_borrow_open(spec, grouping)?;
        }
        if spec.groups.reads_columns() {
            let allocator = self.starts.allocator().clone();
            if from == 0 && rows == input.rows {
                if self.inputs.takes_long(&spec.groups, input) {
                    unsafe {
                        self.inputs.read(&spec.groups, input)?;
                        self.add_runs(spec, input, 0..rows, 0)?;
                    }
                } else {
                    let (mut row, mut start) = (0, 0);
                    input.cut(self.batch_rows, &allocator, |batch| {
                        let rows = row..row + batch.rows;
                        row = rows.end;
                        unsafe {
                            self.inputs.read(&spec.groups, batch)?;
                            start = self.add_runs(spec, batch, rows, start)?;
                        }
                        Ok(self.stage == Stage::Reads)
                    })?;
                }
            } else {
                let none = AcVec::new_in(allocator.clone());
                let mut columns = std::mem::replace(&mut self.part, none);
                let result = (|| -> KernelResult<()> {
                    let part = input.part(from, rows, &mut columns)?;
                    if self.inputs.takes_long(&spec.groups, &part) {
                        unsafe {
                            self.inputs.read(&spec.groups, &part)?;
                            self.add_runs(spec, &part, 0..rows, 0)?;
                        }
                        return Ok(());
                    }
                    let (mut row, mut start) = (0, 0);
                    part.cut(self.batch_rows, &allocator, |batch| {
                        let rows = row..row + batch.rows;
                        row = rows.end;
                        unsafe {
                            self.inputs.read(&spec.groups, batch)?;
                            start = self.add_runs(spec, batch, rows, start)?;
                        }
                        Ok(self.stage == Stage::Reads)
                    })
                })();
                self.part = columns;
                result?;
            }
        } else {
            // a count takes any number of rows at once
            unsafe { self.add_runs(spec, input, 0..rows, 0) }?;
        }
        self.place = Place { row: from + rows, run: end, runs };
        Ok(())
    }

    /// Reads the keys of the runs `runs` that the computed key found, whose first row is
    /// `from`. Returns the first row of the next run, or none after the last one.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    unsafe fn read_runs(
        &mut self,
        spec: &StreamSpec,
        runs: Range<usize>,
        from: usize,
    ) -> KernelResult<Option<usize>> {
        self.ensure_keys(spec)?;
        self.key_runs.clear();
        self.key_count = runs.len();
        let Some(computed) = &self.computed else {
            return Ok(None);
        };
        let found = computed.runs(runs.clone());
        let rows = found.runs.iter().map(|run| run.first - from as u32);
        self.key_runs.extend(rows)?;
        let (shape, keys) = (&spec.bucket.shape, &[found.keys]);
        let reader = self
            .keys
            .as_deref_mut()
            .ok_or_else(|| KernelError::invalid("missing bucket key reader"))?;
        // SAFETY: forwarded to the caller.
        let failed =
            unsafe { reader.read(shape, keys, &[0], runs.len(), SymbolKeys::Own, self.tier) }?;
        debug_assert!(failed.is_none(), "the expression does not fail");
        let next = computed.runs(runs.end..runs.end + 1);
        Ok(next.runs.first().map(|run| run.first as usize))
    }

    /// # Safety
    /// As for [`StreamDriver::push`].
    unsafe fn push_batch(
        &mut self,
        spec: &StreamSpec,
        grouping: &StreamGrouping,
        input: &GroupInput,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in both calls.
        let failure = unsafe {
            if input.columns.iter().all(|column| column.error_count == 0) {
                self.add(spec, grouping, input)
            } else {
                self.add_apart(spec, grouping, input)
            }
        }?;
        if let Some(error) = failure {
            // SAFETY: the data of the error lies in the batch.
            unsafe { self.failure.push(error) }?;
            self.stage = Stage::Fails;
        }
        Ok(())
    }

    /// Brings the first bucket of the morsel to its neighbour, once it is complete, or closes an
    /// earlier different bucket when the first bucket fails.
    fn close_first(&mut self, spec: &StreamSpec, grouping: &StreamGrouping) -> KernelResult<()> {
        if self.is_open && self.window.complete > 0 {
            self.renew_heaps(spec)?;
            let groups = self.window.firsts.get(1).map_or(1, |&next| next as usize);
            self.window.gone = groups;
            let piece = self.make_piece(spec, 0..groups, 0, false)?;
            self.meet(spec, grouping, Some(piece), None)?;
        } else if self.is_open && self.stage == Stage::Fails && !self.window.buckets.is_empty() {
            let piece = self.failed_piece(spec, 0)?;
            self.meet(spec, grouping, Some(piece), None)?;
        }
        Ok(())
    }

    /// Ends the input of the morsel, which goes on in the morsel `next`, or that of the query.
    /// [`StreamDriver::next`] returns what is left. A driver that read the rows of several
    /// morsels as those of the first one has the number behind the last one for `next`. Behind the
    /// only morsel nothing is: a driver that ends it with none has no use for
    /// [`StreamDriver::seal`].
    pub fn end(&mut self, next: Option<usize>) -> KernelResult<()> {
        self.expect(Stage::Reads)?;
        self.next_morsel = next;
        self.stage = Stage::Drains;
        Ok(())
    }

    /// Ends the first morsels of the input, which the driver read as one while no other had any,
    /// before others read those from `next` on. All complete groups are out, and nothing else goes
    /// out here: the last bucket waits for its neighbour.
    pub fn leave(&mut self, grouping: &StreamGrouping, next: usize) -> KernelResult<()> {
        self.expect(Stage::Reads)?;
        if next == 0 {
            return Err(KernelError::invalid(
                "a driver of a GROUP BY leaves no morsel",
            ));
        }
        if self.is_open || self.left() > 0 {
            return Err(KernelError::invalid("a driver of a GROUP BY leaves groups"));
        }
        let spec = self.spec_of(grouping)?;
        self.exchange.set_hash_seed(grouping.hash_seed);
        self.end(Some(next))?;
        self.is_broken = true;
        self.close_last(spec, grouping)?;
        if self.left() > 0 || self.stage != Stage::Drains {
            return Err(KernelError::invalid(
                "a driver of a GROUP BY leaves after its neighbour",
            ));
        }
        self.is_broken = false;
        self.next_morsel = None;
        self.stage = Stage::Idle;
        Ok(())
    }

    /// Ends the input, which had `morsels` morsels, all of which ended. One driver does so,
    /// and [`StreamDriver::next`] returns the last bucket.
    pub fn seal(&mut self, grouping: &StreamGrouping, morsels: usize) -> KernelResult<()> {
        self.start()?;
        self.exchange.set_hash_seed(grouping.hash_seed);
        self.add_ready(grouping.last(morsels)?)?;
        self.stage = Stage::Leaves;
        Ok(())
    }

    /// Writes the next output to `batch`, if there is some: the ordered keys, the other keys,
    /// then the aggregates. With [`Progress::HasOutput`] more follows. With
    /// [`Progress::NeedsInput`] the driver needs rows, or the next morsel once this one ended.
    /// All groups that are complete go out, where [`StreamDriver::push`] waits for as many as
    /// are worth an output.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    pub unsafe fn next(
        &mut self,
        grouping: &StreamGrouping,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        // SAFETY: forwarded to the caller.
        unsafe { self.put_out(grouping, batch, true) }
    }

    /// Drains already-complete buckets before rethrowing an upstream row error: when this morsel
    /// still holds an open first bucket, sends a failed marker to `grouping` so any earlier
    /// different bucket from the previous morsel closes and emits, without closing this morsel's
    /// open bucket.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    pub unsafe fn drain_before_error(
        &mut self,
        grouping: &StreamGrouping,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        self.expect(self.stage)?;
        let spec = self.spec_of(grouping)?;
        self.exchange.set_hash_seed(grouping.hash_seed);
        if self.is_open && !self.window.buckets.is_empty() {
            self.is_broken = true;
            let piece = self.failed_piece(spec, 0)?;
            self.meet(spec, grouping, Some(piece), None)?;
            self.is_broken = false;
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.put_out(grouping, batch, true) }
    }

    /// Writes the next output, see [`StreamDriver::next`]. While the morsel has rows it has any
    /// complete groups with `takes_few`, and otherwise as many as are worth it.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    unsafe fn put_out(
        &mut self,
        grouping: &StreamGrouping,
        batch: &mut RowBatch,
        takes_few: bool,
    ) -> KernelResult<Progress> {
        self.expect(self.stage)?;
        batch.clear();
        self.output.clear();
        self.drop_written();
        let spec = self.spec_of(grouping)?;
        self.exchange.set_hash_seed(grouping.hash_seed);
        self.is_broken = true;
        let is_due = takes_few || self.stage != Stage::Reads || self.is_full();
        let mut ready_split = None;
        let pre_ready_groups = self.ready_groups;
        let pre_left = self.left();
        if self.stage == Stage::Drains && pre_left < self.batch_rows {
            let split = self.ready.len();
            match self.close_last(spec, grouping) {
                Ok(()) => {
                    if self.stage == Stage::Drains {
                        self.stage = Stage::Leaves;
                    }
                    if self.ready.len() > split {
                        ready_split = Some(split);
                    }
                }
                Err(error) if error.is_query() && pre_left > 0 => {
                    self.stage = Stage::Fails;
                    self.query_error = Some(error);
                }
                Err(error) => return Err(error),
            }
        }
        if is_due && self.left() > 0 {
            if let Some(split) = ready_split {
                self.take_ready(0..split, 0)?;
                debug_assert_eq!(self.ready_gone, pre_ready_groups);
                self.take_window()?;
                debug_assert_eq!(self.window.gone, self.window.complete);
                self.take_ready(split..self.ready.len(), pre_ready_groups)?;
            } else {
                self.take_groups()?;
            }
            if pre_left > 0 {
                self.output_rows = (2 * self.output_rows).min(self.batch_rows);
            }
        }
        let mut rows = self.output.rows();
        if rows > 0 {
            // SAFETY: the groups are complete; the rest is forwarded to the caller.
            if let Some((written, error)) = unsafe { self.output.write_or_split(spec, batch) }? {
                rows = written;
                self.stage = Stage::Fails;
                self.query_error = Some(error);
                // Drop every group behind the one that failed.
                self.window.gone = self.window.complete;
                self.ready_gone = self.ready_groups;
            }
        }
        let left = self.left();
        let progress = match self.stage {
            Stage::Fails if rows == 0 => {
                if let Some(error) = self.query_error.take() {
                    return Err(error);
                }
                batch.end(0, self.failure.records().first())?;
                return Ok(Progress::Failed);
            }
            Stage::Reads if left == 0 || !takes_few && left < self.output_rows => {
                Progress::NeedsInput
            }
            Stage::Idle | Stage::Leaves if left == 0 => {
                self.stage = Stage::Idle;
                Progress::NeedsInput
            }
            _ => Progress::HasOutput,
        };
        self.is_broken = false;
        Ok(progress)
    }

    /// The number of complete groups that are not out.
    fn left(&self) -> usize {
        self.ready_groups - self.ready_gone + self.window.complete - self.window.gone
    }

    /// Adds as many of the complete groups to the output as it has room for.
    fn take_groups(&mut self) -> KernelResult<()> {
        self.take_ready(0..self.ready.len(), 0)?;
        if self.ready_gone < self.ready_groups {
            return Ok(());
        }
        self.take_window()
    }

    /// Adds complete groups from `self.ready[range]` (starting at cumulative group offset `before`)
    /// to `self.output`.
    fn take_ready(&mut self, range: Range<usize>, mut before: usize) -> KernelResult<()> {
        for Ready { piece, turns } in self.ready.get(range).unwrap_or_default() {
            if self.output.rows() == self.batch_rows {
                break;
            }
            let groups = piece.groups();
            let first = self.ready_gone.saturating_sub(before).min(groups.rows);
            before += groups.rows;
            if first == groups.rows {
                continue;
            }
            let [buckets, keys, states] = self.output.add(groups.rows - first)?;
            self.ready_gone += buckets.len();
            buckets.fill(piece.bucket.row());
            if let Some(turns) = turns {
                let order = turns.order.iter().skip(first);
                for ((key, state), &group) in keys.iter_mut().zip(states).zip(order) {
                    (*key, *state) = (groups.key(group as usize), groups.state(group as usize));
                }
                continue;
            }
            address_run(groups.key(first), groups.key_stride, keys);
            address_run(groups.state(first), groups.state_stride, states);
        }
        Ok(())
    }

    /// Adds complete groups from `self.window` to `self.output`.
    fn take_window(&mut self) -> KernelResult<()> {
        let Self { window, output, others, .. } = self;
        let first = window.gone;
        let [buckets, keys, states] = output.add(window.complete - first)?;
        window.find_turns(first + buckets.len())?;
        window.gone += buckets.len();
        window.address_buckets(first, buckets);
        if let (Some(others), Some(turns)) = (&others, &window.turns) {
            let order = turns.order.get(first..window.gone).unwrap_or_default();
            let numbers = room_for(order.len(), &mut self.groups)?;
            for (number, &group) in numbers.iter_mut().zip(order) {
                *number = window.key_of.get(group as usize).copied().unwrap_or(0);
            }
            others.map.keys().address_all(self.tier, numbers, keys);
            window.states.address_all(self.tier, order, states);
            return Ok(());
        }
        if let Some(others) = others {
            let key_of = window.key_of.get(first..window.gone).unwrap_or_default();
            others.map.keys().address_all(self.tier, key_of, keys);
        }
        address_run(window.states.row(first), window.states.stride(), states);
        Ok(())
    }

    /// Brings the last bucket of the morsel to its neighbours. Without any, it is complete. The
    /// addresses of the groups before it may be in the output, so these stay where they are.
    fn close_last(&mut self, spec: &StreamSpec, grouping: &StreamGrouping) -> KernelResult<()> {
        if self.next_morsel.is_none() && !self.is_open {
            self.window.complete = self.window.len();
            return Ok(());
        }
        let groups = self.window.complete..self.window.len();
        let piece = if groups.is_empty() {
            None
        } else {
            let bucket = self.window.buckets.len() - 1;
            let is_exclusive = self.window.gone == self.window.complete;
            if is_exclusive {
                self.exchange
                    .drop_former(self.window.dropped + self.window.complete);
            }
            if is_exclusive && self.exchange.is_former_empty() {
                Some(self.make_piece_with(spec, groups, bucket, true, true)?)
            } else {
                self.renew_heaps(spec)?;
                Some(self.make_piece_with(spec, groups, bucket, true, false)?)
            }
        };
        self.meet(spec, grouping, piece, self.next_morsel)
    }

    /// Borrows an open bucket's exclusive state from an earlier waiting morsel when this morsel
    /// continues a long keyless bucket with growing commutative aggregates.
    fn try_borrow_open(
        &mut self,
        spec: &StreamSpec,
        grouping: &StreamGrouping,
    ) -> KernelResult<()> {
        if !self.is_open
            || !self.window.is_single
            || !spec.has_growing
            || spec.groups.can_fail_update
            || spec.groups.merges_in_order
            || self.window.buckets.is_empty()
            || self.exchange.allocated() != 0
            || !self.exchange.is_former_empty()
        {
            return Ok(());
        }
        let Some((held, heaps)) =
            grouping.take_open_state(spec, self.window.buckets.row(0), self.morsel)?
        else {
            return Ok(());
        };
        let src = held.run().states;
        let dst = self.window.states.row(0);
        let stride = self.window.states.stride();
        // SAFETY: `held` has one keyless state of `stride` bytes and `dst` holds one state.
        unsafe { copy_row(src, dst, stride) };
        self.exchange.install_borrowed(heaps, held);
        Ok(())
    }

    /// Brings a bucket to its neighbours. It may go on at the boundary `right`, and at the one
    /// before the morsel when it is the first bucket.
    fn meet(
        &mut self,
        spec: &StreamSpec,
        grouping: &StreamGrouping,
        piece: Option<Piece>,
        right: Option<usize>,
    ) -> KernelResult<()> {
        let is_open = std::mem::take(&mut self.is_open);
        let left = is_open.then_some(self.morsel);
        let run = Run { left, right, piece };
        let is_strict = self.computed.as_deref().is_some_and(ComputedKey::is_strict);
        let (complete, error) = grouping.meet(spec, run, &mut self.exchange, is_strict)?;
        for piece in complete {
            self.add_ready(piece)?;
        }
        if let Some(error) = error {
            // Buckets in `window` after a failing first bucket lie behind it.
            if right.is_none() {
                self.window.gone = self.window.complete;
            }
            self.stage = Stage::Fails;
            self.query_error = Some(error);
        }
        Ok(())
    }

    /// Has new heaps for the rows that follow: a piece of the window takes along the others,
    /// which its states point at.
    fn renew_heaps(&mut self, spec: &StreamSpec) -> KernelResult<()> {
        let known = self.window.dropped + self.window.len();
        self.exchange.change_heaps(&spec.groups, known)
    }

    fn add_ready(&mut self, piece: Option<Piece>) -> KernelResult<()> {
        if let Some(piece) = piece {
            let groups = piece.groups();
            let turns = if self.window.turns.is_some() {
                let allocator = self.starts.allocator();
                let mut own = Box::try_new_in(Turns::new(allocator), allocator.clone())?;
                own.add(0..groups.rows, |group| groups.state(group))?;
                Some(own)
            } else {
                None
            };
            self.ready_groups += groups.rows;
            self.ready.push(Ready { piece, turns })?;
        }
        Ok(())
    }

    /// Drops the ready buckets once they are out, recycling reusable buffers into `self.exchange`.
    fn drop_written(&mut self) {
        if self.ready_gone == self.ready_groups {
            while let Some(ready) = crate::kernel::lists::pop(&mut self.ready) {
                self.exchange.recycle_piece(ready.piece);
            }
            (self.ready_gone, self.ready_groups) = (0, 0);
        }
    }

    /// Reads the columns of a batch, returning the first cell error (if any) and whether row 0's
    /// bucket key read without error.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    unsafe fn read(
        &mut self,
        spec: &StreamSpec,
        input: &GroupInput,
        check_order: bool,
    ) -> KernelResult<(Option<CellError>, bool)> {
        self.ensure_keys(spec)?;
        let (rows, columns, tier) = (input.rows, input.columns, self.tier);
        let shape = &spec.bucket.shape;
        self.key_runs.clear();
        self.key_count = rows;
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            let mut failure = self.inputs.read(&spec.groups, input)?;
            let failed = if let Some(computed) = &mut self.computed {
                // without other keys, the driver looked for the runs of the whole input
                let count = match self.others {
                    Some(_) if check_order => computed.find_runs(input)?,
                    _ => 0,
                };
                if count > 0 {
                    self.read_runs(spec, 0..count, 0)?;
                    None
                } else {
                    let key = if check_order {
                        computed.compute(input)?
                    } else {
                        computed.compute_with_order(input, false)?
                    };
                    let reader = self
                        .keys
                        .as_deref_mut()
                        .ok_or_else(|| KernelError::invalid("missing bucket key reader"))?;
                    reader.read(shape, &[key], &[0], rows, SymbolKeys::Own, tier)?
                }
            } else {
                let own = &spec.bucket.columns;
                let reader = self
                    .keys
                    .as_deref_mut()
                    .ok_or_else(|| KernelError::invalid("missing bucket key reader"))?;
                reader.read(shape, columns, own, rows, SymbolKeys::Own, tier)?
            };
            let bucket_key_ok = failed.is_none_or(|error| error.row > 0);
            failure = failure.or(failed);
            if let (Some(others), Some(key)) = (&mut self.others, &spec.groups.keys) {
                let (keys, own) = (&mut others.keys, &key.columns);
                let failed = keys.read(&key.shape, columns, own, rows, SymbolKeys::Own, tier)?;
                failure = failure.or(failed);
            }
            Ok((failure, bucket_key_ok))
        }
    }

    /// Adds the rows of a batch that has failed cells: each row with one by itself, so that
    /// the buckets before it are complete when it fails the query.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    #[cold]
    unsafe fn add_apart(
        &mut self,
        spec: &StreamSpec,
        grouping: &StreamGrouping,
        input: &GroupInput,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller, in the whole function.
        unsafe { self.read(spec, input, false) }?;
        let allocator = self.addresses.allocator().clone();
        let mut has_failed = AcVec::new_in(allocator.clone());
        has_failed.resize(input.rows, false)?;
        let others = self.others.as_mut().map(|others| &mut others.keys);
        let keys = self.keys.as_deref_mut().into_iter().chain(others);
        let keys = keys.flat_map(|keys| keys.columns_mut().iter());
        let errors = keys.flat_map(|reader| reader.errors());
        for error in self.inputs.errors().chain(errors) {
            if let Some(has_failed) = has_failed.get_mut(error.row as usize) {
                *has_failed = true;
            }
        }
        let mut columns = AcVec::new_in(allocator);
        let mut from = 0;
        while from < input.rows {
            let next = has_failed.iter().skip(from).position(|&failed| failed);
            let rows = next.unwrap_or(input.rows - from).max(1);
            let part = input.part(from, rows, &mut columns)?;
            let failure = unsafe { self.add(spec, grouping, &part) }?;
            if failure.is_some() || self.stage != Stage::Reads {
                return Ok(failure);
            }
            from += rows;
        }
        Ok(None)
    }

    /// # Safety
    /// As for [`StreamDriver::push`].
    unsafe fn add(
        &mut self,
        spec: &StreamSpec,
        grouping: &StreamGrouping,
        input: &GroupInput,
    ) -> KernelResult<Option<CellError>> {
        let rows = input.rows;
        let old_buckets = self.window.buckets.len();
        let old_len = self.window.len();
        let old_complete = self.window.complete;
        let saved_sample = self.computed.as_deref().map(ComputedKey::last_sample);
        // SAFETY: forwarded to the caller, in the whole function.
        let (failure, bucket_key_ok) = unsafe { self.read(spec, input, true) }?;
        if failure.is_some() {
            if self.is_open && self.window.buckets.is_empty() && bucket_key_ok && self.key_count > 0
            {
                if let Some(reader) = self.keys.as_deref() {
                    self.window.buckets.extend(1)?;
                    let target = [self.window.buckets.row(0)];
                    // SAFETY: row 0's bucket key read without error, and `target` holds one bucket row.
                    unsafe {
                        reader.store(
                            &spec.bucket.layout,
                            &[0],
                            &target,
                            Some(&mut self.bucket_texts),
                        )
                    }?;
                }
            }
            return Ok(failure);
        }
        if let Some(others) = &mut self.others {
            let numbers = room_for(rows, &mut others.numbers)?;
            unsafe { others.map.number(&mut others.keys, numbers) }?;
            others.places.resize(others.map.len(), 0)?;
        }
        unsafe { self.find_buckets(spec) }?;
        if !self.key_runs.is_empty() {
            self.fill_buckets(rows)?;
        }
        // When an aggregate can fail during updates and a batch continues the open bucket before
        // starting a new one, finish the open bucket first so a failure in a later bucket leaves
        // the open bucket complete and never half-updated.
        let first_start = self.starts.first().copied().unwrap_or(0);
        if spec.groups.can_fail_update && first_start > 0 {
            let split = first_start as usize;
            self.window.buckets.truncate(old_buckets);
            if let (Some(computed), Some(last)) = (&mut self.computed, saved_sample) {
                computed.restore_sample(last);
            }
            let none = AcVec::new_in(self.starts.allocator().clone());
            let mut columns = std::mem::replace(&mut self.split_part, none);
            let result = (|| -> KernelResult<Option<CellError>> {
                let head = input.part(0, split, &mut columns)?;
                let failure = unsafe { self.add(spec, grouping, &head) }?;
                if failure.is_some() || self.stage != Stage::Reads {
                    return Ok(failure);
                }
                let tail = input.part(split, rows - split, &mut columns)?;
                unsafe { self.add(spec, grouping, &tail) }
            })();
            self.split_part = columns;
            return result;
        }
        let is_single = self.window.is_single;
        let has_runs = is_single
            && rows >= RUN_ROWS * (self.starts.len() + 1)
            && self.inputs.errors().next().is_none();
        if !is_single {
            self.find_groups(rows)?;
        }
        self.add_groups(spec)?;
        if old_buckets == 0 {
            self.try_borrow_open(spec, grouping)?;
        }
        if has_runs {
            unsafe { self.add_runs(spec, input, 0..rows, 0) }?;
            return Ok(None);
        }
        let states = &self.window.states;
        let groups = if is_single {
            &self.buckets
        } else {
            &self.groups
        };
        let numbers = groups.get(..rows).unwrap_or_default();
        let target = Target::Numbered { numbers, states };
        match unsafe {
            self.inputs
                .add(&spec.groups, input, target, &mut self.exchange.heaps)
        } {
            Ok(failure) => Ok(failure),
            Err(error) if error.is_query() => {
                if self.starts.len() <= 1 {
                    self.stage = Stage::Fails;
                    self.query_error = Some(error);
                    return Ok(None);
                }
                // All buckets in this batch are brand new (`starts[0] == 0`): roll them back and
                // replay one bucket at a time so every bucket before the failing one completes.
                if let (Some(computed), Some(last)) = (&mut self.computed, saved_sample) {
                    computed.restore_sample(last);
                }
                unsafe {
                    self.replay_buckets(
                        spec,
                        grouping,
                        input,
                        old_buckets,
                        old_len,
                        old_complete,
                        error,
                    )
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Rolls back the brand-new buckets added by a failing batch and replays each bucket one by
    /// one so buckets before the failing one stay complete.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`].
    #[cold]
    #[allow(clippy::too_many_arguments)]
    unsafe fn replay_buckets(
        &mut self,
        spec: &StreamSpec,
        grouping: &StreamGrouping,
        input: &GroupInput,
        old_buckets: usize,
        old_len: usize,
        old_complete: usize,
        fallback: KernelError,
    ) -> KernelResult<Option<CellError>> {
        self.window.buckets.truncate(old_buckets);
        self.window.states.truncate(old_len);
        if !self.window.is_single {
            self.window.firsts.truncate(old_buckets);
            self.window.key_of.truncate(old_len);
        }
        self.window.complete = old_complete;
        if let Some(others) = &mut self.others {
            let limit = (self.window.dropped - others.counted_from + old_len) as u32;
            for place in others.places.iter_mut() {
                if *place > limit {
                    *place = 0;
                }
            }
        }
        let allocator = self.addresses.allocator().clone();
        let mut starts = AcVec::with_capacity_in(self.starts.len(), allocator.clone())?;
        starts.extend_from_slice(&self.starts)?;
        let mut columns = AcVec::new_in(allocator);
        for (i, &start) in starts.iter().enumerate() {
            let from = start as usize;
            let to = starts.get(i + 1).map_or(input.rows, |&next| next as usize);
            let part = input.part(from, to - from, &mut columns)?;
            // SAFETY: forwarded to the caller.
            let failure = unsafe { self.add(spec, grouping, &part) }?;
            if failure.is_some() || self.stage != Stage::Reads {
                return Ok(failure);
            }
        }
        self.stage = Stage::Fails;
        self.query_error = Some(fallback);
        Ok(None)
    }

    /// Adds the empty states of the new groups of the window, which without other keys are the
    /// new buckets.
    fn add_groups(&mut self, spec: &StreamSpec) -> KernelResult<()> {
        let window = &mut self.window;
        if window.is_single {
            window.complete = window.buckets.len() - 1;
        }
        let added = window.len() - window.states.len();
        add_empty(&mut window.states, &spec.groups, added)
    }

    /// Adds the rows `rows` of the input, `batch`, which the aggregates read, to the only
    /// group of each bucket. `start` counts the buckets that begin before these rows. Returns
    /// the count for the next ones.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`], after the buckets were found.
    unsafe fn add_runs(
        &mut self,
        spec: &StreamSpec,
        batch: &GroupInput,
        rows: Range<usize>,
        mut start: usize,
    ) -> KernelResult<usize> {
        let states = &self.window.states;
        let known = states.len() - self.starts.len();
        if !spec.groups.can_fail_update {
            self.run_ranges.clear();
            self.addresses.clear();
            let mut from = rows.start;
            loop {
                let next = self.starts.get(start).map_or(rows.end, |&row| row as usize);
                let to = next.min(rows.end);
                if from < to {
                    let bucket = known + start - 1;
                    self.run_ranges.push(from - rows.start..to - rows.start)?;
                    self.addresses.push(states.row(bucket))?;
                }
                if next >= rows.end {
                    break;
                }
                (from, start) = (to, start + 1);
            }
            if self.run_ranges.len() >= 2 {
                let runs = Runs {
                    ranges: &self.run_ranges,
                    states: &self.addresses,
                    offset: 0,
                };
                // SAFETY: forwarded to the caller; every pushed range has `from < to <= rows.end`.
                unsafe {
                    self.inputs
                        .add_runs(&spec.groups, batch, runs, &mut self.exchange.heaps)?;
                }
            } else if let (Some(run), Some(&state)) =
                (self.run_ranges.first(), self.addresses.first())
            {
                // SAFETY: forwarded to the caller.
                unsafe {
                    self.inputs.add_run(
                        &spec.groups,
                        batch,
                        run.clone(),
                        state,
                        &mut self.exchange.heaps,
                    )?;
                }
            }
            return Ok(start);
        }
        let mut from = rows.start;
        loop {
            let next = self.starts.get(start).map_or(rows.end, |&row| row as usize);
            let to = next.min(rows.end);
            if from < to {
                let bucket = known + start - 1;
                let (heaps, state) = (&mut self.exchange.heaps, states.row(bucket));
                let run = from - rows.start..to - rows.start;
                // SAFETY: forwarded to the caller.
                if let Err(error) =
                    unsafe { self.inputs.add_run(&spec.groups, batch, run, state, heaps) }
                {
                    if error.is_query() {
                        self.window.complete = bucket;
                        self.stage = Stage::Fails;
                        self.query_error = Some(error);
                        return Ok(start);
                    }
                    return Err(error);
                }
            }
            if next >= rows.end {
                return Ok(start);
            }
            (from, start) = (to, start + 1);
        }
    }

    /// Finds the bucket of each key, one for each row or run of rows, writes the keys of the
    /// new ones, and finds the rows that begin them.
    ///
    /// # Safety
    /// As for [`StreamDriver::push`], after the keys were read.
    unsafe fn find_buckets(&mut self, spec: &StreamSpec) -> KernelResult<()> {
        // the rows bring at most that many groups
        if self.window.len() + BATCH_ROWS > u32::MAX as usize {
            return Err(KernelError::query("too many groups in memory"));
        }
        if let Some(others) = &mut self.others {
            others.reserve_places(&self.window);
        }
        self.starts.clear();
        let mut from = 0;
        let mut is_start = self.window.buckets.is_empty();
        let keys = self.key_count;
        room_for(keys, &mut self.buckets)?;
        // SAFETY: forwarded to the caller.
        while let Some(key) = unsafe { self.find_buckets_from(spec, from..keys, is_start) }? {
            (from, is_start) = (key, true);
        }
        if !self.key_runs.is_empty() {
            for start in self.starts.iter_mut() {
                *start = self.key_runs.get(*start as usize).copied().unwrap_or(0);
            }
        }
        Ok(())
    }

    /// Writes the bucket of each row of a batch whose buckets were found from runs of rows.
    fn fill_buckets(&mut self, rows: usize) -> KernelResult<()> {
        let known = self.window.buckets.len() - self.starts.len();
        let buckets = room_for(rows, &mut self.buckets)?;
        let mut from = 0;
        for (bucket, &to) in (known..).zip(self.starts.iter().chain([&(rows as u32)])) {
            let run = buckets.get_mut(from..to as usize).unwrap_or_default();
            if !run.is_empty() {
                run.fill(bucket as u32 - 1);
            }
            from = to as usize;
        }
        Ok(())
    }

    /// Finds the buckets of the keys `rows`, the first of which begins one with `is_start`, by
    /// their words. Returns the first key that differs from that of its bucket, because two
    /// hashes are equal; it begins a bucket.
    ///
    /// # Safety
    /// As for [`StreamDriver::find_buckets`].
    unsafe fn find_buckets_from(
        &mut self,
        spec: &StreamSpec,
        rows: Range<usize>,
        is_start: bool,
    ) -> KernelResult<Option<usize>> {
        let Self { keys, window, starts, buckets, addresses, .. } = self;
        let keys = keys
            .as_deref()
            .ok_or_else(|| KernelError::invalid("missing bucket key reader"))?;
        let layout = &spec.bucket.layout;
        let known = window.buckets.len();
        let words = keys.words().get(rows.clone()).unwrap_or_default();
        let first = words.first().copied().unwrap_or(0);
        let previous = if is_start {
            !first
        } else {
            let open = window.buckets.row(known - 1);
            // SAFETY: the row of a bucket starts with its word.
            with_word!(keys.form(), W => unsafe { W::read(open) }.word())
        };
        let before = starts.len();
        starts.resize(before + words.len(), 0)?;
        let find = FindStarts {
            words,
            previous,
            first_row: rows.start as u32,
            known: known as u32,
            starts: starts.get_mut(before..).unwrap_or_default(),
            buckets: buckets.get_mut(rows.clone()).unwrap_or_default(),
        };
        let added = dispatch(self.tier, find);
        starts.truncate(before + added);
        window.buckets.extend(added)?;
        let new = starts.get(before..).unwrap_or_default();
        let targets = room_for(added, addresses)?;
        address_run(window.buckets.row(known), window.buckets.stride(), targets);
        // SAFETY: the rows are the new ones; the rest is forwarded to the caller.
        unsafe { keys.store(layout, new, targets, Some(&mut self.bucket_texts)) }?;
        if keys.form() != KeyForm::Hash {
            return Ok(None);
        }
        let own = buckets.get(rows.clone()).unwrap_or_default();
        let targets = room_for(rows.len(), addresses)?;
        window.buckets.address_all(self.tier, own, targets);
        let known = self.all_rows.len();
        self.all_rows.extend(known as u32..rows.end as u32)?;
        let at = self.all_rows.get(rows.clone()).unwrap_or_default();
        let is_equal = room_for(rows.len(), &mut self.is_equal)?;
        is_equal.fill(true);
        // SAFETY: the rows are keys of buckets; the rest is forwarded to the caller.
        unsafe { keys.compare(layout, self.tier, at, targets, is_equal) }?;
        let Some(differing) = is_equal.iter().position(|&is_equal| !is_equal) else {
            return Ok(None);
        };
        let row = rows.start + differing;
        let kept = starts
            .iter()
            .filter(|&&start| (start as usize) < row)
            .count();
        window
            .buckets
            .truncate(window.buckets.len() - (starts.len() - kept));
        starts.truncate(kept);
        Ok(Some(row))
    }

    /// Finds the group of each row, by its bucket and the number of its other keys.
    fn find_groups(&mut self, rows: usize) -> KernelResult<()> {
        let Self { window, others, starts, buckets, groups, .. } = self;
        let Some(others) = others else {
            return Ok(());
        };
        let buckets = buckets.get(..rows).unwrap_or_default();
        let groups = room_for(rows, groups)?;
        let known = window.len();
        let known_buckets = window.buckets.len() - starts.len();
        let numbers = others.numbers.get(..rows).unwrap_or_default();
        let places: &mut [u32] = &mut others.places;
        let mut bucket = (known_buckets as u32).wrapping_sub(1);
        window.firsts.resize(window.buckets.len(), 0)?;
        window.key_of.resize(known + rows, 0)?;
        let firsts: &mut [u32] = &mut window.firsts;
        let key_of: &mut [u32] = &mut window.key_of;
        let dropped = (window.dropped - others.counted_from) as u32;
        let (mut count, mut complete) = (known as u32, window.complete as u32);
        let chunks = buckets.chunks(CHUNK).zip(numbers.chunks(CHUNK));
        for ((buckets, numbers), groups) in chunks.zip(groups.chunks_mut(CHUNK)) {
            // buckets only go up: the rows of most chunks lie in the open one, whose groups
            // the driver knows by then
            if buckets.last() == Some(&bucket) {
                let known = FindKnown {
                    places,
                    numbers,
                    before: dropped + complete,
                    count: count - complete,
                    complete,
                    groups,
                };
                if dispatch(self.tier, known) {
                    continue;
                }
            }
            for ((&own, &number), group) in buckets.iter().zip(numbers).zip(groups) {
                complete = select_unpredictable(own == bucket, complete, count);
                bucket = own;
                let Some(place) = places.get_mut(number as usize) else {
                    break;
                };
                let is_new = *place <= dropped + complete;
                *place = select_unpredictable(is_new, dropped + count + 1, *place);
                *group = *place - 1 - dropped;
                if let Some(first) = firsts.get_mut(own as usize) {
                    *first = complete;
                }
                if let Some(of) = key_of.get_mut(count as usize) {
                    *of = number;
                }
                count += is_new as u32;
            }
        }
        window.key_of.truncate(count as usize);
        window.complete = complete as usize;
        Ok(())
    }

    /// Builds a [`BucketKey`] copying `bucket` of `self.window` and any key texts into `texts`.
    fn copy_bucket_key(
        &self,
        spec: &StreamSpec,
        bucket: usize,
        texts: &mut Arena,
    ) -> KernelResult<BucketKey> {
        let stride = self.window.buckets.stride();
        let mut own = if stride <= INLINE_KEY_BYTES {
            BucketKey::Inline(InlineBytes::zeroed())
        } else {
            let allocator = self.starts.allocator();
            let mut array = RowArray::new(stride, allocator)?;
            array.extend(1)?;
            BucketKey::Heap(Box::try_new_in(array, allocator.clone())?)
        };
        // SAFETY: `own` holds `stride` writable bytes, and the driver owns the bucket key texts.
        unsafe {
            copy_row(self.window.buckets.row(bucket), own.row_mut(), stride);
            spec.bucket.layout.copy_texts(own.row_mut(), texts)?;
        }
        Ok(own)
    }

    /// A piece of `bucket` of the window holding `groups`. Stores keyless small buckets inline
    /// without heap allocation, and recycles key/state arrays through `self.exchange` otherwise.
    fn make_piece(
        &mut self,
        spec: &StreamSpec,
        groups: Range<usize>,
        bucket: usize,
        may_take_states: bool,
    ) -> KernelResult<Piece> {
        self.make_piece_with(spec, groups, bucket, may_take_states, false)
    }

    fn make_piece_with(
        &mut self,
        spec: &StreamSpec,
        groups: Range<usize>,
        bucket: usize,
        may_take_states: bool,
        is_owned: bool,
    ) -> KernelResult<Piece> {
        let first = self.window.dropped + groups.start;
        let allocator = self.starts.allocator().clone();
        let mut texts = Arena::new(allocator);
        let own = self.copy_bucket_key(spec, bucket, &mut texts)?;
        let stride = self.window.states.stride();
        let held = if self.window.is_single && stride <= INLINE_STATE_BYTES {
            debug_assert_eq!(groups.len(), 1);
            let mut state = InlineBytes::<INLINE_STATE_BYTES>::zeroed();
            // SAFETY: `state` holds `INLINE_STATE_BYTES >= stride` writable bytes.
            unsafe {
                copy_row(
                    self.window.states.row(groups.start),
                    state.as_mut_ptr() as u64,
                    stride,
                );
            }
            Held::Single { state, size: stride }
        } else {
            let states = if may_take_states
                && groups.start == 0
                && groups.end >= self.window.states.capacity() / 2
            {
                // a large bucket takes its memory along
                let replacement = self.exchange.take_states(stride)?;
                std::mem::replace(&mut self.window.states, replacement)
            } else {
                let mut states = self.exchange.take_states(stride)?;
                self.window.copy_states_into(groups.clone(), &mut states)?;
                states
            };
            let mut keys = self.exchange.take_keys(spec.groups.key_size())?;
            keys.extend(groups.len())?;
            // SAFETY: `keys` has room for `groups.len()` rows of `keys.stride()` bytes, and the
            // driver owns the key texts.
            unsafe {
                if let (Some(others), Some(key)) = (&self.others, &spec.groups.keys) {
                    let numbers = self.window.key_of.get(groups).unwrap_or_default();
                    for (at, &number) in numbers.iter().enumerate() {
                        let from = others.map.keys().row(number as usize);
                        copy_row(from, keys.row(at), keys.stride());
                        key.layout.copy_texts(keys.row(at), &mut texts)?;
                    }
                }
            }
            let allocator = self.starts.allocator().clone();
            Held::Rows(Box::try_new_in(StoredGroups { keys, states }, allocator)?)
        };
        if is_owned {
            self.exchange.owned_piece(&spec.groups, own, held, texts)
        } else {
            self.exchange.piece(own, first, held, texts)
        }
    }

    /// A failed marker for `bucket` of the window so earlier morsels with a different bucket close.
    fn failed_piece(&self, spec: &StreamSpec, bucket: usize) -> KernelResult<Piece> {
        let mut texts = Arena::new(self.starts.allocator().clone());
        let own = self.copy_bucket_key(spec, bucket, &mut texts)?;
        self.exchange.failed_piece(own, texts)
    }
}

/// Finds the rows whose word differs from the one before, and the number of the last such
/// row, counted from `known` on, for each row. Returns how many it found.
struct FindStarts<'a> {
    words: &'a [u64],
    previous: u64,
    first_row: u32,
    known: u32,
    starts: &'a mut [u32],
    buckets: &'a mut [u32],
}

impl SimdTask for FindStarts<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let mut previous = self.previous;
        let mut row = self.first_row;
        let mut found = 0;
        for (words, buckets) in self.words.chunks(CHUNK).zip(self.buckets.chunks_mut(CHUNK)) {
            let mut changes = words.first().map_or(0, |first| first ^ previous);
            // two slices, as the compiler makes no vector loop of an iterator that skips
            let next = words.get(1..).unwrap_or_default();
            for (word, next) in words.iter().zip(next) {
                changes |= word ^ next;
            }
            if changes == 0 {
                // most chunks of long buckets
                buckets.fill(self.known + found as u32 - 1);
                row += words.len() as u32;
                continue;
            }
            for (&word, bucket) in words.iter().zip(buckets) {
                if let Some(start) = self.starts.get_mut(found) {
                    *start = row;
                }
                found += (word != previous) as usize;
                *bucket = self.known + found as u32 - 1;
                previous = word;
                row += 1;
            }
        }
        found
    }
}

/// Finds the groups of rows in the open bucket. Returns false, with some of them wrong, when
/// one of the rows begins a group.
struct FindKnown<'a> {
    /// See [`Others::places`], one for each key of the map.
    places: &'a [u32],
    /// The numbers that the map gave to the other keys of the rows.
    numbers: &'a [u32],
    /// The place of the last group before the open bucket, and the groups in it.
    before: u32,
    count: u32,
    /// The first group of the open bucket.
    complete: u32,
    groups: &'a mut [u32],
}

impl SimdTask for FindKnown<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        let Self { places, numbers, before, count, complete, groups } = self;
        // two loops, as the second one runs on vectors
        for (group, &number) in groups.iter_mut().zip(numbers) {
            debug_assert!((number as usize) < places.len());
            // SAFETY: the map gave the number, and there is a place for each of its keys.
            *group = unsafe { *places.get_unchecked(number as usize) };
        }
        let mut last = 0;
        for group in groups {
            let own = group.wrapping_sub(before + 1);
            last = last.max(own);
            *group = own.wrapping_add(complete);
        }
        last < count
    }
}

/// The groups that go out next.
struct StreamOutput {
    columns: GroupColumns,
    /// No cell of a key failed: the row did.
    no_errors: FailedCells,
    /// The addresses of the bucket, the other keys and the states of each.
    parts: [AcVec<u64>; 3],
    /// Whether the query has non-ordered keys and populates `parts[1]`.
    has_keys: bool,
    /// The most groups that go out at once.
    batch_rows: usize,
}

impl Renew for StreamOutput {
    fn renew(&mut self, excess: &mut Excess) {
        self.columns.renew(excess);
        self.parts.iter_mut().for_each(|own| own.renew(excess));
    }
}

impl StreamOutput {
    fn new(spec: &StreamSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            batch_rows: BATCH_ROWS,
            columns: GroupColumns::new(&spec.groups, None, allocator)?,
            no_errors: FailedCells::new(allocator),
            parts: std::array::from_fn(|_| AcVec::new_in(allocator.clone())),
            has_keys: spec.groups.keys.is_some(),
        })
    }

    fn rows(&self) -> usize {
        self.parts[0].len()
    }

    fn clear(&mut self) {
        for part in self.parts.iter_mut() {
            part.clear();
        }
    }

    /// Adds up to `groups` groups, as many as the batch has room for, whose addresses the
    /// caller writes: those of the bucket, of the other keys, if there are any, and of the
    /// states of each.
    fn add(&mut self, groups: usize) -> KernelResult<[&mut [u64]; 3]> {
        let before = self.rows();
        let rows = groups.min(self.batch_rows - before);
        self.parts[0].resize(before + rows, 0)?;
        if self.has_keys {
            self.parts[1].resize(before + rows, 0)?;
        }
        self.parts[2].resize(before + rows, 0)?;
        let [buckets, keys, states] = self.parts.each_mut();
        let buckets = buckets.get_mut(before..).unwrap_or_default();
        let keys = if self.has_keys {
            keys.get_mut(before..).unwrap_or_default()
        } else {
            &mut []
        };
        let states = states.get_mut(before..).unwrap_or_default();
        Ok([buckets, keys, states])
    }

    /// Writes the columns of the groups that [`StreamOutput::add`] made room for to `batch`.
    /// When finishing a group fails with a query error, writes the groups before the first
    /// failing one and returns `(written, error)`.
    ///
    /// # Safety
    /// The addresses are those of groups that are complete.
    unsafe fn write_or_split(
        &mut self,
        spec: &StreamSpec,
        batch: &mut RowBatch,
    ) -> KernelResult<Option<(usize, KernelError)>> {
        let count = self.rows();
        // SAFETY: forwarded to the caller, in this function.
        match unsafe { self.write_prefix(spec, count, batch) } {
            Ok(()) => Ok(None),
            Err(error) if error.is_query() => {
                // Binary-search for the first group whose finish fails; finish() is pure.
                // Invariant: `write_prefix(hi)` failed with `first_error`; for `lo > 0`,
                // `write_prefix(lo)` succeeded.
                let mut lo = 0;
                let mut hi = count;
                let mut first_error = error;
                while lo + 1 < hi {
                    let mid = lo + (hi - lo) / 2;
                    batch.clear();
                    match unsafe { self.write_prefix(spec, mid, batch) } {
                        Ok(()) => lo = mid,
                        Err(err) if err.is_query() => {
                            hi = mid;
                            first_error = err;
                        }
                        Err(err) => return Err(err),
                    }
                }
                batch.clear();
                if lo > 0 {
                    unsafe { self.write_prefix(spec, lo, batch) }?;
                }
                Ok(Some((lo, first_error)))
            }
            Err(error) => Err(error),
        }
    }

    /// Writes the columns of the first `len` groups to `batch`.
    ///
    /// # Safety
    /// The addresses are those of groups that are complete.
    unsafe fn write_prefix(
        &mut self,
        spec: &StreamSpec,
        len: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let [buckets, keys, states] = &self.parts;
        let buckets = buckets.get(..len).unwrap_or_default();
        let keys = keys.get(..len).unwrap_or_default();
        let states = states.get(..len).unwrap_or_default();
        let (key, failed) = (&spec.bucket, &self.no_errors);
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            batch.gather(&key.layout, &key.fields, buckets, &[], failed, false)?;
            self.columns
                .write(&spec.groups, keys, states, false, batch)?;
            // the driver goes on, and overwrites those of the groups that went out
            batch.keep_texts()?;
        }
        batch.end(len, None)
    }
}
