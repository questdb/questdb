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
//! The rows of a batch by group, for batches in which neighbours often share one.
//!
//! A row that adds to the state that the row before it wrote waits for that write, in every
//! aggregate. So it can pay to give each group its rows in one call, which keeps the state in
//! registers and adds the rows as vectors. Rows that come in runs of one group are in that
//! order already: they take a call each, or all of them one call when every aggregate
//! [takes ranges](crate::kernel::agg::Aggregate::over_ranges). Others move into it once for all
//! aggregates. What a batch does depends on how many of its rows follow one of the same group,
//! see [`Clusters::find`].
//!
//! # Measurements
//!
//! Nanoseconds per row on an Apple M4 Pro, one thread, batches of 2,048 rows of random groups.
//! "Sorted" has rows with nothing to wait for. An aggregate that gets its rows by group takes
//! 0.25 to 0.3, to which the calls add 15 ns for each group.
//!
//! ```text
//!                 each row to its state          by group
//! groups     count  sum(LONG)  sum(DOUBLE)    count and move
//!      2      1.56       1.53         2.70              0.62
//!      4      0.85       0.83         1.21              0.61
//!      8      0.55       0.61         0.88              0.60
//!     16      0.42       0.54         0.76              0.61
//!     64      0.31       0.42         0.55              0.66
//! cyclic      0.28       0.38         0.50              0.60
//! ```
//!
//! Counting the rows that follow one of the same group takes 0.05, or 0.16 in a selection. The
//! last slot, which the groups with few rows share, costs 0.15 more, for the look at the slot.
//!
//! # Few groups
//!
//! The rows of at most six groups need no counters and cursors: for each group a comparison of
//! whole vectors tells which rows are its own, a bit for each, and their list follows from the
//! bits. Instructions per row, on NEON of a prototype that ran, on x86 of its listing. "Skewed"
//! has four groups, one of them with 0.6% of the rows, as the flags of TPC-H Q1.
//!
//! ```text
//!                   NEON  (ns)   SSE2   AVX2   AVX-512
//! count and move    17.4  0.65   15.6   15.6   15.6
//! list, 2 groups     4.0  0.18    6.1    4.1    2.0
//! list, 4 groups     7.5  0.29   11.0    7.3    3.9
//! list, 6 groups    10.9  0.40   16.0   10.6    5.8
//! list, skewed       6.2  0.27    9.4    6.4    3.6
//! ```

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::fold::TALLY_SLOTS;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::Sel;
use crate::kernel::group::values::Rows;
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::simd::{dispatch, RowList, Simd, SimdTask, Tier, WORD};
use crate::kernel::BATCH_ROWS;
use std::simd::cmp::SimdOrd;
use std::simd::num::SimdUint;
use std::simd::Simd as Lanes;

/// The groups that can have a cluster, by number, and the slot of all other rows. A group that
/// takes many rows shows up early, and so has a low number.
pub(super) const SLOTS: usize = TALLY_SLOTS;
const LAST: usize = SLOTS - 1;
/// The parts of a batch that are counted and moved side by side, each with counters of its
/// own, so that a row seldom waits for the counter that the row before it wrote.
const PARTS: usize = 8;
/// The rows that a search for the end of a run compares at once.
const RUN_STEP: usize = 32;
/// The most groups whose rows are listed one group after the other, see [`FindRows`]. Of 8 groups
/// that takes more instructions than to move the rows on SSE2, and as long on NEON of 10.
const FEW: usize = 6;
/// Rows of a batch, a bit for each.
type RowSet = [u64; BATCH_ROWS / WORD];

/// What the ways to add rows cost, in ns: see [`Clusters::find`].
mod cost {
    /// A row that goes to its state on its own, in one aggregate.
    pub const ROW: f64 = 0.4;
    /// A row among others of its group.
    pub const VECTOR: f64 = 0.27;
    /// A row among others of its group on AVX-512 (`vpgatherqq` + 512-bit reduction).
    pub const VECTOR_AVX512: f64 = 0.16;
    /// A call of an aggregate.
    pub const CALL: f64 = 15.0;
    /// A run among others in one call, whose end the CPU does not foresee.
    pub const RUN: f64 = 3.0;
    /// To count a row and to move it.
    pub const MOVE: f64 = 0.6;
    /// To find out whether a moved row goes to the last slot.
    pub const LOOK: f64 = 0.15;
    /// To clear the counters and to add them up.
    pub const COUNTERS: f64 = 100.0;
    /// To narrow group numbers to bytes and count rows in 8-way accumulators.
    pub const TALLY_SETUP: f64 = 0.17;
    /// To add a row into 8-way interleaved accumulators in one tallyable aggregate.
    pub const TALLY_ROW: f64 = 0.25;
    /// To fold 8-way accumulators into group states at batch end.
    pub const TALLY_CLOSE: f64 = 15.0;
    /// To look at a row for all of a few groups, and to list it or leave it out for each.
    pub const NUMBER: f64 = 0.07;
    pub const LIST: f64 = 0.055;
}

type Counters = [[u16; PARTS]; SLOTS];

/// Rows that follow each other and belong to one group.
struct Cluster {
    /// The number of the group.
    group: u32,
    /// Where they end, and the rows of the next cluster begin.
    end: usize,
}

/// The aggregates that read a selection.
#[derive(Copy, Clone)]
pub(super) struct Calls {
    count: usize,
    /// How many of them support 8-way interleaved tally accumulators for 7..=64 groups.
    tally_count: usize,
    /// What a row that follows one of its group waits in all of them, in ns.
    wait: f64,
    /// Whether all of them take many ranges in one call.
    take_ranges: bool,
}

impl Calls {
    /// Those of aggregates that wait, and that take many ranges or not, as `each` tells: see
    /// [`Aggregate::wait`](crate::kernel::agg::Aggregate::wait) and
    /// [`Aggregate::over_ranges`](crate::kernel::agg::Aggregate::over_ranges).
    #[cfg(test)]
    pub fn new(each: impl Iterator<Item = (f64, bool)>) -> Self {
        Self::with_tally(each.map(|(wait, takes_ranges)| (wait, takes_ranges, false)))
    }

    /// Aggregates summarized by `(wait, takes_ranges, has_tally)`, also counting those that
    /// support [`Aggregate::tally`](crate::kernel::agg::Aggregate::tally).
    pub fn with_tally(each: impl Iterator<Item = (f64, bool, bool)>) -> Self {
        let none = Self {
            count: 0,
            tally_count: 0,
            wait: 0.0,
            take_ranges: true,
        };
        each.fold(none, |all, (wait, takes_ranges, has_tally)| Self {
            count: all.count + 1,
            tally_count: all.tally_count + has_tally as usize,
            wait: all.wait + wait,
            take_ranges: all.take_ranges && takes_ranges,
        })
    }

    pub fn take_ranges(self) -> bool {
        self.take_ranges
    }

    /// Whether the fastest way for the rows of `others` is there for the same rows of these, and
    /// takes no more time than another one would.
    pub fn follow(self, others: Self) -> bool {
        let is_open = self.take_ranges == others.take_ranges;
        is_open
            && self.count <= others.count
            && self.wait <= others.wait
            && self.tally_count <= others.tally_count
    }
}

/// How the rows of a selection get to their groups.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum Way {
    /// Each row on its own.
    Alone,
    /// A call for each of the clusters.
    Clusters,
    /// The runs of the batch, all in one call.
    Runs,
    /// Narrow group numbers to bytes once and accumulate 7..=64 groups into 8-way accumulators.
    Tally,
}

/// The clusters of the rows of a selection, in memory for the next ones.
pub(super) struct Clusters {
    tier: Tier,
    clusters: AcVec<Cluster>,
    /// Whether the clusters are those of `order`, or else of the selection as it is.
    is_moved: bool,
    /// The rows of each cluster one after the other, then all others, each in the order of
    /// the input. As long as the largest selection yet.
    order: AcVec<u32>,
    /// Narrowed group numbers (`0..tally_groups`) for [`Way::Tally`].
    group_bytes: AcVec<u8>,
    /// Row counts per group for [`Way::Tally`], allocated only when tally runs.
    group_counts: AcVec<u32>,
    /// Number of groups tallied in the current batch, or `0` when not using [`Way::Tally`].
    tally_groups: usize,
    /// The number of rows in the selection.
    rows: usize,
}

impl Renew for Clusters {
    fn renew(&mut self, excess: &mut Excess) {
        self.clusters.renew(excess);
        self.order.renew(excess);
        self.group_bytes.renew(excess);
        self.group_counts.renew(excess);
        self.is_moved = false;
        self.tally_groups = 0;
        self.rows = 0;
    }
}

impl Clusters {
    pub fn new(tier: Tier, allocator: &QdbAllocator) -> Self {
        Self {
            tier,
            clusters: AcVec::new_in(allocator.clone()),
            is_moved: false,
            order: AcVec::new_in(allocator.clone()),
            group_bytes: AcVec::new_in(allocator.clone()),
            group_counts: AcVec::new_in(allocator.clone()),
            tally_groups: 0,
            rows: 0,
        }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.clusters.is_empty()
    }

    /// Narrowed group numbers and per-group row counts when the last [`Clusters::find`] chose
    /// [`Way::Tally`].
    #[inline(always)]
    pub fn tally(&self) -> Option<(&[u8], &[u32])> {
        (self.tally_groups > 0).then(|| {
            (
                self.group_bytes.get(..self.rows).unwrap_or_default(),
                self.group_counts
                    .get(..self.tally_groups)
                    .unwrap_or_default(),
            )
        })
    }

    /// Finds the fastest way for the rows of `sel` to their groups, and the clusters if that is
    /// by those. `numbers` has the number of the group of each row of the batch, one of `groups`,
    /// and `calls` take the rows.
    pub fn find(
        &mut self,
        calls: Calls,
        sel: Sel,
        numbers: &[u32],
        groups: usize,
    ) -> KernelResult<Way> {
        self.clear();
        self.rows = sel.len();
        if self.rows < 2 || calls.count == 0 {
            return Ok(Way::Alone);
        }
        let last = sel.row(self.rows - 1);
        if last >= numbers.len() || self.rows > BATCH_ROWS {
            return Err(KernelError::invalid(format!("row {last} without a group")));
        }
        // SAFETY: the rows of a selection ascend, and its last one has a number.
        let number = |row: usize| unsafe { *numbers.get_unchecked(row) };
        match sel {
            Sel::All(rows) => {
                let numbers = numbers.get(..rows).unwrap_or_default();
                let repeats = dispatch(self.tier, CountRepeats { numbers });
                let dense = (groups <= SLOTS).then_some(numbers);
                self.find_among(calls, repeats, groups, dense, |index| index, number)
            }
            Sel::Rows(rows) => {
                let calls = Calls { take_ranges: false, tally_count: 0, ..calls };
                let pairs = rows.windows(2);
                let is_repeat = |pair: &&[u32]| match **pair {
                    [row, next] => number(row as usize) == number(next as usize),
                    _ => false,
                };
                let repeats = pairs.filter(is_repeat).count();
                // SAFETY: `find_among` calls it for indexes below the number of rows.
                let row = |index| unsafe { *rows.get_unchecked(index) } as usize;
                self.find_among(calls, repeats, groups, None, row, number)
            }
        }
    }

    /// [`Clusters::find`] when `repeats` rows follow one of the same group: `row` returns each
    /// row by its index, and `number` the number of its group. `dense` has these numbers when all
    /// rows of a batch go to at most [`SLOTS`] groups.
    #[inline(always)]
    fn find_among(
        &mut self,
        calls: Calls,
        repeats: usize,
        groups: usize,
        dense: Option<&[u32]>,
        row: impl Fn(usize) -> usize,
        number: impl Fn(usize) -> u32,
    ) -> KernelResult<Way> {
        let few = dense.filter(|_| groups <= FEW);
        let (rows, count) = (self.rows as f64, calls.count as f64);
        let alone = rows * count * cost::ROW + repeats as f64 * calls.wait;
        let vector_cost = if is_avx512(self.tier) {
            cost::VECTOR_AVX512
        } else {
            cost::VECTOR
        };
        let calls_for =
            |clusters: usize| count * (rows * vector_cost + clusters as f64 * cost::CALL);
        let moving = match few {
            Some(_) => rows * (cost::NUMBER + groups as f64 * cost::LIST),
            None => cost::COUNTERS + rows * cost::MOVE,
        };
        let moved_into = |clusters: usize| calls_for(clusters.min(groups).min(SLOTS)) + moving;
        let runs = self.rows - repeats;
        let in_runs = match calls.take_ranges {
            true => count * (rows * cost::VECTOR + runs as f64 * cost::RUN),
            false => calls_for(runs),
        };
        // of rows in a random order, one of `n` follows one of its group when `n` groups share
        // them evenly
        let moved = moved_into(self.rows / repeats.max(1));
        if let Some(numbers) = dense.filter(|_| groups > FEW && calls.tally_count > 0) {
            let tally_calls = calls.tally_count as f64;
            let other_calls = (calls.count - calls.tally_count) as f64;
            let other_wait = calls.wait * (other_calls / count);
            let tally = cost::TALLY_CLOSE
                + rows * cost::TALLY_SETUP
                + tally_calls * rows * cost::TALLY_ROW
                + other_calls * rows * cost::ROW
                + repeats as f64 * other_wait;
            if tally < alone.min(in_runs).min(moved) {
                self.prepare_tally(numbers, groups)?;
                return Ok(Way::Tally);
            }
        }
        if alone <= in_runs.min(moved) {
            return Ok(Way::Alone);
        }
        // but each run may be of another group
        if in_runs > moved_into(runs) {
            let is_moved = match few {
                Some(numbers) => self.list_rows(calls, numbers, groups)?,
                None => self.move_rows(calls, &row, &number)?,
            };
            if is_moved {
                return Ok(Way::Clusters);
            }
        }
        if alone <= in_runs {
            return Ok(Way::Alone);
        }
        if calls.take_ranges {
            return Ok(Way::Runs);
        }
        self.find_runs(|index| number(row(index)))?;
        Ok(Way::Clusters)
    }

    /// Makes a cluster of each run of rows of one group. `number` returns the number of the
    /// group of a row by its index.
    #[inline(always)]
    fn find_runs(&mut self, number: impl Fn(usize) -> u32) -> KernelResult<()> {
        let mut end = 0;
        while end < self.rows {
            let group = number(end);
            let are_same = |from: usize, to: usize| {
                (from..to).fold(true, |all, index| all & (number(index) == group))
            };
            end += 1;
            while end + RUN_STEP <= self.rows && are_same(end, end + RUN_STEP) {
                end += RUN_STEP;
            }
            while end < self.rows && number(end) == group {
                end += 1;
            }
            self.clusters.push(Cluster { group, end })?;
        }
        Ok(())
    }

    /// Lists the rows of each of `groups` groups, no more than [`FEW`], one group after the other.
    fn list_rows(&mut self, calls: Calls, numbers: &[u32], groups: usize) -> KernelResult<bool> {
        let (mut few, mut counts) = ([[0; BATCH_ROWS / WORD]; FEW], [0; FEW]);
        let find = FindRows {
            numbers,
            groups: few.iter_mut().zip(&mut counts).take(groups),
        };
        dispatch(self.tier, find);
        if counts.iter().sum::<usize>() != self.rows {
            return Err(KernelError::invalid("a row without a group"));
        }
        let is_shared = shared_among(calls, self.rows, &counts);
        // a word may write behind the last row
        let order = room_for(self.rows + WORD, &mut self.order)?;
        let mut others: RowSet = [0; BATCH_ROWS / WORD];
        let mut end = 0;
        for ((group, rows), count) in (0..).zip(&few).zip(counts) {
            if is_shared(count) {
                others
                    .iter_mut()
                    .zip(rows)
                    .for_each(|(all, own)| *all |= own);
            } else if count > 0 {
                let order = order.get_mut(end..).unwrap_or_default();
                end += dispatch(self.tier, ListRows { rows, order });
                self.clusters.push(Cluster { group, end })?;
            }
        }
        if end < self.rows {
            let order = order.get_mut(end..).unwrap_or_default();
            dispatch(self.tier, ListRows { rows: &others, order });
        }
        self.is_moved = true;
        Ok(true)
    }

    /// Moves the rows into the order of their groups. Returns false when few of them belong to
    /// one that can have a cluster.
    #[inline(always)]
    fn move_rows(
        &mut self,
        calls: Calls,
        row: impl Fn(usize) -> usize,
        number: impl Fn(usize) -> u32,
    ) -> KernelResult<bool> {
        let slot = |row: usize| (number(row) as usize).min(LAST);
        let mut counters: Counters = [[0; PARTS]; SLOTS];
        for_each_part(self.rows, |part, index| {
            counters[slot(row(index))][part] += 1
        });
        let counts = counters.map(|parts| parts.iter().map(|&rows| rows as usize).sum::<usize>());
        if counts[LAST] * 4 > self.rows * 3 {
            return Ok(false);
        }
        let is_shared = shared_among(calls, self.rows, &counts[..LAST]);
        // that of a group without rows
        let has_shared = is_shared(0);

        let mut slots = [LAST as u8; SLOTS];
        let mut end = 0;
        for (group, &count) in counts[..LAST].iter().enumerate() {
            if is_shared(count) {
                let shared = counters[group];
                let last = counters[LAST].iter_mut().zip(shared);
                last.for_each(|(last, rows)| *last += rows);
            } else if count > 0 {
                slots[group] = group as u8;
                counters[group] = begin_parts(counters[group], &mut end);
                self.clusters.push(Cluster { group: group as u32, end })?;
            }
        }
        counters[LAST] = begin_parts(counters[LAST], &mut end);
        let order = room_for(self.rows, &mut self.order)?;
        if has_shared {
            let shared_slot = |row| slots[slot(row)] as usize % SLOTS;
            put_in_order(order, counters, row, shared_slot);
        } else {
            put_in_order(order, counters, row, slot);
        }
        self.is_moved = true;
        Ok(true)
    }

    /// Narrows `numbers` to bytes and counts per-group occurrences into `self.group_counts`
    /// using SIMD narrowing and 8-way interleaved counters.
    fn prepare_tally(&mut self, numbers: &[u32], groups: usize) -> KernelResult<()> {
        let out = room_for(numbers.len(), &mut self.group_bytes)?;
        let counts = room_for(groups, &mut self.group_counts)?;
        let is_valid = dispatch(self.tier, PrepareTally { numbers, groups, out, counts });
        if !is_valid {
            return Err(KernelError::invalid("a row without a group"));
        }
        self.tally_groups = groups;
        Ok(())
    }

    /// Forgets the clusters of the last batch.
    pub fn clear(&mut self) {
        self.clusters.clear();
        self.is_moved = false;
        self.tally_groups = 0;
        self.rows = 0;
    }

    /// The number of the group of each cluster of `sel`, that of the last batch, and its rows.
    pub fn iter<'a>(&'a self, sel: Sel<'a>) -> impl Iterator<Item = (usize, Rows<'a>)> {
        let mut from = 0;
        self.clusters.iter().map(move |cluster| {
            let places = from..cluster.end;
            from = cluster.end;
            let rows = match sel {
                _ if self.is_moved => Rows::Listed(self.order.get(places).unwrap_or_default()),
                Sel::All(_) => Rows::Run(places.start, places.end),
                Sel::Rows(rows) => Rows::Listed(rows.get(places).unwrap_or_default()),
            };
            (cluster.group as usize, rows)
        })
    }

    /// The rows of `sel` without a cluster, which go to their groups one by one.
    pub fn others<'a>(&'a self, sel: Sel<'a>) -> Sel<'a> {
        match self.clusters.last() {
            Some(last) if self.is_moved => {
                Sel::Rows(self.order.get(last.end..self.rows).unwrap_or_default())
            }
            Some(_) => Sel::Rows(&[]),
            None => sel,
        }
    }
}

/// Tells by its number of rows whether a group has no cluster: with few rows it costs less without
/// a call, but then each of the `rows` rows looks where it goes, so that pays for several such
/// groups alone. `counts` has the rows of each group.
fn shared_among(calls: Calls, rows: usize, counts: &[usize]) -> impl Fn(usize) -> bool {
    let saved = |rows: usize| (cost::CALL - rows as f64 * cost::ROW).max(0.0);
    let few = counts.iter().filter(|&&rows| rows > 0);
    let few: f64 = few.map(|&rows| saved(rows)).sum();
    let has_shared = few * calls.count as f64 > rows as f64 * cost::LOOK;
    move |rows| has_shared && saved(rows) > 0.0
}

/// Finds and counts the rows of each of a few groups. No row waits for another one, as it does for
/// its counter and for its cursor when the rows move by those.
struct FindRows<'a, G> {
    numbers: &'a [u32],
    groups: G,
}

impl<'a, G> SimdTask for FindRows<'_, G>
where
    G: Iterator<Item = (&'a mut RowSet, &'a mut usize)>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        // no group has the last number, which the bytes behind the rows keep
        let mut numbers = [u8::MAX; BATCH_ROWS];
        for (byte, &number) in numbers.iter_mut().zip(self.numbers) {
            *byte = number as u8;
        }
        let words = self.numbers.len().div_ceil(WORD);
        for (group, (rows, count)) in (0..).zip(self.groups) {
            for (rows, numbers) in rows.iter_mut().zip(numbers.as_chunks().0).take(words) {
                *rows = !simd.ne_mask_u8_64(numbers, group);
                *count += rows.count_ones() as usize;
            }
        }
    }
}

/// Lists the rows of a batch whose bits are set, and returns how many there are.
struct ListRows<'a> {
    rows: &'a RowSet,
    order: &'a mut [u32],
}

impl SimdTask for ListRows<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let mut list = RowList::new(self.order);
        for (at, &rows) in self.rows.iter().enumerate() {
            list.put(simd, rows, WORD * at);
        }
        list.count()
    }
}

/// Narrows group numbers (`u32` -> `u8`) with 16-lane SIMD, validates every number is below
/// `groups`, and counts rows per group using 8-way interleaved counters to break store-forwarding
/// chains.
struct PrepareTally<'a> {
    numbers: &'a [u32],
    groups: usize,
    out: &'a mut [u8],
    counts: &'a mut [u32],
}

impl SimdTask for PrepareTally<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        let Self { numbers, groups, out, counts } = self;
        let (in_chunks, in_tail) = numbers.as_chunks::<16>();
        let (out_chunks, out_tail) = out.as_chunks_mut::<16>();
        let mut max_v = Lanes::<u32, 16>::splat(0);
        for (src, dst) in in_chunks.iter().zip(out_chunks) {
            let v = Lanes::<u32, 16>::from_array(*src);
            max_v = max_v.simd_max(v);
            *dst = v.cast::<u8>().to_array();
        }
        let mut max_group = max_v.reduce_max();
        for (&src, dst) in in_tail.iter().zip(out_tail) {
            max_group = max_group.max(src);
            *dst = src as u8;
        }
        if max_group as usize >= groups {
            return false;
        }
        let mut acc = [[0u32; SLOTS]; PARTS];
        let (chunks, tail) = out.as_chunks::<PARTS>();
        for n in chunks {
            for l in 0..PARTS {
                acc[l][(n[l] as usize) & (SLOTS - 1)] += 1;
            }
        }
        for &n in tail {
            acc[0][(n as usize) & (SLOTS - 1)] += 1;
        }
        for (g, slot) in counts.iter_mut().take(groups).enumerate() {
            let mut sum = 0u32;
            for lane in &acc {
                sum += lane[g];
            }
            *slot = sum;
        }
        true
    }
}

#[inline(always)]
fn is_avx512(tier: Tier) -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        tier.isa() == crate::kernel::simd::Isa::Avx512
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        let _ = tier;
        false
    }
}

/// Counts the numbers that are equal to the one before.
struct CountRepeats<'a> {
    numbers: &'a [u32],
}

impl SimdTask for CountRepeats<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let nexts = self.numbers.get(1..).unwrap_or_default();
        let mut repeats = 0u32;
        for (number, next) in self.numbers.iter().zip(nexts) {
            repeats += (number == next) as u32;
        }
        repeats as usize
    }
}

/// Writes each row to `order`, at the cursor of its slot and part.
#[inline(always)]
fn put_in_order(
    order: &mut [u32],
    mut cursors: Counters,
    row: impl Fn(usize) -> usize,
    slot: impl Fn(usize) -> usize,
) {
    let (rows, order) = (order.len(), order.as_mut_ptr());
    for_each_part(rows, |part, index| {
        let row = row(index);
        let cursor = &mut cursors[slot(row)][part];
        // SAFETY: the cursors of the slots and parts take turns in `0..rows`, as they begin at
        // the sums of the counts of those before them.
        unsafe { *order.add(*cursor as usize) = row as u32 };
        *cursor += 1;
    });
}

/// Calls `f` with the part and the index of each of `rows` rows, of all parts in turn. The
/// last part has the rows that are left.
#[inline(always)]
fn for_each_part(rows: usize, mut f: impl FnMut(usize, usize)) {
    let len = rows / PARTS;
    for index in 0..len {
        for part in 0..PARTS {
            f(part, part * len + index);
        }
    }
    for index in len * PARTS..rows {
        f(PARTS - 1, index);
    }
}

/// Where the rows of each part begin when `counts` of them follow each other from `end` on.
fn begin_parts(counts: [u16; PARTS], end: &mut usize) -> [u16; PARTS] {
    counts.map(|count| {
        let begin = *end;
        *end += count as usize;
        begin as u16
    })
}
