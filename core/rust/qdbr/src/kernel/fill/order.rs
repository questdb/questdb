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
//! The rows of data on their way from the drivers of a FILL into the order of the output.
//!
//! The input of a FILL nearly always comes by bucket, as a SAMPLE BY puts it out. When its keys
//! are one block, the rows of a range are then what the drivers have between two buckets, run
//! after run in the order of their tokens. All others take an index of each chunk by range, and
//! a sort of each range by the bucket, the block and the place of the row in the input.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::SqlType;
use crate::kernel::fill::columns::{Column, Data, RowRef, TAIL_FLAG};
use crate::kernel::fill::keys::KeyNumbers;
use crate::kernel::fill::rows::Chunk;
use crate::kernel::fill::shape::{range_of, Cut, Grid, Shape};
use crate::kernel::fill::spec::FillSpec;
use crate::kernel::lists::{pop, renew_swapped, Excess, Renew};
use crate::kernel::row_store::SharedTexts;
use crate::kernel::simd::Tier;
use crate::kernel::sort::entry::Fixed;
use crate::kernel::sort::run::{sort_run, KeyOrder, Scratch};
use alloc_checked::claim::Claim;
use std::hint::select_unpredictable;
use std::ops::Range;
use std::sync::Arc;

/// The bits of the number that a row has among those of all drivers. No input has as many rows,
/// and no output so many blocks that they need the others.
const PLACE_BITS: u32 = 40;

/// A chunk of a driver.
pub(super) struct Piece {
    pub chunk: Arc<Chunk, QdbAllocator>,
    /// The driver whose numbers the keys have.
    pub driver: usize,
    /// The number that the first row of each run has among the rows of all drivers, in the order
    /// of their tokens.
    pub places: AcVec<u64>,
}

/// A run of a piece.
#[derive(Copy, Clone)]
pub(super) struct RunAt {
    token: u64,
    piece: u32,
    run: u32,
}

impl Claim for RunAt {}

/// Neighbouring rows of a chunk.
pub(super) struct Slice {
    chunk: Arc<Chunk, QdbAllocator>,
    driver: usize,
    rows: Range<usize>,
}

/// The rows of a chunk by the range that they go to.
pub(super) struct Index {
    rows: AcVec<u32>,
    /// By range the end of its part of `rows`.
    ends: AcVec<u32>,
}

/// The rows of data of some keys in one step that no row of the same key and step follows.
#[derive(Copy, Clone, Debug)]
pub(super) struct Group {
    pub step: u64,
    pub block: u32,
    /// Where the group ends in [`Data::lasts`]. It starts where the one before ends.
    pub end: u32,
}

impl Claim for Group {}

/// The rows of data of a key in a range, for the lines that lead to those in other ranges.
#[derive(Copy, Clone, Debug)]
pub(super) struct Edge {
    pub key: u32,
    pub first: u32,
    pub last: u32,
    /// The row before the last one, or the last one itself.
    pub before: u32,
}

impl Claim for Edge {}

/// What an execution knows before its rows are in order.
#[derive(Copy, Clone)]
pub(super) struct Plan<'a> {
    pub spec: &'a FillSpec,
    pub grid: &'a Grid,
    pub shape: &'a Shape,
    pub numbers: &'a KeyNumbers,
    /// Whether some cell of the rows failed.
    pub has_failed: bool,
    /// Whether there are several ranges, whose texts are free before those of the drivers.
    pub copies_texts: bool,
}

/// What a thread needs to order rows.
pub(super) struct Orderer {
    entries: AcVec<Fixed<2>>,
    scratch: Scratch<Fixed<2>>,
    rows: AcVec<RowRef>,
    /// By key what [`Marks::get_or_set`] noted.
    marks: Marks,
    /// By row the next one of its key.
    nexts: AcVec<u32>,
    pairs: AcVec<(u32, u32)>,
}

/// A number for some of the keys, which takes no time to forget.
struct Marks {
    values: AcVec<u32>,
    /// What a number that is set now is above of.
    base: u32,
}

impl Renew for Marks {
    fn renew(&mut self, excess: &mut Excess) {
        self.values.renew(excess);
        self.base = 0;
    }
}

impl Marks {
    /// Forgets all numbers, before those of at most `count` keys, each below `below`.
    fn clear(&mut self, count: usize, below: usize) -> KernelResult<()> {
        let is_full = self.base as usize + 2 * below >= u32::MAX as usize;
        if self.values.len() < count || is_full {
            self.values.clear();
            self.values.resize(count, 0)?;
            self.base = 0;
        }
        Ok(())
    }

    /// Ends the numbers below `below`.
    fn end(&mut self, below: usize) {
        self.base += below as u32;
    }

    /// The number of `key`, or after setting it to `value` `None`.
    #[inline(always)]
    fn get_or_set(&mut self, key: u32, value: u32) -> Option<u32> {
        let own = self.values.get_mut(key as usize)?;
        if *own > self.base {
            return Some(*own - self.base - 1);
        }
        *own = self.base + 1 + value;
        None
    }
}

/// Calls `take` with the bucket and the key of one of `every` rows of `pieces`.
pub(super) fn sample(
    pieces: &[Piece],
    numbers: &KeyNumbers,
    every: usize,
    take: &mut dyn FnMut(i64, u32) -> KernelResult<()>,
) -> KernelResult<()> {
    let mut row = 0;
    for Piece { chunk, driver, .. } in pieces {
        let (own, buckets) = (numbers.of(*driver), chunk.buckets()?);
        while let (Some(&bucket), Some(&key)) = (buckets.get(row), chunk.keys.get(row)) {
            take(bucket, own.of(key))?;
            row += every;
        }
        row -= chunk.rows();
    }
    Ok(())
}

/// Finds the place of each run of `pieces` among all of them, and returns them in that order.
pub(super) fn place_runs(
    pieces: &mut [Piece],
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<RunAt>> {
    let count = pieces.iter().map(|piece| piece.chunk.runs.len()).sum();
    let mut runs = AcVec::with_capacity_in(count, allocator.clone())?;
    for (at, piece) in (0..).zip(pieces.iter_mut()) {
        let own = (0..).zip(piece.chunk.runs.iter());
        runs.extend(own.map(|(run, own)| RunAt { token: own.token, piece: at, run }))?;
        piece.places.resize(piece.chunk.runs.len(), 0)?;
    }
    runs.sort_unstable_by_key(|run| run.token);
    let mut place = 0;
    for run in runs.iter() {
        let Some(Piece { chunk, places, .. }) = pieces.get_mut(run.piece as usize) else {
            continue;
        };
        if let (Some(own), Some(run)) = (
            places.get_mut(run.run as usize),
            chunk.runs.get(run.run as usize),
        ) {
            *own = place;
            place += (run.end - run.start) as u64;
        }
    }
    Ok(runs)
}

/// The rows of each run, in the order of `runs`.
fn slices<'a>(pieces: &'a [Piece], runs: &'a [RunAt]) -> impl Iterator<Item = Slice> + 'a {
    runs.iter().filter_map(|run| {
        let Piece { chunk, driver, .. } = pieces.get(run.piece as usize)?;
        let run = chunk.runs.get(run.run as usize)?;
        let rows = run.start as usize..run.end as usize;
        Some(Slice { chunk: Arc::clone(chunk), driver: *driver, rows })
    })
}

/// Whether no row comes before one of an earlier bucket, when that is so for those of each run.
pub(super) fn is_by_bucket(pieces: &[Piece], runs: &[RunAt]) -> KernelResult<bool> {
    let mut last = i64::MIN;
    for own in slices(pieces, runs) {
        let buckets = own.buckets()?;
        if let (Some(&first), Some(&end)) = (buckets.first(), buckets.last()) {
            if first < last {
                return Ok(false);
            }
            last = end;
        }
    }
    Ok(true)
}

/// The rows of each of the ranges that start at `cuts`, each with whole buckets, for rows that come
/// [by bucket](is_by_bucket).
pub(super) fn cut_runs(
    pieces: &[Piece],
    runs: &[RunAt],
    cuts: &[Cut],
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<AcVec<Slice>>> {
    let mut ranges = AcVec::with_capacity_in(cuts.len(), allocator.clone())?;
    let mut own: AcVec<Slice> = AcVec::new_in(allocator.clone());
    let mut ends = cuts.iter().skip(1).map(|cut| cut.bucket);
    let mut end = ends.next();
    for mut slice in slices(pieces, runs) {
        loop {
            let buckets = slice.buckets()?;
            let count = match end {
                Some(end) if buckets.last().is_some_and(|&last| last >= end) => {
                    buckets.partition_point(|&bucket| bucket < end)
                }
                _ => buckets.len(),
            };
            let rest = slice.rows.start + count..slice.rows.end;
            if count > 0 {
                let rows = slice.rows.start..rest.start;
                match own.last_mut().filter(|last| last.is_before(&slice)) {
                    Some(last) => last.rows.end = rows.end,
                    None => own.push(Slice {
                        chunk: Arc::clone(&slice.chunk),
                        driver: slice.driver,
                        rows,
                    })?,
                }
            }
            if rest.is_empty() {
                break;
            }
            slice.rows = rest;
            ranges.push(std::mem::replace(
                &mut own,
                AcVec::new_in(allocator.clone()),
            ))?;
            end = ends.next();
        }
    }
    ranges.push(own)?;
    // those behind the last row
    while ranges.len() < cuts.len() {
        ranges.push(AcVec::new_in(allocator.clone()))?;
    }
    Ok(ranges)
}

/// Finds the rows of `piece` that go to each of the ranges that start at `cuts`.
pub(super) fn split(plan: Plan, cuts: &[Cut], piece: &Piece) -> KernelResult<Index> {
    let Piece { chunk, driver, places } = piece;
    let (own, allocator) = (plan.numbers.of(*driver), places.allocator());
    let mut ends: AcVec<u32> = AcVec::new_in(allocator.clone());
    ends.resize(cuts.len(), 0)?;
    let mut ranges: AcVec<u16> = AcVec::with_capacity_in(chunk.rows(), allocator.clone())?;
    let rows = chunk.buckets()?.iter().zip(chunk.keys.iter());
    ranges.extend(rows.map(|(&bucket, &key)| {
        let range = range_of(cuts, bucket, plan.shape.block_of(own.of(key)));
        if let Some(count) = ends.get_mut(range) {
            *count += 1;
        }
        range as u16
    }))?;
    let mut start = 0;
    for end in ends.iter_mut() {
        start += std::mem::replace(end, start);
    }
    let mut rows: AcVec<u32> = AcVec::new_in(allocator.clone());
    rows.resize(chunk.rows(), 0)?;
    for (row, &range) in (0..).zip(ranges.iter()) {
        // it starts as the start of the range
        if let Some(end) = ends.get_mut(range as usize) {
            if let Some(own) = rows.get_mut(*end as usize) {
                *own = row;
            }
            *end += 1;
        }
    }
    Ok(Index { rows, ends })
}

impl Slice {
    fn buckets(&self) -> KernelResult<&[i64]> {
        Ok(self
            .chunk
            .buckets()?
            .get(self.rows.clone())
            .unwrap_or_default())
    }

    /// Whether the rows of `other` follow these in the same chunk.
    fn is_before(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.chunk, &other.chunk) && self.rows.end == other.rows.start
    }
}

impl Index {
    fn rows(&self, range: usize) -> &[u32] {
        let start = range
            .checked_sub(1)
            .and_then(|before| self.ends.get(before));
        let end = self.ends.get(range).copied().unwrap_or(0) as usize;
        self.rows
            .get(start.copied().unwrap_or(0) as usize..end)
            .unwrap_or_default()
    }
}

impl Renew for Orderer {
    fn renew(&mut self, excess: &mut Excess) {
        let allocator = self.entries.allocator().clone();
        self.entries.renew(excess);
        self.scratch.renew(excess);
        renew_swapped(&mut self.rows, &allocator, excess);
        self.marks.renew(excess);
        self.nexts.renew(excess);
        self.pairs.renew(excess);
    }
}

impl Orderer {
    pub fn new(tier: Tier, allocator: &QdbAllocator) -> Self {
        Self {
            entries: AcVec::new_in(allocator.clone()),
            scratch: Scratch::new(allocator.clone(), tier),
            rows: AcVec::new_in(allocator.clone()),
            marks: Marks { values: AcVec::new_in(allocator.clone()), base: 0 },
            nexts: AcVec::new_in(allocator.clone()),
            pairs: AcVec::new_in(allocator.clone()),
        }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.entries.allocator()
    }

    /// The rows of `slices`, which are in the order of the output, and where those of each key
    /// begin and end when there are lines. When `slices` holds the only chunk and no one else
    /// shares it, returns it for reuse by the next execution.
    ///
    /// # Safety
    /// The texts of the rows are readable.
    pub unsafe fn join(
        &mut self,
        plan: Plan,
        mut slices: AcVec<Slice>,
    ) -> KernelResult<(Data, AcVec<Edge>, Option<Chunk>)> {
        let (spec, allocator) = (plan.spec, slices.allocator());
        let count = slices.iter().map(|slice| slice.rows.len()).sum();
        let base_cap = spec.bucket_at() + 1 + plan.has_failed as usize;
        let mut columns = AcVec::with_capacity_in(base_cap, allocator.clone())?;
        for (at, &ty) in spec.columns.iter().enumerate().take(spec.bucket_at() + 1) {
            let mut column = Column::with_room(ty, count, allocator)?;
            for Slice { chunk, rows, .. } in slices.iter() {
                if let Some(own) = chunk.columns.get(at) {
                    column.append(own.bytes(rows.clone()))?;
                }
            }
            columns.push(column)?;
        }
        let mut keys = AcVec::with_capacity_in(count, allocator.clone())?;
        for Slice { chunk, driver, rows } in slices.iter() {
            let own = chunk.keys.get(rows.clone()).unwrap_or_default();
            plan.numbers.of(*driver).append(own, &mut keys)?;
        }
        let tokens = slices
            .iter()
            .flat_map(|slice| slice.rows.clone().map(|row| slice.chunk.token(row)));
        // SAFETY: forwarded to the caller.
        let (data, edges) = unsafe { self.end(plan, columns, keys, tokens) }?;
        let spare = (slices.len() == 1)
            .then(|| pop(&mut slices).and_then(|slice| Arc::try_unwrap(slice.chunk).ok()))
            .flatten();
        Ok((data, edges, spare))
    }

    /// Brings the rows of `pieces` that go to `range` into the order of the output, and tells
    /// where those of each key begin and end when there are lines. `indexes` has that of each
    /// piece, or nothing for the only range.
    ///
    /// # Safety
    /// As for [`Orderer::join`].
    pub unsafe fn sort(
        &mut self,
        plan: Plan,
        pieces: &[Piece],
        indexes: &[Index],
        range: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<(Data, AcVec<Edge>)> {
        let Self { entries, scratch, rows, .. } = self;
        entries.clear();
        for (at, piece) in pieces.iter().enumerate() {
            match indexes.get(at) {
                Some(index) => {
                    add_entries(plan, piece, at, index.rows(range).iter().copied(), entries)
                }
                None => add_entries(plan, piece, at, 0..piece.chunk.rows() as u32, entries),
            }?;
        }
        // no two rows are equal
        sort_run(entries, scratch, true, KeyOrder::Unknown);
        rows.clear();
        rows.extend(entries.iter().map(|entry| entry.row))?;
        let spec = plan.spec;
        let base_cap = spec.bucket_at() + 1 + plan.has_failed as usize;
        let mut columns = AcVec::with_capacity_in(base_cap, allocator.clone())?;
        let mut starts = AcVec::with_capacity_in(pieces.len(), allocator.clone())?;
        for (at, &ty) in spec.columns.iter().enumerate().take(spec.bucket_at() + 1) {
            starts.clear();
            for piece in pieces {
                let own = piece.chunk.columns.get(at).filter(|own| own.ty == ty);
                let own = own.ok_or_else(|| KernelError::invalid("a chunk without a column"))?;
                starts.push(own.start())?;
            }
            // SAFETY: the rows are those of the pieces.
            columns.push(unsafe { Column::gather(ty, &starts, rows, allocator) }?)?;
        }
        let place = |&row: &RowRef| (pieces.get((row >> 32) as usize), row as u32 as usize);
        let mut keys = AcVec::with_capacity_in(rows.len(), allocator.clone())?;
        keys.extend(rows.iter().map(place).map(|(piece, row)| {
            let key = piece.and_then(|piece| Some((piece, *piece.chunk.keys.get(row)?)));
            key.map_or(0, |(piece, key)| plan.numbers.of(piece.driver).of(key))
        }))?;
        let rows = std::mem::replace(rows, AcVec::new_in(rows.allocator().clone()));
        let tokens = rows.iter().map(place);
        let tokens = tokens.map(|(piece, row)| piece.map_or(0, |piece| piece.chunk.token(row)));
        // SAFETY: forwarded to the caller.
        let ordered = unsafe { self.end(plan, columns, keys, tokens) }?;
        self.rows = rows;
        Ok(ordered)
    }

    /// Adds to rows in order what the drivers did not keep: the other end of the line of each row,
    /// which is its own bucket with NULL without a later row of its key, and with failed cells the
    /// tokens, which `tokens` has by row.
    ///
    /// # Safety
    /// As for [`Orderer::join`].
    unsafe fn end(
        &mut self,
        plan: Plan,
        columns: AcVec<Column>,
        keys: AcVec<u32>,
        tokens: impl Iterator<Item = u64>,
    ) -> KernelResult<(Data, AcVec<Edge>)> {
        let Plan { spec, has_failed, .. } = plan;
        let allocator = columns.allocator().clone();
        let mut data = Data {
            columns,
            nexts: AcVec::new_in(allocator.clone()),
            tail: AcVec::new_in(allocator.clone()),
            keys,
            texts: SharedTexts::new(&allocator)?,
            groups: AcVec::new_in(allocator.clone()),
            lasts: AcVec::new_in(allocator.clone()),
        };
        if plan.copies_texts {
            for column in data.columns.iter().filter(|column| column.ty.is_variable()) {
                // SAFETY: forwarded to the caller.
                unsafe { column.move_to(data.texts.arena_mut(), 0..data.keys.len() as u32) }?;
            }
        }
        if has_failed {
            let mut own = Column::with_room(SqlType::LONG, data.keys.len(), &allocator)?;
            tokens
                .into_iter()
                .try_for_each(|token| own.append(&token.to_ne_bytes()))?;
            data.columns.push(own)?;
        }
        let mut edges = AcVec::new_in(allocator.clone());
        if spec.has_lines() {
            if data.keys.len() >= TAIL_FLAG as usize {
                return Err(KernelError::invalid("too many rows in a FILL range"));
            }
            edges = self.connect(plan, &data.keys)?;
            edges.sort_unstable_by_key(|edge| edge.key);
            if edges.len() >= TAIL_FLAG as usize {
                return Err(KernelError::invalid("too many rows in a FILL range"));
            }
            for (tail_row, edge) in edges.iter().enumerate() {
                if let Some(slot) = self.nexts.get_mut(edge.last as usize) {
                    *slot = TAIL_FLAG | tail_row as u32;
                }
            }
            data.nexts.reserve(self.nexts.len())?;
            data.nexts.extend_from_slice(&self.nexts)?;
            let tail_count = spec.tail_count(has_failed);
            data.tail.reserve(tail_count)?;
            let end_buckets = data
                .base(spec.bucket_at())?
                .pick_iter(edges.iter().map(|edge| edge.last), &allocator)?;
            data.tail.push(end_buckets)?;
            for idx in 1..tail_count {
                let ty = spec.tail_type(idx)?;
                data.tail
                    .push(Column::nulls(ty, edges.len(), &allocator)?)?;
            }
        }
        if !spec.carried(false).is_empty() {
            self.group(plan, &mut data)?;
        }
        Ok((data, edges))
    }

    /// Finds the next row of the key of each row, the row itself without one, and where the rows of
    /// each key begin and end.
    fn connect(&mut self, plan: Plan, keys: &AcVec<u32>) -> KernelResult<AcVec<Edge>> {
        let Self { marks, nexts, .. } = self;
        let mut edges: AcVec<Edge> = AcVec::new_in(keys.allocator().clone());
        marks.clear(plan.shape.keys as usize, keys.len())?;
        nexts.clear();
        nexts.resize(keys.len(), 0)?;
        for (row, (next, &key)) in nexts.iter_mut().zip(keys.iter()).enumerate().rev() {
            let row = row as u32;
            let known = marks.get_or_set(key, edges.len() as u32);
            match known.and_then(|at| edges.get_mut(at as usize)) {
                None => {
                    *next = row;
                    edges.push(Edge { key, first: row, last: row, before: row })?;
                }
                Some(edge) => {
                    *next = edge.first;
                    let is_before = edge.before == edge.last;
                    edge.before = select_unpredictable(is_before, row, edge.before);
                    edge.first = row;
                }
            }
        }
        marks.end(keys.len());
        Ok(edges)
    }

    /// Finds the last row of each key in each step.
    fn group(&mut self, plan: Plan, data: &mut Data) -> KernelResult<()> {
        let Plan { grid, shape, .. } = plan;
        let Data { columns, keys, groups, lasts, .. } = data;
        let buckets = columns.get(plan.spec.bucket_at());
        let buckets: &[i64] = buckets.map_or(Ok(&[][..]), Column::values)?;
        let is_deep = shape.is_deep() || shape.batch_lines > 1;
        let mut first = 0;
        while let Some(&bucket) = buckets.get(first) {
            let step = shape.step_of(grid, bucket);
            let rest = buckets.get(first..).unwrap_or_default();
            let count = match shape.start_of(grid, step + 1) {
                Some(end) => rest.partition_point(|&bucket| bucket < end).max(1),
                None => rest.len().max(1),
            };
            let own = keys.get(first..first + count).unwrap_or_default();
            if !is_deep {
                // a step is a line, in which a key has one row
                let mut at = 0;
                while let Some(&key) = own.get(at) {
                    let block = shape.block_of(key);
                    let same = own.get(at..).unwrap_or_default();
                    at += same
                        .partition_point(|&key| shape.block_of(key) == block)
                        .max(1);
                    let end = (first + at) as u32;
                    groups.push(Group { step, block, end })?;
                }
                lasts.extend(first as u32..(first + count) as u32)?;
            } else {
                self.group_step(shape, step, first as u32, own, groups, lasts)?;
            }
            first += count;
        }
        Ok(())
    }

    /// As [`Orderer::group`], for the rows from `first` on, which have the keys `keys`.
    fn group_step(
        &mut self,
        shape: &Shape,
        step: u64,
        first: u32,
        keys: &[u32],
        groups: &mut AcVec<Group>,
        lasts: &mut AcVec<u32>,
    ) -> KernelResult<()> {
        let Self { marks, pairs, .. } = self;
        marks.clear(shape.keys as usize, 1)?;
        pairs.clear();
        for (at, &key) in keys.iter().enumerate().rev() {
            if marks.get_or_set(key, 0).is_none() {
                pairs.push((shape.block_of(key), first + at as u32))?;
            }
        }
        marks.end(1);
        pairs.sort_unstable();
        for &(block, row) in pairs.iter() {
            lasts.push(row)?;
            let end = lasts.len() as u32;
            match groups.last_mut() {
                Some(group) if (group.step, group.block) == (step, block) => group.end = end,
                _ => groups.push(Group { step, block, end })?,
            }
        }
        Ok(())
    }
}

/// The columns of a row and those that have the same values of the row at the other end of its
/// line, by their places in [`FillSpec::columns`]: none without lines.
pub(super) fn line_columns(
    spec: &FillSpec,
    has_failed: bool,
) -> impl Iterator<Item = (usize, usize)> + Clone + '_ {
    let values = spec.lines.iter().map(|&field| field as usize);
    let own = [spec.bucket_at()].into_iter().chain(values);
    let token = has_failed.then(|| (spec.token_at(), spec.token_at() + 1));
    own.zip(spec.end_at()..)
        .chain(token)
        .filter(|_| spec.has_lines())
}

/// Adds what the rows `rows` of `piece`, ascending, sort by: the bucket, the block and the place in
/// the input. The piece has the number `at`.
fn add_entries(
    plan: Plan,
    piece: &Piece,
    at: usize,
    rows: impl ExactSizeIterator<Item = u32>,
    entries: &mut AcVec<Fixed<2>>,
) -> KernelResult<()> {
    let Piece { chunk, driver, places } = piece;
    let (own, buckets) = (plan.numbers.of(*driver), chunk.buckets()?);
    let mut runs = chunk.runs.iter().zip(places.iter());
    let (mut end, mut place) = (0, 0);
    entries.extend(rows.map(|row| {
        while row >= end {
            let Some((run, &first)) = runs.next() else {
                break;
            };
            end = run.end;
            // what a row number adds to make its place
            place = first.wrapping_sub(run.start as u64);
        }
        let (bucket, key) = (buckets.get(row as usize), chunk.keys.get(row as usize));
        let block = plan.shape.block_of(own.of(key.copied().unwrap_or(0)));
        let bucket = bucket.copied().unwrap_or(i64::MAX) as u64 ^ 1 << 63;
        let words = [
            bucket,
            (block as u64) << PLACE_BITS | place.wrapping_add(row as u64),
        ];
        Fixed { words, row: (at as u64) << 32 | row as u64 }
    }))?;
    Ok(())
}
