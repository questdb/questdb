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

//! HORIZON JOIN: each left row once per offset, at its time plus the offset, with the
//! latest row of each right side that is not after this time. A right side is a collected
//! sub-query or a table.
//!
//! The output has the columns of the left side, the offset, the time, and the columns of
//! each right side, in the order of the left rows and then of the offsets. The rows of a
//! left row look into the same rows of a key, a few places apart, so the search for one
//! starts where the one for the last offset ended.
//!
//! In a table the offsets of many left rows read the same rows, so one search
//! ([`TableSearch`]) looks for all times of a group of left rows, many batches of output, in
//! the order of these times.
//!
//! Nanoseconds per row of the output, by the rows of a group, with 1,000 keys on one thread
//! of an M4 Pro at a load of 30. A larger group holds the first rows back and takes more
//! memory, and offsets that span much more time than its left rows are a case for a
//! collected side, with 14 ns:
//!
//! | offsets | 2,048 | 16,384 | **65,536** | 262,144 |
//! |---|---|---|---|---|
//! | 100 | 38 | 30 | 27 | 27 |
//! | 5 | 74 | 49 | 47 | 42 |
//! | 600 over a long time | 1,047 | 153 | 63 | 42 |

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{renew_all, renew_swapped, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::time::clocks::{Clocks, NULL_TIME};
use crate::kernel::time::lookup::{first_error, Latest, Lookup, RowTimes};
use crate::kernel::time::right::{Right, RightSpec};
use crate::kernel::time::table::frames::Table;
use crate::kernel::time::table::keys::SearchKeys;
use crate::kernel::time::table::search::{TableSearch, TableSpec};
use crate::kernel::BATCH_ROWS;
use std::simd::cmp::SimdPartialEq;
use std::simd::{i64x4, i64x8, Select};
use std::sync::Arc;

/// The rows of the output that one search in a table looks for.
const GROUP: usize = if cfg!(test) {
    2 * BATCH_ROWS + 100
} else {
    32 * BATCH_ROWS
};

/// Rows of the output: some left rows of a batch, each at the same offsets.
#[derive(Copy, Clone, Debug, Default)]
pub(crate) struct Grid {
    pub(crate) row: usize,
    pub(crate) rows: usize,
    pub(crate) offset: usize,
    pub(crate) offsets: usize,
}

impl Grid {
    /// The number of rows of the output.
    fn len(&self) -> usize {
        self.rows * self.offsets
    }

    /// At most `most` rows of the output behind the first `done` ones, and at least one if
    /// there is any: all offsets of some left rows, or some offsets of one.
    fn part(&self, done: usize, most: usize) -> Self {
        if done >= self.len() {
            return Self::default();
        }
        let (row, offset) = (done / self.offsets, done % self.offsets);
        let offsets = (self.offsets - offset).min(most);
        let is_whole = offsets == self.offsets;
        let rows = if is_whole {
            (most / offsets).min(self.rows - row)
        } else {
            1
        };
        Self {
            row: self.row + row,
            rows,
            offset: self.offset + offset,
            offsets,
        }
    }
}

/// A right side of the join, as its plan knows it.
#[derive(Clone)]
pub enum HorizonSide {
    /// A sub-query, and a BOOLEAN column of the left side without which a row has no match.
    Collected(Arc<RightSpec, QdbAllocator>, Option<u32>),
    Table(Arc<TableSpec, QdbAllocator>),
}

impl HorizonSide {
    fn time_type(&self) -> SqlType {
        match self {
            Self::Collected(right, _) => right.time_type(),
            Self::Table(table) => table.time_type(),
        }
    }

    fn shares_keys_with(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Table(own), Self::Table(other)) => own.keys().is_shared_with(other.keys()),
            _ => false,
        }
    }
}

/// A right side of an execution.
#[derive(Copy, Clone)]
pub enum HorizonRight<'a> {
    Collected(&'a Right),
    Table(&'a Table),
}

/// A HORIZON JOIN as its plan knows it, which every execution shares.
pub struct HorizonSpec {
    /// The column of the times of the left side, and its type.
    time: (u32, SqlType),
    /// The offsets in the unit of the left side, ascending.
    offsets: AcVec<i64>,
    sides: AcVec<(HorizonSide, Clocks)>,
    /// For each side that is a table the first one whose [keys](SearchKeys) it shares, which may be
    /// the side itself.
    key_sides: AcVec<usize>,
}

impl HorizonSpec {
    pub fn new(
        time: (u32, SqlType),
        offsets: &[i64],
        sides: &[HorizonSide],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if offsets.is_empty() || !offsets.is_sorted() {
            return Err(KernelError::invalid("offsets that do not ascend"));
        }
        let mut spec = Self {
            time,
            offsets: AcVec::new_in(allocator.clone()),
            sides: AcVec::new_in(allocator.clone()),
            key_sides: AcVec::new_in(allocator.clone()),
        };
        spec.offsets.extend_from_slice(offsets)?;
        for (at, side) in sides.iter().enumerate() {
            let clocks = Clocks::new(time.1, side.time_type())?;
            spec.sides.push((side.clone(), clocks))?;
            let first = sides.iter().position(|first| first.shares_keys_with(side));
            spec.key_sides.push(first.unwrap_or(at))?;
        }
        Ok(spec)
    }

    /// The offsets of `rows`.
    fn offsets_of(&self, rows: Grid) -> &[i64] {
        let own = self.offsets.get(rows.offset..rows.offset + rows.offsets);
        own.unwrap_or_default()
    }

    /// All configured offsets in ascending order.
    pub(crate) fn offsets(&self) -> &[i64] {
        &self.offsets
    }
}

/// Writes `time + offset` for each of `times` and all of `offsets` in `i64x8` SIMD when both
/// sides share the same timestamp unit.
pub(crate) fn add_offsets_same(tier: Tier, times: &[i64], offsets: &[i64], values: &mut [i64]) {
    dispatch(tier, AddOffsetsSame { times, offsets, values });
}

struct AddOffsetsSame<'a> {
    times: &'a [i64],
    offsets: &'a [i64],
    values: &'a mut [i64],
}

impl SimdTask for AddOffsetsSame<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { times, offsets, values } = self;
        if offsets.is_empty() {
            return;
        }
        if offsets.len() == 1 {
            let off = offsets[0];
            let len = times.len().min(values.len());
            let null_v = i64x8::splat(NULL_TIME);
            let off_v = i64x8::splat(off);
            let (t_chunks, t_tail) = times[..len].as_chunks::<8>();
            let (v_chunks, v_tail) = values[..len].as_chunks_mut::<8>();
            for (tc, vc) in t_chunks.iter().zip(v_chunks) {
                let t = i64x8::from_array(*tc);
                let is_null = t.simd_eq(null_v);
                *vc = is_null.select(null_v, t + off_v).to_array();
            }
            for (&t, v) in t_tail.iter().zip(v_tail) {
                *v = if t == NULL_TIME {
                    NULL_TIME
                } else {
                    t.wrapping_add(off)
                };
            }
            return;
        }
        for (row_vals, &time) in values.chunks_mut(offsets.len()).zip(times) {
            if time == NULL_TIME {
                row_vals.fill(NULL_TIME);
                continue;
            }
            let row_offs = &offsets[..row_vals.len()];
            let tv8 = i64x8::splat(time);
            let (v8, v_rem8) = row_vals.as_chunks_mut::<8>();
            let (o8, o_rem8) = row_offs.as_chunks::<8>();
            for (dst, src) in v8.iter_mut().zip(o8) {
                *dst = (tv8 + i64x8::from_array(*src)).to_array();
            }
            let tv4 = i64x4::splat(time);
            let (v4, v_tail) = v_rem8.as_chunks_mut::<4>();
            let (o4, o_tail) = o_rem8.as_chunks::<4>();
            for (dst, src) in v4.iter_mut().zip(o4) {
                *dst = (tv4 + i64x4::from_array(*src)).to_array();
            }
            for (dst, &offset) in v_tail.iter_mut().zip(o_tail) {
                *dst = time.wrapping_add(offset);
            }
        }
    }
}

/// Writes `value_of` the sum of each of `times` with all of `offsets` to `values`, one after
/// the other, as many as there are. NULL timestamps stay NULL; no non-NULL sum overflows or
/// produces NULL, see [`HorizonDriver::begin_group`].
fn add_offsets(
    tier: Tier,
    times: &[i64],
    offsets: &[i64],
    values: &mut [i64],
    value_of: impl Fn(i64) -> i64,
) {
    let add = #[inline(always)]
    || {
        for (values, &time) in values.chunks_mut(offsets.len()).zip(times) {
            if time == NULL_TIME {
                values.fill(NULL_TIME);
                continue;
            }
            for (value, &offset) in values.iter_mut().zip(offsets) {
                *value = value_of(time.wrapping_add(offset));
            }
        }
    };
    dispatch(tier, Loop(add))
}

/// What a driver has for one right side.
#[allow(clippy::large_enum_variant)] // a driver has one for each side, which stays in place
enum Search {
    Collected(Lookup, Latest),
    Table(TableSearch),
}

#[cold]
fn other_side() -> KernelError {
    KernelError::invalid("right sides that are not those of the plan")
}

/// The state of one driver of the join. Any number of them read the same right sides.
pub struct HorizonDriver {
    spec: Arc<HorizonSpec, QdbAllocator>,
    times: RowTimes,
    sides: AcVec<Search>,
    /// The keys of each side that is a table and [has](HorizonSpec::key_sides) its own.
    keys: AcVec<Option<SearchKeys>>,
    /// The columns of the left batch.
    columns: AcVec<ColumnDesc>,
    /// The output of the left batch before the row that fails, how much of it is done, and
    /// the error of that row, whose data lies in the left batch or in a search.
    all: Grid,
    all_done: usize,
    failure: Option<CellError>,
    /// The rows that the searches in tables look for, how many of them are done, and the
    /// first one that needs a value that failed.
    group: Grid,
    group_done: usize,
    failed_row: usize,
    /// The grid slice written by the most recent `Progress::HasOutput` chunk.
    last_grid: Grid,
    /// The right side that comes next, and whether its search began.
    side: usize,
    is_searching: bool,
    /// The left row of each row of the output.
    left_rows: AcVec<u32>,
    /// The bounds of the rows that look into a collected side, in its unit, and their matches.
    through: AcVec<i64>,
    found: AcVec<u64>,
    tier: Tier,
}

/// [`HorizonDriver::begin`] and [`HorizonDriver::begin_group`] forget the rest.
impl Renew for HorizonDriver {
    fn renew(&mut self, excess: &mut Excess) {
        for side in self.sides.iter_mut() {
            match side {
                Search::Collected(lookup, latest) => renew_all(&mut [lookup, latest], excess),
                Search::Table(search) => search.renew(excess),
            }
        }
        self.keys.iter_mut().for_each(|own| own.renew(excess));
        let Self {
            sides,
            times,
            columns,
            left_rows,
            through,
            found,
            last_grid,
            ..
        } = self;
        *last_grid = Grid::default();
        renew_all(&mut [times, columns, through, found], excess);
        // see `RowBatch::take_rows`
        renew_swapped(left_rows, sides.allocator(), excess);
    }
}

impl HorizonDriver {
    pub fn new(
        spec: Arc<HorizonSpec, QdbAllocator>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut sides = AcVec::with_capacity_in(spec.sides.len(), allocator.clone())?;
        let mut keys = AcVec::with_capacity_in(spec.sides.len(), allocator.clone())?;
        for (at, (side, _)) in spec.sides.iter().enumerate() {
            keys.push(match side {
                HorizonSide::Table(table) if spec.key_sides[at] == at => {
                    Some(SearchKeys::new_for_table(table.keys(), allocator)?)
                }
                _ => None,
            })?;
            sides.push(match side {
                HorizonSide::Collected(right, check) => Search::Collected(
                    Lookup::new(right, *check, allocator)?,
                    Latest::new(allocator),
                ),
                HorizonSide::Table(table) => {
                    Search::Table(TableSearch::new(Arc::clone(table), &[], false, allocator)?)
                }
            })?;
        }
        Ok(Self {
            times: RowTimes::new(spec.time, allocator)?,
            sides,
            keys,
            columns: AcVec::new_in(allocator.clone()),
            all: Grid::default(),
            all_done: 0,
            failure: None,
            group: Grid::default(),
            group_done: 0,
            failed_row: usize::MAX,
            last_grid: Grid::default(),
            side: 0,
            is_searching: false,
            left_rows: AcVec::new_in(allocator.clone()),
            through: AcVec::new_in(allocator.clone()),
            found: AcVec::new_in(allocator.clone()),
            tier: Tier::detect(),
            spec,
        })
    }

    /// The rows of tables that the driver has read, for a plan that tells its work.
    pub fn rows_read(&self) -> u64 {
        let searches = self.sides.iter().map(|side| match side {
            Search::Collected(..) => 0,
            Search::Table(search) => search.rows_read(),
        });
        searches.sum()
    }

    /// The grid slice written by the most recent `Progress::HasOutput` chunk.
    pub(crate) fn last_grid(&self) -> Grid {
        self.last_grid
    }

    /// The number of the right side that [`Progress::NeedsInput`] and
    /// [`Progress::Evaluate`] are about, and its search. `None` at the end of the batch.
    pub fn search(&mut self) -> Option<(usize, &mut TableSearch)> {
        let side = self
            .sides
            .get_mut(self.side)
            .filter(|_| self.is_searching)?;
        match side {
            Search::Table(search) => Some((self.side, search)),
            Search::Collected(..) => None,
        }
    }

    /// Read-only view of [`HorizonDriver::search`].
    pub fn search_ref(&self) -> Option<(usize, &TableSearch)> {
        let side = self.sides.get(self.side).filter(|_| self.is_searching)?;
        match side {
            Search::Table(search) => Some((self.side, search)),
            Search::Collected(..) => None,
        }
    }

    /// Closes the open frames of all tables, which the caller may do between two batches.
    pub fn close_frames(&mut self) {
        for side in self.sides.iter_mut() {
            if let Search::Table(search) = side {
                search.close_frame();
            }
        }
    }

    /// Takes a left batch of at most [`BATCH_ROWS`] rows and looks up its keys. `rights`
    /// are the right sides in the order of the plan.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), until the batch is done and its
    /// output read. The texts and dictionaries of the right sides are still there.
    pub unsafe fn begin(
        &mut self,
        rights: &[HorizonRight],
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        if rights.len() != self.sides.len() {
            return Err(other_side());
        }
        self.columns.clear();
        self.columns.extend_from_slice(columns)?;
        (self.all_done, self.group, self.group_done, self.last_grid) =
            (0, Grid::default(), 0, Grid::default());
        self.is_searching = false;
        // SAFETY: forwarded to the caller, here and below.
        let mut failure = unsafe { self.times.read(columns, rows) }?;
        self.forget_keys();
        let sides = self.sides.iter_mut().zip(self.keys.iter_mut());
        for ((side, keys), ((spec, _), right)) in sides.zip(self.spec.sides.iter().zip(rights)) {
            let failed = match (side, spec, right) {
                (Search::Collected(lookup, _), _, HorizonRight::Collected(right)) => unsafe {
                    lookup.begin(&right.rows()?, columns, rows)
                },
                (Search::Table(search), HorizonSide::Table(spec), HorizonRight::Table(table)) => {
                    if let Some(keys) = keys {
                        let failed =
                            unsafe { keys.read_left(spec.keys(), table, columns, rows, true) }?;
                        failure = first_error(failure, failed.as_slice());
                    }
                    unsafe { search.read_check(columns, rows) }
                }
                _ => Err(other_side()),
            }?;
            failure = first_error(failure, failed.as_slice());
        }
        self.all = Grid {
            row: 0,
            rows: failure.map_or(rows, |error| error.row as usize),
            offset: 0,
            offsets: self.spec.offsets.len(),
        };
        self.failure = failure;
        Ok(())
    }

    /// Starts over with the keys that have become too many, see [`SearchKeys::forget`].
    fn forget_keys(&mut self) {
        let Self { spec, sides, keys, .. } = self;
        for (first, keys) in keys.iter_mut().enumerate() {
            let Some(keys) = keys else {
                continue;
            };
            let mut searches = |then: &mut dyn FnMut(&mut TableSearch)| {
                for (side, &own) in sides.iter_mut().zip(spec.key_sides.iter()) {
                    if let (Search::Table(search), true) = (side, own == first) {
                        then(search);
                    }
                }
            };
            let mut rows_again = 0;
            let mut reclaimable = 0usize;
            searches(&mut |search| {
                rows_again = search.rows_again().max(rows_again);
                reclaimable = reclaimable.saturating_add(search.reclaimable_bytes());
            });
            if keys.forget_with(rows_again, reclaimable) {
                searches(&mut TableSearch::forget);
            }
        }
    }

    /// Writes the next rows of the output to `batch`, at most [`BATCH_ROWS`]: the columns of
    /// the left side, the offset, the time it leads to, and the columns of each right side.
    /// Returns [`Progress::HasOutput`] with rows, and [`Progress::Failed`] at a row that
    /// failed, with its error. A time that overflows is an error. With
    /// [`Progress::NeedsInput`] the left batch is at its end, or there is a
    /// [`HorizonDriver::search`], which needs a frame of its table. [`Progress::Evaluate`] is
    /// that of this search.
    ///
    /// # Safety
    /// As for [`HorizonDriver::begin`], with the same right sides, and as for
    /// [`TableSearch::next`].
    pub unsafe fn next(
        &mut self,
        rights: &[HorizonRight],
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if rights.len() != self.sides.len() {
            return Err(other_side());
        }
        batch.clear();
        if self.group_done == self.group.len() && !self.begin_group()? {
            return self.end_input(batch);
        }
        while let Some(right) = rights
            .get(self.side)
            .filter(|_| self.side < self.sides.len())
        {
            if let HorizonRight::Table(table) = right {
                // SAFETY: forwarded to the caller, here and below.
                let progress = unsafe { self.search_table(table, batch) }?;
                if progress != Progress::HasOutput {
                    return Ok(progress);
                }
            }
            self.side += 1;
        }
        unsafe { self.write_output(rights, batch) }
    }

    /// Ends the left batch, with the error of the row behind the output if there is one.
    fn end_input(&self, batch: &mut RowBatch) -> KernelResult<Progress> {
        batch.end(0, self.failure.as_ref())?;
        let is_failed = self.failure.is_some();
        Ok(if is_failed {
            Progress::Failed
        } else {
            Progress::NeedsInput
        })
    }

    /// Takes the next rows of the output for the searches, and returns whether there are any.
    fn begin_group(&mut self) -> KernelResult<bool> {
        let mut group = self.all.part(self.all_done, GROUP);
        let times = self.times.values()?.get(group.row..group.row + group.rows);
        let own = self.spec.offsets_of(group);
        for (row, &time) in times.unwrap_or_default().iter().enumerate() {
            if time == NULL_TIME {
                continue;
            }
            let is_overflow = |off: i64| matches!(time.checked_add(off), None | Some(NULL_TIME));
            // `own` is ascending: if the smallest offset overflows, offset 0 of `row` fails.
            if let Some(first_off) = own.first().copied().filter(|&off| is_overflow(off)) {
                if row == 0 {
                    return Err(KernelError::query(format!(
                        "horizon timestamp overflow [timestamp={time}, offset={first_off}]"
                    )));
                }
                group.rows = row;
                break;
            }
            // Otherwise if the largest offset overflows, emit all valid preceding offsets of
            // `row == 0` first so LIMIT and earlier-offset CellErrors take precedence cleanly.
            if own.last().copied().is_some_and(is_overflow) {
                if row == 0 {
                    let valid_offsets = own.partition_point(|&off| !is_overflow(off));
                    if valid_offsets == 0 {
                        return Err(KernelError::query(format!(
                            "horizon timestamp overflow [timestamp={time}, offset={}]",
                            own[0]
                        )));
                    }
                    group.rows = 1;
                    group.offsets = valid_offsets;
                    break;
                }
                group.rows = row;
                break;
            }
        }
        self.all_done += group.len();
        (self.group, self.group_done, self.failed_row) = (group, 0, usize::MAX);
        self.side = 0;
        Ok(group.len() > 0)
    }

    /// Writes the bounds of `rows` in the unit of the collected right side `side` to `through`.
    fn bound(&mut self, side: usize, rows: Grid) -> KernelResult<()> {
        let (_, clocks) = self.spec.sides.get(side).ok_or_else(other_side)?;
        let clocks = *clocks;
        self.through.resize(rows.len(), 0)?;
        let (times, offsets) = (self.times.values()?, self.spec.offsets_of(rows));
        let times = times.get(rows.row..).unwrap_or_default();
        if clocks.is_same() {
            add_offsets_same(self.tier, times, offsets, &mut self.through);
        } else {
            let bound = #[inline(always)]
            |time| clocks.through(clocks.fine(time));
            add_offsets(self.tier, times, offsets, &mut self.through, bound);
        }
        Ok(())
    }

    /// Goes on with the search of the next right side for the group. Returns
    /// [`Progress::HasOutput`] at its end.
    ///
    /// # Safety
    /// As for [`HorizonDriver::next`].
    unsafe fn search_table(
        &mut self,
        table: &Table,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let allow_direct = self.group.len() <= BATCH_ROWS && self.sides.len() == 1;
        let clocks = self.spec.sides.get(self.side).ok_or_else(other_side)?.1;
        let offsets = self.spec.offsets_of(self.group);
        let times = self
            .times
            .values()?
            .get(self.group.row..self.group.row + self.group.rows)
            .unwrap_or_default();
        let keys = self.keys.get_mut(self.spec.key_sides[self.side]);
        let search = self.sides.get_mut(self.side);
        let (Some(Search::Table(search)), Some(Some(keys))) = (search, keys) else {
            return Err(other_side());
        };
        if !self.is_searching {
            search.begin_horizon(keys, table, self.group.row, times, offsets, clocks, false)?;
            self.is_searching = true;
        }
        // SAFETY: forwarded to the caller.
        let progress = unsafe { search.next_direct(keys, table, batch, allow_direct) }?;
        if progress == Progress::HasOutput {
            self.is_searching = false;
            let failed = search
                .failure()
                .filter(|error| (error.row as usize) < self.failed_row);
            if let Some(&error) = failed {
                (self.failed_row, self.failure) = (error.row as usize, Some(error));
            }
        }
        Ok(progress)
    }

    /// Writes the next rows of the group, whose searches ended.
    ///
    /// # Safety
    /// As for [`HorizonDriver::next`].
    unsafe fn write_output(
        &mut self,
        rights: &[HorizonRight],
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let first = self.group_done;
        let rows = self.group.part(first, BATCH_ROWS);
        let count = rows.len().min(self.failed_row - first);
        self.group_done += count;
        self.last_grid = rows;
        if count < rows.len() {
            // nothing comes behind a row that failed
            (self.all_done, self.group_done) = (self.all.len(), self.group.len());
        }
        if count == 0 {
            self.abort_direct();
            return self.end_input(batch);
        }
        let write = (|| -> KernelResult<()> {
            // SAFETY: the rows are those of the left batch, here and below.
            unsafe { self.write_left(rows, count, batch) }?;
            for (at, right) in rights.iter().enumerate() {
                match right {
                    HorizonRight::Collected(right) => unsafe {
                        self.join(at, right, rows, count, batch)
                    },
                    HorizonRight::Table(_) => self.gather_found(at, first, count, batch),
                }?;
            }
            batch.end(count, None)
        })();
        if let Err(err) = write {
            self.abort_direct();
            return Err(err);
        }
        Ok(Progress::HasOutput)
    }

    fn abort_direct(&mut self) {
        for side in self.sides.iter_mut() {
            if let Search::Table(search) = side {
                search.abort_direct();
            }
        }
    }

    /// Writes the columns of the left side for the first `count` of `rows`, their offsets and
    /// their times.
    ///
    /// # Safety
    /// As for [`HorizonDriver::next`], and `rows` are rows of the left batch.
    unsafe fn write_left(
        &mut self,
        rows: Grid,
        count: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let offsets = self.spec.offsets_of(rows);
        self.left_rows.clear();
        for row in rows.row..rows.row + rows.rows {
            self.left_rows.extend_with(offsets.len(), row as u32)?;
        }
        batch.take_rows(&mut self.left_rows, count)?;
        for column in self.columns.iter() {
            // SAFETY: forwarded to the caller.
            unsafe { batch.select(column) }?;
        }
        batch.compute(SqlType::LONG, 0, |values, _| {
            for own in values.dense::<i64>(count)?.chunks_mut(offsets.len()) {
                own.copy_from_slice(&offsets[..own.len()]);
            }
            Ok(())
        })?;
        let times = self.times.values()?.get(rows.row..).unwrap_or_default();
        batch.compute(self.spec.time.1, 0, |values, _| {
            add_offsets_same(self.tier, times, offsets, values.dense(count)?);
            Ok(())
        })
    }

    /// Adds the matches of the first `count` of `rows` in the collected side `at` to `batch`.
    ///
    /// # Safety
    /// As for [`HorizonDriver::next`].
    unsafe fn join(
        &mut self,
        at: usize,
        right: &Right,
        rows: Grid,
        count: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        self.bound(at, rows)?;
        let Search::Collected(lookup, latest) = &mut self.sides[at] else {
            return Err(other_side());
        };
        let right = right.rows()?;
        let through = self.through.get(..count).unwrap_or_default();
        self.found.resize(count, 0)?;
        let found = &mut self.found;
        // SAFETY: forwarded to the caller.
        unsafe {
            latest.find(lookup, &right, rows.row, rows.offsets, through, None, found)?;
            right.gather(found, batch)
        }
    }

    /// Adds the matches in the table `at` for `count` rows of the group from `first` on to
    /// `batch`.
    fn gather_found(
        &mut self,
        at: usize,
        first: usize,
        count: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let Search::Table(search) = &mut self.sides[at] else {
            return Err(other_side());
        };
        if search.is_direct() {
            // SAFETY: the single-batch group still holds its open frame until `next` returns.
            return unsafe { search.share_direct(first, count, batch) };
        }
        let found = search.found();
        let numbers = found.iter().copied().skip(first).take(count);
        // SAFETY: the rows are those that the search kept for this group.
        unsafe { (search.kept()).share(numbers, found.len(), &mut self.found, batch) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn add_offsets_same_matches_scalar_across_tiers() {
        let times = [
            NULL_TIME,
            i64::MIN + 1_000,
            -10_000,
            0,
            1,
            42_000,
            NULL_TIME,
            1_700_000_000_000_000,
            i64::MAX - 1_000,
            -5,
            NULL_TIME,
            7,
            13,
            19,
            23,
            29,
            31,
            37,
        ];
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            // Empty offsets should be a clean no-op without panicking.
            let mut empty_out = [99i64; 4];
            add_offsets_same(tier, &times, &[], &mut empty_out);
            assert_eq!(empty_out, [99; 4]);

            for off_len in [1usize, 2, 3, 4, 5, 7, 8, 9, 12, 15, 16, 17, 25, 65] {
                let offsets: Vec<i64> = (0..off_len)
                    .map(|i| (i as i64 - (off_len as i64 / 2)) * 10)
                    .collect();
                for &extra_trim in &[0usize, 1, off_len.saturating_sub(1)] {
                    let full_len = times.len() * off_len;
                    let out_len = full_len.saturating_sub(extra_trim);
                    let mut expected = vec![0i64; out_len];
                    add_offsets(tier, &times, &offsets, &mut expected, |t| t);

                    let mut got = vec![123i64; out_len];
                    add_offsets_same(tier, &times, &offsets, &mut got);
                    assert_eq!(
                        got,
                        expected,
                        "isa={} off_len={off_len} out_len={out_len}",
                        isa.name()
                    );
                }
            }
        }
    }
}
