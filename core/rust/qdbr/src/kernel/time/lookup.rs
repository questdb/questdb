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

//! The search of a left batch in a collected right side: for each of its rows the latest
//! row of its key up to a time. ASOF and LT JOIN ask it once per left row, HORIZON JOIN
//! once per left row and offset.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Vector;
use crate::kernel::key_columns::KeyReader;
use crate::kernel::lists::{renew_all, room_for, Excess, Renew};
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::time::right::{Key, RightSpec, Rows};
use crate::kernel::time::search::{count_all, count_through, is_ascending};
use crate::kernel::BATCH_ROWS;

/// The keys whose last place a driver remembers, a power of two.
const PLACES: usize = 1 << 10;

/// The place that the last search in a key (and optional HORIZON offset lane) ended at.
#[derive(Copy, Clone, Default)]
struct Place {
    head: u64,
    lane: usize,
    count: usize,
}

/// The places that a driver remembers, of the keys that its last searches were in. They are
/// where the next search starts, and any place is right.
pub struct Places(AcVec<Place>);

impl Renew for Places {
    fn renew(&mut self, excess: &mut Excess) {
        self.0.renew(excess);
    }
}

impl Places {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self(AcVec::new_in(allocator.clone()))
    }

    /// Makes room for the places of the keys (and offset lanes) that `rows` left rows have in
    /// `right`, which [`Places::of`] and [`Places::of_lane`] need.
    fn begin(&mut self, right: &Rows, rows: usize, per_row: usize) -> KernelResult<()> {
        let places = if right.spec.is_keyed() {
            let needed = rows.saturating_mul(per_row).saturating_mul(2);
            needed.clamp(1, PLACES).next_power_of_two()
        } else {
            per_row.clamp(1, PLACES).next_power_of_two()
        };
        if self.0.len() < places {
            self.0.resize_with(places, Place::default)?;
        }
        Ok(())
    }

    /// Where the last search in the key at `head` ended, or the front of the key.
    #[inline(always)]
    fn of(&mut self, head: u64) -> &mut Place {
        let slot = head.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - PLACES.trailing_zeros());
        let last = self.0.len() - 1;
        let place = &mut self.0[slot as usize & last];
        if place.head != head || place.lane != 0 {
            *place = Place { head, lane: 0, count: 0 };
        }
        place
    }

    /// Where the last search in the key at `head` and offset `lane` ended, seeding misses from
    /// `fallback` (the prior lane's ending place for the same row).
    #[inline(always)]
    fn of_lane(&mut self, head: u64, lane: usize, is_keyed: bool, fallback: usize) -> &mut Place {
        let last = self.0.len() - 1;
        let slot = if is_keyed {
            let mixed = head ^ (lane as u64).wrapping_mul(0x517C_C1B7_2722_0A95);
            (mixed.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - PLACES.trailing_zeros())) as usize
        } else {
            lane
        };
        let place = &mut self.0[slot & last];
        if place.head != head || place.lane != lane {
            *place = Place { head, lane, count: fallback };
        }
        place
    }
}

/// The state of one driver for the search in one right side.
pub struct Lookup {
    /// The keys of the left rows, `None` when the right side has no key.
    keys: Option<Box<KeyReader, QdbAllocator>>,
    check: Option<Box<RowCheck, QdbAllocator>>,
    /// The head of the key of each left row, 0 without one.
    heads: AcVec<u64>,
    /// The table that the driver last searched.
    table: Option<u64>,
    tier: Tier,
}

impl Renew for Lookup {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { keys, check, heads, table, tier: _ } = self;
        *table = None;
        renew_all(&mut [keys, check, heads], excess);
    }
}

impl Lookup {
    /// A search for rows of `spec`. Only left rows for which the BOOLEAN column `check`
    /// holds find one, when there is such a column.
    pub fn new(
        spec: &RightSpec,
        check: Option<u32>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let keys = spec
            .is_keyed()
            .then(|| {
                let reader = KeyReader::new(spec.join().keys(), allocator)?;
                Ok::<_, KernelError>(Box::try_new_in(reader, allocator.clone())?)
            })
            .transpose()?;
        let check = check
            .map(|column| {
                let check = RowCheck::new(column, allocator)?;
                Ok::<_, KernelError>(Box::try_new_in(check, allocator.clone())?)
            })
            .transpose()?;
        Ok(Self {
            keys,
            check,
            heads: AcVec::new_in(allocator.clone()),
            table: None,
            tier: Tier::detect(),
        })
    }

    /// Looks up the keys of a left batch of at most [`BATCH_ROWS`] rows, and returns the
    /// error of its first row whose key or check failed.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub unsafe fn begin(
        &mut self,
        right: &Rows,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        if self.table != Some(right.table.id()) {
            self.table = Some(right.table.id());
            if let Some(keys) = &mut self.keys {
                keys.forget_symbols();
            }
        }
        let heads = room_for(rows, &mut self.heads)?;
        let mut failure = None;
        match &mut self.keys {
            Some(keys) => {
                // SAFETY: the heads are those of the side.
                let count_of = |head| unsafe { right.count(head) };
                let tier = self.tier;
                let table = &right.table;
                // SAFETY: forwarded to the caller; the rows of a ready side do not change.
                failure = unsafe { table.find(keys, columns, count_of, tier, heads) }?;
            }
            None => heads.fill(right.only_head()),
        }
        if let Some(check) = &mut self.check {
            // SAFETY: forwarded to the caller.
            let failed = unsafe { check.read(columns, rows) }?;
            for (head, &may_match) in heads.iter_mut().zip(check.values()?) {
                *head *= (may_match != 0) as u64;
            }
            failure = first_error(failure, failed.as_slice());
        }
        Ok(failure)
    }

    /// The head of the key of each row of the batch, 0 without one.
    pub fn heads(&self) -> &[u64] {
        &self.heads
    }

    /// Writes to `counts` how many rows of the key of a left row are not after each of the
    /// times `through`, which are in the unit of the right side. Each left row from `first`
    /// on has `per_row` of these times, one after the other.
    ///
    /// # Safety
    /// [`Lookup::begin`] read the batch, and the right side is the one it was called with.
    pub unsafe fn count(
        &self,
        right: &Rows,
        first: usize,
        per_row: usize,
        through: &[i64],
        places: &mut Places,
        counts: &mut [u64],
    ) -> KernelResult<()> {
        let rows = first..first + through.len().div_ceil(per_row);
        let heads = self.heads.get(rows).ok_or_else(past_batch)?;
        let counts = counts.get_mut(..through.len()).ok_or_else(past_batch)?;
        places.begin(right, heads.len(), per_row)?;
        if self.keys.is_none() && self.check.is_none() {
            // SAFETY: the heads are those of the only key.
            if unsafe { merge(right, heads, places, self.tier, per_row, through, counts) } {
                return Ok(());
            }
        }
        dispatch(
            self.tier,
            CountEach {
                right,
                heads,
                per_row,
                is_keyed: right.spec.is_keyed(),
                through,
                places,
                counts,
            },
        );
        Ok(())
    }
}

/// The search of [`Lookup::count`], whose heads are 0 or those of keys of `right`.
struct CountEach<'a> {
    right: &'a Rows<'a>,
    heads: &'a [u64],
    per_row: usize,
    is_keyed: bool,
    through: &'a [i64],
    places: &'a mut Places,
    counts: &'a mut [u64],
}

impl SimdTask for CountEach<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self {
            right,
            heads,
            per_row,
            is_keyed,
            through,
            places,
            counts,
        } = self;
        let lists = through.chunks(per_row).zip(counts.chunks_mut(per_row));
        if per_row == 1 {
            for (&head, (through, counts)) in heads.iter().zip(lists) {
                if head == 0 {
                    counts.fill(0);
                    continue;
                }
                // SAFETY: the head is one of the right side.
                let key = unsafe { right.key(head) };
                let place = places.of(head);
                place.count = key.count_through(through[0], place.count);
                counts[0] = place.count as u64;
            }
            return;
        }
        for (&head, (through, counts)) in heads.iter().zip(lists) {
            if head == 0 {
                counts.fill(0);
                continue;
            }
            // SAFETY: the head is one of the right side.
            let key = unsafe { right.key(head) };
            let mut prev = 0;
            for (lane, (count, &target)) in counts.iter_mut().zip(through).enumerate() {
                let place = places.of_lane(head, lane, is_keyed, prev);
                place.count = key.count_through(target, place.count);
                prev = place.count;
                *count = prev as u64;
            }
        }
    }
}

/// The state of one driver for finding the latest rows of the keys that a [`Lookup`] found.
pub struct Latest {
    counts: AcVec<u64>,
    places: Places,
}

impl Renew for Latest {
    fn renew(&mut self, excess: &mut Excess) {
        renew_all(&mut [&mut self.counts, &mut self.places], excess);
    }
}

impl Latest {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            counts: AcVec::new_in(allocator.clone()),
            places: Places::new(allocator),
        }
    }

    /// Finds the latest row of the right side for each of the times `through`, which are
    /// as for [`Lookup::count`], and writes it to `found`, or the row of NULLs without one.
    /// With a list `after` a row is also after the time there.
    ///
    /// # Safety
    /// As for [`Lookup::count`].
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn find(
        &mut self,
        lookup: &Lookup,
        right: &Rows,
        first: usize,
        per_row: usize,
        through: &[i64],
        after: Option<&[i64]>,
        found: &mut [u64],
    ) -> KernelResult<()> {
        let counts = room_for(through.len(), &mut self.counts)?;
        // SAFETY: forwarded to the caller.
        unsafe { lookup.count(right, first, per_row, through, &mut self.places, counts) }?;
        let null_row = right.table.null_row();
        let heads = lookup.heads.get(first..).ok_or_else(past_batch)?;
        let lists = counts.chunks(per_row).zip(found.chunks_mut(per_row));
        for (at, (&head, (counts, found))) in heads.iter().zip(lists).enumerate() {
            if head == 0 {
                found.fill(null_row);
                continue;
            }
            // SAFETY: the head is one of the right side, and a count is at most the number of
            // rows of its key.
            unsafe {
                let key = right.key(head);
                match after {
                    None => {
                        for (found, &count) in found.iter_mut().zip(counts) {
                            *found = row_before(&key, count, null_row);
                        }
                    }
                    Some(after) => {
                        let after = after.get(at * per_row..).ok_or_else(past_batch)?;
                        for ((found, &count), &after) in found.iter_mut().zip(counts).zip(after) {
                            let is_near = count > 0 && key.time(count as usize - 1) > after;
                            *found = row_before(&key, count * is_near as u64, null_row);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[cold]
fn past_batch() -> KernelError {
    KernelError::invalid("a search for more rows than its batch has")
}

/// The last of the first `count` rows of a key, or `null_row` without one.
///
/// # Safety
/// The key has `count` rows.
#[inline(always)]
unsafe fn row_before(key: &Key, count: u64, null_row: u64) -> u64 {
    if count == 0 {
        null_row
    } else {
        // SAFETY: forwarded to the caller.
        unsafe { key.row(count as usize - 1) }
    }
}

/// Counts for all of `through` in the only key of a right side when they ascend as a whole, or
/// per offset lane for multi-offset HORIZON JOIN batches, and returns whether it did.
///
/// # Safety
/// `heads` are those of the only key, or 0 when it has no row.
unsafe fn merge(
    right: &Rows,
    heads: &[u64],
    places: &mut Places,
    tier: Tier,
    per_row: usize,
    through: &[i64],
    counts: &mut [u64],
) -> bool {
    let Some(&head) = heads.first().filter(|&&head| head != 0) else {
        return false;
    };
    // SAFETY: forwarded to the caller.
    let Some(times) = unsafe { right.key(head) }.times() else {
        return false;
    };
    if is_ascending(tier, through) {
        let place = places.of(head);
        place.count = count_all(tier, times, through, place.count, counts);
        return true;
    }
    if per_row <= 1 || through.len() <= per_row {
        return false;
    }
    // Multi-row HORIZON JOIN: each offset lane is independently monotone when left times ascend,
    // so sweeping lane by lane with per-lane remembered cursors avoids backward galloping across
    // wide offset spans and unlocks SIMD `count_all`.
    const LANE_CHUNK: usize = BATCH_ROWS / 2;
    let mut lane_through = [0i64; LANE_CHUNK];
    let mut lane_counts = [0u64; LANE_CHUNK];
    let full_rows = through.len() / per_row;
    let rem = through.len() % per_row;
    let mut prev_lane_end = 0usize;
    for lane in 0..per_row {
        let lane_len = full_rows + usize::from(lane < rem);
        let place = places.of_lane(head, lane, false, prev_lane_end);
        let mut near = place.count;
        for base in (0..lane_len).step_by(LANE_CHUNK) {
            let chunk = LANE_CHUNK.min(lane_len - base);
            for r in 0..chunk {
                lane_through[r] = through[(base + r) * per_row + lane];
            }
            let targets = &lane_through[..chunk];
            let out = &mut lane_counts[..chunk];
            if is_ascending(tier, targets) {
                near = count_all(tier, times, targets, near, out);
            } else {
                near = dispatch(tier, CountChunk { times, targets, near, out });
            }
            for (r, &count) in out.iter().enumerate() {
                counts[(base + r) * per_row + lane] = count;
            }
        }
        place.count = near;
        prev_lane_end = near;
    }
    true
}

/// Counts an unsorted lane chunk via [`count_through`] under the active SIMD [`Tier`].
struct CountChunk<'a> {
    times: &'a [i64],
    targets: &'a [i64],
    near: usize,
    out: &'a mut [u64],
}

impl SimdTask for CountChunk<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let mut near = self.near;
        for (c, &target) in self.out.iter_mut().zip(self.targets) {
            near = count_through(self.times, target, near);
            *c = near as u64;
        }
        near
    }
}

/// The times of a left batch.
pub struct RowTimes {
    column: u32,
    reader: ColumnReader,
    tier: Tier,
}

impl Renew for RowTimes {
    fn renew(&mut self, excess: &mut Excess) {
        self.reader.renew(excess);
    }
}

impl RowTimes {
    /// The times of a column, by its index and type.
    pub fn new((column, ty): (u32, SqlType), allocator: &QdbAllocator) -> KernelResult<Self> {
        let reader = ColumnReader::new(ty, allocator)?;
        Ok(Self { column, reader, tier: Tier::detect() })
    }

    /// Reads the times of a batch, and returns the error of the first one that failed.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub unsafe fn read(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        let desc = columns.get(self.column as usize);
        let desc = desc.ok_or_else(|| KernelError::invalid("a batch without its time"))?;
        // SAFETY: forwarded to the caller.
        unsafe { self.reader.read(desc, self.column, rows, self.tier) }?;
        Ok(first_error(None, self.reader.errors()))
    }

    pub fn values(&self) -> KernelResult<&[i64]> {
        self.reader.vector().values()
    }
}

/// The BOOLEAN column of a left side that tells whether a row may match.
pub struct RowCheck {
    column: u32,
    reader: ColumnReader,
    tier: Tier,
}

impl Renew for RowCheck {
    fn renew(&mut self, excess: &mut Excess) {
        self.reader.renew(excess);
    }
}

impl RowCheck {
    pub fn new(column: u32, allocator: &QdbAllocator) -> KernelResult<Self> {
        let reader = ColumnReader::new(SqlType::BOOLEAN, allocator)?;
        Ok(Self { column, reader, tier: Tier::detect() })
    }

    /// Reads the column of a batch, and returns the error of the first row that failed.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub unsafe fn read(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        let desc = columns.get(self.column as usize);
        let desc = desc.ok_or_else(|| KernelError::invalid("a left batch without its check"))?;
        // SAFETY: forwarded to the caller.
        unsafe { self.reader.read(desc, self.column, rows, self.tier) }?;
        Ok(first_error(None, self.reader.errors()))
    }

    /// The errors of the rows that failed, ascending. Their bytes have any value.
    pub fn errors(&self) -> &[CellError] {
        self.reader.errors()
    }

    pub fn vector(&self) -> &Vector {
        self.reader.vector()
    }

    /// A byte per row, 0 for one that has no match.
    pub fn values(&self) -> KernelResult<&[u8]> {
        self.reader.vector().values()
    }
}

/// The error of the lowest row.
pub fn first_error(known: Option<CellError>, others: &[CellError]) -> Option<CellError> {
    let all = known.into_iter().chain(others.iter().copied());
    all.min_by_key(|error| error.row)
}
