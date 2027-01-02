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

//! Rows that a kernel does not copy, and whose values it cannot read yet: rows of Parquet files,
//! and of files that nobody mapped. The caller reads or decodes them, frame by frame, once the
//! query needs them, and [`RowFetch`] puts the values where the rows of the batch want them.
//!
//! A fetch first sorts the ids of its rows, so that the caller reads each page of a file once, and
//! from front to back. Then the caller takes the rows of a frame, each once, as many at a time as
//! it can read together, see [`RowFetch::take`], and passes on what it read of them, see
//! [`RowFetch::read`]. Rows whose pages are all there need neither, see [`RowFetch::read_pages`].
//!
//! The values go to the batch that the operator returns, behind the columns that it wrote itself,
//! if any: so each row has its values once, in one memory.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{load_placed, load_row_ids, ColumnDesc, Placed};
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::row_store::pages::{frame_of, ROW_BITS};
use crate::kernel::row_store::{RowBatch, TablePages};
use crate::kernel::simd::Tier;
use crate::kernel::sort::entry::Fixed;
use crate::kernel::sort::run::{sort_run, KeyOrder, Scratch};
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::ops::Range;

/// The rows of a batch, whose values come from elsewhere.
#[repr(C)]
pub struct RowFetch {
    desc: RowFetchDesc,
    /// The batches have the rows already, with other columns.
    is_appending: bool,
    /// What the ids that a batch gives its rows, in a last column, are above those that found them,
    /// or `None` for a batch without ids.
    id_offset: Option<u64>,
    /// The ids of the rows of the batch, in its order: the first `count`.
    added: AcVec<u64>,
    count: usize,
    frames: AcVec<FrameRows>,
    /// Two lists in one memory. The first words of the first `unique` entries are the ids of the
    /// rows, each once, in ascending order: the place of an id is its index. The last words of all
    /// entries are, by the order of their ids, the rows of the batch, each with the place of its id,
    /// see [`place_of`].
    entries: AcVec<Fixed<1>>,
    unique: usize,
    /// The next `places.start` expected by [`RowFetch::read`], ensuring contiguous progression.
    expected_start: usize,
    scratch: Scratch<Fixed<1>>,
    tier: Tier,
}

/// What Java reads of a [`RowFetch`], at the address of its handle.
#[repr(C)]
#[derive(Copy, Clone, Default)]
pub struct RowFetchDesc {
    /// The address of the [`FrameRows`] of each frame.
    frames: u64,
    frame_count: u64,
    /// The address of the entries whose first words are the ids that the rows of the frames lie
    /// among.
    ids: u64,
    /// The bytes of memory that the fetch holds.
    allocated: u64,
    /// The first and the last frame that the rows added so far lie in, which take no sort to know.
    first_frame: u64,
    last_frame: u64,
}

// NativeRowFetch.java writes or reads it at these places.
assert_layout!(
    RowFetchDesc,
    48,
    frames = 0,
    frame_count = 8,
    ids = 16,
    allocated = 24,
    first_frame = 32,
    last_frame = 40
);

/// The rows of a batch that lie in one frame, each once.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FrameRows {
    pub frame: i64,
    /// The place of the first row among those of all frames, and the number of rows.
    pub first: u64,
    pub rows: u64,
}

// NativeRowFetch.java writes or reads it at these places.
assert_layout!(FrameRows, 24, frame = 0, first = 8, rows = 16);

impl Claim for FrameRows {}

/// How long the texts of a column that a fetch reads stay where they are.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Texts {
    /// Until the call returns.
    Now,
    /// Until the last row of the batch has its values.
    Batch,
}

/// The place of the id of the row that `entry` has once [`RowFetch::begin`] listed the rows.
#[inline(always)]
fn place_of(entry: &Fixed<1>) -> usize {
    (entry.row >> 32) as usize
}

impl Renew for RowFetch {
    fn renew(&mut self, excess: &mut Excess) {
        self.count = 0;
        self.unique = 0;
        self.expected_start = 0;
        renew_all(
            &mut [
                &mut self.added,
                &mut self.frames,
                &mut self.entries,
                &mut self.scratch,
            ],
            excess,
        );
        self.desc = RowFetchDesc {
            allocated: self.allocated(),
            ..RowFetchDesc::default()
        };
    }
}

impl RowFetch {
    /// A fetch whose batches have a last column of ids if there is an `id_offset`: what they are
    /// above those that find the rows. One that `is_appending` adds its columns to a batch that
    /// ended with the same rows, and any other one begins the batch.
    pub fn new(is_appending: bool, id_offset: Option<u64>, allocator: &QdbAllocator) -> Self {
        Self {
            desc: RowFetchDesc::default(),
            is_appending,
            id_offset,
            added: AcVec::new_in(allocator.clone()),
            count: 0,
            frames: AcVec::new_in(allocator.clone()),
            entries: AcVec::new_in(allocator.clone()),
            unique: 0,
            expected_start: 0,
            scratch: Scratch::new(allocator.clone(), Tier::detect()),
            tier: Tier::detect(),
        }
    }

    /// Adds the rows with the first `rows` ids of the column `ids`, see
    /// [`layout::ROW_ID`](crate::kernel::expr::input::layout::ROW_ID), behind those that the batch
    /// has, which are at most [`BATCH_ROWS`] together. They come in any order, and may repeat. The
    /// first ones after a batch was read begin the next one.
    ///
    /// # Safety
    /// As for [`load`](crate::kernel::expr::input::load).
    pub unsafe fn add(&mut self, ids: &ColumnDesc, rows: usize) -> KernelResult<()> {
        let count = self.count.saturating_add(rows);
        if count > BATCH_ROWS {
            return Err(KernelError::invalid(format!("a fetch of {count} rows")));
        }
        if self.added.len() < count {
            self.added.resize(count, 0)?;
        }
        let added = self.added.get_mut(self.count..count).unwrap_or_default();
        // SAFETY: forwarded to the caller.
        unsafe { load_row_ids(ids, 0, self.tier, added) }?;
        let first = added.iter().fold(u64::MAX, |first, &id| first.min(id));
        let last = added.iter().fold(0, |last, &id| last.max(id));
        if self.count == 0 {
            (self.desc.first_frame, self.desc.last_frame) = (u64::MAX, 0);
        }
        if rows > 0 {
            self.desc.first_frame = self.desc.first_frame.min(frame_of(first) as u64);
            self.desc.last_frame = self.desc.last_frame.max(frame_of(last) as u64);
        }
        self.count = count;
        self.desc.allocated = self.allocated();
        Ok(())
    }

    /// Finds the frames of the rows added, for [`RowFetch::take`] and [`RowFetch::read`].
    pub fn begin(&mut self) -> KernelResult<()> {
        let Self { added, entries, scratch, frames, count, .. } = self;
        entries.resize_with(*count, Fixed::default)?;
        for ((row, entry), &id) in (0..).zip(entries.iter_mut()).zip(added.iter()) {
            *entry = Fixed { words: [id], row };
        }
        sort_run(entries, scratch, true, KeyOrder::Unknown);

        frames.clear();
        let (mut last, mut unique) = (None, 0);
        for at in 0..entries.len() {
            let id = entries[at].words[0];
            if last != Some(id) {
                last = Some(id);
                let frame = frame_of(id) as i64;
                match frames.last_mut() {
                    Some(rows) if rows.frame == frame => rows.rows += 1,
                    _ => frames.push(FrameRows { frame, first: unique as u64, rows: 1 })?,
                }
                // at this entry or before it
                entries[unique].words[0] = id;
                unique += 1;
            }
            entries[at].row |= (unique as u64 - 1) << 32;
        }
        self.unique = unique;
        self.expected_start = 0;
        self.desc = RowFetchDesc {
            frames: self.frames.as_ptr() as u64,
            frame_count: self.frames.len() as u64,
            ids: self.entries.as_ptr() as u64,
            allocated: self.allocated(),
            ..self.desc
        };
        Ok(())
    }

    fn allocated(&self) -> u64 {
        let bytes = self.added.capacity() * size_of::<u64>()
            + self.frames.capacity() * size_of::<FrameRows>()
            + self.entries.capacity() * size_of::<Fixed<1>>()
            + self.scratch.allocated();
        bytes as u64
    }

    /// The ids of the rows, each once, in ascending order, from the one at `place` on.
    fn ids(&self, place: usize) -> &[Fixed<1>] {
        self.entries.get(place..self.unique).unwrap_or_default()
    }

    /// The rows of the batch by their frames.
    pub fn frames(&self) -> &[FrameRows] {
        &self.frames
    }

    /// The rows from the one at `place` on that lie in its frame, those before the row `end` of the
    /// frame, as their distances from the row `start`.
    pub fn take(
        &self,
        place: usize,
        start: u64,
        end: u64,
    ) -> KernelResult<impl ExactSizeIterator<Item = u64> + '_> {
        let ids = self.ids(place);
        let first = ids.first().map_or(0, |entry| entry.words[0]);
        let frame = first >> ROW_BITS << ROW_BITS;
        if ids.is_empty() || first - frame < start || start > end || end > 1 << ROW_BITS {
            return Err(KernelError::invalid(format!(
                "no rows {start}..{end} from {place} of {}",
                self.unique
            )));
        }
        let count = ids.partition_point(|entry| entry.words[0].wrapping_sub(frame) < end);
        let ids = ids.get(..count).unwrap_or_default();
        Ok(ids.iter().map(move |entry| entry.words[0] - frame - start))
    }

    /// Writes the values of the rows at `places`, which the caller read, to where the batch has the
    /// rows: `columns` have a row for each of the places. The caller passes the rows from the first
    /// one to the last, which ends the batch, and with each the same columns.
    ///
    /// # Safety
    /// The columns are readable as [`load`](crate::kernel::expr::input::load) says, and their texts
    /// for as long as `texts` says.
    pub unsafe fn read(
        &mut self,
        places: Range<usize>,
        columns: &[ColumnDesc],
        texts: Texts,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        if places.is_empty() || places.start != self.expected_start || places.end > self.unique {
            return Err(KernelError::invalid(format!(
                "a read of {} columns of the rows {places:?} of {} (expected start {})",
                columns.len(),
                self.unique,
                self.expected_start
            )));
        }
        if places.start == 0 {
            self.start(batch)?;
            batch.add_columns(columns.iter().map(|column| SqlType::of(column.ty)))?;
        }
        let column_count = batch.added_columns().len();
        if columns.len() != column_count {
            return Err(KernelError::invalid(format!(
                "a read of {} columns of the rows {places:?} of {} with {column_count}",
                columns.len(),
                self.unique
            )));
        }
        let entries = &self.entries;
        let at = |place| entries.partition_point(|entry| place_of(entry) < place);
        let entries = entries
            .get(at(places.start)..at(places.end))
            .unwrap_or_default();
        let placed = Placed {
            moves: entries
                .iter()
                .map(|entry| (entry.row as u32 as usize, place_of(entry) - places.start)),
            rows: places.len(),
            is_last: places.end == self.unique,
        };
        // nothing comes between a read of the whole batch and its end
        let is_whole = places.len() == self.unique;
        for ((at, desc), (ty, vector)) in (0..).zip(columns).zip(batch.added_columns()) {
            // the end of the batch copies every text but a VARCHAR
            let copies_texts = texts == Texts::Now && !is_whole || ty == SqlType::VARCHAR;
            // SAFETY: `begin` made the lists, of rows of the batch and of the places. The rest is
            // forwarded to the caller.
            unsafe {
                load_placed(
                    desc,
                    at,
                    &placed,
                    ty,
                    self.entries.len(),
                    copies_texts,
                    vector,
                )
            }?;
        }
        self.expected_start = places.end;
        match placed.is_last {
            true => self.end(batch),
            false => Ok(()),
        }
    }

    /// Writes the rows added to `batch`, whose values lie in `columns` of `pages`: the place of each
    /// in a frame, and its type.
    ///
    /// # Safety
    /// As for [`TablePages::gather`].
    pub unsafe fn read_pages(
        &mut self,
        pages: &TablePages,
        columns: impl ExactSizeIterator<Item = (usize, SqlType)>,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        self.read_with(batch, |ids, batch| unsafe {
            pages.gather(columns, ids, batch)
        })
    }

    /// Has `write` add the values of the rows added, which it finds by their ids, to `batch`.
    pub fn read_with(
        &mut self,
        batch: &mut RowBatch,
        write: impl FnOnce(&[u64], &mut RowBatch) -> KernelResult<()>,
    ) -> KernelResult<()> {
        self.start(batch)?;
        write(self.added.get(..self.count).unwrap_or_default(), batch)?;
        self.end(batch)
    }

    /// Has `batch` take columns for the rows added.
    fn start(&self, batch: &mut RowBatch) -> KernelResult<()> {
        if !self.is_appending {
            batch.clear();
        } else if batch.rows() != self.count {
            return Err(KernelError::invalid(format!(
                "a fetch of {} rows for a batch of {}",
                self.count,
                batch.rows()
            )));
        }
        Ok(())
    }

    /// Ends the batch, whose columns have their values.
    fn end(&mut self, batch: &mut RowBatch) -> KernelResult<()> {
        let rows = std::mem::take(&mut self.count);
        if let Some(offset) = self.id_offset {
            batch.compute(SqlType::LONG, 0, |ids, _| {
                for (to, id) in ids.dense::<u64>(rows)?.iter_mut().zip(self.added.iter()) {
                    *to = id.wrapping_add(offset);
                }
                Ok(())
            })?;
        }
        batch.end(rows, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::layout;
    use crate::kernel::fixtures::*;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// A LONG column of the values of `data`.
    fn longs(data: &[u64]) -> ColumnDesc {
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: data.as_ptr() as u64,
            data_size: data.len() as u64 * 8,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    /// A column of the ids of `data`.
    fn row_ids(data: &[u64]) -> ColumnDesc {
        ColumnDesc { layout: layout::ROW_ID, ..longs(data) }
    }

    fn add(fetch: &mut RowFetch, ids: &[u64]) -> KernelResult<()> {
        // SAFETY: the ids are there.
        unsafe { fetch.add(&row_ids(ids), ids.len()) }
    }

    /// Begins the batch as an operator does that returns the ids `ids` in a column of its own.
    fn begin_with_ids(batch: &mut RowBatch, ids: &[u64]) {
        batch.clear();
        batch
            .compute(SqlType::LONG, 0, |vector, _| {
                vector.dense::<u64>(ids.len())?.copy_from_slice(ids);
                Ok(())
            })
            .unwrap();
        batch.end(ids.len(), None).unwrap();
    }

    /// The rows of a relation in frames.
    struct Frames {
        relation: Relation,
        /// The rows of the relation in each frame.
        frames: Vec<Range<usize>>,
    }

    impl Frames {
        fn new(rows: usize, most_rows: usize, rng: &mut StdRng) -> Self {
            let types = types();
            let lines = (0..rows)
                .map(|_| {
                    let cells = types.iter();
                    cells
                        .map(|&ty| value(ty, rng.random_range(0..40), true))
                        .collect()
                })
                .collect();
            let relation = Relation::new(types, lines, 1, rng);
            let frames = cut(rows, most_rows, rng).into_iter();
            Self {
                relation,
                frames: frames.filter(|rows| !rows.is_empty()).collect(),
            }
        }

        /// Ids in no order, some of them more than once.
        fn ids(&self, count: usize, rng: &mut StdRng) -> Vec<u64> {
            let mut ids = vec![];
            while ids.len() < count {
                ids.push(match rng.random_range(0..10) {
                    0 if !ids.is_empty() => ids[rng.random_range(0..ids.len())],
                    _ => {
                        let frame = rng.random_range(0..self.frames.len());
                        let row = rng.random_range(0..self.frames[frame].len());
                        (frame as u64) << ROW_BITS | row as u64
                    }
                });
            }
            ids
        }

        fn row(&self, id: u64) -> Row {
            let row = (id & ((1 << ROW_BITS) - 1)) as usize;
            let rows = self.frames[(id >> ROW_BITS) as usize].clone();
            self.relation.rows[rows][row].clone()
        }

        /// Reads the rows with the ids `ids` as a caller does, some rows of a frame at a time.
        fn read(
            &self,
            fetch: &mut RowFetch,
            ids: &[u64],
            batch: &mut RowBatch,
            rng: &mut StdRng,
        ) -> KernelResult<()> {
            let split = rng.random_range(0..=ids.len());
            add(fetch, &ids[..split])?;
            add(fetch, &ids[split..])?;
            fetch.begin()?;
            let mut lasting = vec![];
            for FrameRows { frame, first, rows } in fetch.frames().to_vec() {
                let (mut place, last) = (first as usize, (first + rows) as usize);
                while place < last {
                    let row = fetch.ids(place)[0].words[0] & ((1 << ROW_BITS) - 1);
                    let start = rng.random_range(0..=row);
                    let end = match rng.random() {
                        true => 1 << ROW_BITS,
                        false => row + rng.random_range(1..200),
                    };
                    let id_of = |row| (frame as u64) << ROW_BITS | (start + row);
                    let taken = fetch.take(place, start, end)?;
                    let lines: Vec<Row> = taken.map(|row| self.row(id_of(row))).collect();
                    let columns = self.relation.batch(&lines, rng);
                    let texts = match rng.random() {
                        true => Texts::Now,
                        false => Texts::Batch,
                    };
                    let places = place..place + lines.len();
                    place = places.end;
                    // SAFETY: the columns have the rows.
                    unsafe { fetch.read(places, &columns.descs, texts, batch) }?;
                    match texts {
                        Texts::Now => columns.end(),
                        Texts::Batch => lasting.push(columns),
                    }
                }
            }
            lasting.into_iter().for_each(Batch::end);
            Ok(())
        }
    }

    #[test]
    fn rows_come_from_what_the_caller_read_of_their_frames() {
        let rng = &mut StdRng::seed_from_u64(test_seed());
        let tas = TestAllocatorState::new();
        for (most_rows, is_appending) in [1, 20, 500, 5_000]
            .into_iter()
            .flat_map(|rows| [(rows, false), (rows, true)])
        {
            let frames = Frames::new(rng.random_range(1..3_000), most_rows, rng);
            let mut fetch = RowFetch::new(is_appending, Some(7), &tas.allocator());
            let mut batch = RowBatch::new(&tas.allocator());
            for _ in 0..12 {
                let most = [3, BATCH_ROWS][rng.random_range(0..2)];
                let count = rng.random_range(1..=most);
                let mut ids = frames.ids(count, rng);
                match rng.random_range(0..3) {
                    0 => ids.sort(),
                    1 => {
                        ids.sort();
                        ids.dedup();
                    }
                    _ => {}
                }
                if is_appending {
                    begin_with_ids(&mut batch, &ids);
                }
                frames.read(&mut fetch, &ids, &mut batch, rng).unwrap();
                assert_eq!(batch.rows(), ids.len());
                let own = is_appending.then_some(0);
                let symbols = own.into_iter().chain(frames.relation.symbols()).chain([0]);
                let descs = batch.columns().iter().zip(symbols);
                let descs: Vec<_> = descs
                    .map(|(desc, symbols)| ColumnDesc { symbols, ..*desc })
                    .collect();
                for (row, &id) in read(&descs, ids.len()).iter().zip(&ids) {
                    let own = own.map(|_| long(id as i64)).into_iter().collect();
                    let expected = [own, frames.row(id), vec![long(id as i64 + 7)]].concat();
                    assert!(*row == expected, "{row:?} {expected:?}");
                }
            }
        }
    }

    #[test]
    fn the_caller_reads_each_row_of_a_frame_once() {
        let tas = TestAllocatorState::new();
        let mut fetch = RowFetch::new(false, None, &tas.allocator());
        let id = |frame: u64, row: u64| frame << ROW_BITS | row;
        let ids = [id(7, 9), id(0, 4), id(7, 2), id(7, 9), id(9, 0), id(7, 3)];
        add(&mut fetch, &ids).unwrap();
        fetch.begin().unwrap();
        let expected = [
            FrameRows { frame: 0, first: 0, rows: 1 },
            FrameRows { frame: 7, first: 1, rows: 3 },
            FrameRows { frame: 9, first: 4, rows: 1 },
        ];
        assert_eq!(fetch.frames(), expected);
        let take = |place, start, end| fetch.take(place, start, end).map(Vec::from_iter);
        assert_eq!(take(1, 0, 1 << ROW_BITS).unwrap(), [2, 3, 9]);
        assert_eq!(take(1, 2, 9).unwrap(), [0, 1]);
        assert_eq!(take(3, 5, 10).unwrap(), [4]);
        for (place, start, end) in [(1, 3, 9), (5, 0, 9), (1, 0, (1 << ROW_BITS) + 1), (1, 2, 1)] {
            let error = take(place, start, end).unwrap_err().to_string();
            assert!(
                error.contains(&format!("no rows {start}..{end} from {place} of 5")),
                "{error}"
            );
        }
    }

    #[test]
    fn the_texts_of_a_read_take_one_chunk() {
        let rng = &mut StdRng::seed_from_u64(test_seed());
        // the allocations of a read of 2_000 rows in `parts`, with texts of `sizes`
        let mut allocations = |parts: usize, sizes: Range<usize>| {
            let lines = (0..2_000).map(|_| {
                let size = rng.random_range(sizes.clone());
                vec![(size > 0).then(|| vec![b'a'; size])]
            });
            let lines: Vec<Row> = lines.collect();
            let relation = Relation::new(vec![SqlType::VARCHAR], lines.clone(), 1, rng);
            let tas = TestAllocatorState::new();
            let mut fetch = RowFetch::new(false, None, &tas.allocator());
            let mut batch = RowBatch::new(&tas.allocator());
            add(&mut fetch, &Vec::from_iter(0..2_000)).unwrap();
            fetch.begin().unwrap();
            let before = tas.malloc_count();
            for places in (0..2_000).step_by(2_000 / parts) {
                let places = places..places + 2_000 / parts;
                let columns = relation.batch(&lines[places.clone()], rng);
                // SAFETY: the columns have the rows.
                unsafe { fetch.read(places, &columns.descs, Texts::Now, &mut batch) }.unwrap();
                columns.end();
            }
            assert!(read(batch.columns(), 2_000) == lines);
            tas.malloc_count() - before
        };
        let without_texts = allocations(1, 0..1);
        // the chunk and the list of the chunks
        assert_eq!(allocations(1, 1..200), without_texts + 2);
        // chunks that grow by half
        let of_parts = allocations(100, 1..200) - without_texts;
        assert!(of_parts <= 18, "{of_parts}");
    }

    #[test]
    fn a_fetch_refuses_rows_that_it_does_not_have() {
        let tas = TestAllocatorState::new();
        let mut fetch = RowFetch::new(false, None, &tas.allocator());
        let mut batch = RowBatch::new(&tas.allocator());
        add(&mut fetch, &[1, 2]).unwrap();
        let error = add(&mut fetch, &[0; BATCH_ROWS - 1]).unwrap_err();
        assert!(error.to_string().contains("a fetch of 2049 rows"));
        // SAFETY: the ids are there.
        let error = unsafe { fetch.add(&longs(&[3]), 1) }.unwrap_err();
        assert!(error.to_string().contains("holds no numbers of rows"));
        fetch.begin().unwrap();
        let data = [5u64, 6];
        let column = longs(&data);
        let mut fail = |places: Range<usize>, columns: &[ColumnDesc]| {
            // SAFETY: the column is there.
            let result = unsafe { fetch.read(places, columns, Texts::Now, &mut batch) };
            result.unwrap_err().to_string()
        };
        assert!(fail(0..3, &[column]).contains("a read of 1 columns of the rows 0..3 of 2"));
        assert!(fail(1..1, &[column]).contains("a read of 1 columns of the rows 1..1 of 2"));
        let short = ColumnDesc { data_size: 8, ..column };
        assert!(fail(0..2, &[short]).contains("column 0 has no physical row 1"));
        let empty = ColumnDesc { data: 0, ..column };
        assert!(fail(0..2, &[empty]).contains("column 0 has no data"));
        let text = ColumnDesc { layout: layout::STRING, ..column };
        assert!(fail(0..2, &[text]).contains("holds no LONG"));
        // reading the first row advances the expected start; subsequent reads must match the schema
        // SAFETY: the column holds 2 rows.
        unsafe { fetch.read(0..1, &[column], Texts::Now, &mut batch) }.unwrap();
        let err = unsafe { fetch.read(1..2, &[], Texts::Now, &mut batch) }
            .unwrap_err()
            .to_string();
        assert!(err.contains("a read of 0 columns of the rows 1..2 of 2 with 1"));
        let int = ColumnDesc { ty: SqlType::INT.code(), ..column };
        let err = unsafe { fetch.read(1..2, &[int], Texts::Now, &mut batch) }
            .unwrap_err()
            .to_string();
        assert!(err.contains("column 0 is a INT, not a LONG"));

        let mut fetch = RowFetch::new(true, None, &tas.allocator());
        add(&mut fetch, &[1, 2]).unwrap();
        fetch.begin().unwrap();
        begin_with_ids(&mut batch, &[1, 2, 3]);
        // SAFETY: the column is there.
        let error = unsafe { fetch.read(0..2, &[column], Texts::Now, &mut batch) }.unwrap_err();
        assert!(error
            .to_string()
            .contains("a fetch of 2 rows for a batch of 3"));
    }

    #[test]
    fn a_fetch_leaves_nothing_behind_at_any_memory_limit() {
        let rng = &mut StdRng::seed_from_u64(test_seed());
        let frames = Frames::new(300, 40, rng);
        let ids = frames.ids(200, rng);
        let seed = rng.random();
        breach_everywhere(|tas| {
            let rng = &mut StdRng::seed_from_u64(seed);
            let mut fetch = RowFetch::new(false, Some(7), &tas.allocator());
            let mut batch = RowBatch::new(&tas.allocator());
            frames.read(&mut fetch, &ids, &mut batch, rng)
        });
    }

    #[cfg(feature = "jni-exports")]
    #[test]
    fn the_entry_points_read_rows() {
        use crate::kernel::boundary::failure_message;
        use crate::kernel::fixtures::calls::{address, rows_of, FAILED_CALL};
        use crate::kernel::held::{
            qdb_batch_create, qdb_batch_destroy, TablePagesDesc, TypedColumn,
        };
        use crate::kernel::row_store::fetch_ffi::*;

        let tas = TestAllocatorState::new();
        let allocator = &raw const *Box::leak(Box::new(tas.allocator()));
        let fetch = address(qdb_row_fetch_create(allocator, 0, 1, 100));
        let batch = address(qdb_batch_create(allocator));
        let ids = [3 << ROW_BITS | 9, 5 << ROW_BITS, 3 << ROW_BITS | 8];
        assert_eq!(qdb_row_fetch_add(fetch, &row_ids(&ids), 3), 0);
        // SAFETY: the handle is the address of the description.
        let desc = || unsafe { *fetch.cast::<RowFetchDesc>() };
        assert_eq!((desc().first_frame, desc().last_frame), (3, 5));
        let more = [2 << ROW_BITS | 7];
        assert_eq!(qdb_row_fetch_add(fetch, &row_ids(&more), 0), 0);
        assert_eq!((desc().first_frame, desc().last_frame), (3, 5));
        assert_eq!(qdb_row_fetch_begin(fetch), 0);
        let desc = desc();
        assert_eq!(desc.frame_count, 2);
        assert!((1..tas.rss_mem_used() as u64).contains(&desc.allocated));
        // SAFETY: the description has the frames and the ids.
        let first = unsafe {
            (
                *(desc.frames as *const FrameRows),
                *(desc.ids as *const u64),
            )
        };
        assert_eq!(first, (FrameRows { frame: 3, first: 0, rows: 2 }, ids[2]));
        let (mut near, mut far) = ([-1i32; 2], [-1i64; 2]);
        let (ints, wide) = (near.as_mut_ptr().cast(), far.as_mut_ptr().cast());
        assert_eq!(qdb_row_fetch_take(fetch, 0, 8, 100, ints, 2, 1), 2);
        assert_eq!(qdb_row_fetch_take(fetch, 0, 0, 100, wide, 2, 0), 2);
        assert_eq!((near, far), ([0, 1], [8, 9]));
        assert_eq!(
            qdb_row_fetch_take(fetch, 0, 0, 100, wide, 1, 0),
            FAILED_CALL
        );
        assert_eq!(
            failure_message(),
            "native row fetch: 2 rows of 0..100 do not fit in 1"
        );
        let data = [80u64, 90];
        let column = longs(&data);
        let absent = ColumnDesc { ty: column.ty, ..ColumnDesc::default() };
        assert_eq!(qdb_row_fetch_read(fetch, 0, 2, &column, 1, 0, batch), 0);
        assert_eq!(qdb_row_fetch_read(fetch, 2, 1, &absent, 1, 1, batch), 0);
        let row = |value: i64, id: u64| vec![long(value), long(id as i64 + 100)];
        let rows = [row(90, ids[0]), row(i64::MIN, ids[1]), row(80, ids[2])];
        assert_eq!(rows_of(batch), rows);

        // the same rows of pages that are all there: of four frames with a column each
        let (pages, sizes) = ([0, 0, 0, data.as_ptr() as u64 - 64], [0, 0, 0, 80]);
        let column = TypedColumn { column: 0, ty: column.ty };
        let pages = TablePagesDesc::of([&pages, &sizes, &[0; 4], &[0; 4]], 1, &column);
        let ids = [ids[0], ids[2]];
        // those of one batch say nothing of the next one, and those of one call go with the others
        assert_eq!(qdb_row_fetch_add(fetch, &row_ids(&ids[..1]), 1), 0);
        assert_eq!(qdb_row_fetch_add(fetch, &row_ids(&ids[1..]), 1), 0);
        // SAFETY: as above.
        let desc = unsafe { *fetch.cast::<RowFetchDesc>() };
        assert_eq!((desc.first_frame, desc.last_frame), (3, 3));
        assert_eq!(qdb_row_fetch_read_pages(fetch, &pages, batch), 0);
        assert_eq!(rows_of(batch), [row(90, ids[0]), row(80, ids[1])]);
        // renew with zero excess keeps capacity while clearing pending rows
        assert_eq!(qdb_row_fetch_add(fetch, &row_ids(&ids[..1]), 1), 0);
        assert_eq!(qdb_row_fetch_renew(fetch, 0), 0);
        // SAFETY: as above.
        let desc = unsafe { *fetch.cast::<RowFetchDesc>() };
        assert_eq!(
            (desc.frame_count, desc.first_frame, desc.last_frame),
            (0, 0, 0)
        );
        assert!(desc.allocated > 0);
        assert_eq!(qdb_row_fetch_add(fetch, &row_ids(&ids[1..]), 1), 0);
        assert_eq!(qdb_row_fetch_read_pages(fetch, &pages, batch), 0);
        assert_eq!(rows_of(batch), [row(80, ids[1])]);

        // renew with large excess frees every list and still accepts the next batch
        assert_eq!(qdb_row_fetch_renew(fetch, i64::MAX), 0);
        // SAFETY: as above.
        let desc = unsafe { *fetch.cast::<RowFetchDesc>() };
        assert_eq!(desc.allocated, 0);
        assert_eq!(qdb_row_fetch_renew(fetch, -1), FAILED_CALL);
        assert_eq!(qdb_row_fetch_renew(fetch, i64::MIN), FAILED_CALL);
        assert_eq!(qdb_row_fetch_renew(std::ptr::null_mut(), 0), FAILED_CALL);
        assert_eq!(qdb_row_fetch_add(fetch, &row_ids(&ids), 2), 0);
        assert_eq!(qdb_row_fetch_read_pages(fetch, &pages, batch), 0);
        assert_eq!(rows_of(batch), [row(90, ids[0]), row(80, ids[1])]);

        qdb_row_fetch_destroy(fetch);
        qdb_batch_destroy(batch);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn renew_reuses_or_frees_lists_and_clears_pending_rows() {
        let rng = &mut StdRng::seed_from_u64(test_seed());
        let frames = Frames::new(400, 50, rng);
        let tas = TestAllocatorState::new();
        let mut fetch = RowFetch::new(false, Some(7), &tas.allocator());
        let mut batch = RowBatch::new(&tas.allocator());
        let first = frames.ids(120, rng);
        frames.read(&mut fetch, &first, &mut batch, rng).unwrap();
        let peak_allocated = fetch.desc.allocated;
        assert!(peak_allocated > 0);

        // Partial batch abandoned before read: renew(0) clears pending state without freeing lists.
        let abandoned = frames.ids(80, rng);
        add(&mut fetch, &abandoned).unwrap();
        fetch.begin().unwrap();
        let mut excess = Excess::new(0);
        fetch.renew(&mut excess);
        assert_eq!(fetch.count, 0);
        assert_eq!(fetch.unique, 0);
        assert_eq!(fetch.desc.frame_count, 0);
        assert_eq!(fetch.desc.first_frame, 0);
        assert_eq!(fetch.desc.last_frame, 0);
        assert!(fetch.desc.allocated >= peak_allocated);

        // Next batch of <= size reuses the fetch's kept buffers with zero fetch allocations.
        let next = frames.ids(60, rng);
        let rss_before = tas.rss_mem_used();
        frames.read(&mut fetch, &next, &mut batch, rng).unwrap();
        assert_eq!(batch.rows(), next.len());
        let symbols = frames.relation.symbols().into_iter().chain([0]);
        let descs: Vec<_> = batch
            .columns()
            .iter()
            .zip(symbols)
            .map(|(desc, symbols)| ColumnDesc { symbols, ..*desc })
            .collect();
        for (row, &id) in read(&descs, next.len()).iter().zip(&next) {
            let expected = [frames.row(id), vec![long(id as i64 + 7)]].concat();
            assert!(*row == expected, "{row:?} {expected:?}");
        }
        assert!(tas.rss_mem_used() >= rss_before);

        // Renew with full excess drops all internal lists and leaves zero allocated bytes.
        let mut excess = Excess::new(usize::MAX);
        fetch.renew(&mut excess);
        assert_eq!(fetch.desc.allocated, 0);
        assert_eq!(fetch.added.capacity(), 0);
        assert_eq!(fetch.frames.capacity(), 0);
        assert_eq!(fetch.entries.capacity(), 0);
        assert_eq!(fetch.scratch.allocated(), 0);

        // Fetch remains usable after full shrink.
        let after = frames.ids(40, rng);
        frames.read(&mut fetch, &after, &mut batch, rng).unwrap();
        assert_eq!(batch.rows(), after.len());
        let symbols = frames.relation.symbols().into_iter().chain([0]);
        let descs: Vec<_> = batch
            .columns()
            .iter()
            .zip(symbols)
            .map(|(desc, symbols)| ColumnDesc { symbols, ..*desc })
            .collect();
        for (row, &id) in read(&descs, after.len()).iter().zip(&after) {
            let expected = [frames.row(id), vec![long(id as i64 + 7)]].concat();
            assert!(*row == expected, "{row:?} {expected:?}");
        }
    }

    #[test]
    fn allocated_matches_actual_bytes_across_partial_renew() {
        let tas = TestAllocatorState::new();
        let mut fetch = RowFetch::new(false, None, &tas.allocator());
        // Enough non-monotonic ids so sort_run allocates both scratch.entries and scratch.room.
        let ids: Vec<u64> = (0..1_024u64)
            .map(|i| {
                let frame = ((i * 37) % 128) << ROW_BITS;
                frame | ((i * 13) % 64)
            })
            .collect();
        add(&mut fetch, &ids).unwrap();
        assert_eq!(fetch.desc.allocated as usize, tas.rss_mem_used());
        fetch.begin().unwrap();
        assert!(fetch.scratch.allocated() > 0);
        assert_eq!(fetch.desc.allocated as usize, tas.rss_mem_used());

        // Partial excess drops earlier buffers while leaving later ones (e.g., entries/scratch) intact.
        let added_bytes = fetch.added.capacity() * size_of::<u64>();
        let frames_bytes = fetch.frames.capacity() * size_of::<FrameRows>();
        let entries_bytes = fetch.entries.capacity() * size_of::<Fixed<1>>();
        assert!(added_bytes > 0 && frames_bytes > 0 && entries_bytes > 0);

        let mut excess = Excess::new(added_bytes + frames_bytes);
        fetch.renew(&mut excess);
        assert_eq!(fetch.added.capacity(), 0);
        assert_eq!(fetch.frames.capacity(), 0);
        assert!(fetch.entries.capacity() > 0 || fetch.scratch.allocated() > 0);
        assert_eq!(fetch.desc.allocated as usize, tas.rss_mem_used());

        // Drop entries next while keeping scratch.
        let mut excess = Excess::new(entries_bytes);
        fetch.renew(&mut excess);
        assert_eq!(fetch.entries.capacity(), 0);
        assert!(fetch.scratch.allocated() > 0);
        assert_eq!(fetch.desc.allocated as usize, tas.rss_mem_used());
        assert_eq!(fetch.desc.allocated as usize, fetch.scratch.allocated());

        // Drop the rest.
        let mut excess = Excess::new(usize::MAX);
        fetch.renew(&mut excess);
        assert_eq!(fetch.desc.allocated, 0);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn enforces_contiguous_places_without_mutating_batch() {
        let tas = TestAllocatorState::new();
        let mut fetch = RowFetch::new(false, None, &tas.allocator());
        let mut batch = RowBatch::new(&tas.allocator());
        add(&mut fetch, &[10, 20, 30, 40]).unwrap();
        fetch.begin().unwrap();
        let data = [100u64, 200, 300, 400];
        let col_all = longs(&data);
        let col_two = longs(&data[..2]);
        let col_tail = longs(&data[2..]);

        // Initial read not starting at 0 is rejected without mutating batch.
        // SAFETY: columns hold valid memory.
        unsafe {
            assert!(fetch
                .read(1..2, &[col_all], Texts::Now, &mut batch)
                .is_err());
            assert_eq!(batch.rows(), 0);
            assert!(batch.columns().is_empty());

            // Valid first chunk 0..2 advances expected_start to 2.
            fetch
                .read(0..2, &[col_two], Texts::Now, &mut batch)
                .unwrap();

            // Gap (3..4), overlap (1..3), repeat (0..2), empty (2..2), past-end (2..5) all fail.
            for bad in [3..4, 1..3, 0..2, 2..2, 2..5] {
                assert!(
                    fetch
                        .read(bad.clone(), &[col_all], Texts::Now, &mut batch)
                        .is_err(),
                    "expected rejection for {bad:?}"
                );
            }

            // Contiguous remaining chunk 2..4 completes the batch with exact values.
            fetch
                .read(2..4, &[col_tail], Texts::Now, &mut batch)
                .unwrap();
        }
        assert_eq!(batch.rows(), 4);
        let rows = read(batch.columns(), 4);
        assert_eq!(
            rows,
            vec![
                vec![long(100)],
                vec![long(200)],
                vec![long(300)],
                vec![long(400)]
            ]
        );
        drop((batch, fetch));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
