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

//! Rows that a kernel does not copy, as they stay in the pages of their table.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{layout, load_apart, load_apart_fixed, ColumnDesc, Data, Page};
use crate::kernel::expr::types::SqlType;
use crate::kernel::row_store::RowBatch;
use crate::kernel::BATCH_ROWS;
use std::mem::MaybeUninit;

/// Direct-indexed frame span threshold on the stack before falling back to sparse hashing.
const DIRECT_FRAME_SPAN: usize = BATCH_ROWS;
/// Open-addressed table size for batches whose referenced frames span more than
/// [`DIRECT_FRAME_SPAN`] (load factor <= 50% for `<= BATCH_ROWS` rows).
const SPARSE_TABLE_SIZE: usize = BATCH_ROWS * 2;

/// The bits of the id of a row that tell its place in its frame, as in `Rows` in Java. The
/// others tell the frame.
pub(super) const ROW_BITS: u32 = 44;

/// The pages of the frames of a scan. Each list has the columns of the first frame, then those
/// of the second, and so on.
#[derive(Copy, Clone)]
pub struct TablePages<'a> {
    /// The address of the page of each column, or 0 where the column is NULL in the frame.
    pub data: &'a [u64],
    pub data_sizes: &'a [u64],
    /// The address of the page of the entries, for a column of values that vary in size.
    pub aux: &'a [u64],
    pub aux_sizes: &'a [u64],
    /// The columns of a frame.
    pub stride: usize,
}

/// The frame of a row, which has 20 bits.
#[inline(always)]
pub(super) fn frame_of(row: u64) -> i32 {
    (row >> ROW_BITS) as i32
}

/// The frame of a row, and its place there.
#[inline(always)]
pub fn split_id(row: u64) -> (usize, usize) {
    (
        frame_of(row) as usize,
        (row & ((1 << ROW_BITS) - 1)) as usize,
    )
}

impl TablePages<'_> {
    /// Adds `columns`, each its place in the lists and its type, of the rows with the ids
    /// `rows`, at most [`BATCH_ROWS`], to `batch`. Where all rows lie in one frame, the columns
    /// of the batch are the pages, and no value is read. Otherwise they are copies, but for the
    /// bytes of a VARCHAR.
    ///
    /// A copy of a value of 8 bytes takes 8 instructions on x86, where 6 are the least: the page,
    /// the place in it and the value are loads, the last one from anywhere. The other two find out
    /// whether the frame has the column. A row takes 5 more for all its columns, in vectors.
    ///
    /// # Safety
    /// The pages hold the rows, and stay as they are for as long as the batch is read.
    pub unsafe fn gather(
        &self,
        columns: impl ExactSizeIterator<Item = (usize, SqlType)>,
        rows: &[u64],
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let (Some(&first), 1..=BATCH_ROWS) = (rows.first(), rows.len()) else {
            return Err(KernelError::invalid(format!(
                "a read of {} rows",
                rows.len()
            )));
        };
        // where the lists have the frame of each row, and the place of the row in the frame,
        // which a batch counts with 32 bits
        let count = rows.len();
        let mut frames_buf = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        let mut places_buf = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        let frames: &mut [u32] = frames_buf[..count].write_filled(0);
        let places: &mut [u32] = places_buf[..count].write_filled(0);
        const ROW_MASK: u64 = (1u64 << ROW_BITS) - 1;
        let first = frame_of(first) as u32;
        let (mut min_frame, mut max_frame, mut differing, mut max_place) =
            (first, first, 0u32, 0u64);
        for ((frame_out, place_out), &row) in frames.iter_mut().zip(places.iter_mut()).zip(rows) {
            let row_place = row & ROW_MASK;
            max_place = max_place.max(row_place);
            let frame = frame_of(row) as u32;
            min_frame = min_frame.min(frame);
            max_frame = max_frame.max(frame);
            differing |= frame ^ first;
            *frame_out = frame;
            *place_out = row_place as u32;
        }
        let entries = (max_frame as usize + 1).saturating_mul(self.stride);
        let lists = [self.data, self.data_sizes, self.aux, self.aux_sizes];
        if lists.iter().any(|list| list.len() < entries) || entries > u32::MAX as usize {
            return Err(KernelError::invalid(format!(
                "there is no frame {max_frame}"
            )));
        }
        if max_place > i32::MAX as u64 {
            return Err(KernelError::invalid(format!(
                "row {max_place} exceeds 32-bit frame row index"
            )));
        }
        let is_one_frame = differing == 0;
        if is_one_frame {
            batch.list_rows(places.iter().copied())?;
            batch.reserve(columns.len())?;
            let frame_start = first as usize * self.stride;
            for (column, ty) in columns {
                if column >= self.stride {
                    return Err(KernelError::invalid(format!(
                        "no frame has column {column}"
                    )));
                }
                // SAFETY: the lists have the pages of every frame; the rest is forwarded to the caller.
                unsafe { batch.select(&self.describe(frame_start + column, ty)) }?;
            }
            return Ok(());
        }
        // Compact the distinct referenced frames of this batch into `0..distinct` and track the
        // maximum physical row referenced in each frame so each fixed-width column validates
        // bounds once per referenced frame instead of once per value.
        let mut slots_buf = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        let mut slot_starts_buf = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        let mut slot_max_buf = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        let slots: &mut [u16] = slots_buf[..count].write_filled(0);
        let slot_starts: &mut [u32] = slot_starts_buf[..count].write_filled(0);
        let slot_max: &mut [u32] = slot_max_buf[..count].write_filled(0);
        let span = (max_frame - min_frame) as usize + 1;
        let distinct = if span <= DIRECT_FRAME_SPAN {
            let mut map_buf = [const { MaybeUninit::uninit() }; DIRECT_FRAME_SPAN];
            let map: &mut [u16] = map_buf[..span].write_filled(u16::MAX);
            let mut distinct = 0usize;
            for ((slot_out, &frame), &place) in
                slots.iter_mut().zip(frames.iter()).zip(places.iter())
            {
                let rel = (frame - min_frame) as usize;
                let existing = map[rel];
                if existing == u16::MAX {
                    let s = distinct;
                    map[rel] = s as u16;
                    slot_starts[s] = (frame as usize * self.stride) as u32;
                    slot_max[s] = place;
                    *slot_out = s as u16;
                    distinct += 1;
                } else {
                    let s = existing as usize;
                    if place > slot_max[s] {
                        slot_max[s] = place;
                    }
                    *slot_out = existing;
                }
            }
            distinct
        } else {
            map_sparse_frames(frames, places, self.stride, slots, slot_starts, slot_max)
        };
        let slot_starts = &slot_starts[..distinct];
        let slot_max = &slot_max[..distinct];
        let mut bases_buf = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        batch.reserve(columns.len())?;
        for (column, ty) in columns {
            if column >= self.stride {
                return Err(KernelError::invalid(format!(
                    "no frame has column {column}"
                )));
            }
            // SAFETY: the lists have the pages of every frame, `slots[i] < distinct`, and the
            // fast path verifies every referenced frame's base and `(max_place + 1) * width`
            // bounds without overflow or address wrap before reading.
            unsafe {
                batch.compute(ty, 0, |vector, _| {
                    let out = vector.with_room(count)?;
                    if !ty.is_variable() {
                        let width = out.width() as u64;
                        if width > 0 {
                            let bases: &mut [u64] = bases_buf[..distinct].write_filled(0);
                            let mut is_all_valid = true;
                            for ((base_out, &start), &max_p) in
                                bases.iter_mut().zip(slot_starts).zip(slot_max)
                            {
                                let entry = start as usize + column;
                                let (addr, size) = (
                                    *self.data.get_unchecked(entry),
                                    *self.data_sizes.get_unchecked(entry),
                                );
                                let is_in_bounds = addr != 0
                                    && (max_p as u64)
                                        .checked_add(1)
                                        .and_then(|n| n.checked_mul(width))
                                        .is_some_and(|end| {
                                            end <= size
                                                && end <= isize::MAX as u64
                                                && addr.checked_add(end).is_some()
                                        });
                                if !is_in_bounds {
                                    is_all_valid = false;
                                    break;
                                }
                                *base_out = addr;
                            }
                            if is_all_valid {
                                return load_apart_fixed(ty, slots, places, bases, out);
                            }
                        }
                    }
                    let at = |row: usize| {
                        let start = *slot_starts.get_unchecked(*slots.get_unchecked(row) as usize);
                        (
                            self.page(start as usize + column),
                            *places.get_unchecked(row) as usize,
                        )
                    };
                    load_apart(ty, count, at, out)
                })?;
            }
        }
        Ok(())
    }

    /// # Safety
    /// The lists have the entry.
    #[inline(always)]
    unsafe fn page(&self, entry: usize) -> Page {
        // SAFETY: forwarded to the caller.
        unsafe {
            Page {
                data: Data {
                    address: *self.data.get_unchecked(entry),
                    size: *self.data_sizes.get_unchecked(entry),
                },
                aux: *self.aux.get_unchecked(entry),
                aux_size: *self.aux_sizes.get_unchecked(entry),
            }
        }
    }

    /// The page of a column as a column of a batch.
    ///
    /// # Safety
    /// As for [`TablePages::page`].
    unsafe fn describe(&self, entry: usize, ty: SqlType) -> ColumnDesc {
        // SAFETY: forwarded to the caller.
        let page = unsafe { self.page(entry) };
        let layout = layout::of(ty);
        let address = if layout == layout::FIXED {
            page.data.address
        } else {
            page.aux
        };
        if address == 0 {
            // every row reads the one value there is, NULL
            return ColumnDesc {
                layout: layout::ABSENT,
                ty: ty.code(),
                ..ColumnDesc::default()
            };
        }
        ColumnDesc {
            layout,
            ty: ty.code(),
            data: page.data.address,
            data_size: page.data.size,
            aux: page.aux,
            aux_size: page.aux_size,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }
}

/// Maps arbitrary sparse frame indices of a batch (`<= BATCH_ROWS` rows) into dense slot indices
/// `0..distinct` via an open-addressed stack table, tracking each frame's maximum referenced row.
#[cold]
#[inline(never)]
fn map_sparse_frames(
    frames: &[u32],
    places: &[u32],
    stride: usize,
    slots: &mut [u16],
    slot_starts: &mut [u32],
    slot_max: &mut [u32],
) -> usize {
    debug_assert!(frames.len() <= BATCH_ROWS);
    const MASK: usize = SPARSE_TABLE_SIZE - 1;
    let mut keys = [u32::MAX; SPARSE_TABLE_SIZE];
    let mut vals = [0u16; SPARSE_TABLE_SIZE];
    let mut distinct = 0usize;
    for ((slot_out, &frame), &place) in slots.iter_mut().zip(frames).zip(places) {
        debug_assert!(frame != u32::MAX);
        let mut h = (frame.wrapping_mul(0x9E37_79B1) >> 20) as usize & MASK;
        loop {
            let k = keys[h];
            if k == frame {
                let s = vals[h] as usize;
                if place > slot_max[s] {
                    slot_max[s] = place;
                }
                *slot_out = vals[h];
                break;
            }
            if k == u32::MAX {
                let s = distinct;
                keys[h] = frame;
                vals[h] = s as u16;
                slot_starts[s] = (frame as usize * stride) as u32;
                slot_max[s] = place;
                *slot_out = s as u16;
                distinct += 1;
                break;
            }
            h = (h + 1) & MASK;
        }
    }
    distinct
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::layouts::Column;
    use crate::kernel::expr::types::tag;
    use crate::kernel::fixtures::*;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// The rows of a relation in the pages of the frames of a scan. In some of them a column
    /// has no page.
    struct Frames {
        /// The rows as the scan reads them, and the id of each.
        rows: Vec<Row>,
        ids: Vec<u64>,
        /// The place of the page of each column, which are not in the order of the relation.
        places: Vec<usize>,
        lists: [Vec<u64>; 4],
        _memory: Vec<Column>,
    }

    impl Frames {
        fn new(relation: &Relation, most_rows: usize, rng: &mut StdRng) -> Self {
            let stride = relation.types.len() + 1;
            let first = rng.random_range(0..stride);
            let places = (0..stride - 1).map(|at| (first + at) % stride).collect();
            let mut frames = Self {
                rows: vec![],
                ids: vec![],
                places,
                lists: Default::default(),
                _memory: vec![],
            };
            for (frame, rows) in (0..).zip(cut(relation.rows.len(), most_rows, rng)) {
                let from = frames.lists[0].len();
                frames
                    .lists
                    .iter_mut()
                    .for_each(|list| list.resize(from + stride, 0));
                frames
                    .ids
                    .extend((0..rows.len() as u64).map(|row| frame << ROW_BITS | row));
                let mut lines = relation.rows[rows].to_vec();
                for (at, &ty) in relation.types.iter().enumerate() {
                    if rng.random_bool(0.2) {
                        lines.iter_mut().for_each(|line| line[at] = null_of(ty));
                        continue;
                    }
                    let cells: Vec<Cell> = lines.iter().map(|line| line[at].clone()).collect();
                    let column = match ty.tag() {
                        tag::VARCHAR => Column::varchar(&cells),
                        _ => column_of(ty, &cells, relation.dictionaries[at].as_ref(), rng),
                    };
                    let desc = column.desc();
                    let page = [desc.data, desc.data_size, desc.aux, desc.aux_size];
                    for (list, value) in frames.lists.iter_mut().zip(page) {
                        list[from + frames.places[at]] = value;
                    }
                    frames._memory.push(column);
                }
                frames.rows.extend(lines);
            }
            frames
        }

        fn pages(&self) -> TablePages<'_> {
            let [data, data_sizes, aux, aux_sizes] = &self.lists;
            let stride = self.places.len() + 1;
            TablePages { data, data_sizes, aux, aux_sizes, stride }
        }
    }

    #[test]
    fn rows_of_any_frames_come_from_their_pages() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        for run in 0..60 {
            let types = types();
            let rows = rng.random_range(1..3000);
            let lines = (0..rows)
                .map(|_| {
                    types
                        .iter()
                        .map(|&ty| value(ty, rng.random_range(0..40), true))
                        .collect()
                })
                .collect();
            let relation = Relation::new(types, lines, run, &mut rng);
            let frames = Frames::new(&relation, [1, 50, 5000][run as usize % 3], &mut rng);
            let tas = TestAllocatorState::new();
            let mut batch = RowBatch::new(&tas.allocator());
            for _ in 0..4 {
                let count = rng.random_range(1..=BATCH_ROWS);
                let picked: Vec<usize> = if rng.random() {
                    (0..count).map(|_| rng.random_range(0..rows)).collect()
                } else {
                    // of one frame, in no order
                    let row = rng.random_range(0..rows);
                    let frame = |row: usize| frames.ids[row] >> ROW_BITS;
                    let near: Vec<usize> = (0..rows)
                        .filter(|&other| frame(other) == frame(row))
                        .collect();
                    (0..count)
                        .map(|_| near[rng.random_range(0..near.len())])
                        .collect()
                };
                let ids: Vec<u64> = picked.iter().map(|&row| frames.ids[row]).collect();
                let columns = frames
                    .places
                    .iter()
                    .copied()
                    .zip(relation.types.iter().copied());
                batch.clear();
                // SAFETY: the frames have the rows, and outlive the batch.
                unsafe { frames.pages().gather(columns, &ids, &mut batch) }.unwrap();
                batch.end(count, None).unwrap();
                let symbols = relation.symbols();
                let descs = batch.columns().iter().zip(symbols);
                let descs: Vec<_> = descs
                    .map(|(desc, symbols)| ColumnDesc { symbols, ..*desc })
                    .collect();
                for (row, picked) in read(&descs, count).iter().zip(picked) {
                    assert!(
                        *row == frames.rows[picked],
                        "{row:?} {:?}",
                        frames.rows[picked]
                    );
                }
            }
        }
    }

    /// A batch makes room for all columns at once: for these, for a list of its rows and for the
    /// rows of that.
    #[test]
    fn columns_of_one_frame_take_room_once() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let lines = (0..10).map(|n| (0..9).map(|at| long(n * at)).collect());
        let relation = Relation::new(vec![SqlType::LONG; 9], lines.collect(), 0, &mut rng);
        let frames = Frames::new(&relation, 5000, &mut rng);
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        for _ in 0..2 {
            let columns = frames.places.iter().map(|&place| (place, SqlType::LONG));
            batch.clear();
            // SAFETY: the frames have the rows, and outlive the batch.
            unsafe {
                frames
                    .pages()
                    .gather(columns, &frames.ids[3..5], &mut batch)
            }
            .unwrap();
            batch.end(2, None).unwrap();
            assert_eq!(batch.columns().len(), 9);
            assert_eq!((tas.malloc_count(), tas.realloc_count()), (3, 0));
        }
    }

    #[test]
    fn rows_that_no_page_has_are_errors() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let lines = (0..10).map(|n| vec![long(n)]).collect();
        let relation = Relation::new(vec![SqlType::LONG], lines, 0, &mut rng);
        let frames = Frames::new(&relation, 3, &mut rng);
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let last = frames.ids[9];
        let mut fail = |column: usize, rows: &[u64]| {
            let columns = std::iter::once((column, SqlType::LONG));
            // SAFETY: no page is read.
            let result = unsafe { frames.pages().gather(columns, rows, &mut batch) };
            result.unwrap_err().to_string()
        };
        assert!(fail(0, &[]).contains("a read of 0 rows"));
        assert!(fail(0, &[last; BATCH_ROWS + 1]).contains("a read of 2049 rows"));
        assert!(fail(2, &[last]).contains("no frame has column 2"));
        let next = last + (1 << ROW_BITS);
        for rows in [[0, next], [next, 0], [next, next], [u64::MAX, u64::MAX]] {
            assert!(fail(0, &rows).contains("there is no frame"));
        }
    }

    #[test]
    fn an_entry_that_points_outside_its_page_is_an_error() {
        let text = |text: &str| Some(text.as_bytes().to_vec());
        let long_text = text("a text that lies in the data");
        let mut column = Column::varchar(&[text("a"), long_text]);
        column.aux[3] += 1 << 16;
        let desc = column.desc();
        let (data, aux) = ([desc.data; 2], [desc.aux; 2]);
        let sizes = ([desc.data_size; 2], [desc.aux_size; 2]);
        let pages = TablePages {
            data: &data,
            data_sizes: &sizes.0,
            aux: &aux,
            aux_sizes: &sizes.1,
            stride: 1,
        };
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        for (row, is_malformed) in [(0, false), (1, true)] {
            let columns = std::iter::once((0, SqlType::VARCHAR));
            // SAFETY: the pages have both rows.
            let result = unsafe { pages.gather(columns, &[row, 1 << ROW_BITS], &mut batch) };
            assert_eq!(result.is_err(), is_malformed, "row {row}");
        }
    }

    #[test]
    fn rejects_row_indices_above_i32_max() {
        let mut rng = StdRng::seed_from_u64(1);
        let lines = (0..6).map(|n| vec![long(n)]).collect();
        let relation = Relation::new(vec![SqlType::LONG], lines, 0, &mut rng);
        let frames = Frames::new(&relation, 3, &mut rng);
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        for bad_place in [i32::MAX as u64 + 1, 1u64 << 32, (1u64 << ROW_BITS) - 1] {
            // Single-frame and multi-frame paths must both reject > i32::MAX row indices.
            for rows in [vec![bad_place], vec![0, (1u64 << ROW_BITS) | bad_place]] {
                batch.clear();
                let columns = std::iter::once((0, SqlType::LONG));
                // SAFETY: rejected before accessing page memory.
                let err = unsafe { frames.pages().gather(columns, &rows, &mut batch) }.unwrap_err();
                assert!(
                    err.message().contains("exceeds 32-bit frame row index"),
                    "bad_place={bad_place}: {}",
                    err.message()
                );
            }
        }
        drop(batch);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn gather_rejects_oob_fixed_and_variable_rows_across_frames() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());

        // 1. Fixed-width LONG column: frame 0 has 2 rows (16 bytes), frame 1 has 1 row (8 bytes).
        let f0 = [10i64, 20];
        let f1 = [30i64];
        let data = [f0.as_ptr() as u64, f1.as_ptr() as u64];
        let data_sizes = [16u64, 8u64];
        let aux = [0u64, 0u64];
        let aux_sizes = [0u64, 0u64];
        let pages = TablePages {
            data: &data,
            data_sizes: &data_sizes,
            aux: &aux,
            aux_sizes: &aux_sizes,
            stride: 1,
        };
        // Valid boundary read across both frames: frame 0 row 1, frame 1 row 0.
        batch.clear();
        unsafe {
            pages.gather(
                std::iter::once((0, SqlType::LONG)),
                &[1, 1 << ROW_BITS],
                &mut batch,
            )
        }
        .unwrap();
        // OOB physical row on frame 1 (row 1 needs 16 bytes, only 8 exist).
        batch.clear();
        let err = unsafe {
            pages.gather(
                std::iter::once((0, SqlType::LONG)),
                &[0, (1 << ROW_BITS) | 1],
                &mut batch,
            )
        }
        .unwrap_err();
        assert!(err.message().contains("outside its"), "{}", err.message());
        // OOB physical row on frame 0 (row 2 needs 24 bytes, only 16 exist).
        batch.clear();
        let err = unsafe {
            pages.gather(
                std::iter::once((0, SqlType::LONG)),
                &[2, 1 << ROW_BITS],
                &mut batch,
            )
        }
        .unwrap_err();
        assert!(err.message().contains("outside its"), "{}", err.message());

        // 2. Variable-width VARCHAR, STRING, BINARY, and ARRAY columns: OOB aux physical row across frames.
        let text = |s: &str| Some(s.as_bytes().to_vec());
        let varchar_col = Column::varchar(&[text("a"), text("bb")]);
        let string_col = Column::strings(&[text("a"), text("bb")]);
        let binary_col = Column::binary(&[Some(b"xy".to_vec()), Some(b"z".to_vec())]);
        let array_ty = SqlType::double_array(1);
        let array_col = Column::arrays(&[Some(vec![1.0f64]), Some(vec![2.0f64])], array_ty);
        for (ty, col) in [
            (SqlType::VARCHAR, &varchar_col),
            (SqlType::STRING, &string_col),
            (SqlType::BINARY, &binary_col),
            (array_ty, &array_col),
        ] {
            let desc = col.desc();
            // Frame 0 has 2 valid entries, frame 1 has truncated aux_size (1 entry only).
            let one_entry_aux = desc.aux_size / 2;
            let v_data = [desc.data, desc.data];
            let v_data_sizes = [desc.data_size, desc.data_size];
            let v_aux = [desc.aux, desc.aux];
            let v_aux_sizes = [desc.aux_size, one_entry_aux];
            let v_pages = TablePages {
                data: &v_data,
                data_sizes: &v_data_sizes,
                aux: &v_aux,
                aux_sizes: &v_aux_sizes,
                stride: 1,
            };
            // Valid boundary across frames: frame 0 row 1 (in bounds), frame 1 row 0 (in bounds).
            batch.clear();
            unsafe { v_pages.gather(std::iter::once((0, ty)), &[1, 1 << ROW_BITS], &mut batch) }
                .unwrap();
            // OOB physical row 1 on frame 1 (needs 2 entries, aux_size has 1).
            batch.clear();
            let err = unsafe {
                v_pages.gather(
                    std::iter::once((0, ty)),
                    &[0, (1 << ROW_BITS) | 1],
                    &mut batch,
                )
            }
            .unwrap_err();
            assert!(
                err.message().contains("outside its"),
                "{ty}: {}",
                err.message()
            );
            // OOB physical row 2 on frame 0 (needs 3 entries, aux_size has 2).
            batch.clear();
            let err = unsafe {
                v_pages.gather(std::iter::once((0, ty)), &[2, 1 << ROW_BITS], &mut batch)
            }
            .unwrap_err();
            assert!(
                err.message().contains("outside its"),
                "{ty}: {}",
                err.message()
            );
        }

        drop(batch);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn gather_sparse_frames_and_hostile_bounds() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());

        // 1. Sparse frame span (> DIRECT_FRAME_SPAN = 2048): frame 0, frame 2500, frame 5000.
        //    Unreferenced intermediate frames have zero address and zero size, which must NOT
        //    prevent the validated fast path on frames 0, 2500, and 5000.
        let total_frames = 5_001usize;
        let f0 = [100i64, 101, 102];
        let f2500 = [2500i64, 2501];
        let f5000 = [5000i64, 5001, 5002, 5003];
        let mut data = vec![0u64; total_frames];
        let mut data_sizes = vec![0u64; total_frames];
        let aux = vec![0u64; total_frames];
        let aux_sizes = vec![0u64; total_frames];
        data[0] = f0.as_ptr() as u64;
        data_sizes[0] = (f0.len() * 8) as u64;
        data[2500] = f2500.as_ptr() as u64;
        data_sizes[2500] = (f2500.len() * 8) as u64;
        data[5000] = f5000.as_ptr() as u64;
        data_sizes[5000] = (f5000.len() * 8) as u64;

        let pages = TablePages {
            data: &data,
            data_sizes: &data_sizes,
            aux: &aux,
            aux_sizes: &aux_sizes,
            stride: 1,
        };
        let ids = [
            2u64,
            (2500u64 << ROW_BITS) | 1,
            (5000u64 << ROW_BITS) | 3,
            5000u64 << ROW_BITS,
            0u64,
        ];
        batch.clear();
        // SAFETY: frames 0, 2500, and 5000 back the referenced rows.
        unsafe { pages.gather(std::iter::once((0, SqlType::LONG)), &ids, &mut batch) }.unwrap();
        batch.end(ids.len(), None).unwrap();
        let got = read(batch.columns(), ids.len());
        assert_eq!(
            got,
            vec![
                vec![long(102)],
                vec![long(2501)],
                vec![long(5003)],
                vec![long(5000)],
                vec![long(100)],
            ]
        );

        // Sparse batch referencing an absent frame (frame 1000 has addr = 0): falls back to NULL.
        let ids_with_absent = [1u64, 1000u64 << ROW_BITS, (5000u64 << ROW_BITS) | 2];
        batch.clear();
        unsafe {
            pages.gather(
                std::iter::once((0, SqlType::LONG)),
                &ids_with_absent,
                &mut batch,
            )
        }
        .unwrap();
        batch.end(ids_with_absent.len(), None).unwrap();
        let got = read(batch.columns(), ids_with_absent.len());
        assert_eq!(
            got,
            vec![
                vec![long(101)],
                vec![null_of(SqlType::LONG)],
                vec![long(5002)],
            ]
        );

        // Sparse batch with OOB row index > batch len (batch len = 2, row index = 4 on 4-row f5000).
        batch.clear();
        let err = unsafe {
            pages.gather(
                std::iter::once((0, SqlType::LONG)),
                &[0, (5000u64 << ROW_BITS) | 4],
                &mut batch,
            )
        }
        .unwrap_err();
        assert!(err.message().contains("outside its"), "{}", err.message());

        // 2. Hostile address wrap and (max_row + 1) * width overflow on 32-byte LONG256.
        let valid_256 = [[1u64, 2, 3, 4], [5, 6, 7, 8]];
        let wrap_data = [valid_256.as_ptr() as u64, u64::MAX - 15];
        let wrap_sizes = [64u64, 64u64];
        let z_aux = [0u64; 2];
        let wrap_pages = TablePages {
            data: &wrap_data,
            data_sizes: &wrap_sizes,
            aux: &z_aux,
            aux_sizes: &z_aux,
            stride: 1,
        };
        batch.clear();
        let err = unsafe {
            wrap_pages.gather(
                std::iter::once((0, SqlType::LONG256)),
                &[0, 1u64 << ROW_BITS],
                &mut batch,
            )
        }
        .unwrap_err();
        assert!(err.message().contains("outside its"), "{}", err.message());

        // Valid high physical row vs huge row index (i32::MAX) on LONG256 (needs 64 GiB).
        let huge_row_data = [valid_256.as_ptr() as u64; 2];
        let huge_row_sizes = [64u64; 2];
        let huge_row_pages = TablePages {
            data: &huge_row_data,
            data_sizes: &huge_row_sizes,
            aux: &z_aux,
            aux_sizes: &z_aux,
            stride: 1,
        };
        batch.clear();
        let err = unsafe {
            huge_row_pages.gather(
                std::iter::once((0, SqlType::LONG256)),
                &[0, (1u64 << ROW_BITS) | i32::MAX as u64],
                &mut batch,
            )
        }
        .unwrap_err();
        assert!(err.message().contains("outside its"), "{}", err.message());

        // 3. Direct load_apart_fixed validation on variable type, mismatched lengths, and empty.
        let mut owned = crate::kernel::expr::vector::OwnedVector::new(8, tas.allocator());
        let out = owned.with_room(0).unwrap();
        unsafe { load_apart_fixed(SqlType::LONG, &[], &[], &[], out) }.unwrap();
        let err = unsafe { load_apart_fixed(SqlType::LONG, &[0], &[], &[0], out) }.unwrap_err();
        assert!(err.message().contains("mismatched"), "{}", err.message());
        let mut v_owned = crate::kernel::expr::vector::OwnedVector::new(16, tas.allocator());
        let v_out = v_owned.with_room(0).unwrap();
        let err = unsafe { load_apart_fixed(SqlType::VARCHAR, &[], &[], &[], v_out) }.unwrap_err();
        assert!(err.message().contains("variable"), "{}", err.message());

        // 4. Reject empty rows and batches exceeding BATCH_ROWS.
        batch.clear();
        let err = unsafe { pages.gather(std::iter::once((0, SqlType::LONG)), &[], &mut batch) }
            .unwrap_err();
        assert!(
            err.message().contains("a read of 0 rows"),
            "{}",
            err.message()
        );
        let too_many = vec![0u64; BATCH_ROWS + 1];
        batch.clear();
        let err =
            unsafe { pages.gather(std::iter::once((0, SqlType::LONG)), &too_many, &mut batch) }
                .unwrap_err();
        assert!(
            err.message()
                .contains(&format!("a read of {} rows", BATCH_ROWS + 1)),
            "{}",
            err.message()
        );

        // 5. Unaligned page base (+1 byte) and all fixed widths (1, 2, 4, 8, 16, 32 B) via load_apart_fixed.
        let mut raw_f0 = [0u8; 1 + 2 * 32];
        let mut raw_f1 = [0u8; 1 + 2 * 32];
        for (i, byte) in raw_f0[1..].iter_mut().enumerate() {
            *byte = (i as u8).wrapping_mul(7).wrapping_add(3);
        }
        for (i, byte) in raw_f1[1..].iter_mut().enumerate() {
            *byte = (i as u8).wrapping_mul(11).wrapping_add(19);
        }
        let unaligned_types = [
            (SqlType::BYTE, 1usize),
            (SqlType::SHORT, 2),
            (SqlType::INT, 4),
            (SqlType::LONG, 8),
            (SqlType::UUID, 16),
            (SqlType::LONG256, 32),
        ];
        for (ty, width) in unaligned_types {
            let u_data = [(raw_f0.as_ptr() as u64) + 1, (raw_f1.as_ptr() as u64) + 1];
            let u_sizes = [(2 * width) as u64; 2];
            let u_aux = [0u64; 2];
            let u_pages = TablePages {
                data: &u_data,
                data_sizes: &u_sizes,
                aux: &u_aux,
                aux_sizes: &u_aux,
                stride: 1,
            };
            let u_ids = [1u64, 1u64 << ROW_BITS, 0u64, (1u64 << ROW_BITS) | 1];
            batch.clear();
            // SAFETY: unaligned +1 buffers hold at least `2 * width` bytes per frame.
            unsafe { u_pages.gather(std::iter::once((0, ty)), &u_ids, &mut batch) }.unwrap();
            batch.end(u_ids.len(), None).unwrap();
            let got = read(batch.columns(), u_ids.len());
            let expected: Vec<Vec<Cell>> = [
                &raw_f0[1 + width..1 + 2 * width],
                &raw_f1[1..1 + width],
                &raw_f0[1..1 + width],
                &raw_f1[1 + width..1 + 2 * width],
            ]
            .into_iter()
            .map(|bytes| vec![Some(bytes.to_vec())])
            .collect();
            assert_eq!(got, expected, "unaligned gather width={width} ty={ty:?}");
        }

        drop(owned);
        drop(v_owned);
        drop(batch);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
