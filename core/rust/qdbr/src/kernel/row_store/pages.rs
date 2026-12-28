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
use crate::kernel::expr::input::{layout, load_apart, ColumnDesc, Data, Page};
use crate::kernel::expr::types::SqlType;
use crate::kernel::row_store::RowBatch;
use crate::kernel::BATCH_ROWS;
use std::mem::MaybeUninit;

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
        // where the lists have the first column of the frame of each row, and the place of the row
        // in the frame, which a batch counts with 32 bits
        let mut starts = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        let mut places = [const { MaybeUninit::uninit() }; BATCH_ROWS];
        let starts: &mut [u32] = starts[..rows.len()].write_filled(0);
        let places: &mut [u32] = places[..rows.len()].write_filled(0);
        const ROW_MASK: u64 = (1u64 << ROW_BITS) - 1;
        let first = frame_of(first);
        let (mut last, mut differing, mut max_place) = (first, 0, 0u64);
        for ((start, place), &row) in starts.iter_mut().zip(places.iter_mut()).zip(rows) {
            let row_place = row & ROW_MASK;
            max_place = max_place.max(row_place);
            let frame = frame_of(row);
            last = last.max(frame);
            differing |= frame ^ first;
            *start = (frame as u32).wrapping_mul(self.stride as u32);
            *place = row_place as u32;
        }
        let entries = (last as usize + 1).saturating_mul(self.stride);
        let lists = [self.data, self.data_sizes, self.aux, self.aux_sizes];
        if lists.iter().any(|list| list.len() < entries) || entries > u32::MAX as usize {
            return Err(KernelError::invalid(format!("there is no frame {last}")));
        }
        if max_place > i32::MAX as u64 {
            return Err(KernelError::invalid(format!(
                "row {max_place} exceeds 32-bit frame row index"
            )));
        }
        let is_one_frame = differing == 0;
        if is_one_frame {
            batch.list_rows(places.iter().copied())?;
        }
        batch.reserve(columns.len())?;
        for (column, ty) in columns {
            if column >= self.stride {
                return Err(KernelError::invalid(format!(
                    "no frame has column {column}"
                )));
            }
            // SAFETY: the lists have the pages of every frame, and there is a start and a place
            // for each row. The rest is forwarded to the caller.
            unsafe {
                if is_one_frame {
                    batch.select(&self.describe(starts[0] as usize + column, ty))?;
                    continue;
                }
                batch.compute(ty, 0, |vector, _| {
                    let at = |row: usize| {
                        let start = *starts.get_unchecked(row) as usize;
                        (
                            self.page(start + column),
                            *places.get_unchecked(row) as usize,
                        )
                    };
                    load_apart(ty, rows.len(), at, vector.with_room(rows.len())?)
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
}
