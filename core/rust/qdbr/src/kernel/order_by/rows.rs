/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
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

//! The rows that a driver keeps, until the order tells which goes where.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::view::View;
use crate::kernel::held::TypedColumn;
use crate::kernel::order_by::{ROW_BITS, ROW_MASK};
use crate::kernel::row_store::{keep_error, FailedCells, RowLayout, RowList, RowWriter};
use crate::kernel::sort::encode::{read_ids, Input};
use crate::kernel::sort::keys::SortKeys;
use std::mem::{swap, take};

/// Where the values of a row are: stored, or in the entry that sorts the row, for a key that
/// tells its value.
pub struct Shape {
    pub layout: RowLayout,
    /// Every stored value of a row, as
    /// [`RowBatch::gather`](crate::kernel::row_store::RowBatch::gather) lists them.
    pub fields: AcVec<u32>,
    /// The column of the batch, and its type, of each value but the locator, and the key that
    /// tells it.
    columns: AcVec<(u32, SqlType, Option<usize>)>,
    /// What the locator of a row, its last value, is above its id.
    locator: Option<u64>,
}

impl Shape {
    /// Of `columns`, but for those that `keys` tell, and `locator`.
    pub fn new(
        columns: &[TypedColumn],
        locator: Option<u64>,
        keys: Option<&SortKeys>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut own = AcVec::with_capacity_in(columns.len(), allocator.clone())?;
        own.extend(columns.iter().map(|column| {
            let (column, ty) = column.parts();
            let key = keys.and_then(|keys| keys.value_key(column as usize, ty));
            (column, ty, key)
        }))?;
        let types = stored(&own).map(|(_, ty)| (ty, None));
        let types = types.chain(locator.map(|_| (SqlType::LONG, None)));
        let layout = RowLayout::new(0, types, allocator)?;
        let count = layout.fields().len();
        let mut fields = AcVec::with_capacity_in(count, allocator.clone())?;
        fields.extend(0..count as u32)?;
        Ok(Self { layout, fields, columns: own, locator })
    }

    /// Where the locator lies in a stored row, if it has one.
    pub fn locator_offset(&self) -> Option<usize> {
        let field = self.locator.and(self.layout.fields().last());
        field.map(|field| field.offset)
    }

    /// Whether it is that of rows of `columns` and `locator`.
    pub fn is_of(&self, columns: &[TypedColumn], locator: Option<u64>) -> bool {
        let own = self.columns.iter().map(|&(column, ty, _)| (column, ty));
        own.eq(columns.iter().map(TypedColumn::parts)) && self.locator == locator
    }

    /// The stored columns.
    fn stored(&self) -> impl Iterator<Item = (u32, SqlType)> + '_ {
        stored(&self.columns)
    }

    /// The columns that keys tell.
    pub fn has_keys(&self) -> bool {
        self.columns.iter().any(|(_, _, key)| key.is_some())
    }

    /// The columns of a row in their order: the type and the key of one that the key tells, after
    /// the number of those stored before it since the last such one.
    pub fn told(&self) -> impl Iterator<Item = (usize, SqlType, usize)> + '_ {
        let mut fields = 0;
        self.columns.iter().filter_map(move |&(_, ty, key)| {
            fields += key.is_none() as usize;
            key.map(|key| (take(&mut fields), ty, key))
        })
    }
}

fn stored(
    columns: &[(u32, SqlType, Option<usize>)],
) -> impl Iterator<Item = (u32, SqlType)> + Clone + '_ {
    let columns = columns.iter().filter(|(_, _, key)| key.is_none());
    columns.map(|&(column, ty, _)| (column, ty))
}

/// The rows that [`StoredRows::add`] takes at once, one column after the other. They stay in
/// the nearest cache, where a row of 12 fixed columns takes 12.4 ns, and 19.7 in steps of
/// 2,048 rows. Steps of 256 to 1,024 rows take as long for any row.
const STEP_ROWS: usize = 512;

/// The rows of one driver by number, in the order it took them.
pub struct StoredRows {
    list: RowList,
    /// The values whose size varies.
    texts: Arena,
    /// Room for those of the rows that [`StoredRows::retain`] keeps.
    spare_texts: Arena,
    /// The values that failed, by the number of their row, and the data of their errors.
    failed: FailedCells,
    errors: CellErrors,
    /// Room for those of the rows that [`StoredRows::retain`] keeps.
    spare_errors: CellErrors,
    writer: RowWriter,
    index: AcVec<u32>,
    ids: AcVec<u64>,
    addresses: AcVec<u64>,
}

impl StoredRows {
    /// Makes room for at most one of `rooms` parts of the free memory for rows, and as much for
    /// their texts, before they are there.
    pub fn new(shape: &Shape, rooms: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            list: RowList::new(shape.layout.stride(), rooms, allocator),
            texts: Arena::new(allocator.clone()),
            spare_texts: Arena::new(allocator.clone()),
            failed: FailedCells::new(allocator),
            errors: CellErrors::new(allocator.clone()),
            spare_errors: CellErrors::new(allocator.clone()),
            writer: RowWriter::new(&shape.layout, allocator)?,
            index: AcVec::new_in(allocator.clone()),
            ids: AcVec::new_in(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
        })
    }

    /// Forgets the rows and releases spare compaction buffers.
    pub fn clear(&mut self) {
        self.list.clear();
        self.texts.clear();
        self.failed.clear();
        self.errors.clear();
        self.release_spare();
    }

    /// Releases spare arenas retained from prior Top-N compactions.
    pub fn release_spare(&mut self) {
        let allocator = self.index.allocator().clone();
        self.spare_texts = Arena::new(allocator.clone());
        self.spare_errors = CellErrors::new(allocator);
    }

    pub fn len(&self) -> usize {
        self.list.len()
    }

    /// Adds the rows of `input`.
    ///
    /// # Safety
    /// As for [`Encoder::load`](crate::kernel::sort::encode::Encoder::load).
    pub unsafe fn add(&mut self, shape: &Shape, input: &Input) -> KernelResult<()> {
        self.texts.limit_chunks(self.list.ahead());
        for from in (0..input.rows).step_by(STEP_ROWS) {
            let rows = (input.rows - from).min(STEP_ROWS);
            let piece = Input { from: input.from + from, rows, ..*input };
            // SAFETY: forwarded to the caller.
            unsafe { self.add_piece(shape, &piece) }?;
        }
        Ok(())
    }

    /// # Safety
    /// As for [`StoredRows::add`].
    unsafe fn add_piece(&mut self, shape: &Shape, input: &Input) -> KernelResult<()> {
        let first = self.list.len() as u64;
        let Self {
            list,
            texts,
            failed,
            errors,
            writer,
            index,
            ids,
            addresses,
            ..
        } = self;
        addresses.clear();
        list.extend(input.rows, addresses)?;
        for (at, (column, _)) in shape.stored().enumerate() {
            // SAFETY: forwarded to the caller, here and below. The rows are the driver's own.
            unsafe {
                let desc = input.column(column as usize, index)?;
                let field = shape.layout.field(at)?;
                writer.write_column(
                    &desc,
                    column,
                    at as u32,
                    field,
                    addresses,
                    false,
                    || Ok(texts),
                    |row| Some(first + row as u64),
                    failed,
                    errors,
                )?;
            }
        }
        if let Some(offset) = shape.locator {
            let field = shape.layout.field(shape.fields.len() - 1)?;
            // SAFETY: as above.
            unsafe {
                read_ids(input, input.rows, index, ids)?;
                for (&id, &row) in ids.iter().zip(addresses.iter()) {
                    let value = (row as usize + field.offset) as *mut u64;
                    value.write_unaligned(id.wrapping_add(offset));
                }
            }
        }
        Ok(())
    }

    /// Keeps the rows to which `numbers` gives a new number, which counts them in their
    /// order, and forgets those with -1.
    pub fn retain(&mut self, shape: &Shape, numbers: &[i32]) -> KernelResult<()> {
        let number = |row: usize| numbers.get(row).copied().filter(|&number| number >= 0);
        self.list.retain(|row| number(row).is_some());
        self.failed
            .renumber(|row| number(row as usize).map(|number| number as u64))?;
        self.spare_errors.clear();
        for error in self.failed.errors_mut() {
            // SAFETY: the data of the error lies in `errors`.
            *error = unsafe { keep_error(&mut self.spare_errors, *error) }?;
        }
        swap(&mut self.errors, &mut self.spare_errors);
        self.spare_texts.clear();
        self.spare_texts.limit_chunks(self.list.ahead());
        for field in shape.layout.fields().iter() {
            if !field.ty.is_variable() {
                continue;
            }
            for row in 0..self.list.len() {
                let view = (self.list.row(row) as usize + field.offset) as *mut View;
                // SAFETY: the value lies in a row of the driver, and its bytes in `texts`.
                unsafe {
                    let text = view.read_unaligned();
                    view.write_unaligned(text.copy_to(field.ty, &mut self.spare_texts)?);
                }
            }
        }
        swap(&mut self.texts, &mut self.spare_texts);
        Ok(())
    }
}

/// Where the rows of all drivers lie, once they no longer change.
pub struct Places {
    /// The place among the rows of all chunks that the first row of each group takes.
    groups: AcVec<u64>,
    /// The first row of each chunk, those of one driver after those of another.
    chunks: AcVec<u64>,
    /// The rows of a chunk are two to the power of this.
    shift: u32,
    stride: usize,
    /// The values that failed, by the address of their row.
    pub failed: FailedCells,
    /// What the values whose size varies take, each with its [`View`].
    pub text_bytes: usize,
}

impl Places {
    pub fn new(shape: &Shape, allocator: &QdbAllocator) -> Self {
        let stride = shape.layout.stride();
        Self {
            groups: AcVec::new_in(allocator.clone()),
            chunks: AcVec::new_in(allocator.clone()),
            shift: RowList::chunk_shift(stride),
            stride,
            failed: FailedCells::new(allocator),
            text_bytes: 0,
        }
    }

    /// Forgets the rows.
    pub fn clear(&mut self) {
        self.groups.clear();
        self.chunks.clear();
        self.failed.clear();
        self.text_bytes = 0;
    }

    /// Adds the rows of a driver. `groups` has the first row of each of its groups.
    pub fn add(
        &mut self,
        shape: &Shape,
        rows: &mut StoredRows,
        groups: impl Iterator<Item = (usize, usize)>,
    ) -> KernelResult<()> {
        let first = (self.chunks.len() as u64) << self.shift;
        self.chunks.extend(rows.list.chunks())?;
        for (group, row) in groups {
            if group >= self.groups.len() {
                self.groups.resize(group + 1, u64::MAX)?;
            }
            let place = &mut self.groups[group];
            if *place != u64::MAX {
                return Err(KernelError::invalid(format!("duplicate morsel {group}")));
            }
            *place = first + row as u64;
        }
        let texts = shape.stored().filter(|(_, ty)| ty.is_variable());
        self.text_bytes += rows.texts.taken() + rows.len() * texts.count() * size_of::<View>();
        let StoredRows { list, failed, .. } = rows;
        if !failed.is_empty() {
            failed.renumber(|row| Some(list.row(row as usize)))?;
            self.failed.append(failed)?;
            self.failed.sort();
        }
        Ok(())
    }

    /// Puts the address of the row that each of `references` names in its place, rejecting any
    /// reference whose group or chunk lies outside the stored rows.
    pub fn find(&self, references: &mut [u64]) -> KernelResult<()> {
        let mask = (1 << self.shift) - 1;
        for reference in references {
            let group = (*reference >> ROW_BITS) as usize;
            let base = self
                .groups
                .get(group)
                .copied()
                .filter(|&base| base != u64::MAX)
                .ok_or_else(|| KernelError::invalid(format!("unknown row group {group}")))?;
            let place = base
                .checked_add(*reference & ROW_MASK)
                .ok_or_else(|| KernelError::invalid("row place overflow"))?;
            let chunk_index = (place >> self.shift) as usize;
            let chunk = *self.chunks.get(chunk_index).ok_or_else(|| {
                KernelError::invalid(format!("row chunk {chunk_index} out of bounds"))
            })?;
            *reference = chunk + (place & mask) * self.stride as u64;
        }
        Ok(())
    }

    /// The bytes of the rows, those of the texts aside.
    pub fn bytes(&self) -> usize {
        (self.chunks.len() << self.shift) * self.stride
    }
}
