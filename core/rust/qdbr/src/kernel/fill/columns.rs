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

//! Values of rows by column: those of rows of data in the order of the output, and the last ones
//! of each key.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::types::{null_bytes, SqlType};
use crate::kernel::expr::vector::Value;
use crate::kernel::expr::view::View;
use crate::kernel::fill::order::Group;
use crate::kernel::fill::spec::{Carried, FillSpec};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{with_value, Block, ColumnReader, HeldTexts, SharedTexts};
use std::ops::Range;
use std::slice;

/// A row of data before it is in order: its number in its chunk, behind that of the chunk.
pub(super) type RowRef = u64;

/// High bit in [`Data::nexts`] marking an index into [`Data::tail`] rather than a row in the range.
pub(super) const TAIL_FLAG: u32 = 1u32 << 31;

/// One value of a type for each of a number of rows.
pub(super) struct Column {
    pub ty: SqlType,
    width: usize,
    rows: usize,
    /// All of it is written.
    block: Block,
}

impl Renew for Column {
    fn renew(&mut self, excess: &mut Excess) {
        self.rows = 0;
        if excess.takes(self.block.size()) {
            self.block.free();
        }
    }
}

/// The value `NULL` of a type.
fn null_of(ty: SqlType) -> KernelResult<[u8; 32]> {
    null_bytes(ty).ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL value")))
}

impl Column {
    /// `rows` rows that hold anything.
    fn new(ty: SqlType, rows: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let width = ty.vector_width();
        let width = width.ok_or_else(|| KernelError::invalid(format!("no column holds a {ty}")))?;
        Ok(Self {
            ty,
            width,
            rows,
            block: Block::new(rows * width, allocator)?,
        })
    }

    /// No rows, and room for `rows`.
    pub fn with_room(ty: SqlType, rows: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self { rows: 0, ..Self::new(ty, rows, allocator)? })
    }

    /// The value of each of `rows`, whose columns start at `starts` by their chunks.
    ///
    /// # Safety
    /// The columns have the type `ty` and the rows, and no one writes them.
    pub unsafe fn gather(
        ty: SqlType,
        starts: &[*const u8],
        rows: &[RowRef],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let own = Self::new(ty, rows.len(), allocator)?;
        with_value!(own.width, T => {
            let first = own.block.ptr() as *mut T;
            for (at, &row) in rows.iter().enumerate() {
                let Some(&start) = starts.get((row >> 32) as usize) else {
                    return Err(KernelError::invalid(format!("no rows for {row}")));
                };
                // SAFETY: the column has the row (caller), and the block a place for each.
                unsafe { first.add(at).write((start as *const T).add(row as u32 as usize).read()) };
            }
            Ok(())
        })?;
        Ok(own)
    }

    /// Adds rows with the values `bytes`.
    pub fn append(&mut self, bytes: &[u8]) -> KernelResult<()> {
        let first = self.rows;
        let rows = first + bytes.len() / self.width;
        if rows * self.width > self.block.size() {
            self.block.grow(rows.max(2 * first) * self.width)?;
        }
        self.rows = rows;
        self.write(first, bytes);
        Ok(())
    }

    /// Adds rows with `values`, which have the width of the column.
    pub fn append_values<T: Value>(&mut self, values: &[T]) -> KernelResult<()> {
        self.values::<T>()?;
        // SAFETY: a value is plain data.
        let bytes = unsafe { slice::from_raw_parts(values.as_ptr().cast(), size_of_val(values)) };
        self.append(bytes)
    }

    /// The values of `rows` of this column.
    pub fn pick_iter(
        &self,
        rows: impl ExactSizeIterator<Item = u32>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let own = Self::new(self.ty, rows.len(), allocator)?;
        with_value!(self.width, T => {
            let values = self.values::<T>()?;
            for (at, row) in rows.enumerate() {
                let Some(&value) = values.get(row as usize) else {
                    return Err(KernelError::invalid(format!("no row {row} in a column")));
                };
                // SAFETY: the block has a place for each row.
                unsafe { (own.block.ptr() as *mut T).add(at).write(value) };
            }
            Ok(())
        })?;
        Ok(own)
    }

    /// Makes the values of `rows` NULL.
    pub fn set_nulls(&mut self, rows: impl Iterator<Item = u32>) -> KernelResult<()> {
        let null = null_of(self.ty)?;
        let null = null.get(..self.width).unwrap_or_default();
        for row in rows {
            self.write(row as usize, null);
        }
        Ok(())
    }

    /// Resizes the column to `rows` NULL values with at most one allocation.
    pub fn resize_nulls(&mut self, rows: usize) -> KernelResult<()> {
        let null = null_of(self.ty)?;
        self.block.grow(rows * self.width)?;
        self.rows = rows;
        with_value!(self.width, T => {
            // SAFETY: the value of the type has as many bytes, and the block `rows` of them.
            unsafe {
                let null = (null.as_ptr() as *const T).read_unaligned();
                let first = self.block.ptr() as *mut T;
                (0..rows).for_each(|row| first.add(row).write(null));
            }
            Ok(())
        })
    }

    /// `rows` times NULL.
    pub fn nulls(ty: SqlType, rows: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let own = Self::new(ty, rows, allocator)?;
        let null = null_of(ty)?;
        with_value!(own.width, T => {
            // SAFETY: the value of the type has as many bytes, and the block `rows` of them.
            unsafe {
                let null = (null.as_ptr() as *const T).read_unaligned();
                let first = own.block.ptr() as *mut T;
                (0..rows).for_each(|row| first.add(row).write(null));
            }
            Ok(())
        })?;
        Ok(own)
    }

    /// The value of each of the `rows` rows of `other` from `first` on.
    pub fn copy(other: &Self, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut own = Self::new(other.ty, other.rows, allocator)?;
        own.write(0, other.bytes(0..other.rows));
        Ok(own)
    }

    /// Makes the column one of the rows `kept` of it, and behind them `rows` that hold anything.
    fn follow(&mut self, kept: Range<usize>, rows: usize) -> KernelResult<()> {
        if kept.end > self.rows || kept.start > kept.end {
            return Err(KernelError::invalid(format!(
                "no rows {kept:?} in a column"
            )));
        }
        let rows = kept.len() + rows;
        self.block.grow(rows * self.width)?;
        // SAFETY: the block has the rows, and no one else the column.
        unsafe {
            let from = self.block.ptr().add(kept.start * self.width);
            from.copy_to(self.block.ptr(), kept.len() * self.width);
        }
        self.rows = rows;
        Ok(())
    }

    /// Writes the values `bytes` to the rows from `first` on.
    pub fn write(&mut self, first: usize, bytes: &[u8]) {
        let rows = self.rows.saturating_sub(first);
        let size = bytes.len().min(rows * self.width);
        // SAFETY: the block has the rows, and no one else the column.
        unsafe {
            let first = self.block.ptr().add((self.rows - rows) * self.width);
            first.copy_from_nonoverlapping(bytes.as_ptr(), size);
        }
    }

    /// Takes over all values of `other`, resizing the block if needed.
    pub fn set_all(&mut self, other: &Self) -> KernelResult<()> {
        if self.rows != other.rows {
            self.block.grow(other.rows * self.width)?;
            self.rows = other.rows;
        }
        self.write(0, other.bytes(0..other.rows));
        Ok(())
    }

    /// Where the values start.
    pub fn start(&self) -> *const u8 {
        self.block.ptr()
    }

    pub fn bytes(&self, rows: Range<usize>) -> &[u8] {
        let end = rows.end.min(self.rows);
        let start = rows.start.min(end);
        // SAFETY: the rows are written.
        unsafe {
            let first = self.block.ptr().add(start * self.width);
            slice::from_raw_parts(first, (end - start) * self.width)
        }
    }

    /// All values, for a type of values with the width of the column.
    fn values_mut<T: Value>(&mut self) -> KernelResult<&mut [T]> {
        self.values::<T>()?;
        // SAFETY: as in `values`, and no one else has the column.
        Ok(unsafe { slice::from_raw_parts_mut(self.block.ptr() as *mut T, self.rows) })
    }

    pub fn values<T: Value>(&self) -> KernelResult<&[T]> {
        if size_of::<T>() != self.width {
            return Err(KernelError::invalid(format!(
                "a {} read as another type",
                self.ty
            )));
        }
        // SAFETY: the block holds `rows` values of this size, and its alignment is that of a
        // cache line.
        Ok(unsafe { slice::from_raw_parts(self.block.ptr() as *const T, self.rows) })
    }

    /// The value of a row, for a type that no text has.
    pub fn value<T: Value>(&self, row: usize) -> KernelResult<T> {
        let value = self.values()?.get(row).copied();
        value.ok_or_else(|| KernelError::invalid(format!("no row {row} in a column")))
    }

    /// The address of the value of a row.
    pub fn place(&self, row: u32) -> KernelResult<*mut u8> {
        if row as usize >= self.rows {
            return Err(KernelError::invalid(format!("no row {row} in a column")));
        }
        // SAFETY: the block has the row.
        Ok(unsafe { self.block.ptr().add(row as usize * self.width) })
    }

    /// Writes the value of a row.
    ///
    /// # Safety
    /// No one else uses the row.
    pub unsafe fn set<T: Value>(&self, row: u32, value: T) -> KernelResult<()> {
        let place = self.place(row)?;
        if size_of::<T>() != self.width {
            return Err(KernelError::invalid(format!(
                "another type in a {}",
                self.ty
            )));
        }
        // SAFETY: forwarded to the caller, and the value has the width of the column.
        unsafe { (place as *mut T).write(value) };
        Ok(())
    }

    /// Gives each row `row.0` the value of the row `row.2` in the column `row.1`, which `find`
    /// returns.
    ///
    /// # Safety
    /// As for [`Column::set_shared`].
    pub unsafe fn set_from<'a>(
        &self,
        rows: impl Iterator<Item = (u32, u32, u32)>,
        find: impl Fn(u32) -> KernelResult<&'a Self>,
    ) -> KernelResult<()> {
        with_value!(self.width, T => {
            for (row, column, source) in rows {
                // SAFETY: forwarded to the caller.
                unsafe { self.set(row, find(column)?.value::<T>(source as usize)?) }?;
            }
            Ok(())
        })
    }

    /// Gives each row `pair.0` the value that the row `pair.1` has in `other`.
    pub fn set_each(
        &mut self,
        other: &Self,
        pairs: impl Iterator<Item = (u32, u32)>,
    ) -> KernelResult<()> {
        // SAFETY: no one else has the column.
        unsafe { self.set_shared(other, pairs) }
    }

    /// Gives each row `pair.0` the value at the next row of `pair.1`, following `nexts` into
    /// `base` or `tail`.
    pub fn set_each_end(
        &mut self,
        base: &Self,
        tail: &Self,
        nexts: &[u32],
        pairs: impl Iterator<Item = (u32, u32)>,
    ) -> KernelResult<()> {
        if self.width != base.width || self.width != tail.width {
            return Err(KernelError::invalid(format!(
                "a {} for a {}",
                base.ty, self.ty
            )));
        }
        with_value!(self.width, T => {
            let to = self.block.ptr() as *mut T;
            let base_ptr = base.block.ptr() as *const T;
            let tail_ptr = tail.block.ptr() as *const T;
            for (row, source) in pairs {
                let row = row as usize;
                let Some(&next) = nexts.get(source as usize) else {
                    return Err(KernelError::invalid(format!("no next row for {source}")));
                };
                if row >= self.rows {
                    return Err(KernelError::invalid(format!("no row {row}")));
                }
                let value = if next & TAIL_FLAG == 0 {
                    let next = next as usize;
                    if next >= base.rows {
                        return Err(KernelError::invalid(format!("no row {next}")));
                    }
                    // SAFETY: bounds checked above.
                    unsafe { base_ptr.add(next).read() }
                } else {
                    let idx = (next & !TAIL_FLAG) as usize;
                    if idx >= tail.rows {
                        return Err(KernelError::invalid(format!("no tail row {idx}")));
                    }
                    // SAFETY: bounds checked above.
                    unsafe { tail_ptr.add(idx).read() }
                };
                // SAFETY: `row < self.rows` and `&mut self` is exclusive.
                unsafe { to.add(row).write(value) };
            }
            Ok(())
        })
    }

    /// As [`Column::set_each`], for a column that several threads write.
    ///
    /// # Safety
    /// No one else uses the rows `pair.0`.
    pub unsafe fn set_shared(
        &self,
        other: &Self,
        pairs: impl Iterator<Item = (u32, u32)>,
    ) -> KernelResult<()> {
        if self.width != other.width {
            return Err(KernelError::invalid(format!(
                "a {} for a {}",
                other.ty, self.ty
            )));
        }
        with_value!(self.width, T => {
            let (to, from) = (self.block.ptr() as *mut T, other.block.ptr() as *const T);
            for (row, source) in pairs {
                let (row, source) = (row as usize, source as usize);
                if row >= self.rows || source >= other.rows {
                    return Err(KernelError::invalid(format!("no row {row} or {source}")));
                }
                // SAFETY: both columns have the row, and no one else uses `row` (caller).
                unsafe { to.add(row).write(from.add(source).read()) };
            }
            Ok(())
        })
    }
}

/// Rows of data in the order of the output, and what they point at.
pub(super) struct Data {
    /// Base columns: values `0..values.len()`, bucket at `bucket_at()`, and (when cells failed)
    /// token at `bucket_at() + 1`.
    pub columns: AcVec<Column>,
    /// When lines exist: next row of the same key in this range, or `TAIL_FLAG | tail_row` for
    /// the last row of a key in this range.
    pub nexts: AcVec<u32>,
    /// When lines exist: end-of-line columns (`end_at`, each `end_of(field)`, and end-token when
    /// cells failed), holding one row per distinct key in this range.
    pub tail: AcVec<Column>,
    /// The number of the key of each row.
    pub keys: AcVec<u32>,
    pub texts: SharedTexts,
    /// For rows that later ones read: the last row of each key in each step, and which of them
    /// belong to a step and a block, ascending.
    pub lasts: AcVec<u32>,
    pub groups: AcVec<Group>,
}

impl Renew for Data {
    fn renew(&mut self, excess: &mut Excess) {
        self.columns.iter_mut().for_each(|own| own.renew(excess));
        self.nexts.renew(excess);
        self.tail.iter_mut().for_each(|own| own.renew(excess));
        self.keys.renew(excess);
        self.texts.renew(excess);
        self.lasts.renew(excess);
        self.groups.renew(excess);
    }
}

impl Data {
    /// No rows.
    pub fn empty(spec: &FillSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let base_count = spec.bucket_at() + 1;
        let mut columns = AcVec::with_capacity_in(base_count + 1, allocator.clone())?;
        for &ty in spec.columns.iter().take(base_count) {
            columns.push(Column::new(ty, 0, allocator)?)?;
        }
        let tail_count = spec.tail_count(false);
        let mut tail = AcVec::with_capacity_in(tail_count + 1, allocator.clone())?;
        for idx in 0..tail_count {
            tail.push(Column::new(spec.tail_type(idx)?, 0, allocator)?)?;
        }
        Ok(Self {
            columns,
            nexts: AcVec::new_in(allocator.clone()),
            tail,
            keys: AcVec::new_in(allocator.clone()),
            texts: SharedTexts::new(allocator)?,
            groups: AcVec::new_in(allocator.clone()),
            lasts: AcVec::new_in(allocator.clone()),
        })
    }

    /// Makes these the rows of one key: the rows `kept` of them, and behind those the ones that
    /// `readers` read, which lie in `buckets`. The tokens count up from `token`, and the line of
    /// each row leads to the next one. The columns with the tokens stay out without
    /// `has_failed`.
    ///
    /// # Safety
    /// The texts of all rows are readable, and [`Data::texts`] has none of them.
    pub unsafe fn go_on(
        &mut self,
        spec: &FillSpec,
        kept: Range<usize>,
        buckets: &[u8],
        readers: &[ColumnReader],
        has_failed: bool,
        token: i64,
    ) -> KernelResult<()> {
        let first = kept.len();
        let new = buckets.len() / size_of::<i64>();
        let rows = first + new;
        self.keys.clear();
        self.keys.resize(rows, 0)?;
        let bytes = readers
            .iter()
            .map(|reader| reader.vector().bytes())
            .chain([buckets]);
        for (own, bytes) in self.columns.iter_mut().zip(bytes) {
            own.follow(kept.clone(), new)?;
            own.write(first, bytes);
            if own.ty.is_variable() {
                // SAFETY: forwarded to the caller.
                unsafe { own.move_to(self.texts.arena_mut(), 0..rows as u32) }?;
            }
        }
        if has_failed {
            let token_base = spec.bucket_at() + 1;
            if self.columns.len() <= token_base {
                let allocator = self.keys.allocator().clone();
                self.columns
                    .push(Column::new(SqlType::LONG, 0, &allocator)?)?;
            }
            if let Some(tokens) = self.columns.get_mut(token_base) {
                tokens.follow(0..0, rows)?;
                (token..)
                    .zip(tokens.values_mut()?)
                    .for_each(|(token, own)| *own = token);
            }
        }
        if spec.has_lines() {
            self.nexts.clear();
            if rows > 0 {
                self.nexts.extend(1..rows as u32)?;
                self.nexts.push(TAIL_FLAG)?;
            }
            let want_tail = spec.tail_count(has_failed);
            while self.tail.len() < want_tail {
                let allocator = self.keys.allocator().clone();
                let ty = spec.tail_type(self.tail.len())?;
                self.tail.push(Column::new(ty, 0, &allocator)?)?;
            }
            for tail_idx in 0..want_tail {
                let own_base = if tail_idx == 0 {
                    spec.bucket_at()
                } else if tail_idx <= spec.lines.len() {
                    spec.lines[tail_idx - 1] as usize
                } else {
                    spec.bucket_at() + 1
                };
                let values = self.columns.get(own_base).ok_or_else(|| {
                    KernelError::invalid(format!("no base column {own_base} of data"))
                })?;
                let last_bytes = if rows > 0 {
                    values.bytes(rows - 1..rows)
                } else {
                    &[]
                };
                let tail = self.tail.get_mut(tail_idx).ok_or_else(|| {
                    KernelError::invalid(format!("no tail column {tail_idx} of data"))
                })?;
                tail.follow(0..0, usize::from(rows > 0))?;
                if rows > 0 {
                    tail.write(0, last_bytes);
                }
            }
        }
        Ok(())
    }

    pub fn base(&self, index: usize) -> KernelResult<&Column> {
        let column = self.columns.get(index);
        column.ok_or_else(|| KernelError::invalid(format!("no base column {index} of data")))
    }

    pub fn tail(&self, index: usize) -> KernelResult<&Column> {
        let column = self.tail.get(index);
        column.ok_or_else(|| KernelError::invalid(format!("no tail column {index} of data")))
    }

    pub fn column(&self, spec: &FillSpec, index: usize) -> KernelResult<&Column> {
        let base = spec
            .base_index(index)
            .ok_or_else(|| KernelError::invalid(format!("column {index} is an end column")))?;
        self.base(base)
    }
}

/// The bytes of texts that no value points at from which a state drops them, once they are most
/// of all.
const MIN_GARBAGE: usize = 1 << 16;

/// The values of the last row of each key up to some bucket, those that the rows of the later
/// buckets read. Before the first row they are NULL, or for a line those of that row.
pub(super) struct State {
    pub columns: AcVec<Column>,
    /// Has those texts stay that the state has in [`StateTexts`]. Others lie elsewhere.
    pub texts: Option<HeldTexts>,
}

/// The texts of a state that goes from step to step, while others read copies of it: all that its
/// values point at.
pub(super) struct StateTexts {
    texts: SharedTexts,
    /// The bytes that no value points at.
    garbage: usize,
}

impl Renew for State {
    fn renew(&mut self, excess: &mut Excess) {
        self.texts = None;
        self.columns.iter_mut().for_each(|own| own.renew(excess));
    }
}

impl State {
    /// NULL for each of `keys` keys.
    pub fn nulls(
        spec: &FillSpec,
        has_failed: bool,
        keys: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let carried = spec.carried(has_failed);
        let mut columns = AcVec::with_capacity_in(carried.len(), allocator.clone())?;
        for own in carried {
            let ty = spec.columns.get(own.column as usize).copied();
            columns.push(Column::nulls(ty.unwrap_or(SqlType::LONG), keys, allocator)?)?;
        }
        Ok(Self { columns, texts: None })
    }

    pub fn copy(other: &Self) -> KernelResult<Self> {
        Self::copy_in(other, other.columns.allocator())
    }

    pub fn copy_in(other: &Self, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut columns = AcVec::with_capacity_in(other.columns.len(), allocator.clone())?;
        for column in other.columns.iter() {
            columns.push(Column::copy(column, allocator)?)?;
        }
        Ok(Self { columns, texts: other.texts.clone() })
    }

    /// Adds the columns that only an execution with failed cells has, for rows without one.
    pub fn add_tokens(&mut self, spec: &FillSpec) -> KernelResult<()> {
        let allocator = self.columns.allocator().clone();
        for _ in self.columns.len()..spec.carried(true).len() {
            self.columns
                .push(Column::nulls(SqlType::LONG, self.keys(), &allocator)?)?;
        }
        Ok(())
    }

    pub fn keys(&self) -> usize {
        self.columns.first().map_or(0, |column| column.rows)
    }

    /// Makes this state `other`, reusing its columns where they match.
    pub fn set(&mut self, other: &Self) -> KernelResult<()> {
        for (own, column) in self.columns.iter_mut().zip(other.columns.iter()) {
            own.set_all(column)?;
        }
        self.texts.clone_from(&other.texts);
        Ok(())
    }

    /// Goes on to rows of `data`, whose columns `carried` the state has: each of `pairs` is a key
    /// and its row. Texts stay where they are, and so `data` must.
    pub fn read(
        &mut self,
        spec: &FillSpec,
        data: &Data,
        carried: &[Carried],
        pairs: impl Iterator<Item = (u32, u32)> + Clone,
    ) -> KernelResult<()> {
        for (own, &Carried { column, .. }) in self.columns.iter_mut().zip(carried) {
            let column = column as usize;
            if let Some(base) = spec.base_index(column) {
                own.set_each(data.base(base)?, pairs.clone())?;
            } else if let Some((own_base, tail_idx)) = spec.end_source(column) {
                own.set_each_end(
                    data.base(own_base)?,
                    data.tail(tail_idx)?,
                    &data.nexts,
                    pairs.clone(),
                )?;
            } else {
                return Err(KernelError::invalid(format!("no column {column} of data")));
            }
        }
        Ok(())
    }

    /// Resets a state back to NULLs and drops any columns added for failed cells.
    pub fn reset(&mut self, spec: &FillSpec) {
        self.columns.truncate(spec.carried(false).len());
        self.texts = None;
        for column in self.columns.iter_mut() {
            let _ = column.set_nulls(0..column.rows as u32);
        }
    }

    /// Copies the texts that the values point at into a fresh arena, staging every copied [`View`]
    /// before committing so a mid-compaction OOM leaves existing views and the previous arena
    /// completely intact.
    ///
    /// # Safety
    /// The texts are readable.
    pub unsafe fn own_texts(&mut self) -> KernelResult<StateTexts> {
        let allocator = self.columns.allocator().clone();
        let mut texts = SharedTexts::new(&allocator)?;
        let total_views: usize = self
            .columns
            .iter()
            .filter(|own| own.ty.is_variable())
            .map(|own| own.rows)
            .sum();
        let mut staged = AcVec::with_capacity_in(total_views, allocator)?;
        for own in self.columns.iter().filter(|own| own.ty.is_variable()) {
            for row in 0..own.rows as u32 {
                let view = own.view(row);
                // SAFETY: forwarded to the caller, and `view` is live in the old arena.
                let copy = unsafe { view.copy_to(own.ty, texts.arena_mut()) }?;
                staged.push(copy)?;
            }
        }
        // Infallible commit: publish all copied views and swap `self.texts` atomically.
        let mut offset = 0usize;
        for own in self.columns.iter().filter(|own| own.ty.is_variable()) {
            // SAFETY: `own.block` holds `own.rows` writable `View`s and `staged` has `total_views`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    staged.as_ptr().add(offset),
                    own.block.ptr() as *mut View,
                    own.rows,
                );
            }
            offset += own.rows;
        }
        self.texts = Some(texts.hold());
        Ok(StateTexts { texts, garbage: 0 })
    }

    /// As [`State::read`], but the state outlasts `data`: it has all its texts in `kept`, see
    /// [`State::own_texts`]. An error leaves values that point elsewhere.
    ///
    /// # Safety
    /// The texts of `data` are readable.
    pub unsafe fn keep(
        &mut self,
        spec: &FillSpec,
        data: &Data,
        carried: &[Carried],
        pairs: impl Iterator<Item = (u32, u32)> + Clone,
        kept: &mut StateTexts,
    ) -> KernelResult<()> {
        let StateTexts { texts, garbage } = &mut *kept;
        for (own, &Carried { column, .. }) in self.columns.iter_mut().zip(carried) {
            let col = column as usize;
            if own.ty.is_variable() {
                for (key, _) in pairs.clone() {
                    if (key as usize) >= own.rows {
                        return Err(KernelError::invalid(format!(
                            "key {key} out of state range {}",
                            own.rows
                        )));
                    }
                    *garbage += own.view(key).size(own.ty);
                }
            }
            if let Some(base) = spec.base_index(col) {
                own.set_each(data.base(base)?, pairs.clone())?;
            } else if let Some((own_base, tail_idx)) = spec.end_source(col) {
                own.set_each_end(
                    data.base(own_base)?,
                    data.tail(tail_idx)?,
                    &data.nexts,
                    pairs.clone(),
                )?;
            } else {
                return Err(KernelError::invalid(format!("no column {col} of data")));
            }
            if own.ty.is_variable() {
                // SAFETY: forwarded to the caller.
                unsafe { own.move_to(texts.arena_mut(), pairs.clone().map(|pair| pair.0)) }?;
            }
        }
        let used = texts.arena().taken().saturating_sub(*garbage);
        if *garbage > used.max(MIN_GARBAGE) {
            // SAFETY: the values point at the texts of `kept`, which go once all are copied.
            *kept = unsafe { self.own_texts() }?;
        }
        Ok(())
    }
}

impl Column {
    /// The text of a row.
    fn view(&self, row: u32) -> View {
        debug_assert!(self.ty.is_variable() && (row as usize) < self.rows);
        // SAFETY: the column has a view for each row.
        unsafe { (self.block.ptr() as *const View).add(row as usize).read() }
    }

    /// Copies the texts of `rows` to `arena`.
    ///
    /// # Safety
    /// They are readable, and no one else uses `rows`.
    pub unsafe fn move_to(
        &self,
        arena: &mut Arena,
        rows: impl Iterator<Item = u32>,
    ) -> KernelResult<()> {
        for row in rows {
            let view = self.view(row);
            // SAFETY: forwarded to the caller, and `view` found the row in the column.
            unsafe {
                let copy = view.copy_to(self.ty, arena)?;
                (self.block.ptr() as *mut View)
                    .add(row as usize)
                    .write(copy);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::fill::spec::Fill;

    #[test]
    fn own_texts_oom_mid_compaction_keeps_old_arena_and_views_intact() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let spec = FillSpec::new(
            &[
                (SqlType::TIMESTAMP_MICRO, Fill::Bucket),
                (SqlType::VARCHAR, Fill::Previous(1)),
            ],
            false,
            &alloc,
        )
        .unwrap();
        let mut state = State::nulls(&spec, false, 4, &alloc).unwrap();
        let payloads: [Vec<u8>; 4] = [
            vec![b'a'; 2_048],
            vec![b'b'; 2_048],
            vec![b'c'; 2_048],
            vec![b'd'; 2_048],
        ];
        // Write initial views pointing at `payloads`, then copy into an owned arena.
        for (row, payload) in payloads.iter().enumerate() {
            let v = View::of_bytes(SqlType::VARCHAR, payload).unwrap();
            // SAFETY: `state.columns[0]` holds 4 writable `View` slots.
            unsafe {
                (state.columns[0].block.ptr() as *mut View)
                    .add(row)
                    .write(v);
            }
        }
        let owned = unsafe { state.own_texts() }.unwrap();
        let used_after_first = tas.rss_mem_used();

        // Impose a tight RSS limit that allows `SharedTexts::new` and `staged` + partial copies,
        // then OOMs mid-compaction before all 4x2KiB strings fit in the new arena.
        tas.set_mem_rss_limit(used_after_first + 3_072);
        let err = unsafe { state.own_texts() }
            .err()
            .expect("expected OOM during compaction");
        assert!(
            err.is_out_of_memory(),
            "unexpected error: {}",
            err.message()
        );
        tas.set_mem_rss_limit(usize::MAX);

        // Every existing view in `state` MUST still read its exact original bytes from the intact
        // old arena (`owned` / `state.texts`).
        for (row, payload) in payloads.iter().enumerate() {
            let view = state.columns[0].view(row as u32);
            // SAFETY: old arena remained live after OOM rollback.
            let got = unsafe { view.bytes(SqlType::VARCHAR) };
            assert_eq!(got, payload.as_slice(), "corrupted view at row {row}");
        }
        drop((owned, state, spec, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
