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

//! What the plan knows of a FILL, and the rows of its constants.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::fill::columns::Column;
use crate::kernel::fill::line::is_linear;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{ColumnReader, Kept};
use crate::kernel::simd::Tier;
use alloc_checked::claim::Claim;
use std::ops::Range;

/// What a column has in the rows that a FILL adds.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Fill {
    /// The bucket of the row.
    Bucket,
    /// The key of the row: every key has a row in every bucket.
    Key,
    /// A value for all rows, which the execution tells.
    Constant,
    Null,
    /// The value that this column has in the last row of data before, of the same key; NULL
    /// before the first.
    Previous(u32),
    /// The value on the line through the rows of data around the row, of the same key.
    Linear,
    /// The part of the way between the rows of data around the row that falls into the
    /// bucket. The column of the input holds the state of a `haversine_dist_deg()`, a
    /// BINARY, and that of the output the length of the way, a DOUBLE.
    Way,
}

/// What a column of the output reads.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum Source {
    Bucket,
    Key,
    Current,
    Previous,
    /// In the rows that a FILL adds the value of this field, and else its own.
    PreviousOf(u32),
    Linear,
    Way,
}

/// Neighbouring columns of the output with one source: the values `fields` of its rows.
pub(super) struct Columns {
    pub source: Source,
    pub fields: Range<usize>,
}

/// A column of the rows of data whose last value of each key later rows read.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct Carried {
    /// Its place in [`FillSpec::columns`].
    pub column: u32,
    /// Whether a line reads it: before the first row of a key it has the value of that row, and
    /// otherwise NULL.
    pub is_line: bool,
}

impl Claim for Carried {}

/// The columns of a FILL, which has the same ones as its input. One per plan, for any
/// number of executions.
pub struct FillSpec {
    pub(super) bucket: u32,
    pub(super) bucket_type: SqlType,
    pub(super) key: Option<KeySpec>,
    /// The column of the input of each value of a row.
    pub(super) values: AcVec<u32>,
    /// 0, 1, 2 and so on: a list of the values of a row or of a key.
    pub(super) fields: AcVec<u32>,
    pub(super) output: AcVec<Columns>,
    /// The type of each column that rows of data have once they are in order: the values of a
    /// row, its bucket, and with lines the bucket and the values of the row at the other end of
    /// its line. Behind these come the token of the row, and with lines that of the other one,
    /// which an execution without failed cells leaves out.
    pub(super) columns: AcVec<SqlType>,
    /// The bytes that a row of data takes with its bucket and the number of its key.
    row_bytes: usize,
    /// The values that a constant fills.
    constants: AcVec<u32>,
    /// The values that lie on lines or ways, in the order of their ends in `columns`.
    pub(super) lines: AcVec<u32>,
    /// What later rows read of `columns`, the first `plain_carried` without failed cells.
    carried: AcVec<Carried>,
    plain_carried: usize,
    /// Whether the rows of a bucket start with those of data.
    pub(super) is_data_first: bool,
    pub(super) has_linear: bool,
    pub(super) has_ways: bool,
    /// Whether some value of a row of data lies elsewhere.
    pub(super) has_texts: bool,
}

impl FillSpec {
    /// `columns` has the type of each column of the input, one of which is the
    /// [`Fill::Bucket`], and what fills it. A bucket has a row for each key, in the order of
    /// the first rows of the keys; with `is_data_first` those of data come before the others,
    /// in the order of the input.
    pub fn new(
        columns: &[(SqlType, Fill)],
        is_data_first: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut keys = AcVec::new_in(allocator.clone());
        let mut values = AcVec::new_in(allocator.clone());
        let mut constants = AcVec::new_in(allocator.clone());
        let mut output: AcVec<Columns> = AcVec::new_in(allocator.clone());
        let mut bucket = None;
        for (column, &(ty, fill)) in columns.iter().enumerate() {
            let is_like = |of: u32| columns.get(of as usize).is_some_and(|it| it.0 == ty);
            let source = match fill {
                Fill::Bucket if bucket.is_none() && ty.is_timestamp() => Source::Bucket,
                Fill::Key if ty.vector_width().is_some() => Source::Key,
                Fill::Constant | Fill::Null => Source::Current,
                Fill::Previous(of) if of as usize == column => Source::Previous,
                Fill::Previous(of) if is_like(of) => Source::PreviousOf(of),
                Fill::Linear if is_linear(ty) => Source::Linear,
                Fill::Way if ty == SqlType::BINARY => Source::Way,
                _ => {
                    return Err(KernelError::invalid(format!(
                        "no FILL of the {ty} column {column} by {fill:?}"
                    )))
                }
            };
            let column = column as u32;
            let field = match source {
                Source::Bucket => {
                    bucket = Some((column, ty));
                    0
                }
                Source::Key => {
                    keys.push((column, ty))?;
                    keys.len() - 1
                }
                _ => {
                    if fill == Fill::Constant {
                        constants.push(values.len() as u32)?;
                    }
                    values.push(column)?;
                    values.len() - 1
                }
            };
            match output.last_mut() {
                Some(last) if last.source == source && last.fields.end == field => {
                    last.fields.end += 1
                }
                _ => output.push(Columns { source, fields: field..field + 1 })?,
            }
        }
        let (bucket, bucket_type) =
            bucket.ok_or_else(|| KernelError::invalid("a FILL without a bucket"))?;
        // from the column that another one repeats to its place in a row
        for columns in output.iter_mut() {
            if let Source::PreviousOf(of) = &mut columns.source {
                let place = values.iter().position(|column| column == of);
                if place.is_none() {
                    values.push(*of)?;
                }
                *of = place.unwrap_or(values.len() - 1) as u32;
            }
        }
        let mut types: AcVec<SqlType> = AcVec::with_capacity_in(values.len(), allocator.clone())?;
        let type_of = |&column: &u32| columns.get(column as usize).map(|it| it.0);
        types.extend(values.iter().filter_map(type_of))?;
        let widths = types.iter().map(|ty| ty.vector_width().unwrap_or(0));
        let row_bytes = widths.sum::<usize>() + size_of::<i64>() + size_of::<u32>();
        let mut fields = AcVec::new_in(allocator.clone());
        fields.extend(0..values.len().max(keys.len()) as u32)?;
        let has = |source| output.iter().any(|it: &Columns| it.source == source);
        let mut lines = AcVec::new_in(allocator.clone());
        let mut carried = AcVec::new_in(allocator.clone());
        for columns in output.iter() {
            for field in columns.fields.clone().map(|field| field as u32) {
                let column = match columns.source {
                    Source::Previous => field,
                    Source::PreviousOf(other) => other,
                    Source::Linear | Source::Way => {
                        lines.push(field)?;
                        continue;
                    }
                    Source::Bucket | Source::Key | Source::Current => continue,
                };
                let own = Carried { column, is_line: false };
                if !carried.contains(&own) {
                    carried.push(own)?;
                }
            }
        }
        let has_previous = !carried.is_empty();
        let mut own = AcVec::new_in(allocator.clone());
        own.extend(types.iter().copied())?;
        own.push(SqlType::LONG)?;
        if !lines.is_empty() {
            let bucket = values.len() as u32;
            own.push(SqlType::LONG)?;
            own.extend(
                lines
                    .iter()
                    .filter_map(|&field| types.get(field as usize).copied()),
            )?;
            let read = lines.iter().copied().chain(bucket..own.len() as u32);
            carried.extend(read.map(|column| Carried { column, is_line: true }))?;
        }
        let plain_carried = carried.len();
        let has_texts = types.iter().any(|ty| ty.is_variable());
        let token = own.len() as u32;
        own.push(SqlType::LONG)?;
        if has_previous {
            carried.push(Carried { column: token, is_line: false })?;
        }
        if !lines.is_empty() {
            own.push(SqlType::LONG)?;
            carried.push(Carried { column: token, is_line: true })?;
            carried.push(Carried { column: token + 1, is_line: true })?;
        }
        Ok(Self {
            bucket,
            bucket_type,
            key: match keys.is_empty() {
                true => None,
                false => Some(KeySpec::new(&keys, allocator)?),
            },
            row_bytes,
            values,
            fields,
            is_data_first,
            columns: own,
            constants,
            lines,
            carried,
            plain_carried,
            has_linear: has(Source::Linear),
            has_ways: has(Source::Way),
            has_texts,
            output,
        })
    }

    pub(super) fn row_bytes(&self) -> usize {
        self.row_bytes
    }

    /// One for each value of a row.
    pub(super) fn readers(&self, allocator: &QdbAllocator) -> KernelResult<AcVec<ColumnReader>> {
        let mut readers = AcVec::with_capacity_in(self.values.len(), allocator.clone())?;
        for &ty in self.columns.iter().take(self.values.len()) {
            readers.push(ColumnReader::new(ty, allocator)?)?;
        }
        Ok(readers)
    }

    /// Reads the values of `rows` rows of a batch.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub(super) unsafe fn read(
        &self,
        readers: &mut [ColumnReader],
        columns: &[ColumnDesc],
        rows: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        for (reader, &column) in readers.iter_mut().zip(self.values.iter()) {
            let desc = columns.get(column as usize);
            let desc = desc.ok_or_else(|| KernelError::invalid("a batch without a value"))?;
            // SAFETY: forwarded to the caller.
            unsafe { reader.read(desc, column, rows, tier) }?;
        }
        Ok(())
    }

    pub(super) fn type_of(&self, field: u32) -> KernelResult<SqlType> {
        let ty = self.columns.get(field as usize).copied();
        ty.ok_or_else(|| KernelError::invalid(format!("no value {field} in a FILL")))
    }

    /// The place in [`FillSpec::columns`] of the bucket of a row.
    pub(super) fn bucket_at(&self) -> usize {
        self.values.len()
    }

    /// The place in [`FillSpec::columns`] of the bucket of the row at the other end of a line.
    pub(super) fn end_at(&self) -> usize {
        self.values.len() + 1
    }

    /// The place in [`FillSpec::columns`] of the value `field` of the row at the other end of
    /// its line.
    pub(super) fn end_of(&self, field: u32) -> KernelResult<usize> {
        let place = self.lines.iter().position(|&line| line == field);
        let place =
            place.ok_or_else(|| KernelError::invalid(format!("no line of value {field}")))?;
        Ok(self.end_at() + 1 + place)
    }

    /// The place in [`FillSpec::columns`] of the token of a row, behind which lies that of the row
    /// at the other end of its line.
    pub(super) fn token_at(&self) -> usize {
        self.end_at()
            + if self.has_lines() {
                1 + self.lines.len()
            } else {
                0
            }
    }

    pub(super) fn has_lines(&self) -> bool {
        !self.lines.is_empty()
    }

    /// Place in [`Data::columns`](super::columns::Data) for a non-end column (`0..=bucket_at()`,
    /// or `token_at()`). `None` for end-of-line columns, which live in [`Data::tail`].
    pub(super) fn base_index(&self, column: usize) -> Option<usize> {
        if column <= self.bucket_at() {
            Some(column)
        } else if column == self.token_at() {
            Some(self.bucket_at() + 1)
        } else {
            None
        }
    }

    /// For an end-of-line column in `FillSpec::columns`, returns `(own_base_index, tail_index)`.
    pub(super) fn end_source(&self, column: usize) -> Option<(usize, usize)> {
        if !self.has_lines() {
            return None;
        }
        if column == self.end_at() {
            Some((self.bucket_at(), 0))
        } else if column > self.end_at() && column <= self.end_at() + self.lines.len() {
            let line = column - self.end_at() - 1;
            Some((*self.lines.get(line)? as usize, 1 + line))
        } else if column == self.token_at() + 1 {
            Some((self.bucket_at() + 1, 1 + self.lines.len()))
        } else {
            None
        }
    }

    /// Number of end columns stored in [`Data::tail`](super::columns::Data).
    pub(super) fn tail_count(&self, has_failed: bool) -> usize {
        if self.has_lines() {
            1 + self.lines.len() + has_failed as usize
        } else {
            0
        }
    }

    /// Type of the `tail_idx`-th column in [`Data::tail`](super::columns::Data).
    pub(super) fn tail_type(&self, tail_idx: usize) -> KernelResult<SqlType> {
        if tail_idx == 0 || tail_idx == 1 + self.lines.len() {
            Ok(SqlType::LONG)
        } else if let Some(&field) = self.lines.get(tail_idx - 1) {
            self.type_of(field)
        } else {
            Err(KernelError::invalid(format!(
                "no tail column {tail_idx} in a FILL"
            )))
        }
    }

    /// What later rows read.
    pub(super) fn carried(&self, has_failed: bool) -> &[Carried] {
        match has_failed {
            true => &self.carried,
            false => self.carried.get(..self.plain_carried).unwrap_or_default(),
        }
    }

    /// The place in [`FillSpec::carried`] of a column.
    pub(super) fn carried_at(&self, column: usize, is_line: bool) -> KernelResult<usize> {
        let own = Carried { column: column as u32, is_line };
        let place = self.carried.iter().position(|it| *it == own);
        place.ok_or_else(|| KernelError::invalid(format!("no later row reads the column {column}")))
    }
}

/// What the rows that a FILL adds have in the columns with a constant.
pub(super) struct Constants {
    /// By value of a row a column with one row: the constant, or NULL for a column without one.
    values: AcVec<Column>,
    /// Reused across executions and columns to decode single-row constant values.
    reader: ColumnReader,
    _kept: Kept,
}

impl Renew for Constants {
    fn renew(&mut self, excess: &mut Excess) {
        self.reset_nulls();
        self.reader.renew(excess);
        self._kept.renew(excess);
    }
}

impl Constants {
    /// One row of NULLs for each value, before [`Constants::set`].
    pub fn empty(spec: &FillSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut values = AcVec::with_capacity_in(spec.values.len(), allocator.clone())?;
        for field in 0..spec.values.len() as u32 {
            values.push(Column::nulls(spec.type_of(field)?, 1, allocator)?)?;
        }
        Ok(Self {
            values,
            reader: ColumnReader::new(SqlType::LONG, allocator)?,
            _kept: Kept::new(allocator),
        })
    }

    /// Resets every constant slot to NULL so freed arena views can never dangle.
    fn reset_nulls(&mut self) {
        for own in self.values.iter_mut() {
            let _ = own.set_nulls(0..1);
        }
    }

    /// `columns` describes one row, with the value that the rows which a FILL adds have in
    /// each column with a [`Fill::Constant`].
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub unsafe fn new(
        spec: &FillSpec,
        columns: &[ColumnDesc],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut own = Self::empty(spec, allocator)?;
        // SAFETY: forwarded to the caller.
        unsafe { own.set(spec, columns) }?;
        Ok(own)
    }

    /// Replaces the values of the columns with a [`Fill::Constant`].
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub unsafe fn set(&mut self, spec: &FillSpec, columns: &[ColumnDesc]) -> KernelResult<()> {
        if spec.constants.is_empty() {
            return Ok(());
        }
        self.reset_nulls();
        self._kept.renew(&mut Excess::new(0));
        let res = (|| -> KernelResult<()> {
            for &field in spec.constants.iter() {
                let column = spec.values.get(field as usize).copied().unwrap_or(0);
                let ty = spec.type_of(field)?;
                let desc = columns.get(column as usize);
                let desc = desc.ok_or_else(|| KernelError::invalid("a FILL without a constant"))?;
                self.reader.set_type(ty)?;
                // SAFETY: forwarded to the caller.
                unsafe {
                    self.reader.read(desc, column, 1, Tier::detect())?;
                    self._kept.keep_column(&mut self.reader, field, 0)?;
                }
                if let Some(own) = self.values.get_mut(field as usize) {
                    own.write(0, self.reader.vector().bytes());
                }
            }
            if !self._kept.failed.is_empty() {
                return Err(KernelError::invalid("a constant of a FILL that failed"));
            }
            Ok(())
        })();
        if res.is_err() {
            self.reset_nulls();
            self._kept.renew(&mut Excess::new(0));
        }
        res
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self._kept.failed.allocator()
    }

    /// The constant for the value `field`.
    pub fn value(&self, field: u32) -> &[u8] {
        self.values
            .get(field as usize)
            .map_or(&[], |value| value.bytes(0..1))
    }
}
