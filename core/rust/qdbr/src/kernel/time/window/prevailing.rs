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

//! The rows that prevail when the windows of a left batch begin, for a right side that has the
//! rows of the windows alone ([`Prevailing::InLeft`]): an ASOF JOIN found them before, and so
//! their values are columns of the left side.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::Tier;
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::lookup::RowTimes;
use crate::kernel::time::positions::{Arrays, Column};
#[cfg(doc)]
use crate::kernel::time::window::frames::Prevailing;
use crate::kernel::time::window::no_argument;
use crate::kernel::BATCH_ROWS;

/// The columns of the left side with the values of the rows that prevail.
#[derive(Copy, Clone, Debug)]
pub struct PrevailingParts<'a> {
    /// The time of the row, of the type of the right side. NULL for a left row without one.
    pub time: u32,
    /// A column for each one that the right side keeps by position.
    pub values: &'a [u32],
}

/// The same, as the plan of the join keeps it.
pub struct PrevailingSpec {
    time: (u32, SqlType),
    columns: AcVec<u32>,
    /// The types of the values, none for a join of pairs, whose caller reads the columns.
    types: AcVec<SqlType>,
}

impl PrevailingSpec {
    /// The rows of a right side whose times have the type `time`, and which keeps columns of the
    /// types `right` by position.
    pub fn new(
        parts: PrevailingParts,
        time: SqlType,
        right: &[SqlType],
        has_pairs: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if parts.values.len() != right.len() {
            return Err(no_argument());
        }
        let types = if has_pairs {
            AcVec::new_in(allocator.clone())
        } else {
            copied(right, allocator)?
        };
        let columns = copied(parts.values, allocator)?;
        Ok(Self { time: (parts.time, time), columns, types })
    }

    pub fn columns(&self) -> &[u32] {
        &self.columns
    }
}

/// The rows of a left batch. The position of one is the number of its left row.
pub struct PrevailingRows {
    times: RowTimes,
    values: AcVec<(u32, ColumnReader)>,
    /// The address of the dictionary of each column, 0 for one that is no SYMBOL.
    symbols: AcVec<u64>,
    /// The left rows whose windows have one.
    rows: AcVec<u32>,
    tier: Tier,
}

impl Renew for PrevailingRows {
    fn renew(&mut self, excess: &mut Excess) {
        self.values
            .iter_mut()
            .for_each(|(_, reader)| reader.renew(excess));
        self.symbols.fill(0);
        renew_all(&mut [&mut self.times, &mut self.rows], excess);
    }
}

impl PrevailingRows {
    pub fn new(spec: &PrevailingSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let count = spec.types.len();
        let mut values = AcVec::with_capacity_in(count, allocator.clone())?;
        for (&column, &ty) in spec.columns.iter().zip(spec.types.iter()) {
            values.push((column, ColumnReader::new(ty, allocator)?))?;
        }
        let mut symbols = AcVec::with_capacity_in(count, allocator.clone())?;
        symbols.resize(count, 0)?;
        Ok(Self {
            times: RowTimes::new(spec.time, allocator)?,
            values,
            symbols,
            rows: AcVec::new_in(allocator.clone()),
            tier: Tier::detect(),
        })
    }

    /// Reads the values for the first `rows` rows of a left batch. `opens` tells for each
    /// whether its window has the row that prevails.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`], for as long as anyone reads the values.
    pub unsafe fn read(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        opens: &[bool],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below. The time of a row for which the filter
        // failed is there beside the error, which the filter meets again.
        unsafe { self.times.read(columns, rows) }?;
        self.rows.clear();
        let found = self.times.values()?.iter().zip(opens).enumerate();
        let found = found.filter(|(_, (&time, &opens))| opens && time != NULL_TIME);
        self.rows.extend(found.map(|(row, _)| row as u32))?;
        for ((column, reader), symbols) in self.values.iter_mut().zip(self.symbols.iter_mut()) {
            let desc = columns.get(*column as usize).ok_or_else(no_argument)?;
            unsafe { reader.read(desc, *column, rows, self.tier) }?;
            *symbols = if reader.ty() == SqlType::SYMBOL && desc.layout != layout::DICT {
                desc.symbols
            } else {
                0
            };
        }
        Ok(())
    }

    /// The left rows whose windows have one, ascending.
    pub fn rows(&self) -> &[u32] {
        &self.rows
    }

    pub fn has_errors(&self) -> bool {
        self.values
            .iter()
            .any(|(_, reader)| !reader.errors().is_empty())
    }
}

impl Arrays for PrevailingRows {
    fn column(&self, column: usize) -> KernelResult<Column> {
        let (_, reader) = self.values.get(column).ok_or_else(no_argument)?;
        Ok(Column {
            values: reader.vector().bytes().as_ptr(),
            symbols: self.symbols.get(column).copied().unwrap_or(0),
        })
    }

    fn error(&self, column: usize, position: usize) -> Option<CellError> {
        let (_, reader) = self.values.get(column)?;
        let errors = reader.errors();
        let found = errors.binary_search_by_key(&(position as u64), |error| error.row as u64);
        errors.get(found.ok()?).copied()
    }

    /// Before those of the rows of all windows.
    fn token(&self, position: usize) -> i64 {
        position as i64 - BATCH_ROWS as i64
    }
}
