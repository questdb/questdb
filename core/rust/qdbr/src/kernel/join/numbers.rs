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

//! The rows of a table by number.
//!
//! When every key has one row, the number of a row stands for all of its values. So a GROUP BY
//! over a join whose keys are build columns, those of the join among them, may group by the
//! number, and read the values once per group, see [`NumberedReader`], and not once per pair.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::SqlType;
use crate::kernel::join::build::Build;
use crate::kernel::join::probe::gather_stored;
use crate::kernel::join::spec::{JoinSpec, StoredField};
use crate::kernel::lists::room_for;
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::hint::select_unpredictable;
use std::sync::Arc;

/// Numbers from 0 on for the rows of a table that lie in one block, by their distance from its
/// start. The last number is that of the NULL row, which lies elsewhere.
#[derive(Copy, Clone, Debug)]
pub struct RowNumbers {
    start: u64,
    stride: u32,
    /// The stride is an odd number times two to the power of `shift`. A product with `inverse`
    /// divides by the odd one when nothing is left over, in the 32 bits of a number.
    shift: u32,
    inverse: u32,
    null_row: u64,
    null_number: u32,
}

impl RowNumbers {
    /// The numbers of `rows` rows of `stride` bytes from `start` on, or None when an INT does
    /// not hold them.
    pub fn new(start: u64, rows: usize, stride: usize, null_row: u64) -> Option<Self> {
        let null_number = u32::try_from(rows).ok()?;
        if null_number >= i32::MAX as u32 || stride == 0 {
            return None;
        }
        let shift = stride.trailing_zeros();
        let odd = (stride >> shift) as u32;
        // an odd number is its own inverse in 3 bits, and each step doubles them
        let inverse = (0..4).fold(odd, |inverse, _| {
            inverse.wrapping_mul(2u32.wrapping_sub(odd.wrapping_mul(inverse)))
        });
        let stride = u32::try_from(stride).ok()?;
        Some(Self {
            start,
            stride,
            shift,
            inverse,
            null_row,
            null_number,
        })
    }

    /// The number after the last one.
    pub fn count(self) -> u32 {
        self.null_number + 1
    }

    /// Writes the number of each of `rows`, which are rows of the table or its NULL row.
    pub fn number_all(self, tier: Tier, rows: &[u64], numbers: &mut [i32]) {
        dispatch(tier, NumberAll { of: self, rows, numbers });
    }

    /// Writes the address of the row with each of `numbers`.
    pub fn locate_all(self, tier: Tier, numbers: &[i32], rows: &mut [u64]) -> KernelResult<()> {
        let most = dispatch(tier, LocateAll { of: self, numbers, rows });
        if most > self.null_number {
            return Err(KernelError::invalid(format!(
                "no build row has the number {most}"
            )));
        }
        Ok(())
    }
}

/// See [`RowNumbers::number_all`].
struct NumberAll<'a> {
    of: RowNumbers,
    rows: &'a [u64],
    numbers: &'a mut [i32],
}

impl SimdTask for NumberAll<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let RowNumbers { start, shift, inverse, null_row, null_number, .. } = self.of;
        for (number, &row) in self.numbers.iter_mut().zip(self.rows) {
            let own = ((row.wrapping_sub(start) >> shift) as u32).wrapping_mul(inverse);
            *number = select_unpredictable(row == null_row, null_number, own) as i32;
        }
    }
}

/// See [`RowNumbers::locate_all`]. Returns the highest number, where a negative one is the
/// highest of all.
struct LocateAll<'a> {
    of: RowNumbers,
    numbers: &'a [i32],
    rows: &'a mut [u64],
}

impl SimdTask for LocateAll<'_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> u32 {
        let RowNumbers { start, stride, null_row, null_number, .. } = self.of;
        let mut most = 0;
        for (row, &number) in self.rows.iter_mut().zip(self.numbers) {
            let number = number as u32;
            most = most.max(number);
            let own = start.wrapping_add(number as u64 * stride as u64);
            *row = select_unpredictable(number == null_number, null_row, own);
        }
        most
    }
}

/// Reads build columns of a join by the numbers of their rows. One per thread.
pub struct NumberedReader {
    spec: Arc<JoinSpec, QdbAllocator>,
    /// The columns, by their location in `spec.layout` or `spec.values`.
    fields: AcVec<StoredField>,
    numbers: ColumnReader,
    rows: AcVec<u64>,
    links: AcVec<u64>,
    tier: Tier,
}

impl NumberedReader {
    /// `columns`: indexes in [`SpecParts::stored`](super::SpecParts::stored).
    pub fn new(
        spec: Arc<JoinSpec, QdbAllocator>,
        columns: &[u32],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            fields: spec.fields_of(columns, allocator)?,
            spec,
            numbers: ColumnReader::new(SqlType::INT, allocator)?,
            rows: AcVec::new_in(allocator.clone()),
            links: AcVec::new_in(allocator.clone()),
            tier: Tier::detect(),
        })
    }

    /// Adds the columns to `batch`, which ended, for the build rows whose numbers its column
    /// `column` holds.
    ///
    /// # Safety
    /// What the batch and the rows of the table point at is still there.
    pub unsafe fn read(
        &mut self,
        build: &Build,
        batch: &mut RowBatch,
        column: usize,
    ) -> KernelResult<()> {
        if !Arc::ptr_eq(&self.spec, build.spec()) && !self.spec.is_compatible_with(build.spec()) {
            return Err(KernelError::invalid("a part of another join"));
        }
        let table = build.table()?;
        let of = table
            .returned_numbers()
            .ok_or_else(|| KernelError::invalid("a build without numbers for its rows"))?;
        let desc = batch
            .columns()
            .get(column)
            .ok_or_else(|| KernelError::invalid("a batch without the numbers of build rows"))?;
        let count = batch.rows();
        // SAFETY: forwarded to the caller.
        unsafe { self.numbers.read(desc, column as u32, count, self.tier) }?;
        let rows = room_for(count, &mut self.rows)?;
        of.locate_all(self.tier, self.numbers.vector().values()?, rows)?;
        let mut links_ready = false;
        // SAFETY: each number is one of a row of the table or of its NULL row.
        unsafe {
            gather_stored(
                &self.spec,
                table,
                &self.fields,
                rows,
                Some(&mut self.links),
                &mut links_ready,
                table.is_large,
                table.is_large,
                batch,
            )
        }?;
        batch.end(count, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_and_its_number_lead_to_each_other() {
        let null_row = 0x7000_1238;
        for stride in (8..=400).step_by(8).chain([1 << 20, 24 << 10]) {
            for rows in [0usize, 1, 700, 100_000_000] {
                let start = 0x1_2345_6780;
                let of = RowNumbers::new(start, rows, stride, null_row).unwrap();
                assert_eq!(of.count() as usize, rows + 1);
                let row = |number: usize| match number {
                    _ if number == rows => null_row,
                    _ => start + (number * stride) as u64,
                };
                let some = (0..rows.min(300)).chain(rows.saturating_sub(300)..=rows);
                let expected: Vec<i32> = some.map(|number| number as i32).collect();
                let addresses: Vec<u64> = expected.iter().map(|&at| row(at as usize)).collect();
                let mut numbers = vec![-1; expected.len()];
                of.number_all(Tier::detect(), &addresses, &mut numbers);
                assert_eq!(numbers, expected, "{stride}");
                let mut located = vec![0; expected.len()];
                of.locate_all(Tier::detect(), &numbers, &mut located)
                    .unwrap();
                assert_eq!(located, addresses, "{stride}");
                for wrong in [rows as i32 + 1, -1, i32::MIN] {
                    numbers[0] = wrong;
                    let error = of.locate_all(Tier::detect(), &numbers, &mut located);
                    let message = format!("no build row has the number {}", wrong as u32);
                    assert_eq!(error.unwrap_err().to_string(), message);
                }
            }
        }
        let most = i32::MAX as usize;
        assert!(RowNumbers::new(0, most - 1, 8, null_row).is_some());
        assert!(RowNumbers::new(0, most, 8, null_row).is_none());
    }
}
