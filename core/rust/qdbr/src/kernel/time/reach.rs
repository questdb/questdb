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

//! How far a join looks from the time of a left row: the bounds of a window, or the time
//! before a row that its match is looked for.

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::Tier;
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::lookup::first_error;

/// A distance in time, in the unit of the left side. A negative one leads the other way.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Reach {
    Constant(i64),
    /// As many units as a LONG column of the left side says, none for a negative number.
    /// NULL is no distance: a window without one of its bounds is empty.
    Column(u32, Unit),
}

/// What a reach that is a column counts, in the unit of the left side.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Unit {
    /// The length of `per` of them, negative when they lead the other way.
    pub length: i64,
    pub per: i64,
}

impl Unit {
    /// The length of `count` units, at most the longest one, or NULL for NULL.
    #[inline(always)]
    fn times(self, count: i64) -> i64 {
        if count == NULL_TIME {
            return NULL_TIME;
        }
        let magnitude = count.max(0) as i128 * self.length.unsigned_abs() as i128;
        // most units are whole, and a division takes longer than all the rest
        let magnitude = if self.per == 1 {
            magnitude
        } else {
            magnitude / self.per as i128
        };
        let clamped = magnitude.min(i64::MAX as i128) as i64;
        if self.length < 0 {
            -clamped
        } else {
            clamped
        }
    }
}

/// Concrete per-row reach source without closures, suitable for passing into `SimdTask`.
#[derive(Copy, Clone)]
pub enum ReachValues<'a> {
    Constant(i64),
    Column { unit: Unit, counts: &'a [i64] },
}

impl ReachValues<'_> {
    /// The reach of `row`, [`NULL_TIME`] for NULL.
    #[inline(always)]
    pub fn get(self, row: usize) -> i64 {
        match self {
            Self::Constant(length) => length,
            Self::Column { unit, counts } => counts.get(row).map_or(NULL_TIME, |&c| unit.times(c)),
        }
    }
}

/// The reach of each row of a left batch.
pub struct RowReach {
    reach: Reach,
    /// The counts of a reach that is a column.
    counts: Option<Box<ColumnReader, QdbAllocator>>,
    tier: Tier,
}

impl Renew for RowReach {
    fn renew(&mut self, excess: &mut Excess) {
        self.counts.renew(excess);
    }
}

impl RowReach {
    pub fn new(reach: Reach, allocator: &QdbAllocator) -> KernelResult<Self> {
        let counts = match reach {
            Reach::Constant(_) => None,
            Reach::Column(_, unit) if unit.per <= 0 || unit.length == NULL_TIME => {
                return Err(KernelError::invalid("a reach without a unit"));
            }
            Reach::Column(..) => Some(Box::try_new_in(
                ColumnReader::new(SqlType::LONG, allocator)?,
                allocator.clone(),
            )?),
        };
        Ok(Self { reach, counts, tier: Tier::detect() })
    }

    /// Reads the reach of the rows of a batch, and returns the error of the first one that
    /// failed.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub unsafe fn read(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        let (Reach::Column(column, _), Some(counts)) = (self.reach, &mut self.counts) else {
            return Ok(None);
        };
        let desc = columns.get(column as usize);
        let desc = desc.ok_or_else(|| KernelError::invalid("a left batch without a bound"))?;
        // SAFETY: forwarded to the caller.
        unsafe { counts.read(desc, column, rows, self.tier) }?;
        Ok(first_error(None, counts.errors()))
    }

    /// The reach that all rows have, or `None` for a column.
    #[inline(always)]
    pub fn constant(&self) -> Option<i64> {
        match self.reach {
            Reach::Constant(length) => Some(length),
            Reach::Column(..) => None,
        }
    }

    /// Concrete per-row reach values, [`NULL_TIME`] for NULL.
    #[inline(always)]
    pub fn values(&self) -> KernelResult<ReachValues<'_>> {
        match (self.reach, &self.counts) {
            (Reach::Column(_, unit), Some(counts)) => {
                Ok(ReachValues::Column { unit, counts: counts.vector().values()? })
            }
            (Reach::Column(..), None) => Err(KernelError::invalid("a reach without counts")),
            (Reach::Constant(length), _) => Ok(ReachValues::Constant(length)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn unit_times_handles_i64_min_and_avoids_premature_saturation() {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();

        // RowReach::new rejects per <= 0 and length == i64::MIN (NULL_TIME).
        assert!(RowReach::new(
            Reach::Column(0, Unit { length: i64::MIN, per: 1 }),
            allocator
        )
        .is_err());
        assert!(RowReach::new(Reach::Column(0, Unit { length: 1, per: 0 }), allocator).is_err());
        assert!(RowReach::new(Reach::Column(0, Unit { length: 1, per: -1 }), allocator).is_err());

        // Unit::times does not panic or wrap on length == i64::MIN.
        assert_eq!(Unit { length: i64::MIN, per: 1 }.times(1), -i64::MAX);
        assert_eq!(Unit { length: i64::MIN, per: 1 }.times(0), 0);
        assert_eq!(
            Unit { length: i64::MIN, per: 1 }.times(NULL_TIME),
            NULL_TIME
        );
        assert_eq!(Unit { length: i64::MIN, per: 2 }.times(1), -(1i64 << 62));

        // Exact i128 scaling when per > 1 (previously saturated to i64::MAX / 1000).
        let exact = i64::MAX / 100;
        assert_eq!(Unit { length: 1_000, per: 1_000 }.times(exact), exact);
        assert_eq!(Unit { length: -1_000, per: 1_000 }.times(exact), -exact);

        // Negative counts clamp to 0; huge products clamp to +/-i64::MAX (never NULL_TIME).
        assert_eq!(Unit { length: 5, per: 1 }.times(-10), 0);
        assert_eq!(Unit { length: i64::MAX, per: 1 }.times(2), i64::MAX);
        assert_eq!(Unit { length: -i64::MAX, per: 1 }.times(2), -i64::MAX);
    }
}
