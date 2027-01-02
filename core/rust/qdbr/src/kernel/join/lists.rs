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

//! The lists of rows and pairs that the drivers of a join write.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::rows::select;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::lists::room_for;
use crate::kernel::simd::{Simd, SimdTask, Tier};
use crate::kernel::BATCH_ROWS;

/// The rows of output from which a call returns them rather than test more pairs.
const FULL_ROWS: usize = BATCH_ROWS / 4 * 3;
/// The batches of pairs after which a call returns the rows found, however few: who reads the
/// result as it comes does not wait for more.
const HELD_ROUNDS: usize = 512;

/// Whether a driver returns the `rows` rows it has rather than test more pairs, of which it
/// tested `rounds` batches for them. The consumer has enough with `wanted` rows.
pub fn is_enough(rows: usize, wanted: usize, rounds: usize) -> bool {
    rows >= wanted.clamp(1, FULL_ROWS) || rows > 0 && rounds >= HELD_ROUNDS
}

/// The flags of a batch, a byte per row, as they are.
pub fn flags(rows: &mut OwnedVector) -> KernelResult<&mut [u8]> {
    // the values of a vector stay when its length does
    rows.dense::<u8>(rows.rows())
}

/// Writes the rows whose flag, 0 or 1, is that of `is_wanted` to the start of `target`, in
/// ascending order, and returns how many there are. The flags then tell which rows the list has.
pub fn list_rows(
    tier: Tier,
    flags: &mut [u8],
    is_wanted: bool,
    target: &mut AcVec<u32>,
) -> KernelResult<usize> {
    if !is_wanted {
        flags.iter_mut().for_each(|flag| *flag ^= 1);
    }
    let mut values = Vector::new(1);
    // SAFETY: the flags outlive the vector, and nothing writes them while it reads.
    unsafe { values.borrow(flags.as_ptr(), flags.len(), false) };
    let target = room_for(flags.len(), target)?;
    select(tier, &values, Sel::All(flags.len()), target)
}

/// Writes the value of `list` at each of the `positions` to `target`.
pub struct TakeAt<'a, T> {
    pub list: &'a [T],
    pub positions: &'a [u32],
    pub target: &'a mut [T],
}

impl<T: Copy + Default> SimdTask for TakeAt<'_, T> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        for (value, &at) in self.target.iter_mut().zip(self.positions) {
            *value = self.list.get(at as usize).copied().unwrap_or_default();
        }
    }
}
