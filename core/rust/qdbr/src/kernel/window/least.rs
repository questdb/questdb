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

//! `min(DOUBLE)`, for which values that lie within [`TOLERANCE`] of each other are equal,
//! and the first of equal values stays.
//!
//! So a value replaces the one that a frame *keeps* when it is lower by more than the
//! tolerance. Being equal is not transitive, so what a frame keeps depends on the order of
//! its rows, and on where it starts:
//!
//! - A frame that starts with its partition keeps a value and replaces it by one that is
//!   lower than it.
//! - A frame that slides keeps the last value that is lower than *all* the rows of the
//!   frame before it. That is what a deque has at its front, which a value only reaches by
//!   being lower than every entry behind it.
//!
//! The second kind merges without a loss: the last such value of two ranges is that of the
//! later one if it is lower than all of the earlier one, and else that of the earlier one,
//! since the later range has no lower value of the kind. The first kind merges a range
//! whose lowest value does not replace the kept one, and a range whose lowest value is
//! lower than all before it, which then replaces whatever is kept; see [`Least::merges`].
//! The rows of any other range are added one by one. Only values that fall by less than the
//! tolerance from row to row have many of these.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::extreme::Extremal;
use crate::kernel::agg::fold::{Fold, RUN};
use crate::kernel::error::KernelResult;
use crate::kernel::simd::Simd;
use crate::kernel::window::aggregate::{PlainFront, WindowFold};
use crate::kernel::window::memory::{Cells, Order};
use crate::kernel::window::{task_positions, Function, Pass, Rows};

/// Doubles that differ by no more are equal.
pub const TOLERANCE: f64 = 1e-10;

/// Whether `value` is lower than `than`, which is NaN for no value.
#[inline(always)]
#[allow(clippy::neg_cmp_op_on_partial_ord)] // one comparison, which NaN passes
fn is_lower(value: f64, than: f64) -> bool {
    value.is_finite() && !(than - value <= TOLERANCE)
}

#[inline(always)]
fn lower(value: f64, than: f64) -> f64 {
    if is_lower(value, than) {
        value
    } else {
        than
    }
}

/// The least value of frames that slide, or of frames that start with their partition.
#[derive(Copy, Clone)]
pub struct Least<const IS_SLIDING: bool>;

/// What a range of rows has, NaN for none.
#[derive(Copy, Clone)]
pub struct LeastState {
    least: f64,
    /// The last value that is lower than all before it.
    last: f64,
    /// The value that a frame which starts with its partition keeps.
    kept: f64,
}

impl<const IS_SLIDING: bool> Fold for Least<IS_SLIDING> {
    type State = LeastState;
    type Row = f64;
    type Out = f64;

    const HAS_RUNS: bool = true;

    fn empty(self) -> LeastState {
        LeastState { least: f64::NAN, last: f64::NAN, kept: f64::NAN }
    }

    #[inline(always)]
    fn add(self, state: LeastState, value: f64) -> LeastState {
        LeastState {
            least: if value.is_finite() {
                state.least.min(value)
            } else {
                state.least
            },
            last: if is_lower(value, state.least) {
                value
            } else {
                state.last
            },
            kept: if IS_SLIDING {
                state.kept
            } else {
                lower(value, state.kept)
            },
        }
    }

    /// Skips the values that replace nothing.
    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, mut state: LeastState, values: &[f64]) -> LeastState {
        for values in values.chunks(RUN) {
            let least = f64::out::<false>(f64::best::<false, _>(simd, values));
            // a value that is lower than the least one is lower than the kept one
            let than = if IS_SLIDING { state.least } else { state.kept };
            if is_lower(least, than) {
                state = values
                    .iter()
                    .fold(state, |state, &value| self.add(state, value));
            } else {
                state.least = state.least.min(least);
            }
        }
        state
    }

    #[inline(always)]
    fn merge(self, into: LeastState, from: LeastState) -> LeastState {
        LeastState {
            least: into.least.min(from.least),
            last: if is_lower(from.last, into.least) {
                from.last
            } else {
                into.last
            },
            kept: if IS_SLIDING {
                into.kept
            } else {
                lower(from.last, into.kept)
            },
        }
    }

    #[inline(always)]
    fn finish(self, state: LeastState) -> f64 {
        if IS_SLIDING {
            state.last
        } else {
            state.kept
        }
    }
}

impl<const IS_SLIDING: bool> WindowFold for Least<IS_SLIDING> {
    type Front = PlainFront<Self::State>;

    #[inline(always)]
    fn merges(self, into: LeastState, from: LeastState) -> bool {
        IS_SLIDING || !is_lower(from.least, into.kept) || from.last == from.least
    }

    #[inline(always)]
    fn add_before(self, state: LeastState, value: f64) -> LeastState {
        self.merge(self.add(self.empty(), value), state)
    }
}

/// The least value of a partition without the current row: of what the rows before it keep,
/// and what those after it keep from the last one back.
///
/// The task in which a partition starts writes its results, so one thread does a partition.
pub struct LeastOfOthers {
    values: Cells,
    results: Cells,
    allocator: QdbAllocator,
}

impl LeastOfOthers {
    /// # Safety
    /// The function runs over rows with a readable `f64` in `values` and a cell for one in
    /// `results`.
    pub unsafe fn new(values: Cells, results: Cells, allocator: &QdbAllocator) -> Self {
        Self { values, results, allocator: allocator.clone() }
    }

    fn partition(
        &self,
        order: Order,
        positions: std::ops::Range<usize>,
        before: &mut AcVec<f64>,
    ) -> KernelResult<()> {
        // SAFETY: `new` asked for the values, here and below.
        let value = |position| unsafe { self.values.read::<f64>(order.row(position)) };
        before.clear();
        before.reserve(positions.len())?;
        let mut kept = f64::NAN;
        for position in positions.clone() {
            before.push(kept)?;
            kept = lower(value(position), kept);
        }
        kept = f64::NAN;
        for (position, &before) in positions.zip(before.iter()).rev() {
            let result = lower(kept, before);
            // SAFETY: as above, for the results; a partition is in one task.
            unsafe { self.results.write(order.row(position), result) };
            kept = lower(value(position), kept);
        }
        Ok(())
    }
}

impl Function for LeastOfOthers {
    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        let positions = task_positions(task, rows.len());
        let mut before = AcVec::new_in(self.allocator.clone());
        let mut start = rows.partitions.next(positions.start);
        while start < positions.end {
            let end = rows.partitions.next(start + 1).min(rows.len());
            self.partition(rows.order, start..end, &mut before)?;
            start = end;
        }
        Ok(None)
    }
}
