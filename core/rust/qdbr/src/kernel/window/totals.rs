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

//! Aggregates over whole partitions, from a state for each key that a driver meets.
//!
//! A function over the rows of a window reads the values of its arguments once the rows of
//! each partition are together. An aggregate over whole partitions does not need that: a driver
//! adds each row to the state of its key while the rows come in, as a GROUP BY does, and only
//! the states go to their partitions. There [`MergedStates`] makes the result of a partition
//! from the states of all drivers.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::fold::FoldKernel;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{self, SharedStates, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::OwnedVector;
use crate::kernel::simd::Tier;
use crate::kernel::window::aggregate::{Results, WindowFold};
use crate::kernel::window::failures::Failures;
use crate::kernel::window::memory::{with_width, Buffer, Cells, Order};
use crate::kernel::window::{pieces, task_positions, Function, Pass, Rows};
use std::ops::Range;

/// An aggregate whose states several drivers have.
pub trait Total: Send + Sync {
    /// Makes the states, adds rows to them and merges them.
    fn aggregate(&self) -> &dyn agg::Aggregate;

    /// Writes the result of each of `states` to the cell of the row at its place among
    /// `positions`. Neighbours may share a state.
    ///
    /// # Safety
    /// As for [`Results::write`].
    unsafe fn finish(
        &self,
        states: States,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
    ) -> KernelResult<()>;

    /// See [`Results::failures`].
    fn failures(&mut self) -> Option<&mut Failures>;
}

/// The [`Total`] of a fold.
pub struct FoldTotal<F: WindowFold, R> {
    fold: F,
    aggregate: FoldKernel<F>,
    results: R,
}

impl<F: WindowFold, R: Results<F::Out>> FoldTotal<F, R> {
    pub fn new(fold: F, results: R, tier: Tier) -> Self {
        Self {
            fold,
            aggregate: FoldKernel::new(fold, tier),
            results,
        }
    }
}

impl<F: WindowFold, R: Results<F::Out>> Total for FoldTotal<F, R> {
    fn aggregate(&self) -> &dyn agg::Aggregate {
        &self.aggregate
    }

    unsafe fn finish(
        &self,
        states: States,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
    ) -> KernelResult<()> {
        states.check(positions.len())?;
        let fill = |out: &mut [F::Out]| {
            for (out, state) in out.iter_mut().zip(states.iter()) {
                *out = self.fold.finish(state.read());
            }
            Ok(())
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.results.write(cells, order, positions, buffer, fill) }
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.results.failures()
    }
}

/// The [`Total`] of any aggregate of a GROUP BY whose states have a fixed size. Its results may
/// fail.
pub struct GroupTotal {
    aggregate: Box<dyn agg::Aggregate>,
    width: usize,
    failures: Failures,
    allocator: QdbAllocator,
}

impl GroupTotal {
    pub fn new(
        aggregate: Box<dyn agg::Aggregate>,
        result: SqlType,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let width = result.vector_width();
        Ok(Self {
            aggregate,
            width: width.ok_or_else(|| KernelError::invalid("a result without a width"))?,
            failures: Failures::new(allocator),
            allocator: allocator.clone(),
        })
    }
}

impl Total for GroupTotal {
    fn aggregate(&self) -> &dyn agg::Aggregate {
        &*self.aggregate
    }

    unsafe fn finish(
        &self,
        states: States,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        _buffer: &mut Buffer,
    ) -> KernelResult<()> {
        states.check(positions.len())?;
        let mut results = OwnedVector::new(self.width, self.allocator.clone());
        let mut heap = Heap::new(self.allocator.clone());
        let mut errors = CellErrors::new(self.allocator.clone());
        self.aggregate
            .finish(states, &mut results, &mut heap, &mut errors)?;
        let first = positions.start;
        with_width!(self.width, T => {
            // SAFETY: forwarded to the caller.
            unsafe { cells.scatter::<T>(order, positions, results.values()?) }
        });
        for error in errors.records() {
            let row = order.row(first + error.row as usize);
            // SAFETY: the errors outlive the call.
            unsafe { self.failures.push([row], *error) }?;
        }
        Ok(())
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        Some(&mut self.failures)
    }
}

/// The function that merges the states of the rows of each partition, and writes the result to
/// each of these rows.
pub struct MergedStates {
    total: Box<dyn Total>,
    /// Where a row has its state.
    state: u64,
    results: Cells,
    allocator: QdbAllocator,
}

impl MergedStates {
    /// # Safety
    /// The function runs over rows that lie in rows of a store alone. Each of them has a state
    /// of `total` `state` bytes after its address, which nothing else uses, and a cell for its
    /// result.
    pub unsafe fn new(
        total: Box<dyn Total>,
        state: u64,
        results: Cells,
        allocator: &QdbAllocator,
    ) -> Self {
        Self {
            total,
            state,
            results,
            allocator: allocator.clone(),
        }
    }
}

impl Function for MergedStates {
    /// The task that a partition begins in takes all of its rows, which are a few for each
    /// driver.
    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        let next = |position| rows.partitions.next(position).min(rows.len());
        let own = task_positions(task, rows.len());
        let own = next(own.start)..next(own.end);
        let address = |position| rows.order.row(position) as u64;
        // by row: the first one of its partition, whose state takes the others
        let mut firsts = AcVec::with_capacity_in(own.len(), self.allocator.clone())?;
        let mut first = 0;
        firsts.extend(own.clone().map(|position| {
            if rows.partitions.is_marked(position) {
                first = address(position);
            }
            first
        }))?;
        let mut into = AcVec::new_in(self.allocator.clone());
        let mut from = AcVec::new_in(self.allocator.clone());
        for (&first, position) in firsts.iter().zip(own.clone()) {
            if !rows.partitions.is_marked(position) {
                into.push(first)?;
                from.push(address(position))?;
            }
        }
        // SAFETY: the rows have states, and those of a partition are this call's alone.
        let (into, from) = unsafe {
            (
                States::new(&into, self.state),
                SharedStates::new(&from, self.state),
            )
        };
        let mut heap = Heap::new(self.allocator.clone());
        self.total.aggregate().merge(into, from, &mut heap)?;
        let mut buffer = Buffer::new(self.allocator.clone());
        for piece in pieces(own.clone()) {
            let firsts = &firsts[piece.start - own.start..piece.end - own.start];
            // SAFETY: as above, and the rows have a cell for their result.
            unsafe {
                let states = States::new(firsts, self.state);
                self.total
                    .finish(states, self.results, rows.order, piece, &mut buffer)
            }?;
        }
        Ok(None)
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.total.failures()
    }
}
