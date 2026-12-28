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

//! The arguments of a function at neighbouring positions, one after another in memory.

use crate::allocator::QdbAllocator;
use crate::kernel::agg::fold::Row;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::window::frame::ArgCache;
use crate::kernel::window::memory::{with_width, Cells, Order, Stretch};
use alloc_checked::claim::Claim;
use std::ops::Range;

/// The most arguments of an aggregate.
const ARGUMENTS: usize = 2;

/// A column that a function reads.
#[derive(Copy, Clone, Debug)]
pub struct Argument {
    pub cells: Cells,
    /// The bytes of a value: 1, 2, 4, 8, 16 or 32.
    pub width: usize,
}

impl Claim for Argument {}

impl Argument {
    const NONE: Self = Self { cells: Cells::NONE, width: 1 };
}

/// A range of positions with the values of the arguments there, see [`Stretch`].
pub struct Loaded {
    count: usize,
    stretches: [Stretch; ARGUMENTS],
    vectors: [Vector; ARGUMENTS],
    /// The values of [`Loaded::part`].
    parts: [Vector; ARGUMENTS],
    pub positions: Range<usize>,
}

impl Loaded {
    pub fn new(arguments: &[Argument], allocator: &QdbAllocator) -> KernelResult<Self> {
        if arguments.len() > ARGUMENTS {
            return Err(KernelError::invalid("too many arguments of an aggregate"));
        }
        let mut all = [Argument::NONE; ARGUMENTS];
        all.iter_mut()
            .zip(arguments)
            .for_each(|(to, from)| *to = *from);
        if let Some(argument) = all
            .iter()
            .find(|argument| !matches!(argument.width, 1 | 2 | 4 | 8 | 16 | 32))
        {
            let width = argument.width;
            return Err(KernelError::invalid(format!(
                "no value is {width} bytes wide"
            )));
        }
        let vectors = || all.map(|argument| Vector::new(argument.width));
        Ok(Self {
            count: arguments.len(),
            stretches: [
                Stretch::new(all[0].cells, allocator)?,
                Stretch::new(all[1].cells, allocator)?,
            ],
            vectors: vectors(),
            parts: vectors(),
            positions: 0..0,
        })
    }

    /// The same for the columns of a batch, which come with [`Loaded::load_columns`].
    pub fn of_widths(widths: &[usize], allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut arguments = [Argument::NONE; ARGUMENTS];
        for (argument, &width) in arguments.iter_mut().zip(widths) {
            argument.width = width;
        }
        Self::new(arguments.get(..widths.len()).unwrap_or(&[]), allocator)
    }

    /// Loads the values of the first `rows` rows of `columns`.
    ///
    /// # Safety
    /// As for [`Loaded::load`].
    pub unsafe fn load_columns(&mut self, columns: &[Cells], rows: usize) -> KernelResult<()> {
        self.set_columns(columns)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.load(Order::Same(rows), 0..rows) }
    }

    /// Has the arguments take the values of `columns` from now on.
    pub fn set_columns(&mut self, columns: &[Cells]) -> KernelResult<()> {
        if columns.len() < self.count {
            return Err(KernelError::invalid("a call without its arguments"));
        }
        for (stretch, &cells) in self.stretches.iter_mut().zip(columns) {
            stretch.set_cells(cells);
        }
        self.positions = 0..0;
        Ok(())
    }

    /// Loads the values of the rows at `positions`.
    ///
    /// # Safety
    /// Every row of `order` has a readable value in the cells of each argument, which do
    /// not change as long as the values are in use.
    pub unsafe fn load(&mut self, order: Order, positions: Range<usize>) -> KernelResult<()> {
        let stretches = self.stretches.iter_mut().take(self.count);
        for (stretch, vector) in stretches.zip(&mut self.vectors) {
            let at = positions.clone();
            // SAFETY: forwarded to the caller.
            with_width!(vector.width(), T => unsafe { stretch.load::<T>(order, at) })?;
            // SAFETY: the values stay in the stretch or the column until the next load.
            unsafe { vector.borrow(stretch.address(), positions.len(), false) };
        }
        self.positions = positions;
        Ok(())
    }

    /// Loads `positions` through the per-piece `cache` when `order` is non-contiguous so multiple
    /// functions reading the same column share one gather.
    ///
    /// # Safety
    /// As for [`Loaded::load`]. The caller must not mutate `cache` while the vectors borrowed from
    /// `self` remain in use, and must call [`Loaded::detach`] before returning to another pass.
    #[inline(always)]
    pub unsafe fn load_cached(
        &mut self,
        order: Order,
        positions: Range<usize>,
        cache: &mut ArgCache,
    ) -> KernelResult<()> {
        if matches!(order, Order::Same(_)) {
            // SAFETY: forwarded to the caller.
            return unsafe { self.load(order, positions) };
        }
        let mut indices = [0usize; ARGUMENTS];
        for (i, (stretch, vector)) in self
            .stretches
            .iter()
            .zip(&self.vectors)
            .take(self.count)
            .enumerate()
        {
            // SAFETY: forwarded to the caller.
            indices[i] =
                unsafe { cache.ensure(stretch.cells(), vector.width(), order, positions.clone()) }?;
        }
        for (i, vector) in self.vectors.iter_mut().take(self.count).enumerate() {
            let stretch = cache.get(indices[i]);
            let offset = positions.start - stretch.positions.start;
            // SAFETY: `stretch` covers `positions` and stays live until `cache` is mutated.
            unsafe {
                let ptr = stretch.address().add(offset * vector.width());
                vector.borrow(ptr, positions.len(), false);
            }
        }
        self.positions = positions;
        Ok(())
    }

    /// Drops transient `ArgCache` borrows so future loads never dereference stale pointers.
    #[inline(always)]
    pub fn detach(&mut self) {
        for vector in &mut self.vectors {
            vector.clear();
        }
        for part in &mut self.parts {
            part.clear();
        }
        self.positions = 0..0;
    }

    #[inline(always)]
    pub fn has(&self, positions: &Range<usize>) -> bool {
        positions.start >= self.positions.start && positions.end <= self.positions.end
    }

    /// The values of all loaded positions.
    #[inline(always)]
    pub fn columns<R: Row>(&self) -> KernelResult<R::Columns<'_>> {
        R::columns(&self.vectors[..self.count], Sel::All(self.positions.len()))
    }

    /// The values of `positions`, which are loaded.
    #[inline(always)]
    pub fn part<R: Row>(&mut self, positions: &Range<usize>) -> KernelResult<R::Columns<'_>> {
        R::columns(self.slice(positions)?, Sel::All(positions.len()))
    }

    /// The vectors of the values of `positions`, which are loaded.
    #[inline(always)]
    pub fn slice(&mut self, positions: &Range<usize>) -> KernelResult<&[Vector]> {
        if !self.has(positions) {
            return Err(KernelError::invalid("values that are not loaded"));
        }
        let from = positions.start - self.positions.start;
        for (vector, part) in self.vectors.iter().zip(&mut self.parts).take(self.count) {
            let values = vector.bytes()[from * vector.width()..].as_ptr();
            // SAFETY: the vector has values for all loaded positions, which outlive the part.
            unsafe { part.borrow(values, positions.len(), false) };
        }
        Ok(&self.parts[..self.count])
    }
}
