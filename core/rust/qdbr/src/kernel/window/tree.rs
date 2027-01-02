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

//! The aggregates of blocks of rows, for frames of many rows.
//!
//! The states of blocks of [`BLOCK`] positions, those of [`FANOUT`] such blocks, and so
//! on. The aggregate of any range is that of the rows at its ends and of a few states in
//! between. The tasks build the blocks whatever partitions they cross: nobody asks for a
//! range that crosses one.
//!
//! A running sum of DOUBLEs rounds in an order of its own then: a task that starts inside a
//! partition adds the rows before it block by block, and its own rows one by one. So a value goes
//! through at most `TASK + BLOCK + 3 * FANOUT * levels` additions, some 70,000, where row by row
//! it is as many as rows follow in the partition. The sum is off by at most that many times 2^-53
//! of the sum of the absolute values, 8e-12 of it for any number of rows.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::window::aggregate::WindowFold;
use crate::kernel::window::memory::Shared;
use crate::kernel::window::{task_positions, TASK};
use std::ops::Range;

/// The positions of a block. A frame that needs a part of one adds its rows up with SIMD.
pub const BLOCK: usize = TASK / 16;
/// The states of a level that make one of the next.
pub const FANOUT: usize = 16;

pub struct Tree<F: WindowFold> {
    fold: F,
    /// The states of the blocks, then those of [`FANOUT`] states of the level before.
    levels: AcVec<Shared<F::State>>,
}

impl<F: WindowFold> Tree<F> {
    pub fn new(fold: F, len: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut levels = AcVec::new_in(allocator.clone());
        let mut nodes = len.div_ceil(BLOCK);
        levels.push(Shared::new(nodes, allocator)?)?;
        while nodes > FANOUT {
            nodes = nodes.div_ceil(FANOUT);
            levels.push(Shared::new(nodes, allocator)?)?;
        }
        Ok(Self { fold, levels })
    }

    /// Sets the blocks of task `task` of `len` positions to what `aggregate` makes of their
    /// positions.
    ///
    /// # Safety
    /// Nothing else uses the tree but calls for other tasks.
    #[inline(always)]
    pub unsafe fn build(
        &self,
        task: usize,
        len: usize,
        mut aggregate: impl FnMut(Range<usize>) -> KernelResult<F::State>,
    ) -> KernelResult<()> {
        let positions = task_positions(task, len);
        let blocks = positions.start / BLOCK..positions.end.div_ceil(BLOCK);
        // SAFETY: a block lies in one task; the rest is the caller's.
        let states = unsafe { self.levels[0].write(blocks) }?;
        for (index, state) in states.iter_mut().enumerate() {
            let start = positions.start + index * BLOCK;
            *state = aggregate(start..(start + BLOCK).min(positions.end))?;
        }
        Ok(())
    }

    /// Adds the levels up once every task built its blocks.
    pub fn link(&mut self) -> KernelResult<()> {
        for pair in self.levels.windows(2) {
            // SAFETY: nothing else uses the tree, and the lower level is written.
            let (below, level) = unsafe { (pair[0].read(), pair[1].write(0..pair[1].len())?) };
            for (state, nodes) in level.iter_mut().zip(below.chunks(FANOUT)) {
                let nodes = nodes.iter();
                *state = nodes.fold(self.fold.empty(), |state, &node| {
                    self.fold.merge(state, node)
                });
            }
        }
        Ok(())
    }

    /// Adds the rows of `blocks` to `state` in their order: the largest nodes that merge, and
    /// by `add` the rows of the blocks that do not.
    #[inline(always)]
    pub fn add(
        &self,
        mut state: F::State,
        blocks: Range<usize>,
        mut add: impl FnMut(F::State, Range<usize>) -> KernelResult<F::State>,
    ) -> KernelResult<F::State> {
        let mut at = blocks.start;
        while at < blocks.end {
            let (mut level, mut size) = (0, 1);
            while level + 1 < self.levels.len()
                && at.is_multiple_of(size * FANOUT)
                && at + size * FANOUT <= blocks.end
            {
                (level, size) = (level + 1, size * FANOUT);
            }
            state = loop {
                // SAFETY: `link` came after the calls that wrote the states.
                let node = unsafe { self.levels[level].read() }[at / size];
                if self.fold.merges(state, node) {
                    break self.fold.merge(state, node);
                }
                if level == 0 {
                    break add(state, at * BLOCK..(at + 1) * BLOCK)?;
                }
                (level, size) = (level - 1, size / FANOUT);
            };
            at += size;
        }
        Ok(state)
    }
}
