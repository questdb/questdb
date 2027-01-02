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

//! The aggregates of blocks of rows, for windows of many rows.
//!
//! A block is [`BLOCK`] positions of the right side, and has the states of their rows; the
//! nodes of [`levels`] above it have those of many blocks. A window is then the rows at its
//! two ends and a few states in between. The blocks go by position alone: some hold rows of
//! several keys, which no window asks for.
//!
//! States only add up. A row never comes out of one again, which floating-point numbers do
//! not allow. Only aggregates whose states have a fixed size have blocks: their merge leaves
//! the state it adds as it was, so any number of threads may add the same block.
//!
//! Nanoseconds per left row for a sum, by the rows of a block, on one thread of an M4 Pro at a
//! load of 25. A large block leaves a window more rows at its ends; blocks of 16 rows take
//! four times the memory of those of 64:
//!
//! | rows of a window | 16 | 32 | **64** | 128 | 256 |
//! |---|---|---|---|---|---|
//! | 1,000 | 108 | 155 | 124 | 136 | 204 |
//! | 100,000 | 217 | 193 | 191 | 225 | 313 |

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::levels::{self, FANOUT};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::Block;
use crate::kernel::time::window::prefix::{PrefixPlan, Prefixes};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

/// The positions of a block. A window adds up to so many rows at each of its ends one by
/// one.
pub const BLOCK: usize = if cfg!(test) { 8 } else { 64 };
/// The positions of a task, which makes the states of all nodes within them.
const TASK: usize = BLOCK * FANOUT * FANOUT;

static NEXT_POSITIONS_ID: AtomicU64 = AtomicU64::new(1);

/// Returns a fresh non-zero identifier for a [`Positions`](crate::kernel::time::positions::Positions)
/// snapshot so sliding-window drivers safely detect slice/side changes across batches.
pub(crate) fn next_positions_id() -> u64 {
    loop {
        let id = NEXT_POSITIONS_ID.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

/// The precomputed summary of a right side: segment-tree block states for non-invertible fixed
/// aggregates and exact `O(1)` prefix arrays for invertible count/integer aggregates.
///
/// Each task writes the states of its own positions or its own prefix column, one thread links
/// levels above all tasks, and nobody reads before they ended.
pub struct Blocks {
    size: usize,
    positions: usize,
    /// The number of the first state of each level, and how many it has.
    levels: AcVec<(usize, usize)>,
    states: Block,
    /// Whether the summary built segment-tree block states that stayed within type bounds.
    is_tree_ready: bool,
    /// Exact `O(1)` prefix arrays over positions for invertible aggregates.
    prefixes: Prefixes,
    /// Whether the summary built prefix arrays for the current positions.
    has_prefixes: bool,
    /// Unique identifier for the current underlying `Positions` snapshot.
    id: u64,
}

impl Renew for Blocks {
    fn renew(&mut self, excess: &mut Excess) {
        self.positions = 0;
        self.is_tree_ready = false;
        self.has_prefixes = false;
        self.id = next_positions_id();
        self.levels.renew(excess);
        if excess.takes(self.states.size()) {
            self.states.free();
        }
        self.prefixes.renew(excess);
    }
}

impl Blocks {
    /// No blocks yet, whose states take `size` bytes each, with no prefix arrays.
    pub fn new(size: usize, allocator: &QdbAllocator) -> Self {
        Self {
            size,
            positions: 0,
            levels: AcVec::new_in(allocator.clone()),
            states: Block::empty(allocator),
            is_tree_ready: false,
            prefixes: Prefixes::empty(allocator),
            has_prefixes: false,
            id: next_positions_id(),
        }
    }

    /// No blocks yet, prepared with slots for the prefix arrays described by `plan`.
    pub(crate) fn new_with_prefixes(
        size: usize,
        plan: &PrefixPlan,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            size,
            positions: 0,
            levels: AcVec::new_in(allocator.clone()),
            states: Block::empty(allocator),
            is_tree_ready: false,
            prefixes: Prefixes::new(plan, allocator)?,
            has_prefixes: false,
            id: next_positions_id(),
        })
    }

    /// Whether segment-tree block states are built and usable for range queries.
    #[inline(always)]
    pub(crate) fn has_tree(&self) -> bool {
        self.is_tree_ready && self.positions > 0 && self.size > 0
    }

    pub(crate) fn set_tree_ready(&mut self, ready: bool) {
        self.is_tree_ready = ready;
    }

    /// The precomputed prefix arrays, if built and ready for the current positions.
    #[inline(always)]
    pub(crate) fn prefixes(&self) -> Option<&Prefixes> {
        self.has_prefixes.then_some(&self.prefixes)
    }

    /// Underlying prefix storage during parallel build before `set_prefixes_ready(true)`.
    #[inline(always)]
    pub(crate) fn prefixes_raw(&self) -> &Prefixes {
        &self.prefixes
    }

    pub(crate) fn prefixes_mut(&mut self) -> &mut Prefixes {
        &mut self.prefixes
    }

    pub(crate) fn set_prefixes_ready(&mut self, ready: bool) {
        self.has_prefixes = ready;
    }

    /// Unique identifier for the current `Positions` snapshot.
    #[inline(always)]
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// Advances the snapshot identifier when the underlying `Positions` changes (e.g. a new slice).
    pub(crate) fn bump_id(&mut self) {
        self.id = next_positions_id();
    }

    /// Bytes currently allocated by these blocks and prefix arrays.
    pub fn allocated_bytes(&self) -> usize {
        self.states
            .size()
            .saturating_add(
                self.levels
                    .capacity()
                    .saturating_mul(size_of::<(usize, usize)>()),
            )
            .saturating_add(self.prefixes.allocated_bytes())
    }

    /// Additional bytes needed to build summary blocks for `positions` rows beyond what is
    /// already allocated.
    pub fn additional_bytes(&self, positions: usize) -> usize {
        let count: usize = levels::sizes(positions.div_ceil(BLOCK)).sum();
        let needed = count.saturating_mul(self.size);
        let had = self.states.size();
        if needed > had {
            let spare = if had > 0 { needed / 4 } else { 0 };
            needed.saturating_add(spare).saturating_sub(had)
        } else {
            0
        }
    }

    /// Makes room for the states of `positions` positions, in the place of those before.
    pub fn reset(&mut self, positions: usize) -> KernelResult<()> {
        self.positions = positions;
        self.levels.clear();
        let mut count = 0;
        for nodes in levels::sizes(positions.div_ceil(BLOCK)) {
            self.levels.push((count, nodes))?;
            count += nodes;
        }
        let (size, had) = (count * self.size, self.states.size());
        if size > had {
            let allocator = self.levels.allocator();
            self.states.free();
            // who has blocks again may need a few more the next time
            let spare = if had > 0 { size / 4 } else { 0 };
            self.states = Block::new(size + spare, allocator)?;
        }
        Ok(())
    }

    /// The number of tasks that make the states.
    pub fn tasks(&self) -> usize {
        self.positions.div_ceil(TASK)
    }

    /// The positions of a task.
    pub fn positions(&self, task: usize) -> Range<usize> {
        let first = (task * TASK).min(self.positions);
        first..(first + TASK).min(self.positions)
    }

    /// The address of the state of the block that holds `position`.
    pub fn block_of(&self, position: usize) -> u64 {
        self.address(0, position / BLOCK)
    }

    #[inline(always)]
    fn address(&self, level: usize, node: usize) -> u64 {
        let (first, _) = self.levels[level];
        self.states.ptr() as u64 + ((first + node) * self.size) as u64
    }

    /// The levels that `task` makes, or those above all tasks, each with its nodes.
    fn nodes_of(&self, task: Option<usize>) -> impl Iterator<Item = (usize, Range<usize>)> {
        let positions = task.map_or(0..self.positions, |task| self.positions(task));
        let mut span = BLOCK;
        (0..self.levels.len()).filter_map(move |level| {
            let nodes = positions.start / span..positions.end.div_ceil(span);
            let is_own = (span <= TASK) == task.is_some();
            span *= FANOUT;
            is_own.then_some((level, nodes))
        })
    }

    /// The address of each state that `task` makes, or of each above all tasks.
    pub fn states_of(&self, task: Option<usize>) -> impl Iterator<Item = u64> + '_ {
        let nodes = self.nodes_of(task);
        nodes.flat_map(move |(level, nodes)| nodes.map(move |node| self.address(level, node)))
    }

    /// Calls `add`, a level after the one below, with the states that add up to those of
    /// `task`, or to those above all tasks, and beside each the state that it adds to.
    pub fn link(
        &self,
        task: Option<usize>,
        states: &mut AcVec<u64>,
        above: &mut AcVec<u64>,
        mut add: impl FnMut(&[u64], &[u64]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        for (level, nodes) in self.nodes_of(task).filter(|(level, _)| *level > 0) {
            let (_, below) = self.levels[level - 1];
            states.clear();
            above.clear();
            for node in nodes.start * FANOUT..(nodes.end * FANOUT).min(below) {
                states.push(self.address(level - 1, node))?;
                above.push(self.address(level, node / FANOUT))?;
            }
            add(states, above)?;
        }
        Ok(())
    }

    /// Calls `add` with states that together are those of `blocks`.
    #[inline(always)]
    pub fn cover(
        &self,
        blocks: Range<usize>,
        mut add: impl FnMut(u64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        levels::cover(blocks, self.levels.len(), |level, nodes| {
            nodes
                .into_iter()
                .try_for_each(|node| add(self.address(level, node)))
        })
    }
}
