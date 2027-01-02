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

//! The aggregates of blocks of rows: how a driver makes them, and the round of tasks that does so
//! for a right side once its rows are in order.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{SharedStates, States};
use crate::kernel::error::{KernelErrorKind, KernelResult};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::rounds::{Next, Round, Rounds};
use crate::kernel::time::positions::Positions;
use crate::kernel::time::window::blocks::{Blocks, BLOCK};
use crate::kernel::time::window::prefix;
use crate::kernel::time::window::ranges::{Heaps, Piece};
use crate::kernel::time::window::WindowSpec;
use std::sync::Arc;

/// Memory of a driver that every task it runs uses.
pub struct BlockDriver {
    /// Allocated only when `spec.block_size() > 0` so prefix-only / growing-only joins pay zero
    /// per-driver scratch allocations.
    piece: Option<Piece>,
    links: Links,
}

/// Memory to add up states of blocks to those of the levels above them.
struct Links {
    heap: Heap,
    below: AcVec<u64>,
    above: AcVec<u64>,
}

/// One heap for all calls: no state of a block grows.
impl Heaps for Heap {
    fn heap(&mut self, _call: usize) -> KernelResult<&mut Heap> {
        Ok(self)
    }
}

/// Whether some key has enough rows for segment-tree blocks, and a non-prefix fixed aggregate of
/// the join uses them.
pub fn has_blocks(spec: &WindowSpec, rows: &Positions) -> bool {
    !spec.is_always_empty() && spec.block_size() > 0 && rows.most_rows >= 2 * BLOCK
}

/// Whether some key has enough rows for exact `O(1)` prefix arrays and the join has prefix calls.
pub(crate) fn has_prefixes(spec: &WindowSpec, rows: &Positions) -> bool {
    prefix::has_prefixes(spec.prefix_plan(), rows, spec.is_always_empty())
}

impl Renew for BlockDriver {
    fn renew(&mut self, excess: &mut Excess) {
        if let Some(piece) = &mut self.piece {
            piece.renew(excess);
        }
        self.links.renew(excess);
    }
}

impl Renew for Links {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { heap, below, above } = self;
        heap.renew(excess);
        renew_all(&mut [below, above], excess);
    }
}

impl BlockDriver {
    pub fn new(spec: &WindowSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let piece = if spec.block_size() > 0 {
            Some(Piece::new(spec, allocator)?)
        } else {
            None
        };
        Ok(Self { piece, links: Links::new(allocator) })
    }

    /// Makes the states of the blocks of a task, and of the levels above them within it. Returns
    /// whether every total stayed within the range of its type. If one did not, no one can use the
    /// blocks.
    pub fn build(
        &mut self,
        spec: &WindowSpec,
        blocks: &Blocks,
        rows: &Positions,
        task: usize,
    ) -> KernelResult<bool> {
        let Self { piece, links } = self;
        let Some(piece) = piece.as_mut() else {
            return Ok(false);
        };
        links.init(spec, blocks, Some(task))?;
        let positions = blocks.positions(task);
        let mut from = positions.start;
        while from < positions.end {
            let end = positions.end.min((from / BLOCK + 1) * BLOCK);
            from += piece.push(from..end, blocks.block_of(from))?;
            if (piece.is_full() || from == positions.end)
                && !is_within(piece.add(spec.block_calls(), rows, &mut links.heap))?
            {
                return Ok(false);
            }
        }
        links.add(spec, blocks, Some(task))
    }

    /// Makes the states above those of all tasks, and returns the same as
    /// [`BlockDriver::build`].
    pub fn link_top(&mut self, spec: &WindowSpec, blocks: &Blocks) -> KernelResult<bool> {
        self.links.link_top(spec, blocks)
    }
}

impl Links {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            heap: Heap::new(allocator.clone()),
            below: AcVec::new_in(allocator.clone()),
            above: AcVec::new_in(allocator.clone()),
        }
    }

    fn link_top(&mut self, spec: &WindowSpec, blocks: &Blocks) -> KernelResult<bool> {
        self.init(spec, blocks, None)?;
        self.add(spec, blocks, None)
    }

    /// Makes the states of `task`, or those that no task makes, that of no row.
    fn init(
        &mut self,
        spec: &WindowSpec,
        blocks: &Blocks,
        task: Option<usize>,
    ) -> KernelResult<()> {
        let states = &mut self.below;
        states.clear();
        states.extend(blocks.states_of(task))?;
        for (_, call) in spec.block_calls() {
            // SAFETY: a block has the bytes of all block-backed fixed states.
            call.aggregate
                .init(unsafe { States::new(states, call.offset as u64) });
        }
        Ok(())
    }

    /// Adds states up to those of the levels above them, see [`Blocks::link`].
    fn add(
        &mut self,
        spec: &WindowSpec,
        blocks: &Blocks,
        task: Option<usize>,
    ) -> KernelResult<bool> {
        let Self { heap, below, above } = self;
        is_within(blocks.link(task, below, above, |below, above| {
            for (_, call) in spec.block_calls() {
                let offset = call.offset as u64;
                // SAFETY: as for `init`, and no one else uses these states.
                let (into, from) =
                    unsafe { (States::new(above, offset), SharedStates::new(below, offset)) };
                call.located(call.aggregate.merge(into, from, heap))?;
            }
            Ok(())
        }))
    }
}

/// The aggregates of the blocks and prefix arrays of a right side in one execution.
pub struct Summary {
    spec: Arc<WindowSpec, QdbAllocator>,
    rounds: Rounds<(), Merge, Option<Blocks>>,
    allocator: QdbAllocator,
}

#[derive(Copy, Clone)]
enum SummaryTask {
    Block(usize),
    Prefix(usize),
}

enum TaskDone {
    Block(bool),
    Prefix,
}

struct Merge {
    blocks: Blocks,
    /// The tasks by kind, returning block usability or prefix completion.
    round: Round<SummaryTask, TaskDone>,
    has_begun: bool,
    has_tree_tasks: bool,
    has_prefix_tasks: bool,
}

impl Summary {
    pub fn new(spec: Arc<WindowSpec, QdbAllocator>, allocator: &QdbAllocator) -> Self {
        Self {
            spec,
            rounds: Rounds::new(allocator),
            allocator: allocator.clone(),
        }
    }

    /// Resets the summary for another execution, freeing `excess` bytes or all it can.
    pub fn renew(&mut self, excess: &mut Excess) {
        self.rounds.renew_sources(excess, &self.allocator);
    }

    /// See [`Side::next_round`](crate::kernel::time::side::Side::next_round). `rows` are
    /// those of the side.
    pub fn next_round(&self, rows: &Positions) -> KernelResult<usize> {
        self.rounds.next(
            |_| self.plan(rows),
            |mut merge| {
                let tasks = merge.round.tasks();
                if tasks > 0 && !merge.has_begun {
                    merge.has_begun = true;
                    return Ok(Next::Tasks(tasks, merge));
                }
                let mut is_tree_usable = merge.has_tree_tasks;
                merge.round.end(|done| {
                    if let TaskDone::Block(is_within) = done {
                        is_tree_usable &= is_within;
                    }
                    Ok(())
                })?;
                // without the blocks, windows add all of their rows up, and fail when they
                // pass the range
                is_tree_usable = is_tree_usable
                    && Links::new(&self.allocator).link_top(&self.spec, &merge.blocks)?;
                merge.blocks.set_tree_ready(is_tree_usable);
                merge.blocks.set_prefixes_ready(merge.has_prefix_tasks);
                Ok(Next::Result(Some(merge.blocks)))
            },
        )
    }

    /// Makes room for the prefix arrays and/or blocks, if the side qualifies, and their tasks.
    fn plan(&self, rows: &Positions) -> KernelResult<Merge> {
        let len = rows.times.len();
        let mut build_prefix = has_prefixes(&self.spec, rows);
        if build_prefix {
            if let Some(limit) = self.allocator.query_limit() {
                let needed = self.spec.prefix_plan().bytes_for(len);
                if needed > 0 && !self.allocator.has_room(needed.saturating_add(limit / 8)) {
                    build_prefix = false;
                }
            }
        }
        let mut blocks = if build_prefix {
            Blocks::new_with_prefixes(
                self.spec.block_size(),
                self.spec.prefix_plan(),
                &self.allocator,
            )?
        } else {
            Blocks::new(self.spec.block_size(), &self.allocator)
        };
        let mut round = Round::new(&self.allocator);
        let mut has_prefix_tasks = false;
        if build_prefix {
            blocks.prefixes_mut().reset(len)?;
            for entry in 0..blocks.prefixes_raw().entry_count() {
                round.push(SummaryTask::Prefix(entry))?;
                has_prefix_tasks = true;
            }
        }
        // Only build segment-tree blocks when either prefixes were built or the join has no
        // prefix-array calls, so every non-prefixed fixed call is covered by the block states.
        // Check `has_room` after allocating prefixes so combined footprint obeys `query_limit`.
        let mut build_tree =
            has_blocks(&self.spec, rows) && (build_prefix || !self.spec.has_prefix_arrays());
        if build_tree {
            if let Some(limit) = self.allocator.query_limit() {
                let needed = blocks.additional_bytes(len);
                if needed > 0 && !self.allocator.has_room(needed.saturating_add(limit / 8)) {
                    build_tree = false;
                }
            }
        }
        let mut has_tree_tasks = false;
        if build_tree {
            blocks.reset(len)?;
            for task in 0..blocks.tasks() {
                round.push(SummaryTask::Block(task))?;
                has_tree_tasks = true;
            }
        }
        Ok(Merge {
            blocks,
            round,
            has_begun: false,
            has_tree_tasks,
            has_prefix_tasks,
        })
    }

    /// See [`Side::merge`](crate::kernel::time::side::Side::merge).
    pub fn merge(
        &self,
        rows: &Positions,
        driver: &mut BlockDriver,
        task: usize,
    ) -> KernelResult<()> {
        self.rounds.run(|merge| {
            let (spec, blocks) = (&self.spec, &merge.blocks);
            merge.round.run(task, |task| match task {
                SummaryTask::Block(block_task) => driver
                    .build(spec, blocks, rows, block_task)
                    .map(TaskDone::Block),
                SummaryTask::Prefix(entry) => {
                    // SAFETY: each prefix entry owns disjoint buffers and is built by one task.
                    unsafe { blocks.prefixes_raw().build_entry(entry, rows)? };
                    Ok(TaskDone::Prefix)
                }
            })
        })
    }

    /// The blocks and prefix summary, once the round ended.
    pub fn blocks(&self) -> KernelResult<Option<&Blocks>> {
        Ok(self.rounds.result()?.as_ref())
    }
}

/// Whether a total stayed within the range of its type.
fn is_within(result: KernelResult<()>) -> KernelResult<bool> {
    match result {
        Ok(()) => Ok(true),
        Err(error) if matches!(error.kind(), KernelErrorKind::Query) => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::Function;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::progress::Progress;
    use crate::kernel::row_store::RowBatch;
    use crate::kernel::time::reach::Reach;
    use crate::kernel::time::right::{RightParts, RightSpec};
    use crate::kernel::time::side::{Side, SideDriver};
    use crate::kernel::time::window::driver::WindowDriver;
    use crate::kernel::time::window::frames::{FrameParts, Prevailing};
    use crate::kernel::time::window::{Source, WindowCall, WindowSpec};
    use crate::kernel::tokens::Tokens;
    use std::sync::Arc;

    fn fixed_desc<T>(ty: SqlType, slice: &[T]) -> ColumnDesc {
        ColumnDesc {
            ty: ty.code(),
            layout: layout::FIXED,
            data: slice.as_ptr() as u64,
            data_size: std::mem::size_of_val(slice) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    #[test]
    fn summary_plan_combined_limit_keeps_prefixes_and_skips_blocks_without_oom() {
        // Choose N = 8,192 rows with mixed SUM(LONG) (prefix: 12B/row -> ~98 KiB) and 8x SUM(DOUBLE)
        // (block_size = 64B -> tree ~40 KiB). Place `query_limit` so each fits alone with `limit/8`
        // headroom, while `prefix_needed + tree_needed + limit/8 > free`. `Summary::plan` must
        // allocate prefixes first, then cleanly skip blocks instead of OOMing!
        const N: usize = 8_192;
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::LONG), (2, SqlType::DOUBLE)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let calls = [
            WindowCall {
                function: Function::Sum,
                args: &[0],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 10,
            },
            WindowCall {
                function: Function::Sum,
                args: &[1],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 20,
            },
            WindowCall {
                function: Function::Avg,
                args: &[1],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 30,
            },
            WindowCall {
                function: Function::Min,
                args: &[1],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 40,
            },
            WindowCall {
                function: Function::Max,
                args: &[1],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 50,
            },
            WindowCall {
                function: Function::StddevPop,
                args: &[1],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 60,
            },
        ];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(500),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let r_ts: Vec<i64> = (1..=N as i64).map(|i| i * 10).collect();
        let r_l: Vec<i64> = (1..=N as i64).collect();
        let r_d: Vec<f64> = (1..=N as i64).map(|i| i as f64).collect();
        let r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
            fixed_desc(SqlType::LONG, &r_l),
            fixed_desc(SqlType::DOUBLE, &r_d),
        ];

        let side = Side::new(&right_spec, Some(&spec), N as u64, 1, &alloc).unwrap();
        let mut sd = SideDriver::new(&right_spec, Some(&spec), 0, &alloc).unwrap();
        unsafe {
            sd.right
                .push(&side.right, &r_cols, N, Tokens::From(0), &[0u8; 3])
                .unwrap();
        }
        side.right.finish(&mut sd.right).unwrap();
        // Run `right` rounds to completion before setting `tight_limit` and entering `Summary::plan`.
        loop {
            let tasks = unsafe { side.right.next_round(&[0u64; 3]) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                side.right.merge(&mut sd.right, task).unwrap();
            }
        }
        assert!(side.right.is_ready());

        let used_before = tas.tracker_used();
        let prefix_bytes = spec.prefix_plan().bytes_for(N);
        let probe_blocks = super::Blocks::new(spec.block_size(), &alloc);
        let tree_bytes = probe_blocks.additional_bytes(N);
        drop(probe_blocks);
        assert!(prefix_bytes > 0 && tree_bytes > 0);
        // Set limit so `used + max(prefix, tree) + limit/8 < limit` yet
        // `used + prefix + tree + limit/8 > limit`.
        let max_one = prefix_bytes.max(tree_bytes);
        let sum_both = prefix_bytes + tree_bytes;
        let target_free = max_one + (sum_both - max_one) / 2;
        // Solve `limit - limit/8 = used_before + target_free` -> `limit = (used_before + target_free) * 8 / 7`.
        let tight_limit = ((used_before + target_free) * 8) / 7 + 4_096;
        assert!(used_before + prefix_bytes + tight_limit / 8 < tight_limit);
        assert!(used_before + tree_bytes + tight_limit / 8 < tight_limit);
        assert!(used_before + sum_both + tight_limit / 8 > tight_limit);
        tas.set_tracker_limit(tight_limit);

        // Must NOT OOM: prefixes fit and build, while segment-tree blocks cleanly skip!
        loop {
            let tasks = unsafe { side.next_round(&[0u64; 3]) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                side.merge(&mut sd, task).unwrap();
            }
        }
        let blocks = side.blocks().unwrap().unwrap();
        assert!(
            blocks.prefixes().is_some(),
            "prefixes must build when prefix_bytes fits"
        );
        assert!(
            !blocks.has_tree(),
            "tree blocks must cleanly skip when combined prefix + tree exceeds query limit"
        );

        // Relax limit to run WindowDriver and verify exact outputs on both prefix and scanned calls.
        tas.set_tracker_limit(64 << 20);
        let l_ts = [500i64, 5_000, 50_000];
        let l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts)];
        let mut drv = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut out = RowBatch::new(&alloc);
        unsafe {
            drv.begin(&side, &l_cols, l_ts.len()).unwrap();
            loop {
                match drv.next(Some(&side), &mut out).unwrap() {
                    Progress::NotDone => {}
                    Progress::HasOutput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
        }
        let got_l = unsafe { std::slice::from_raw_parts(out.columns()[1].data as *const i64, 3) };
        let got_d = unsafe { std::slice::from_raw_parts(out.columns()[2].data as *const f64, 3) };
        for (idx, &t) in l_ts.iter().enumerate() {
            let lo = r_ts.partition_point(|&x| x < t - 500);
            let hi = r_ts.partition_point(|&x| x <= t);
            let exp: i64 = r_l[lo..hi].iter().sum();
            assert_eq!(got_l[idx], exp);
            assert!((got_d[idx] - exp as f64).abs() < 1e-6);
        }
        drop((out, drv, sd, side, spec, right_spec));
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tracker_used(), 0);
    }
}
