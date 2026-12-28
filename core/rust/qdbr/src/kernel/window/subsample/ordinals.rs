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

//! `cadence` and `uniform`, which keep rows by their number in the partition.

use crate::kernel::error::KernelResult;
use crate::kernel::window::memory::Cells;
use crate::kernel::window::subsample::{Even, Limit};
use crate::kernel::window::{task_positions, Function, Pass, Rows, Run};

/// Which rows stay.
#[derive(Copy, Clone, Debug)]
pub enum Rule {
    /// The first row, every `stride`-th from row `stride + offset` on, and the last row
    /// unless the partition is shorter than a stride.
    Cadence { stride: usize, offset: usize },
    /// As many rows, evenly from the first to the last. There are two or more.
    Uniform { target: usize },
}

pub struct Ordinals {
    rule: Rule,
    limit: Limit,
    flags: Cells,
}

impl Ordinals {
    /// # Safety
    /// The function runs over rows that have room for a byte in `flags`.
    pub unsafe fn new(rule: Rule, limit: Limit, flags: Cells) -> Self {
        Self { rule, limit, flags }
    }

    /// Calls `keep` with the numbers of the rows that stay, among those of `run`.
    fn for_each_kept(&self, run: &Run, mut keep: impl FnMut(usize)) {
        let rows = run.end - run.start;
        let (lo, hi) = (run.lo - run.start, run.hi - run.start);
        match self.rule {
            Rule::Cadence { stride, offset } => {
                if lo == 0 {
                    keep(0);
                }
                if stride > rows {
                    return;
                }
                if let Some(start) = stride.checked_add(offset).and_then(|first| {
                    let skipped = lo.saturating_sub(first).div_ceil(stride);
                    skipped
                        .checked_mul(stride)
                        .and_then(|step| first.checked_add(step))
                }) {
                    (start..hi).step_by(stride).for_each(&mut keep);
                }
                if hi == rows {
                    keep(rows - 1);
                }
            }
            Rule::Uniform { target } => {
                let steps = target as u64 - 1;
                let spread = Even { length: rows as u64 - 1, shift: steps / 2, steps };
                let mut mark = spread.from(lo as u64);
                while mark.value < hi as u64 {
                    keep(mark.value as usize);
                    mark.step();
                }
            }
        }
    }
}

impl Function for Ordinals {
    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        rows.partitions
            .for_each_run(task_positions(task, rows.len()), |run| {
                self.limit.check(&run)?;
                let is_every = match self.rule {
                    Rule::Cadence { stride, .. } => stride == 1,
                    Rule::Uniform { target } => run.end - run.start <= target,
                };
                // SAFETY: `new` asked for the room, and a position is in one task.
                unsafe {
                    self.flags
                        .fill(rows.output_order(), run.lo..run.hi, is_every as u8)
                };
                if !is_every {
                    let out_order = rows.output_order();
                    self.for_each_kept(&run, |number| {
                        let row = out_order.row(run.start + number);
                        // SAFETY: as above.
                        unsafe { self.flags.write(row, 1u8) };
                    });
                }
                Ok(())
            })?;
        Ok(None)
    }
}
