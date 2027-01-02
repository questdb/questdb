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
//! The output of a FILL with keys in parts, and the ranges of these that the rows of data go to.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::time::buckets::{Buckets, GridSpec};
use crate::kernel::expr::types::nulls;
use crate::kernel::fill::picks::KeyRange;
use crate::kernel::simd::Tier;
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::ops::Range;

/// The batches that a part of the output has.
const PART_BATCHES: u32 = 16;
/// Minimum buckets per part when partitioning a single-key or unkeyed FILL across drivers.
const MIN_PART_LINES: u64 = 8 * BATCH_ROWS as u64;
/// Minimum total buckets before partitioning a single-key or unkeyed FILL across drivers.
const PARALLEL_FILL_MIN_LINES: u64 = MIN_PART_LINES;
/// The most parts of an output.
const MAX_PARTS: u64 = 1 << 20;
/// The bytes of rows of data that a range of parts should have: a core sorts them in its
/// second-level cache, and the memory of a range is free once its parts are read.
const RANGE_BYTES: usize = 1 << 18;
const MAX_RANGES: usize = 1 << 10;
/// The rows of a range of which the plan reads one each.
const RANGE_SAMPLES: usize = 16;

/// The buckets of an output.
pub(super) struct Grid {
    pub buckets: Buckets,
    /// The first bucket.
    pub first: i64,
}

impl Grid {
    /// Without an end the grid ends with `last`, the last bucket that has a row of data.
    pub fn new(spec: &GridSpec, last: i64) -> KernelResult<Self> {
        let end = match spec.end {
            i64::MAX => {
                if last == nulls::LONG {
                    nulls::LONG as i128
                } else {
                    last as i128 + 1
                }
            }
            end => end as i128,
        };
        Ok(Self {
            buckets: Buckets::new_with_end(spec, end, Tier::detect())?,
            first: spec.first,
        })
    }
}

/// How the lines and the keys of an output make batches and parts.
///
/// Keys that go together through the buckets are a *block*, of at most as many as a batch has
/// rows. A batch has some lines of all keys when these are one block, and else a line of one
/// block. A part is a *step* of some lines, with all blocks, or one line with some of the blocks.
pub(super) struct Shape {
    lines: u64,
    pub keys: u32,
    pub blocks: u32,
    block_keys: u32,
    pub batch_lines: u64,
    step_lines: u64,
    part_blocks: u32,
    step_parts: u64,
    pub parts: u64,
}

/// A part of the output.
#[derive(Clone, Debug)]
pub(super) struct Part {
    pub step: u64,
    pub lines: Range<u64>,
    pub blocks: Range<u32>,
}

/// Where a part starts.
#[derive(Copy, Clone, Debug)]
pub(super) struct Cut {
    pub part: u64,
    pub bucket: i64,
    pub block: u32,
}

impl Claim for Cut {}

impl Shape {
    pub fn new(grid: &Grid, keys: usize, drivers: usize) -> KernelResult<Self> {
        let keys = u32::try_from(keys);
        let keys = keys.map_err(|_| KernelError::query("a FILL of too many keys"))?;
        let batch = BATCH_ROWS as u32;
        let lines = if keys == 0 { 0 } else { grid.buckets.lines() };
        let blocks = keys.div_ceil(batch).max(1);
        let batch_lines = if blocks == 1 { batch / keys.max(1) } else { 1 } as u64;
        let mut part_blocks = blocks.min(PART_BATCHES);
        let mut step_lines = if keys == 1 {
            if lines <= PARALLEL_FILL_MIN_LINES || drivers <= 1 {
                lines.max(1)
            } else {
                let target_parts = lines
                    .div_ceil(MIN_PART_LINES)
                    .clamp(1, (drivers as u64).saturating_mul(8))
                    .min(MAX_PARTS);
                lines
                    .div_ceil(target_parts)
                    .div_ceil(batch_lines)
                    .saturating_mul(batch_lines)
            }
        } else {
            (PART_BATCHES / blocks).max(1) as u64 * batch_lines
        };
        let parts = |step_lines: u64, part_blocks: u32| {
            let steps = lines.div_ceil(step_lines);
            steps.saturating_mul(blocks.div_ceil(part_blocks) as u64)
        };
        if parts(step_lines, part_blocks) > MAX_PARTS {
            part_blocks = blocks;
            let least = lines
                .div_ceil(MAX_PARTS)
                .div_ceil(batch_lines)
                .saturating_mul(batch_lines);
            step_lines = step_lines.max(least);
        }
        Ok(Self {
            lines,
            keys,
            blocks,
            block_keys: keys.div_ceil(blocks).max(1),
            batch_lines,
            step_lines,
            part_blocks,
            step_parts: blocks.div_ceil(part_blocks) as u64,
            parts: parts(step_lines, part_blocks),
        })
    }

    pub fn steps(&self) -> u64 {
        self.lines.div_ceil(self.step_lines)
    }

    pub fn part(&self, part: u64) -> Part {
        let (step, at) = (part / self.step_parts, (part % self.step_parts) as u32);
        let block = at * self.part_blocks;
        Part {
            step,
            lines: self.lines_of(step),
            blocks: block..self.blocks.min(block + self.part_blocks),
        }
    }

    /// Whether a part has several batches of a block.
    pub fn is_deep(&self) -> bool {
        self.step_lines > self.batch_lines
    }

    #[inline(always)]
    pub fn block_of(&self, key: u32) -> u32 {
        key / self.block_keys
    }

    pub fn keys_of(&self, block: u32) -> KeyRange {
        let first = block * self.block_keys;
        KeyRange {
            first,
            len: self.keys.min(first + self.block_keys) - first,
        }
    }

    pub fn step_of(&self, grid: &Grid, bucket: i64) -> u64 {
        grid.buckets.line(bucket) / self.step_lines
    }

    /// The last bucket of a step.
    pub fn last_of(&self, grid: &Grid, step: u64) -> i64 {
        let mut start = [0];
        grid.buckets
            .starts(self.lines_of(step).end.saturating_sub(1), &mut start);
        start[0]
    }

    fn lines_of(&self, step: u64) -> Range<u64> {
        let line = step.saturating_mul(self.step_lines);
        line.min(self.lines)..line.saturating_add(self.step_lines).min(self.lines)
    }

    /// The first bucket of a step, or `None` behind the last step.
    pub fn start_of(&self, grid: &Grid, step: u64) -> Option<i64> {
        let line = step.saturating_mul(self.step_lines);
        if line >= self.lines {
            return None;
        }
        let mut start = [0];
        grid.buckets.starts(line, &mut start);
        Some(start[0])
    }

    /// Writes to `starts` the buckets of the lines `lines` that exist, and behind them the next
    /// one, or `nulls::LONG` behind the last line. Of lines that start with the same instant, as
    /// the clocks skip some, the last one has the bucket.
    pub fn buckets(
        &self,
        grid: &Grid,
        lines: Range<u64>,
        starts: &mut AcVec<i64>,
    ) -> KernelResult<()> {
        let count = (lines.end - lines.start) as usize;
        starts.resize(count + 1, 0)?;
        grid.buckets.starts(lines.start, starts);
        let is_end = lines.end >= self.lines;
        if is_end {
            starts[count] = nulls::LONG;
        }
        let mut kept = 0;
        for at in 0..count {
            starts[kept] = starts[at];
            kept += ((is_end && at + 1 == count) || starts[at] != starts[at + 1]) as usize;
        }
        starts[kept] = starts[count];
        starts.truncate(kept + 1);
        Ok(())
    }

    /// The part with the block `block` of a step.
    pub fn part_at(&self, step: u64, block: u32) -> u64 {
        step * self.step_parts + (block / self.part_blocks) as u64
    }

    /// The parts at which ranges of the rows of data start, so that each has about
    /// [`RANGE_BYTES`] of `rows` rows of `stride` bytes. `sample` calls its argument with the
    /// bucket and the key of one of so many rows each.
    pub fn cut(
        &self,
        grid: &Grid,
        rows: usize,
        stride: usize,
        allocator: &QdbAllocator,
        sample: impl FnOnce(usize, &mut dyn FnMut(i64, u32) -> KernelResult<()>) -> KernelResult<()>,
    ) -> KernelResult<AcVec<Cut>> {
        let mut cuts = AcVec::new_in(allocator.clone());
        cuts.push(Cut { part: 0, bucket: i64::MIN, block: 0 })?;
        let ranges = (rows * stride / RANGE_BYTES).min(MAX_RANGES);
        if ranges < 2 || self.parts < 2 {
            return Ok(cuts);
        }
        let mut samples = AcVec::with_capacity_in(ranges * (RANGE_SAMPLES + 1), allocator.clone())?;
        sample(rows.div_ceil(ranges * RANGE_SAMPLES), &mut |bucket, key| {
            Ok(samples.push((bucket, self.block_of(key)))?)
        })?;
        samples.sort_unstable();
        for at in 1..ranges {
            let Some(&(bucket, block)) = samples.get(samples.len() * at / ranges) else {
                break;
            };
            let part = self.part_at(self.step_of(grid, bucket), block);
            if cuts.last().is_some_and(|cut| cut.part < part) && part < self.parts {
                let Part { step, blocks, .. } = self.part(part);
                if let Some(bucket) = self.start_of(grid, step) {
                    cuts.push(Cut { part, bucket, block: blocks.start })?;
                }
            }
        }
        Ok(cuts)
    }
}

/// The range that a row of data goes to, of those that start at `cuts`.
#[inline(always)]
pub(super) fn range_of(cuts: &[Cut], bucket: i64, block: u32) -> usize {
    cuts.partition_point(|cut| (cut.bucket, cut.block) <= (bucket, block))
        .max(1)
        - 1
}
