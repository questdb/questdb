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

//! The rows of the output in their order.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use alloc_checked::claim::Claim;
use std::mem::swap;

/// The rows that a step of a merge writes.
const STEP: usize = 16;

/// A row of the output.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct OutputRow {
    /// Its place among the others, which no other row has.
    pub order: u64,
    /// The address of the row that a driver keeps.
    pub row: u64,
}

impl Claim for OutputRow {}

/// Rows of the output in their order.
pub(super) type Run = AcVec<OutputRow>;

/// `rows` in their order.
pub(super) fn sorted(mut rows: Run) -> Run {
    if !rows.is_sorted_by_key(|row| row.order) {
        if rows.is_sorted_by_key(|row| std::cmp::Reverse(row.order)) {
            rows.reverse();
        } else {
            rows.sort_unstable_by_key(|row| row.order);
        }
    }
    rows
}

/// The rows of all `runs`, none of which is empty, in their order.
pub(super) fn merged(runs: &mut [&[OutputRow]], allocator: &QdbAllocator) -> KernelResult<Run> {
    // the runs that drivers read from a table often follow each other
    runs.sort_unstable_by_key(|run| run.first().map(|row| row.order));
    let rows = runs.iter().map(|run| run.len()).sum();
    let mut from: Run = AcVec::with_capacity_in(rows, allocator.clone())?;
    // where the runs that are left start
    let mut starts = AcVec::with_capacity_in(runs.len(), allocator.clone())?;
    for run in runs {
        let last = from.last().map(|row| row.order);
        if last.is_none_or(|last| run.first().is_some_and(|row| row.order < last)) {
            starts.push(from.len())?;
        }
        from.extend_from_slice(run)?;
    }
    if starts.len() < 2 {
        return Ok(from);
    }
    let mut to: Run = AcVec::with_capacity_in(rows, allocator.clone())?;
    let mut merged = AcVec::with_capacity_in(starts.len(), allocator.clone())?;
    while starts.len() > 1 {
        to.clear();
        merged.clear();
        let mut rest = &from[..];
        for pair in starts.chunks(2) {
            let start = to.len();
            merged.push(start)?;
            // the first run of the pair starts at `start`, and the next pair behind both
            let next = starts.get(2 * merged.len()).map_or(rows, |&next| next);
            let (both, others) = rest.split_at_checked(next - start).unwrap_or((rest, &[]));
            let middle = pair.get(1).map_or(both.len(), |second| second - start);
            let (left, right) = both.split_at_checked(middle).unwrap_or((both, &[]));
            merge(left, right, &mut to)?;
            rest = others;
        }
        swap(&mut from, &mut to);
        swap(&mut starts, &mut merged);
    }
    Ok(from)
}

/// Adds the rows of two runs to `out`: [`STEP`] at once where so many of one run come first,
/// and without a branch for each row elsewhere.
fn merge(mut left: &[OutputRow], mut right: &[OutputRow], out: &mut Run) -> KernelResult<()> {
    while let (Some((a, a_rest)), Some((b, b_rest))) = (
        left.split_first_chunk::<STEP>(),
        right.split_first_chunk::<STEP>(),
    ) {
        if a[STEP - 1].order < b[0].order {
            out.extend_from_slice(a)?;
            left = a_rest;
        } else if b[STEP - 1].order < a[0].order {
            out.extend_from_slice(b)?;
            right = b_rest;
        } else {
            let (mut i, mut j) = (0, 0);
            let rows: [OutputRow; STEP] = std::array::from_fn(|_| {
                let (a, b) = (a[i % STEP], b[j % STEP]);
                let is_left = a.order < b.order;
                i += is_left as usize;
                j += !is_left as usize;
                if is_left {
                    a
                } else {
                    b
                }
            });
            out.extend_from_slice(&rows)?;
            left = left.get(i..).unwrap_or_default();
            right = right.get(j..).unwrap_or_default();
        }
    }
    while let ([a, a_rest @ ..], [b, b_rest @ ..]) = (left, right) {
        if a.order < b.order {
            out.push(*a)?;
            left = a_rest;
        } else {
            out.push(*b)?;
            right = b_rest;
        }
    }
    out.extend_from_slice(left)?;
    out.extend_from_slice(right)?;
    Ok(())
}
