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
//! The lines of a FILL with keys from the rows of one range to those of another.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::fill::columns::{Column, Data, State, TAIL_FLAG};
use crate::kernel::fill::line::write_point;
use crate::kernel::fill::order::{line_columns, Edge, Plan};
use crate::kernel::fill::spec::Source;
use alloc_checked::claim::Claim;
use std::sync::Arc;

/// What a block reads before the first rows of its keys.
pub(super) struct Start {
    pub state: State,
    /// Whether the first row of each key lies in the first bucket, so that the ways of the key
    /// reach from one row of data to the next.
    pub is_joined: AcVec<bool>,
}

/// What a task returns.
pub(super) struct Linked {
    pub start: Start,
    /// The texts of `start` and of the ends of lines that lie in other ranges.
    pub _texts: Arena,
}

/// A row of data in a range.
#[derive(Copy, Clone, PartialEq, Eq)]
struct At {
    range: u32,
    row: u32,
}

const NOWHERE: At = At { range: u32::MAX, row: u32::MAX };

/// The rows of a key that a walk from the last range to the first one met.
#[derive(Copy, Clone)]
struct Met {
    first: At,
    last: At,
    /// Index in `Data::tail` of `last`.
    last_tail: u32,
    /// Whether the line behind the last row has its end.
    has_end: bool,
}

impl Claim for Met {}

/// The end of a line that is a row elsewhere.
#[derive(Copy, Clone)]
struct Join {
    tail_row: u32,
    end: At,
}

impl Claim for Join {}

/// Leads the line of the last row of each key in a range to its first row in the next one, and
/// that of the very last one back to the bucket before it: the values of that bucket are
/// computed, and rounded, like those of any other, and the line starts from them. Does that for
/// the keys of `block`, and returns what these read before the first rows.
///
/// # Safety
/// `edges` has the rows of each key in each of `ranges`. Others only link the keys of other
/// blocks meanwhile, and the texts of the rows are readable.
pub(super) unsafe fn link(
    plan: Plan,
    ranges: &[Arc<Data, QdbAllocator>],
    edges: &[AcVec<Edge>],
    block: u32,
    allocator: &QdbAllocator,
) -> KernelResult<Linked> {
    let Plan { spec, grid, shape, has_failed, .. } = plan;
    let mut texts = Arena::new(allocator.clone());
    let keys = shape.keys_of(block);
    let (first_key, end_key) = (keys.first, keys.first + keys.len);
    let mut met = AcVec::new_in(allocator.clone());
    met.resize(
        keys.len as usize,
        Met {
            first: NOWHERE,
            last: NOWHERE,
            last_tail: 0,
            has_end: false,
        },
    )?;
    let mut joins = AcVec::new_in(allocator.clone());
    let bucket_of = |at: At| -> KernelResult<i64> {
        base_of(ranges, at.range, spec.bucket_at())?.value(at.row as usize)
    };
    let mut before = (i64::MIN, i64::MIN);
    let mut end_line =
        |last: At, last_tail: u32, from: At, texts: &mut Arena| -> KernelResult<()> {
            let (x1, x2) = (bucket_of(from)?, bucket_of(last)?);
            if before.0 != x2 {
                before = (x2, grid.buckets.before(x2));
            }
            let x = before.1;
            for (_, end) in line_columns(spec, has_failed) {
                let (own_base, tail_idx) = spec
                    .end_source(end)
                    .ok_or_else(|| KernelError::invalid(format!("no end column {end}")))?;
                let target = tail_of(ranges, last.range, tail_idx)?;
                let source = base_of(ranges, from.range, own_base)?;
                // SAFETY: no one else reads or writes the tail rows of the keys in this block.
                unsafe {
                    target.set_shared(source, [(last_tail, from.row)].into_iter())?;
                    // the rows of a range go with its texts
                    if target.ty.is_variable() && from.range != last.range {
                        target.move_to(texts, [last_tail].into_iter())?;
                    }
                }
            }
            if x <= x1 {
                return Ok(());
            }
            let end = tail_of(ranges, last.range, 0)?;
            // SAFETY: as above, in the whole function.
            unsafe { end.set(last_tail, x) }?;
            let lines = spec.output.iter().filter(|it| it.source == Source::Linear);
            for field in lines.flat_map(|it| it.fields.clone()) {
                let to = base_of(ranges, last.range, field)?;
                let from = base_of(ranges, from.range, field)?.place(from.row)?;
                let ends = [from.cast_const(), to.place(last.row)?.cast_const()];
                let (_, tail_idx) = spec
                    .end_source(spec.end_of(field as u32)?)
                    .ok_or_else(|| KernelError::invalid(format!("no end column for {field}")))?;
                let end = tail_of(ranges, last.range, tail_idx)?;
                unsafe { write_point(end.ty, ends, end.place(last_tail)?, [x1, x, x2]) }?;
            }
            Ok(())
        };
    for (range, (data, edges)) in ranges.iter().zip(edges).enumerate().rev() {
        let own = edges.partition_point(|edge| edge.key < first_key)
            ..edges.partition_point(|edge| edge.key < end_key);
        joins.clear();
        for (tail_row, edge) in own.clone().zip(edges.get(own).unwrap_or_default()) {
            let tail_row = tail_row as u32;
            let Some(met) = met.get_mut((edge.key - first_key) as usize) else {
                continue;
            };
            let at = |row| At { range: range as u32, row };
            if met.first == NOWHERE {
                met.last = at(edge.last);
                met.last_tail = tail_row;
                if spec.key.is_none() {
                    // An unkeyed FILL repeats the last observed row behind the last bucket
                    // (and emits 0.0 for Way) rather than extrapolating backward, matching
                    // FillStream and LEGACY.
                    for (_, end) in line_columns(spec, has_failed) {
                        let (own_base, tail_idx) = spec
                            .end_source(end)
                            .ok_or_else(|| KernelError::invalid(format!("no end column {end}")))?;
                        let target = tail_of(ranges, met.last.range, tail_idx)?;
                        let source = base_of(ranges, met.last.range, own_base)?;
                        // SAFETY: no one else reads or writes the tail rows of this block.
                        unsafe {
                            target
                                .set_shared(source, [(met.last_tail, met.last.row)].into_iter())?;
                            if target.ty.is_variable() {
                                target.move_to(&mut texts, [met.last_tail].into_iter())?;
                            }
                        }
                    }
                    met.has_end = true;
                } else if edge.before != edge.last {
                    end_line(met.last, met.last_tail, at(edge.before), &mut texts)?;
                    met.has_end = true;
                }
            } else {
                joins.push(Join { tail_row, end: met.first })?;
                if !met.has_end {
                    end_line(met.last, met.last_tail, at(edge.last), &mut texts)?;
                    met.has_end = true;
                }
            }
            met.first = at(edge.first);
        }
        for (_, end) in line_columns(spec, has_failed) {
            let (own_base, tail_idx) = spec
                .end_source(end)
                .ok_or_else(|| KernelError::invalid(format!("no end column {end}")))?;
            let target = data.tail(tail_idx)?;
            // SAFETY: as above.
            unsafe {
                target.set_from(
                    joins
                        .iter()
                        .map(|join| (join.tail_row, join.end.range, join.end.row)),
                    |range| base_of(ranges, range, own_base),
                )?;
                if target.ty.is_variable() {
                    target.move_to(&mut texts, joins.iter().map(|join| join.tail_row))?;
                }
            }
        }
    }
    let mut state = State::nulls(spec, has_failed, met.len(), allocator)?;
    if spec.key.is_some() {
        for (column, carried) in state.columns.iter_mut().zip(spec.carried(has_failed)) {
            if !carried.is_line {
                continue;
            }
            let col = carried.column as usize;
            // SAFETY: the state is ours, and the rest as above.
            unsafe {
                if let Some(base_idx) = spec.base_index(col) {
                    let rows = (0..)
                        .zip(met.iter())
                        .map(|(key, met)| (key, met.first.range, met.first.row));
                    column.set_from(rows, |range| base_of(ranges, range, base_idx))?;
                } else if let Some((own_base, tail_idx)) = spec.end_source(col) {
                    for (key, met) in (0u32..).zip(met.iter()) {
                        let data = data_of(ranges, met.first.range)?;
                        let &next = data.nexts.get(met.first.row as usize).ok_or_else(|| {
                            KernelError::invalid("a row of data without its next row")
                        })?;
                        let (source, src_row) = if next & TAIL_FLAG == 0 {
                            (data.base(own_base)?, next)
                        } else {
                            (data.tail(tail_idx)?, next & !TAIL_FLAG)
                        };
                        column.set_each(source, [(key, src_row)].into_iter())?;
                    }
                } else {
                    return Err(KernelError::invalid(format!("no column {col} of data")));
                }
                if column.ty.is_variable() {
                    column.move_to(&mut texts, 0..keys.len)?;
                }
            }
        }
    }
    let mut is_joined = AcVec::with_capacity_in(met.len(), allocator.clone())?;
    for met in met.iter() {
        is_joined.push(met.first != NOWHERE && bucket_of(met.first)? == grid.first)?;
    }
    Ok(Linked { start: Start { state, is_joined }, _texts: texts })
}

fn data_of(ranges: &[Arc<Data, QdbAllocator>], range: u32) -> KernelResult<&Data> {
    ranges
        .get(range as usize)
        .map(|data| &**data)
        .ok_or_else(|| KernelError::invalid("a row of data in no range"))
}

fn base_of(ranges: &[Arc<Data, QdbAllocator>], range: u32, column: usize) -> KernelResult<&Column> {
    data_of(ranges, range)?.base(column)
}

fn tail_of(ranges: &[Arc<Data, QdbAllocator>], range: u32, column: usize) -> KernelResult<&Column> {
    data_of(ranges, range)?.tail(column)
}
