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

//! Aggregates over frames of a few ROWS, which a state keeps in a ring of its own.
//!
//! A frame is two stacks, as in [`frames`](super::frames), and its results have the same bits. But
//! its rows lie behind the rest of the state: a row finds them in the lines that were
//! prefetched for it, and no partition takes memory step by step. A state that counts rows
//! beside its sums has the [sums alone](Apart) in the ring, and a bit for each row that has a
//! value. Nanoseconds of `avg(DOUBLE)` over `ROWS 9 PRECEDING` in a prototype, one thread on
//! an M4 Pro under load:
//!
//! | partitions | a queue, which grows | a ring of sums and counts | a ring of sums, and bits |
//! |-----------:|---------------------:|--------------------------:|-------------------------:|
//! |          1 |                  3.5 |                       3.5 |                      3.1 |
//! |      1,000 |                  4.3 |                       3.7 |                      3.2 |
//! |     62,500 |                 12.5 |                       6.3 |                      5.4 |
//! |    250,000 |                 19.2 |                      10.7 |                      9.2 |
//! |  1,000,000 |                 26.9 |                      14.6 |                     11.4 |

use crate::allocator::QdbAllocator;
use crate::kernel::agg::fold::{Fold, Row};
use crate::kernel::error::KernelResult;
use crate::kernel::window::aggregate::{Counted, Results, WindowFold};
use crate::kernel::window::arguments::Loaded;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::memory::{Buffer, Order};
use crate::kernel::window::stream::frames::{Span, Value};
use crate::kernel::window::stream::{put, size_of_state, Batch, Step};

/// The most bytes that a ring takes, as partitions of one row have all of it.
pub(super) const MOST_BYTES: usize = 256;

/// The most rows of a ring, which have a bit each.
const MOST_ROWS: usize = u32::BITS as usize;

/// What a ring adds up.
pub trait Ring: Copy + 'static {
    type Fold: WindowFold;
    type Out;

    fn fold(self) -> Self::Fold;

    /// What the ring keeps of a row, and whether that has a value.
    fn keep(row: RowOf<Self>) -> (RowOf<Self>, bool);

    /// The result of a frame of `count` rows with a value. `is_first`: it starts with its
    /// partition.
    fn finish(self, state: StateOf<Self>, count: u32, is_first: bool) -> Self::Out;
}

type RowOf<K> = <<K as Ring>::Fold as Fold>::Row;
type StateOf<K> = <<K as Ring>::Fold as Fold>::State;
type ValueOf<K> = Value<RowOf<K>, StateOf<K>>;

/// The states of a fold as they are.
#[derive(Copy, Clone)]
pub struct Together<F>(pub F);

/// The sums of a fold without the number of rows.
#[derive(Copy, Clone)]
pub struct Apart<F>(pub F);

impl<F: WindowFold> Ring for Together<F> {
    type Fold = F;
    type Out = F::Out;

    fn fold(self) -> F {
        self.0
    }

    #[inline(always)]
    fn keep(row: F::Row) -> (F::Row, bool) {
        (row, true)
    }

    #[inline(always)]
    fn finish(self, state: F::State, _count: u32, is_first: bool) -> F::Out {
        super::frames::finish(self.0, state, is_first)
    }
}

impl<F: Counted> Ring for Apart<F> {
    type Fold = F::Sums;
    type Out = F::Out;

    fn fold(self) -> F::Sums {
        self.0.sums()
    }

    #[inline(always)]
    fn keep(row: F::Row) -> (F::Row, bool) {
        let has_value = F::has_value(row);
        (if has_value { row } else { F::nothing() }, has_value)
    }

    #[inline(always)]
    fn finish(self, state: StateOf<Self>, count: u32, is_first: bool) -> F::Out {
        let sums = self.fold().finish(state);
        self.0.finish_sums(sums, count as f64, is_first)
    }
}

/// The state of a partition, before its ring.
#[derive(Copy, Clone)]
#[repr(C, packed(8))]
struct Head<S> {
    /// The rows so far, and no more than one that has left the frame.
    rows: u8,
    /// The place of the next row in the ring.
    next: u8,
    /// How many rows of the frame are in the front.
    front: u8,
    /// Whether the last rows have a value, the last one in the lowest bit.
    has_value: u32,
    /// The aggregate of the rows of the frame behind the front.
    back: S,
}

/// An aggregate over frames that lose rows, or end before the current row.
pub struct Near<K, R> {
    ring: K,
    span: Span,
    loaded: Loaded,
    results: R,
    buffer: Buffer,
}

impl<K: Ring, R> Near<K, R> {
    /// Whether a state has room for the rows of the frames of ROWS of `span`.
    pub fn holds(span: Span) -> bool {
        let most = (MOST_BYTES / size_of::<ValueOf<K>>()).min(MOST_ROWS);
        !span.is_open && span.nearest <= span.farthest && span.farthest < most as u64
    }

    /// `widths` are those of the values that the fold reads, and a state [holds](Near::holds)
    /// `span`.
    pub fn new(
        ring: K,
        span: Span,
        widths: &[usize],
        results: R,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            ring,
            span,
            loaded: Loaded::of_widths(widths, allocator)?,
            results,
            buffer: Buffer::new(allocator.clone()),
        })
    }
}

impl<K: Ring, R: Results<K::Out>> Step for Near<K, R> {
    fn state_size(&self) -> usize {
        let ring = (self.span.farthest as usize + 1) * size_of::<ValueOf<K>>();
        size_of_state::<Head<StateOf<K>>>() + ring.next_multiple_of(8)
    }

    unsafe fn begin(&self, state: *mut u8) {
        let back = self.ring.fold().empty();
        let head = Head { rows: 0, next: 0, front: 0, has_value: 0, back };
        // SAFETY: forwarded to the caller.
        unsafe { put(state, head) };
    }

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        let Self { ring, span, loaded, results, buffer } = self;
        let Batch { rows, states, .. } = *batch;
        // SAFETY: forwarded to the caller. The rows of a partition lie behind its head.
        unsafe {
            loaded.load_columns(batch.arguments, rows)?;
            let columns = loaded.columns::<RowOf<K>>()?;
            results.write(
                batch.results,
                Order::Same(rows),
                0..rows,
                buffer,
                #[inline(always)]
                |out| {
                    states.for_each(
                        rows,
                        #[inline(always)]
                        |row, head| {
                            let values = RowOf::<K>::get(&columns, row);
                            let entries = states.address(row) + size_of_state::<Head<StateOf<K>>>();
                            out[row] = advance(*ring, *span, values, head, entries as *mut _);
                            Ok(())
                        },
                    )
                },
            )
        }
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.results.failures()
    }
}

/// Moves a frame on to the next row, which has `values`.
///
/// # Safety
/// `entries` has room for the rows of `span` and the current one, and is behind `head`.
#[inline(always)]
unsafe fn advance<K: Ring>(
    ring: K,
    span: Span,
    values: RowOf<K>,
    head: &mut Head<StateOf<K>>,
    entries: *mut ValueOf<K>,
) -> K::Out {
    let fold = ring.fold();
    let Head { has_value, mut back, .. } = *head;
    let (rows, next, mut front) = (head.rows as u32, head.next as u32, head.front as u32);
    let (farthest, nearest) = (span.farthest as u32, span.nearest as u32);
    let before = rows.min(farthest);
    // the row `distance` rows before the current one
    let entry = |distance: u32| {
        let place = match next.checked_sub(distance) {
            Some(place) => place,
            None => next + farthest + 1 - distance,
        };
        entries.wrapping_add(place as usize)
    };
    // the distances of the rows of the frame
    let frame = nearest..(before + 1).max(nearest);
    let (row, is_value) = K::keep(values);
    let has_value = has_value << 1 | is_value as u32;
    // SAFETY: the ring has the rows that are at most `farthest` before this one. Those of the
    // front have an aggregate, and the others their values.
    let result = unsafe {
        entry(0).write_unaligned(Value { row });
        if span.is_short() {
            frame.rev().fold(fold.empty(), |result, distance| {
                fold.add(result, entry(distance).read_unaligned().row)
            })
        } else {
            front = front.saturating_sub((rows > farthest) as u32);
            if front > 0 {
                back = fold.add(back, entry(nearest).read_unaligned().row);
                let first = entry(before).read_unaligned().aggregate;
                fold.merge(first, back)
            } else {
                // the rows of the back become the front
                let mut result = fold.empty();
                front = frame.len() as u32;
                for distance in frame {
                    let row = entry(distance).read_unaligned().row;
                    result = fold.add_before(result, row);
                    entry(distance).write_unaligned(Value { aggregate: result });
                }
                back = fold.empty();
                result
            }
        }
    };
    let in_frame = has_value >> nearest & u32::MAX >> (MOST_ROWS as u32 - 1 - (farthest - nearest));
    *head = Head {
        rows: (before + 1) as u8,
        next: if next == farthest { 0 } else { next as u8 + 1 },
        front: front as u8,
        has_value,
        back,
    };
    ring.finish(result, in_frame.count_ones(), rows <= farthest)
}
