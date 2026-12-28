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

//! The merge of streams of batches, each in the order of a timestamp, into that
//! order.
//!
//! A step takes rows until a stream has none left, as its next batch may go before
//! the rows of the others. The last rows of the streams bound the step: up to the
//! lowest of them every row is there. So a step knows its rows before it merges
//! them, and merges sorted runs as a sort does.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::simd::Tier;
use crate::kernel::sort::encode::{Encoder, Input};
use crate::kernel::sort::entry::{Entry, Fixed};
use crate::kernel::sort::keys::{flags, KeyDesc, SortKeys};
use crate::kernel::sort::merge::{merge, split, Room};
use crate::kernel::sort::run::is_rising;

/// Maximum stream count handled on the stack without per-step allocation.
const INLINE_STREAMS: usize = 16;

/// Rows of the batch of a stream that follow each other in the order, as Java reads
/// them.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub stream: u32,
    pub from: u32,
    pub to: u32,
}

// NativeSort.java writes or reads it at these places.
assert_layout!(Stretch, 12, stream = 0, from = 4, to = 8);

/// The rows of a step, as Java reads them.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct Step {
    /// The address of the [`Stretch`]es, valid until the next step.
    pub stretches: u64,
    pub count: u64,
}

pub struct Streams {
    keys: SortKeys,
    encoder: Encoder,
    streams: AcVec<Stream>,
    /// The rows of a step, each with its stream in the high half.
    order: AcVec<u64>,
    stretches: AcVec<Stretch>,
    /// Pre-sized `3 * count` workspace for `split` (`cuts`, `ends`, `middles`).
    scratch: AcVec<usize>,
    room: Room,
    step: Step,
}

/// The current batch of a stream.
struct Stream {
    entries: AcVec<Fixed<1>>,
    /// The first row that no step took.
    from: usize,
}

impl Stream {
    fn rest(&self) -> &[Fixed<1>] {
        self.entries.get(self.from..).unwrap_or(&[])
    }
}

impl Streams {
    /// A merge of `count` streams of batches in the order, falling with `is_desc`, of
    /// a timestamp of type `ty`. Of rows with equal ones, those of an earlier stream go
    /// first.
    pub fn new(
        allocator: QdbAllocator,
        ty: i32,
        count: usize,
        is_desc: bool,
    ) -> KernelResult<Self> {
        let key = KeyDesc {
            column: 0,
            ty,
            flags: if is_desc { flags::DESC } else { 0 },
            symbol_count: 0,
        };
        let keys = SortKeys::new(allocator.clone(), &[key], false)?;
        if keys.words() != Some(1) || keys.holds_symbols() {
            return Err(KernelError::invalid(format!(
                "stream merge key type {ty} does not fit in one word"
            )));
        }
        let mut streams = AcVec::with_capacity_in(count, allocator.clone())?;
        for _ in 0..count {
            streams.push(Stream { entries: AcVec::new_in(allocator.clone()), from: 0 })?;
        }
        let mut scratch = AcVec::new_in(allocator.clone());
        scratch.resize(3 * count, 0)?;
        Ok(Self {
            keys,
            encoder: Encoder::new(allocator.clone(), Tier::detect()),
            streams,
            order: AcVec::new_in(allocator.clone()),
            stretches: AcVec::new_in(allocator.clone()),
            scratch,
            room: Room::new(allocator),
            step: Step::default(),
        })
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.keys.allocator()
    }

    /// Gives stream `stream`, whose rows the steps took, its next batch: the
    /// timestamps of `rows` rows. Returns the first failure of their cells, which
    /// lasts until the next call.
    ///
    /// # Safety
    /// As for [`Encoder::load`], for the column.
    pub unsafe fn feed(
        &mut self,
        stream: usize,
        timestamps: &ColumnDesc,
        rows: usize,
    ) -> KernelResult<Option<&CellError>> {
        let count = self.streams.len();
        let target = self
            .streams
            .get_mut(stream)
            .filter(|stream| stream.rest().is_empty())
            .ok_or_else(|| {
                KernelError::invalid(format!("a batch for stream {stream} of {count}"))
            })?;
        let input = Input {
            columns: std::slice::from_ref(timestamps),
            batch_rows: rows,
            from: 0,
            rows,
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        target.entries.clear();
        target.from = 0;
        self.encoder.begin(&self.keys, rows)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.encoder.load(&self.keys, 0..1, &input, rows, None) }?;
        if self.encoder.failure(rows).is_none() {
            let words = self.encoder.lane(0).iter().zip((stream as u64) << 32..);
            target
                .entries
                .extend(words.map(|(&word, row)| Fixed { words: [word], row }))?;
            if !is_rising(self.encoder.tier(), &target.entries) {
                target.entries.clear();
                return Err(KernelError::invalid("unsorted stream batch"));
            }
        }
        Ok(self.encoder.failure(rows))
    }

    /// Takes the next rows of the order, `max_rows` at most, and at least one unless
    /// no stream has any. The step ends with the last row that a stream has.
    pub fn step(&mut self, max_rows: usize) -> KernelResult<&Step> {
        let Self { streams, order, stretches, scratch, room, step, .. } = self;
        stretches.clear();
        let count = streams.len();
        let last = streams.iter().filter_map(|stream| stream.rest().last());
        let Some(bound) = last.reduce(|a, b| if b.is_before(a) { b } else { a }) else {
            *step = Step::default();
            return Ok(step);
        };
        if max_rows == 0 {
            *step = Step::default();
            return Ok(step);
        }
        let (cuts, rest) = scratch.split_at_mut(count);
        let (ends, middles) = rest.split_at_mut(count);
        cuts.fill(0);
        let mut inline_runs: [&[Fixed<1>]; INLINE_STREAMS] = [&[]; INLINE_STREAMS];
        let mut heap_runs: AcVec<&[Fixed<1>]> = AcVec::new_in(order.allocator().clone());
        let runs: &mut [&[Fixed<1>]] = if count <= INLINE_STREAMS {
            &mut inline_runs[..count]
        } else {
            heap_runs.resize(count, &[])?;
            &mut heap_runs[..]
        };
        let mut rows = 0;
        for (stream, run) in streams.iter().zip(runs.iter_mut()) {
            let rest = stream.rest();
            let ready = rest.partition_point(|entry| !bound.is_before(entry));
            rows += ready;
            *run = rest.get(..ready).unwrap_or(rest);
        }
        if rows == 0 {
            return Err(KernelError::invalid("unsorted stream batch"));
        }
        rows = rows.min(max_rows);
        split(runs, rows, cuts, ends, middles);
        for (run, &cut) in runs.iter_mut().zip(cuts.iter()) {
            *run = run.get(..cut).unwrap_or(run);
        }
        order.clear();
        order.resize(rows, 0)?;
        merge(runs, room, order)?;
        for (stream, &cut) in streams.iter_mut().zip(cuts.iter()) {
            stream.from += cut;
        }
        for stretch in order.chunk_by(|&row, &next| next == row + 1) {
            let first = stretch.first().copied().unwrap_or(0);
            let from = first as u32;
            stretches.push(Stretch {
                stream: (first >> 32) as u32,
                from,
                to: from + stretch.len() as u32,
            })?;
        }
        *step = Step {
            stretches: stretches.as_ptr() as u64,
            count: stretches.len() as u64,
        };
        Ok(step)
    }
}
