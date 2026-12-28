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

//! Aggregates over bounded ROWS frames that slide over a stream of one partition.
//!
//! The rows that later frames read and those of the batch lie one after another, as if all rows
//! were there. So the frames find their bounds and slide as in a window whose rows are stored,
//! see [`frame`](crate::kernel::window::frame) and [`aggregate`](crate::kernel::window::aggregate),
//! and go on from batch to batch where that goes on from piece to piece.
//!
//! Only bounded ROWS frames of 16 to `2 * PIECE` (4,096) rows of folds that vectorize or undo rows
//! take this path. Cycles (instructions) per row over 1,000,000 rows on one thread of an M4 Pro
//! under load, `Slid`/`Near` against `Single`:
//!
//! | frame              | `sum(DOUBLE)`      | `max(LONG)`        | `count`            | `stddev_samp`      | `sum(DECIMAL64)`   |
//! |--------------------|--------------------|--------------------|--------------------|--------------------|--------------------|
//! | 10 rows            | 7.7 (76), 8.9 (66) | -                  | 6.8 (60), 5.4 (27) | 9.8 (93), 15.6 (91)| 9.2 (67), 19.4 (52)|
//! | 60 rows            | 9.6 (73), 6.0 (34) | 9.0 (51), 5.0 (31) | 8.7 (53), 5.4 (27) | 12.9 (80), 13.3 (61)| 9.9 (67), 19.4 (52)|
//! | 4,000 rows         | 10.1 (73), 6.4 (28)| 9.1 (51), 5.6 (26) | 8.3 (53), 5.6 (28) | 13.2 (80), 18.2 (66)| 9.9 (67), 19.6 (53)|
//! | 20,000/30,000 rows | 10.9 (73), 16.1 (65)| 9.2 (51), 11.2 (46)| 8.5 (53), 6.0 (29) | 13.1 (80), 90.6 (307)| 9.9 (67), 19.6 (54)|
//! | RANGE, 3 rows      | 10.0 (91), 20.5 (157)| 8.3 (71), 21.0 (154)| 9.2 (74), 8.7 (43) | 11.4 (99), 25.6 (182)| 9.2 (87), 23.5 (68)|
//!
//! For `avg`, counts match `sum`; for `min(DOUBLE)`, `ksum`, `var`, `corr` and `covar`, counts
//! match `stddev`: the queue of [`Slid`](super::frames::Slid) wins for RANGE frames (unknown row
//! count and 2-3x cost on short frames), longer frames, and scalar folds.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::window::aggregate::{Follow, Results, WindowFold};
use crate::kernel::window::arguments::Argument;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::frame::{count_rows, Frame};
use crate::kernel::window::memory::{with_width, Buffer, Cells, Order};
use crate::kernel::window::stream::{Batch, Step};
use crate::kernel::window::{pieces, Run};
use std::marker::PhantomData;

/// An aggregate of the only partition, whose state is the function's own.
pub struct Single<F, R, S> {
    frame: Frame,
    scan: S,
    results: R,
    buffer: Buffer,
    /// By argument: the values that frames read, and where the scan finds them.
    arguments: AcVec<Tail>,
    cells: AcVec<Cells>,
    /// The frames of a piece.
    from: AcVec<usize>,
    to: AcVec<usize>,
    /// The rows so far.
    rows: usize,
    tier: Tier,
    fold: PhantomData<F>,
}

impl<F: WindowFold, R, S: Follow<F>> Single<F, R, S> {
    /// `scan` is that of a stream with bounded ROWS frames `frame` and `arguments`.
    pub fn new(
        frame: Frame,
        scan: S,
        arguments: &AcVec<Argument>,
        results: R,
        tier: Tier,
    ) -> KernelResult<Self> {
        if frame.is_range {
            return Err(KernelError::invalid("a RANGE frame in Single"));
        }
        let allocator = arguments.allocator();
        let mut tails = AcVec::new_in(allocator.clone());
        for argument in arguments.iter() {
            tails.push(Tail::new(argument.width, allocator))?;
        }
        Ok(Self {
            frame,
            scan,
            results,
            buffer: Buffer::new(allocator.clone()),
            arguments: tails,
            cells: AcVec::new_in(allocator.clone()),
            from: AcVec::new_in(allocator.clone()),
            to: AcVec::new_in(allocator.clone()),
            rows: 0,
            tier,
            fold: PhantomData,
        })
    }
}

impl<F: WindowFold, R: Results<F::Out>, S: Follow<F>> Step for Single<F, R, S> {
    fn state_size(&self) -> usize {
        0
    }

    unsafe fn begin(&self, _state: *mut u8) {}

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        dispatch(self.tier, SingleBatch { single: self, batch })
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.results.failures()
    }

    fn clear(&mut self) {
        self.rows = 0;
        self.scan.clear();
        self.arguments.iter_mut().for_each(|tail| tail.first = 0);
    }
}

/// A batch, compiled for the CPU's SIMD tier.
struct SingleBatch<'a, F, R, S> {
    single: &'a mut Single<F, R, S>,
    batch: &'a Batch<'a>,
}

impl<F: WindowFold, R: Results<F::Out>, P: Follow<F>> SimdTask for SingleBatch<'_, F, R, P> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Single {
            frame,
            scan,
            results,
            buffer,
            arguments,
            cells,
            from,
            to,
            rows,
            ..
        } = self.single;
        let batch = self.batch;
        let start = std::mem::replace(rows, *rows + batch.rows);
        let end = *rows;
        cells.clear();
        for (tail, &own) in arguments.iter_mut().zip(batch.arguments) {
            // SAFETY: the batch has a value of the argument for each row.
            unsafe { tail.add(own, batch.rows, scan.first(), start) }?;
            cells.push(tail.cells())?;
        }
        scan.follow(cells, end)?;
        // SAFETY: the batch has a cell for each result, which nothing else uses.
        unsafe {
            results.write(
                batch.results,
                Order::Same(batch.rows),
                0..batch.rows,
                buffer,
                #[inline(always)]
                |out| {
                    for piece in pieces(start..end) {
                        let run = Run { start: 0, end, lo: piece.start, hi: piece.end };
                        from.resize(piece.len(), 0)?;
                        to.resize(piece.len(), 0)?;
                        count_rows(*frame, run, from, to);
                        let out = &mut out[piece.start - start..piece.end - start];
                        scan.run(simd, &piece, run, (from, to), out)?;
                    }
                    Ok(())
                },
            )
        }
    }
}

/// The last values of a column of the stream, one after another.
struct Tail {
    /// The bytes of a value.
    width: usize,
    values: AcVec<u64>,
    /// The position of the first value.
    first: usize,
}

impl Tail {
    fn new(width: usize, allocator: &QdbAllocator) -> Self {
        Self {
            width,
            values: AcVec::new_in(allocator.clone()),
            first: 0,
        }
    }

    /// The cells of the values, by position.
    fn cells(&self) -> Cells {
        let before = (self.first * self.width) as u64;
        Cells::column(
            (self.values.as_ptr() as u64).wrapping_sub(before),
            self.width,
        )
    }

    /// Adds the values of the first `rows` rows of `cells` at the position `end`, that after the
    /// last one. Nobody reads those before `first` any more.
    ///
    /// # Safety
    /// The rows have a readable value.
    #[inline(always)]
    unsafe fn add(
        &mut self,
        cells: Cells,
        rows: usize,
        first: usize,
        end: usize,
    ) -> KernelResult<()> {
        let words = |rows: usize| (rows * self.width).div_ceil(8);
        if words(end + rows - self.first) > self.values.len() {
            let kept = (first - self.first) * self.width..(end - self.first) * self.width;
            // with room for as many rows more, each moves once at most
            let room = words(2 * (end - first + rows)).next_power_of_two();
            let from = self.values.as_ptr() as *const u8;
            if room > self.values.len() {
                let mut grown = AcVec::new_in(self.values.allocator().clone());
                grown.resize(room, 0)?;
                let to = grown.as_mut_ptr() as *mut u8;
                // SAFETY: the values have these bytes, and the larger ones room for them.
                unsafe { to.copy_from_nonoverlapping(from.add(kept.start), kept.len()) };
                self.values = grown;
            } else {
                let to = self.values.as_mut_ptr() as *mut u8;
                // SAFETY: as above, where both may overlap.
                unsafe { to.copy_from(to.add(kept.start), kept.len()) };
            }
            self.first = first;
        }
        let to = self.cells().from(end);
        with_width!(self.width, T => {
            for row in 0..rows {
                // SAFETY: the rows have a value (caller), and there is room for it.
                unsafe { to.write(row, cells.read::<T>(row)) };
            }
        });
        Ok(())
    }
}
