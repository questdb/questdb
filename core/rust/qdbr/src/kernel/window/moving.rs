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

//! The exponential moving averages, `avg(x, kind, param)` and `avg(x, kind, param,
//! volume)`.
//!
//! A row moves the average to `alpha * x + (1 - alpha) * average`. One that weighs prices
//! by volume does so with the sum of the products and with that of the volumes, and
//! divides them. A row whose price is not finite, or whose volume is not finite or not
//! positive, leaves the average as it is.
//!
//! The rows of a task turn any average before them into `scale * average + shift`. So the
//! tasks of a long partition work that out for their rows first, and [`Function::link`]
//! follows the average from one to the next.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::fdlibm;
use crate::kernel::window::memory::{Buffer, Cells, Order, Shared};
use crate::kernel::window::stream::{Batch, Step};
use crate::kernel::window::{task_positions, tasks_of, Function, Pass, Rows};
use alloc_checked::claim::Claim;
use std::ops::Range;

/// The weight of a row in the average.
#[derive(Copy, Clone, Debug)]
pub enum Alpha {
    Fixed(f64),
    /// `1 - exp(-distance / tau)` for the distance from the row before in time, or 1
    /// unless the row is later.
    Decaying(f64),
}

/// An average, or the sums that a weighted one divides. No row has set them unless `is_set`.
#[derive(Copy, Clone, Default)]
struct Average {
    is_set: bool,
    prices: f64,
    volumes: f64,
}

/// What the rows of a task do to the average before them.
#[derive(Copy, Clone, Default)]
struct Change {
    /// Exact average computed from an unset state across the task's rows; used whenever `before`
    /// is unset or (for unweighted EMA) already non-finite.
    from_empty: Average,
    /// For unweighted EMA: exact serial state starting from the first row in this task whose
    /// affine accumulation overflowed to non-finite, stepped via `Average::moved` thereafter.
    after_reset: Average,
    has_reset: bool,
    /// True if at least one counted row in the task had `1.0 - alpha == 0.0` (exact `alpha == 1.0`).
    has_zero_factor: bool,
    scale: f64,
    prices: f64,
    volumes: f64,
}

impl Claim for Average {}

impl Average {
    /// The average after a row that counts, whose `volume` a weighted one has.
    #[inline(always)]
    fn moved(self, price: f64, volume: Option<f64>, alpha: f64) -> Self {
        let Some(volume) = volume else {
            // an average that rounded to infinity starts again
            let has_average = self.is_set && self.prices.is_finite();
            let moved = alpha * price + (1.0 - alpha) * self.prices;
            let prices = if has_average { moved } else { price };
            return Self { is_set: true, prices, volumes: 1.0 };
        };
        if !self.is_set {
            return Self {
                is_set: true,
                prices: price * volume,
                volumes: volume,
            };
        }
        Self {
            is_set: true,
            prices: alpha * price * volume + (1.0 - alpha) * self.prices,
            volumes: alpha * volume + (1.0 - alpha) * self.volumes,
        }
    }

    /// The result of a row that leaves the average.
    #[inline(always)]
    fn result(self, is_weighted: bool) -> f64 {
        match (self.is_set, is_weighted) {
            (false, _) => f64::NAN,
            (true, false) => self.prices,
            (true, true) => self.prices / self.volumes,
        }
    }
}

/// Whether a row counts.
#[inline(always)]
fn is_counted(price: f64, volume: Option<f64>) -> bool {
    price.is_finite() && volume.is_none_or(|volume| volume.is_finite() && volume > 0.0)
}

/// Positive elapsed time `now - last` without signed `i64` overflow (>292 years), or `0` when
/// `now <= last`.
#[inline(always)]
fn positive_delta(now: i64, last: i64) -> u64 {
    if now > last {
        now.abs_diff(last)
    } else {
        0
    }
}

/// The weight of a row by its distance from the one before in time. Most rows are as far as
/// the last one, whose weight stays.
struct Decay {
    /// None when all rows weigh the same.
    tau: Option<f64>,
    distance: u64,
    alpha: f64,
}

impl Decay {
    fn new(alpha: Alpha) -> Self {
        match alpha {
            Alpha::Fixed(alpha) => Self { tau: None, distance: 0, alpha },
            Alpha::Decaying(tau) => Self { tau: Some(tau), distance: 0, alpha: 1.0 },
        }
    }

    #[inline(always)]
    fn alpha(&mut self, tau: f64, distance: u64) -> f64 {
        if distance != self.distance {
            self.distance = distance;
            self.alpha = if distance > 0 {
                1.0 - fdlibm::exp(-(distance as f64) / tau)
            } else {
                1.0
            };
        }
        self.alpha
    }
}

impl Change {
    fn apply(&self, before: Average, is_weighted: bool) -> Average {
        if !self.from_empty.is_set {
            return before;
        }
        if !before.is_set {
            return self.from_empty;
        }
        if !is_weighted {
            if !before.prices.is_finite() {
                return self.from_empty;
            }
            if self.has_reset {
                return self.after_reset;
            }
            return Average {
                is_set: true,
                prices: self.scale * before.prices + self.prices,
                volumes: 1.0,
            };
        }
        if self.scale == 0.0 {
            if before.prices.is_finite() && before.volumes.is_finite() {
                return self.from_empty;
            }
            if !self.has_zero_factor {
                // `scale` underflowed to +/-0.0 from non-zero `(1 - alpha)` factors; preserve
                // IEEE-754 sign and non-finite propagation instead of turning `0.0 * Inf` into `NaN`.
                let sign = 1.0_f64.copysign(self.scale);
                let sp = if before.prices.is_finite() { 0.0 } else { sign };
                let sv = if before.volumes.is_finite() {
                    0.0
                } else {
                    sign
                };
                return Average {
                    is_set: true,
                    prices: sp * before.prices + self.prices,
                    volumes: sv * before.volumes + self.volumes,
                };
            }
        }
        Average {
            is_set: true,
            prices: self.scale * before.prices + self.prices,
            volumes: self.scale * before.volumes + self.volumes,
        }
    }
}

pub struct MovingAverage {
    prices: Cells,
    volumes: Option<Cells>,
    alpha: Alpha,
    results: Cells,
    changes: Option<Shared<Change>>,
    /// By task: the average that the rows before it leave.
    before: AcVec<Average>,
    allocator: QdbAllocator,
}

impl MovingAverage {
    /// # Safety
    /// The function runs over `rows` alone. Each of them has a readable DOUBLE in `prices`
    /// and `volumes`, a cell for its result, and a timestamp when `alpha` decays.
    pub unsafe fn new(
        prices: Cells,
        volumes: Option<Cells>,
        alpha: Alpha,
        results: Cells,
        rows: &Rows,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if matches!(alpha, Alpha::Decaying(_)) && rows.times.is_none() {
            return Err(KernelError::invalid(
                "a decaying average without timestamps",
            ));
        }
        let mut before = AcVec::new_in(allocator.clone());
        before.resize(tasks_of(rows.len()), Average::default())?;
        Ok(Self {
            prices,
            volumes,
            alpha,
            results,
            changes: match rows.partitions.is_split() {
                true => Some(Shared::new(before.len(), allocator)?),
                false => None,
            },
            before,
            allocator: allocator.clone(),
        })
    }

    /// Calls `step` with each row at `positions`, of one partition: its index, its price and
    /// volume, and its weight.
    #[inline(always)]
    fn for_each(
        &self,
        rows: &Rows,
        positions: Range<usize>,
        start: usize,
        mut step: impl FnMut(usize, f64, Option<f64>, f64),
    ) {
        // SAFETY: `new` asked for timestamps.
        let time = |row| unsafe { rows.times.unwrap_or(Cells::NONE).read::<i64>(row) };
        let mut decay = Decay::new(self.alpha);
        let mut last = match decay.tau {
            Some(_) if positions.start > start => time(rows.order.row(positions.start - 1)),
            _ => 0,
        };
        for (index, position) in positions.enumerate() {
            let row = rows.order.row(position);
            // SAFETY: `new` asked for readable prices and volumes.
            let (price, volume) = unsafe {
                (
                    self.prices.read(row),
                    self.volumes.map(|volumes| volumes.read(row)),
                )
            };
            let mut alpha = decay.alpha;
            if let Some(tau) = decay.tau {
                let now = time(row);
                alpha = decay.alpha(tau, positive_delta(now, last));
                last = now;
            }
            step(index, price, volume, alpha);
        }
    }

    /// The part of the last partition in `task` that is there, if it goes on after it.
    fn tail(rows: &Rows, task: usize) -> Option<(Range<usize>, usize)> {
        let positions = task_positions(task, rows.len());
        if positions.end == rows.len() || rows.partitions.is_marked(positions.end) {
            return None;
        }
        let start = rows.partitions.last_before(positions.end);
        Some((start.max(positions.start)..positions.end, start))
    }
}

impl Function for MovingAverage {
    fn is_prepared(&self) -> bool {
        self.changes.is_some()
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let Some(changes) = &self.changes else {
            return Ok(());
        };
        let is_weighted = self.volumes.is_some();
        let mut change = Change { scale: 1.0, ..Change::default() };
        if let Some((positions, start)) = Self::tail(rows, task) {
            self.for_each(rows, positions, start, |_, price, volume, alpha| {
                if !is_counted(price, volume) {
                    return;
                }
                change.from_empty = change.from_empty.moved(price, volume, alpha);
                if !is_weighted && change.has_reset {
                    change.after_reset = change.after_reset.moved(price, None, alpha);
                }
                let volume_val = volume.unwrap_or(1.0);
                let price_val = if is_weighted {
                    price * volume_val
                } else {
                    price
                };
                let one_minus = 1.0 - alpha;
                if one_minus == 0.0 {
                    change.has_zero_factor = true;
                }
                change.scale *= one_minus;
                change.prices = alpha * price_val + one_minus * change.prices;
                change.volumes = alpha * volume_val + one_minus * change.volumes;
                if !is_weighted && !change.has_reset && !change.prices.is_finite() {
                    change.has_reset = true;
                    change.after_reset =
                        Average { is_set: true, prices: change.prices, volumes: 1.0 };
                }
            });
        }
        // SAFETY: a task has a change of its own.
        unsafe { changes.write(task..task + 1) }?[0] = change;
        Ok(())
    }

    fn link(&mut self, rows: &Rows) -> KernelResult<()> {
        let Some(changes) = &self.changes else {
            return Ok(());
        };
        let is_weighted = self.volumes.is_some();
        // SAFETY: every task wrote its change.
        let changes = unsafe { changes.read() };
        for task in 1..changes.len() {
            let before = match Self::tail(rows, task - 1) {
                Some((_, start)) if start < task_positions(task - 1, rows.len()).start => {
                    self.before[task - 1]
                }
                _ => Average::default(),
            };
            self.before[task] = changes[task - 1].apply(before, is_weighted);
        }
        Ok(())
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        let mut buffer = Buffer::new(self.allocator.clone());
        let mut average = self.before[task];
        Ok(Some(Box::new(move |piece, _| {
            let fill = |out: &mut [f64]| {
                rows.partitions.for_each_run(piece.clone(), |run| {
                    if run.lo == run.start {
                        average = Average::default();
                    }
                    let out = &mut out[run.lo - piece.start..run.hi - piece.start];
                    let positions = run.lo..run.hi;
                    self.for_each(rows, positions, run.start, |index, price, volume, alpha| {
                        if is_counted(price, volume) {
                            average = average.moved(price, volume, alpha);
                        }
                        out[index] = average.result(volume.is_some());
                    });
                    Ok(())
                })
            };
            // SAFETY: `new` asked for a cell per result, and a position is in one task.
            unsafe {
                self.results
                    .write_all(rows.output_order(), piece.clone(), &mut buffer, fill)
            }
        })))
    }
}

/// The average over a stream.
pub struct MovingStep {
    decay: Decay,
    is_weighted: bool,
    buffer: Buffer,
}

/// What a partition of a stream keeps: the average, and the time of the last row, or 0.
#[derive(Copy, Clone, Default)]
struct Left {
    average: Average,
    time: i64,
}

impl MovingStep {
    /// `buffer` is an empty one.
    pub fn new(alpha: Alpha, is_weighted: bool, buffer: Buffer) -> Self {
        Self { decay: Decay::new(alpha), is_weighted, buffer }
    }
}

impl Step for MovingStep {
    fn state_size(&self) -> usize {
        size_of::<Left>()
    }

    unsafe fn begin(&self, state: *mut u8) {
        // SAFETY: forwarded to the caller.
        unsafe { (state as *mut Left).write(Left::default()) };
    }

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        let Self { decay, is_weighted, buffer } = self;
        let [prices, rest @ ..] = batch.arguments else {
            return Err(KernelError::invalid("an average of nothing"));
        };
        let volumes = if *is_weighted {
            Some(
                rest.first()
                    .ok_or_else(|| KernelError::invalid("a weighted average without volumes"))?,
            )
        } else {
            None
        };
        if decay.tau.is_some() && batch.times.is_none() {
            return Err(KernelError::invalid(
                "a decaying average without timestamps",
            ));
        }
        let (rows, times) = (batch.rows, batch.times.unwrap_or(Cells::NONE));
        // SAFETY: forwarded to the caller, in all calls.
        unsafe {
            batch
                .results
                .write_all(Order::Same(rows), 0..rows, buffer, |out| {
                    batch.states.for_each(
                        rows,
                        #[inline(always)]
                        |row, left: &mut Left| {
                            let (price, volume) =
                                (prices.read(row), volumes.map(|volumes| volumes.read(row)));
                            let mut alpha = decay.alpha;
                            if let Some(tau) = decay.tau {
                                let now = times.read::<i64>(row);
                                alpha = decay.alpha(tau, positive_delta(now, left.time));
                                left.time = now;
                            }
                            if is_counted(price, volume) {
                                left.average = left.average.moved(price, volume, alpha);
                            }
                            out[row] = left.average.result(volume.is_some());
                            Ok(())
                        },
                    )
                })
        }
    }
}
