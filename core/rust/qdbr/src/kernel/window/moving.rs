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
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::window::memory::{Buffer, Cells, Order, Shared};
use crate::kernel::window::stream::{Batch, Step};
use crate::kernel::window::{task_positions, tasks_of, Function, Pass, Rows};
use alloc_checked::claim::Claim;
use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdFloat;
use std::simd::{simd_swizzle, Simd};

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
    /// True if unweighted affine accumulation became non-finite at some counted row.
    has_reset: bool,
    /// True if at least one counted row in the task had `1.0 - alpha == 0.0` (exact `alpha == 1.0`).
    has_zero_factor: bool,
    scale: f64,
    prices: f64,
    volumes: f64,
    /// Upper bounds on intermediate magnitudes for unweighted EMA overflow-reset detection.
    max_scale: f64,
    max_prices: f64,
    max_alpha_price: f64,
    max_abs_one_minus: f64,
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
    /// Returns whether applying this affine summary to `before` might differ from exact serial
    /// `Average::moved` due to intermediate non-finite overflow/reset or non-finite `scale`.
    fn needs_replay(&self, before: Average, is_weighted: bool) -> bool {
        if !self.from_empty.is_set || !before.is_set {
            return false;
        }
        if !self.scale.is_finite() {
            return true;
        }
        if is_weighted || !before.prices.is_finite() {
            return false;
        }
        if self.has_reset || !self.prices.is_finite() {
            return true;
        }
        let bound = self.max_alpha_price
            + self.max_abs_one_minus * (self.max_scale * before.prices.abs() + self.max_prices);
        !bound.is_finite() || bound >= f64::MAX * 0.25
    }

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
            return Average {
                is_set: true,
                prices: self.scale * before.prices + self.prices,
                volumes: 1.0,
            };
        }
        if self.scale == 0.0 {
            if before.prices.is_finite() && before.volumes.is_finite() {
                return Average {
                    is_set: true,
                    prices: self.prices,
                    volumes: self.volumes,
                };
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

/// Precomputed 8-lane affine Hillis-Steele recurrence constants for fixed `alpha` (`r = 1 - alpha`).
/// Constructed and used strictly inside [`SimdTask`] to avoid leaking `std::simd` outside
/// `#[target_feature]` functions.
struct AffineCoeffs {
    alpha: f64,
    r1: f64,
    w2: Simd<f64, 8>,
    w3: Simd<f64, 8>,
    r_pows: Simd<f64, 8>,
    safe_lim: f64,
}

impl AffineCoeffs {
    #[inline(always)]
    fn new(alpha: f64) -> Option<Self> {
        if !alpha.is_finite() {
            return None;
        }
        let r1 = 1.0 - alpha;
        if !r1.is_finite() {
            return None;
        }
        let r2 = r1 * r1;
        let r3 = r2 * r1;
        let r4 = r2 * r2;
        let r5 = r4 * r1;
        let r6 = r4 * r2;
        let r7 = r4 * r3;
        let r8 = r4 * r4;
        let r_pows = Simd::from_array([r1, r2, r3, r4, r5, r6, r7, r8]);
        if !(r_pows.is_finite() & r_pows.abs().simd_le(Simd::splat(1e100))).all() {
            return None;
        }
        let amp = 1.0 + r1.abs();
        let amp2 = amp * amp;
        let amp4 = amp2 * amp2;
        let amp8 = amp4 * amp4;
        if !amp8.is_finite() || amp8 <= 0.0 {
            return None;
        }
        let safe_lim = (f64::MAX * 1e-4) / amp8;
        if !(safe_lim > 0.0 && safe_lim.is_finite()) {
            return None;
        }
        Some(Self {
            alpha,
            r1,
            w2: Simd::from_array([0.0, 0.0, r1, r2, 0.0, 0.0, r1, r2]),
            w3: Simd::from_array([0.0, 0.0, 0.0, 0.0, r1, r2, r3, r4]),
            r_pows,
            safe_lim,
        })
    }
}

/// 3-stage 8-lane Hillis-Steele affine prefix scan for `y_k = b0_k + r * y_{k-1}` (with `y_{-1} = 0`).
#[inline(always)]
fn affine_prefix_8(b0: Simd<f64, 8>, c: &AffineCoeffs) -> Simd<f64, 8> {
    let zero = Simd::<f64, 8>::splat(0.0);
    let s1 = b0 + Simd::splat(c.r1) * simd_swizzle!(b0, zero, [8, 0, 8, 2, 8, 4, 8, 6]);
    let s2 = s1 + c.w2 * simd_swizzle!(s1, zero, [8, 8, 1, 1, 8, 8, 5, 5]);
    s2 + c.w3 * simd_swizzle!(s2, zero, [8, 8, 8, 8, 3, 3, 3, 3])
}

/// Tier-dispatched 8-lane affine prefix scan for fixed-alpha EMA / VWEMA evaluation.
struct EvalFixedMoving<'a> {
    prices: Cells,
    volumes: Option<Cells>,
    order: Order<'a>,
    positions: Range<usize>,
    alpha: f64,
    average: Average,
    out: &'a mut [f64],
}

impl SimdTask for EvalFixedMoving<'_> {
    type Output = Average;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> Average {
        let Self {
            prices,
            volumes,
            order,
            positions,
            alpha,
            mut average,
            out,
        } = self;
        let len = out.len();
        debug_assert_eq!(positions.len(), len);
        let Some(c) = (len >= 8).then(|| AffineCoeffs::new(alpha)).flatten() else {
            for (index, position) in positions.enumerate() {
                let row = order.row(position);
                // SAFETY: caller guarantees readable prices and volumes.
                let (price, volume) =
                    unsafe { (prices.read::<f64>(row), volumes.map(|v| v.read::<f64>(row))) };
                if is_counted(price, volume) {
                    average = average.moved(price, volume, alpha);
                }
                out[index] = average.result(volume.is_some());
            }
            return average;
        };

        let alpha_v = Simd::<f64, 8>::splat(c.alpha);
        let safe_v = Simd::<f64, 8>::splat(c.safe_lim);
        let zero_v = Simd::<f64, 8>::splat(0.0);

        // SAFETY: caller guarantees `positions` are readable `f64` cells under `order`.
        let p_slice = unsafe { prices.slice::<f64>(order, positions.clone()) };
        let v_slice = volumes.and_then(|v| unsafe { v.slice::<f64>(order, positions.clone()) });

        let mut i = 0usize;
        let (out_chunks, _) = out.as_chunks_mut::<8>();
        match volumes {
            None => {
                for dst in out_chunks {
                    let p_arr = if let Some(ps) = p_slice {
                        // SAFETY: `i + 8 <= len == ps.len()`.
                        [
                            ps[i],
                            ps[i + 1],
                            ps[i + 2],
                            ps[i + 3],
                            ps[i + 4],
                            ps[i + 5],
                            ps[i + 6],
                            ps[i + 7],
                        ]
                    } else {
                        let base = positions.start + i;
                        // SAFETY: caller guarantees readable prices under `order`.
                        unsafe {
                            [
                                prices.read::<f64>(order.row(base)),
                                prices.read::<f64>(order.row(base + 1)),
                                prices.read::<f64>(order.row(base + 2)),
                                prices.read::<f64>(order.row(base + 3)),
                                prices.read::<f64>(order.row(base + 4)),
                                prices.read::<f64>(order.row(base + 5)),
                                prices.read::<f64>(order.row(base + 6)),
                                prices.read::<f64>(order.row(base + 7)),
                            ]
                        }
                    };
                    if average.is_set && average.prices.abs() < c.safe_lim {
                        let pv = Simd::from_array(p_arr);
                        if simd.is_finite_f64(pv).all() {
                            let b0 = alpha_v * pv;
                            if b0.abs().simd_lt(safe_v).all() {
                                let yp = affine_prefix_8(b0, &c)
                                    + c.r_pows * Simd::splat(average.prices);
                                if simd.is_finite_f64(yp).all() {
                                    *dst = yp.to_array();
                                    average.prices = yp[7];
                                    i += 8;
                                    continue;
                                }
                            }
                        }
                    }
                    for (k, slot) in dst.iter_mut().enumerate() {
                        let price = p_arr[k];
                        if is_counted(price, None) {
                            average = average.moved(price, None, alpha);
                        }
                        *slot = average.result(false);
                    }
                    i += 8;
                }
                while i < len {
                    let row = order.row(positions.start + i);
                    // SAFETY: caller guarantees readable prices.
                    let price = unsafe { prices.read::<f64>(row) };
                    if is_counted(price, None) {
                        average = average.moved(price, None, alpha);
                    }
                    out[i] = average.result(false);
                    i += 1;
                }
            }
            Some(vol_cells) => {
                for dst in out_chunks {
                    let (p_arr, v_arr) = if let (Some(ps), Some(vs)) = (p_slice, v_slice) {
                        (
                            [
                                ps[i],
                                ps[i + 1],
                                ps[i + 2],
                                ps[i + 3],
                                ps[i + 4],
                                ps[i + 5],
                                ps[i + 6],
                                ps[i + 7],
                            ],
                            [
                                vs[i],
                                vs[i + 1],
                                vs[i + 2],
                                vs[i + 3],
                                vs[i + 4],
                                vs[i + 5],
                                vs[i + 6],
                                vs[i + 7],
                            ],
                        )
                    } else {
                        let base = positions.start + i;
                        // SAFETY: caller guarantees readable prices and volumes under `order`.
                        unsafe {
                            let r0 = order.row(base);
                            let r1 = order.row(base + 1);
                            let r2 = order.row(base + 2);
                            let r3 = order.row(base + 3);
                            let r4 = order.row(base + 4);
                            let r5 = order.row(base + 5);
                            let r6 = order.row(base + 6);
                            let r7 = order.row(base + 7);
                            (
                                [
                                    prices.read::<f64>(r0),
                                    prices.read::<f64>(r1),
                                    prices.read::<f64>(r2),
                                    prices.read::<f64>(r3),
                                    prices.read::<f64>(r4),
                                    prices.read::<f64>(r5),
                                    prices.read::<f64>(r6),
                                    prices.read::<f64>(r7),
                                ],
                                [
                                    vol_cells.read::<f64>(r0),
                                    vol_cells.read::<f64>(r1),
                                    vol_cells.read::<f64>(r2),
                                    vol_cells.read::<f64>(r3),
                                    vol_cells.read::<f64>(r4),
                                    vol_cells.read::<f64>(r5),
                                    vol_cells.read::<f64>(r6),
                                    vol_cells.read::<f64>(r7),
                                ],
                            )
                        }
                    };
                    if average.is_set
                        && average.prices.abs() < c.safe_lim
                        && average.volumes.abs() < c.safe_lim
                    {
                        let pv = Simd::from_array(p_arr);
                        let vv = Simd::from_array(v_arr);
                        if (simd.is_finite_f64(pv) & simd.is_finite_f64(vv) & vv.simd_gt(zero_v))
                            .all()
                        {
                            let b0_p = alpha_v * (pv * vv);
                            let b0_v = alpha_v * vv;
                            if (b0_p.abs().simd_lt(safe_v) & b0_v.abs().simd_lt(safe_v)).all() {
                                let yp = affine_prefix_8(b0_p, &c)
                                    + c.r_pows * Simd::splat(average.prices);
                                let yv = affine_prefix_8(b0_v, &c)
                                    + c.r_pows * Simd::splat(average.volumes);
                                if (simd.is_finite_f64(yp) & simd.is_finite_f64(yv)).all() {
                                    *dst = (yp / yv).to_array();
                                    average.prices = yp[7];
                                    average.volumes = yv[7];
                                    i += 8;
                                    continue;
                                }
                            }
                        }
                    }
                    for (k, slot) in dst.iter_mut().enumerate() {
                        let (price, vol) = (p_arr[k], Some(v_arr[k]));
                        if is_counted(price, vol) {
                            average = average.moved(price, vol, alpha);
                        }
                        *slot = average.result(true);
                    }
                    i += 8;
                }
                while i < len {
                    let row = order.row(positions.start + i);
                    // SAFETY: caller guarantees readable prices and volumes.
                    let (price, vol) =
                        unsafe { (prices.read::<f64>(row), Some(vol_cells.read::<f64>(row))) };
                    if is_counted(price, vol) {
                        average = average.moved(price, vol, alpha);
                    }
                    out[i] = average.result(true);
                    i += 1;
                }
            }
        }
        average
    }
}

pub struct MovingAverage {
    prices: Cells,
    volumes: Option<Cells>,
    alpha: Alpha,
    results: Cells,
    tier: Tier,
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
            tier: Tier::detect(),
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
    /// Replays the tail of `task` sequentially starting from `before` for bit-exact serial
    /// behavior when overflow resets or non-finite scales occur across a task boundary.
    fn replay_tail(&self, rows: &Rows, task: usize, mut average: Average) -> Average {
        if let Some((positions, start)) = Self::tail(rows, task) {
            self.for_each(rows, positions, start, |_, price, volume, alpha| {
                if is_counted(price, volume) {
                    average = average.moved(price, volume, alpha);
                }
            });
        }
        average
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
        let mut change = Change { scale: 1.0, max_scale: 1.0, ..Change::default() };
        if let Some((positions, start)) = Self::tail(rows, task) {
            self.for_each(rows, positions, start, |_, price, volume, alpha| {
                if !is_counted(price, volume) {
                    return;
                }
                change.from_empty = change.from_empty.moved(price, volume, alpha);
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
                let alpha_price = alpha * price_val;
                change.scale *= one_minus;
                change.prices = alpha_price + one_minus * change.prices;
                change.volumes = alpha * volume_val + one_minus * change.volumes;
                if !is_weighted {
                    change.max_scale = change.max_scale.max(change.scale.abs());
                    change.max_prices = change.max_prices.max(change.prices.abs());
                    change.max_alpha_price = change.max_alpha_price.max(alpha_price.abs());
                    change.max_abs_one_minus = change.max_abs_one_minus.max(one_minus.abs());
                    if !change.prices.is_finite() {
                        change.has_reset = true;
                    }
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
            let change = &changes[task - 1];
            self.before[task] = if change.needs_replay(before, is_weighted) {
                self.replay_tail(rows, task - 1, before)
            } else {
                let next = change.apply(before, is_weighted);
                if !is_weighted
                    && before.is_set
                    && before.prices.is_finite()
                    && !next.prices.is_finite()
                {
                    self.replay_tail(rows, task - 1, before)
                } else {
                    next
                }
            };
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
                    match self.alpha {
                        Alpha::Fixed(alpha) => {
                            if out.len() >= 8 {
                                average = dispatch(
                                    self.tier,
                                    EvalFixedMoving {
                                        prices: self.prices,
                                        volumes: self.volumes,
                                        order: rows.order,
                                        positions,
                                        alpha,
                                        average,
                                        out,
                                    },
                                );
                            } else {
                                for (index, position) in positions.enumerate() {
                                    let row = rows.order.row(position);
                                    // SAFETY: `new` asked for readable prices and volumes.
                                    let (price, volume) = unsafe {
                                        (
                                            self.prices.read(row),
                                            self.volumes.map(|volumes| volumes.read(row)),
                                        )
                                    };
                                    if is_counted(price, volume) {
                                        average = average.moved(price, volume, alpha);
                                    }
                                    out[index] = average.result(volume.is_some());
                                }
                            }
                        }
                        Alpha::Decaying(_) => {
                            self.for_each(
                                rows,
                                positions,
                                run.start,
                                |index, price, volume, alpha| {
                                    if is_counted(price, volume) {
                                        average = average.moved(price, volume, alpha);
                                    }
                                    out[index] = average.result(volume.is_some());
                                },
                            );
                        }
                    }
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
    tier: Tier,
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
        Self {
            decay: Decay::new(alpha),
            is_weighted,
            tier: Tier::detect(),
            buffer,
        }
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
        let Self { decay, is_weighted, tier, buffer } = self;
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
                    if decay.tau.is_none() && out.len() >= 8 {
                        if let crate::kernel::window::stream::States::One(address) = batch.states {
                            let kept = &mut *(address as *mut Left);
                            kept.average = dispatch(
                                *tier,
                                EvalFixedMoving {
                                    prices: *prices,
                                    volumes: volumes.copied(),
                                    order: Order::Same(rows),
                                    positions: 0..rows,
                                    alpha: decay.alpha,
                                    average: kept.average,
                                    out,
                                },
                            );
                            return Ok(());
                        }
                    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa;
    use crate::kernel::window::frame::Frames;
    use crate::kernel::window::marks::Marks;
    use crate::kernel::window::{pieces, TASK};

    fn run_moving(func: &mut MovingAverage, rows: &Rows) {
        let tasks = tasks_of(rows.len());
        if func.is_prepared() {
            for t in 0..tasks {
                func.prepare(rows, t).unwrap();
            }
            func.link(rows).unwrap();
        }
        let alloc = func.allocator.clone();
        for t in 0..tasks {
            if let Some(mut pass) = func.evaluate(rows, t).unwrap() {
                let mut frames = Frames::new(rows, Tier::detect(), &alloc);
                for piece in pieces(task_positions(t, rows.len())) {
                    pass(&piece, &mut frames).unwrap();
                }
            }
        }
    }

    fn serial_ema(prices: &[f64], volumes: Option<&[f64]>, alpha: f64) -> Vec<f64> {
        let mut avg = Average::default();
        let is_weighted = volumes.is_some();
        let mut out = Vec::with_capacity(prices.len());
        for (i, &p) in prices.iter().enumerate() {
            let v = volumes.map(|vs| vs[i]);
            if is_counted(p, v) {
                avg = avg.moved(p, v, alpha);
            }
            out.push(avg.result(is_weighted));
        }
        out
    }

    #[test]
    fn parallel_vwema_zero_scale_applies_task_row0_alpha() {
        // When `Change::scale == 0.0` (alpha = 1.0 or deep underflow) and `before.is_set` with
        // finite state, task row 0 must still apply `alpha_0` (returning `self.prices / self.volumes`),
        // rather than `self.from_empty` which skips `alpha_0` on task row 0.
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let n = 3 * TASK + 11;
        let alpha = 0.95_f64;
        // Confirm `(1 - 0.95)^TASK` underflows to exact `0.0` in a single task.
        assert_eq!((1.0 - alpha).powi(TASK as i32), 0.0);
        let prices: Vec<f64> = (0..n).map(|i| 10.0 + ((i * 17) % 31) as f64).collect();
        let volumes: Vec<f64> = (0..n).map(|i| 1.0 + ((i * 7) % 13) as f64).collect();
        let mut out = vec![0.0f64; n];
        let partitions = Marks::of(n, std::iter::once(0), &alloc).unwrap();
        let rows = Rows {
            order: Order::Same(n),
            partitions: &partitions,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let mut ma = unsafe {
            MovingAverage::new(
                Cells::column(prices.as_ptr() as u64, 8),
                Some(Cells::column(volumes.as_ptr() as u64, 8)),
                Alpha::Fixed(alpha),
                Cells::column(out.as_mut_ptr() as u64, 8),
                &rows,
                &alloc,
            )
        }
        .unwrap();
        run_moving(&mut ma, &rows);
        let expected = serial_ema(&prices, Some(&volumes), alpha);
        for i in 0..n {
            let tol = 1e-11 * expected[i].abs().max(1.0);
            assert!(
                (out[i] - expected[i]).abs() <= tol,
                "VWEMA mismatch at row {i}: got={}, expected={}",
                out[i],
                expected[i]
            );
        }
    }

    #[test]
    fn parallel_unweighted_ema_overflow_and_alpha_gt_1_matches_serial_bit_exact() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let n = 3 * TASK + 17;
        // `alpha = 4.0 / 3.0` (from `avg(d, 'period', 0.5)`) AND `alpha = 1.5` with `before.prices`-
        // induced overflow inside Task 1 (NOT overflowing `from_empty` on its own!).
        for &(alpha, p_task0_end, p_task1_row0) in &[
            (4.0 / 3.0, 1e307, -1e308),
            (1.5, f64::MAX * 0.75, -f64::MAX * 0.5),
            (2.0, f64::MAX * 0.6, -f64::MAX * 0.4),
        ] {
            let mut prices = vec![2.0f64; n];
            prices[TASK - 1] = p_task0_end;
            prices[TASK] = p_task1_row0;
            prices[TASK + 1] = 3.5;
            prices[TASK + 2] = 7.25;
            let mut out = vec![0.0f64; n];
            let partitions = Marks::of(n, std::iter::once(0), &alloc).unwrap();
            let rows = Rows {
                order: Order::Same(n),
                partitions: &partitions,
                peers: None,
                times: None,
                is_time_descending: None,
                range: None,
                failed: None,
                is_output_staged: false,
            };
            let mut ma = unsafe {
                MovingAverage::new(
                    Cells::column(prices.as_ptr() as u64, 8),
                    None,
                    Alpha::Fixed(alpha),
                    Cells::column(out.as_mut_ptr() as u64, 8),
                    &rows,
                    &alloc,
                )
            }
            .unwrap();
            run_moving(&mut ma, &rows);
            let expected = serial_ema(&prices, None, alpha);
            for i in 0..n {
                let tol = if (alpha - 1.5).abs() < 1e-12 || (alpha - 2.0).abs() < 1e-12 {
                    0.0
                } else {
                    1e-11 * expected[i].abs().max(1.0)
                };
                if expected[i].is_infinite() {
                    assert_eq!(
                        out[i].to_bits(),
                        expected[i].to_bits(),
                        "alpha={alpha} row={i}"
                    );
                } else if tol == 0.0 {
                    assert_eq!(
                        out[i].to_bits(),
                        expected[i].to_bits(),
                        "alpha={alpha} row={i}: got={} expected={}",
                        out[i],
                        expected[i]
                    );
                } else {
                    assert!(
                        (out[i] - expected[i]).abs() <= tol,
                        "alpha={alpha} row={i}: got={} expected={}",
                        out[i],
                        expected[i]
                    );
                }
            }
        }
    }

    #[test]
    fn fixed_alpha_simd_ema_and_vwema_match_scalar_across_tiers_and_orders() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let alphas = [0.25_f64, 0.5, 1.0, 1.5, 4.0 / 3.0];
        for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 33, 67] {
            let prices: Vec<f64> = (0..len)
                .map(|i| match i % 19 {
                    5 => f64::NAN,
                    11 => f64::INFINITY,
                    17 => f64::NEG_INFINITY,
                    _ => ((i as i64 % 11) - 5) as f64 * 1.25,
                })
                .collect();
            let volumes: Vec<f64> = (0..len)
                .map(|i| match i % 23 {
                    3 => 0.0,
                    9 => -2.0,
                    15 => f64::NAN,
                    _ => 1.0 + (i % 7) as f64 * 0.5,
                })
                .collect();
            let rev_order: Vec<u32> = (0..len as u32).rev().collect();
            let rev_prices: Vec<f64> = rev_order.iter().map(|&idx| prices[idx as usize]).collect();
            let rev_volumes: Vec<f64> =
                rev_order.iter().map(|&idx| volumes[idx as usize]).collect();

            for &alpha in &alphas {
                let exp_ema = serial_ema(&prices, None, alpha);
                let exp_vwema = serial_ema(&prices, Some(&volumes), alpha);
                let exp_rev_ema = serial_ema(&rev_prices, None, alpha);
                let exp_rev_vwema = serial_ema(&rev_prices, Some(&rev_volumes), alpha);

                for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                    let mut got = vec![0.0f64; len];
                    let _ = dispatch(
                        tier,
                        EvalFixedMoving {
                            prices: Cells::column(prices.as_ptr() as u64, 8),
                            volumes: None,
                            order: Order::Same(len),
                            positions: 0..len,
                            alpha,
                            average: Average::default(),
                            out: &mut got,
                        },
                    );
                    for i in 0..len {
                        if exp_ema[i].is_nan() {
                            assert!(got[i].is_nan());
                        } else {
                            let tol = 1e-11 * exp_ema[i].abs().max(1.0);
                            assert!(
                                (got[i] - exp_ema[i]).abs() <= tol,
                                "EMA tier={} alpha={alpha} len={len} i={i}: got={} exp={}",
                                tier.isa().name(),
                                got[i],
                                exp_ema[i]
                            );
                        }
                    }

                    let mut got_w = vec![0.0f64; len];
                    let _ = dispatch(
                        tier,
                        EvalFixedMoving {
                            prices: Cells::column(prices.as_ptr() as u64, 8),
                            volumes: Some(Cells::column(volumes.as_ptr() as u64, 8)),
                            order: Order::Same(len),
                            positions: 0..len,
                            alpha,
                            average: Average::default(),
                            out: &mut got_w,
                        },
                    );
                    for i in 0..len {
                        if exp_vwema[i].is_nan() {
                            assert!(got_w[i].is_nan());
                        } else {
                            let tol = 1e-11 * exp_vwema[i].abs().max(1.0);
                            assert!(
                                (got_w[i] - exp_vwema[i]).abs() <= tol,
                                "VWEMA tier={} alpha={alpha} len={len} i={i}: got={} exp={}",
                                tier.isa().name(),
                                got_w[i],
                                exp_vwema[i]
                            );
                        }
                    }

                    // Non-contiguous `Order::Narrow` gather path.
                    let mut got_n = vec![0.0f64; len];
                    let _ = dispatch(
                        tier,
                        EvalFixedMoving {
                            prices: Cells::column(prices.as_ptr() as u64, 8),
                            volumes: None,
                            order: Order::Narrow(&rev_order),
                            positions: 0..len,
                            alpha,
                            average: Average::default(),
                            out: &mut got_n,
                        },
                    );
                    for i in 0..len {
                        if exp_rev_ema[i].is_nan() {
                            assert!(got_n[i].is_nan());
                        } else {
                            let tol = 1e-11 * exp_rev_ema[i].abs().max(1.0);
                            assert!((got_n[i] - exp_rev_ema[i]).abs() <= tol);
                        }
                    }

                    let mut got_nw = vec![0.0f64; len];
                    let _ = dispatch(
                        tier,
                        EvalFixedMoving {
                            prices: Cells::column(prices.as_ptr() as u64, 8),
                            volumes: Some(Cells::column(volumes.as_ptr() as u64, 8)),
                            order: Order::Narrow(&rev_order),
                            positions: 0..len,
                            alpha,
                            average: Average::default(),
                            out: &mut got_nw,
                        },
                    );
                    for i in 0..len {
                        if exp_rev_vwema[i].is_nan() {
                            assert!(got_nw[i].is_nan());
                        } else {
                            let tol = 1e-11 * exp_rev_vwema[i].abs().max(1.0);
                            assert!((got_nw[i] - exp_rev_vwema[i]).abs() <= tol);
                        }
                    }
                }
            }
        }

        // Single-partition `MovingStep` streaming SIMD path.
        let prices: Vec<f64> = (0..45).map(|i| (i as f64) * 0.5 + 1.0).collect();
        let volumes: Vec<f64> = (0..45).map(|i| 1.0 + (i % 5) as f64).collect();
        let mut step = MovingStep::new(Alpha::Fixed(0.25), true, Buffer::new(alloc));
        let mut state = [0u64; 8];
        let mut out = vec![0.0f64; prices.len()];
        let batch = Batch {
            rows: prices.len(),
            states: crate::kernel::window::stream::States::One(state.as_mut_ptr() as usize),
            is_first_peer: &[],
            times: None,
            arguments: &[
                Cells::column(prices.as_ptr() as u64, 8),
                Cells::column(volumes.as_ptr() as u64, 8),
            ],
            results: Cells::column(out.as_mut_ptr() as u64, 8),
            failed: None,
        };
        unsafe {
            step.begin(state.as_mut_ptr().cast());
            step.run(&batch).unwrap();
        }
        let expected = serial_ema(&prices, Some(&volumes), 0.25);
        for (&got, &exp) in out.iter().zip(&expected) {
            assert!((got - exp).abs() <= 1e-11 * exp.abs().max(1.0));
        }
    }
}
