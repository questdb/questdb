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

//! `sdt`, *swinging door trending*: keeps the points without which the line through those
//! that stay would leave a corridor around the points.
//!
//! From the last point that stays, the *anchor*, each later point allows the slopes that
//! pass it within the deviation. As long as a slope passes all of them, only the last
//! point stays so far. The point before the one that no slope passes any more is the next
//! anchor. The slopes round towards each other, so what the intersection allows holds
//! for the exact numbers.
//!
//! A timestamp that does not ascend starts another series, as does a NULL unless the
//! function ignores it.
//!
//! One thread goes through a partition, as each point moves the doors, in calls that end after
//! some rows.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::window::memory::{with_rows, Cells};
use crate::kernel::window::subsample::{Measure, Series};
use crate::kernel::window::{task_positions, Function, Pass, Rows, MOST_FOLLOWED};
use alloc_checked::claim::Claim;
use std::simd::Simd;
use std::sync::{Mutex, PoisonError};

pub struct Sdt {
    series: Series,
    /// Not negative.
    deviation: f64,
    is_ignoring_nulls: bool,
    flags: Cells,
    /// The partitions that the calls of the round go on with, and those that they left.
    open: AcVec<Open>,
    left: Mutex<AcVec<Open>>,
}

impl Sdt {
    /// # Safety
    /// The function runs over rows that have a readable timestamp and DOUBLE in the cells
    /// of `series`, and room for a byte in `flags`.
    pub unsafe fn new(
        series: Series,
        deviation: f64,
        is_ignoring_nulls: bool,
        flags: Cells,
        allocator: &QdbAllocator,
    ) -> Self {
        Self {
            series,
            deviation,
            is_ignoring_nulls,
            flags,
            open: AcVec::new_in(allocator.clone()),
            left: Mutex::new(AcVec::new_in(allocator.clone())),
        }
    }
}

impl Sdt {
    /// Takes the rows of `open` up to its end, but no more than [`MOST_FOLLOWED`].
    fn go_on_with(&self, rows: &Rows, open: Open) -> Open {
        let Open { next, end, mut door } = open;
        let stop = end.min(next + MOST_FOLLOWED);
        let deviation = self.deviation;
        let is_ignoring_nulls = self.is_ignoring_nulls;
        let (times, values, flags) = (self.series.times, self.series.values, self.flags);
        let out_order = rows.output_order();
        with_rows!(rows.order, next..stop, all => {
            for (pos, row) in (next..stop).zip(all) {
                let out_row = out_order.row(pos);
                // SAFETY: `new` asked for the values and the room, here and below.
                let (time, value) = unsafe {
                    (times.read::<i64>(row), values.read::<f64>(row))
                };
                if time.is_null() | value.is_null() {
                    unsafe { flags.write(out_row, (!is_ignoring_nulls) as u8) };
                    if !is_ignoring_nulls {
                        door = None;
                    }
                    continue;
                }
                unsafe { flags.write(out_row, 1u8) };
                let point = Point { row: out_row, time, value };
                if let Some(ref mut current) = door {
                    if let Some(inner) = current.accept(point, deviation) {
                        unsafe { flags.write(inner, 0u8) };
                    }
                } else {
                    door = Some(Door::new(point));
                }
            }
        });
        Open { next: stop, end, door }
    }

    /// Keeps `open` for the next round, unless all of its rows are done.
    fn put_back(&self, open: Open) -> KernelResult<()> {
        if open.next < open.end {
            let mut left = self.left.lock().unwrap_or_else(PoisonError::into_inner);
            left.push(open)?;
        }
        Ok(())
    }
}

impl Function for Sdt {
    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        let positions = task_positions(task, rows.len());
        let mut start = rows.partitions.next(positions.start);
        // the task begins the partitions that start in it
        while start < positions.end {
            let end = rows.partitions.next(start + 1).min(rows.len());
            self.put_back(self.go_on_with(rows, Open { next: start, end, door: None }))?;
            start = end;
        }
        Ok(None)
    }

    fn rest(&mut self) -> KernelResult<usize> {
        let left = self.left.get_mut().unwrap_or_else(PoisonError::into_inner);
        self.open.clear();
        std::mem::swap(&mut self.open, left);
        Ok(self.open.len())
    }

    fn go_on(&self, rows: &Rows, call: usize) -> KernelResult<()> {
        self.put_back(self.go_on_with(rows, self.open[call]))
    }
}

/// A partition with rows that no call took yet, those from the position `next` to `end`.
#[derive(Copy, Clone)]
struct Open {
    next: usize,
    end: usize,
    door: Option<Door>,
}

impl Claim for Open {}

#[derive(Copy, Clone)]
struct Point {
    row: usize,
    time: i64,
    value: f64,
}

#[derive(Copy, Clone)]
struct Door {
    /// The last point that stays for good, and the last one of all.
    anchor: Point,
    last: Point,
    /// The slopes from the anchor that pass all points after it.
    lo: f64,
    hi: f64,
}

impl Door {
    fn new(anchor: Point) -> Self {
        Self {
            anchor,
            last: anchor,
            lo: f64::NEG_INFINITY,
            hi: f64::INFINITY,
        }
    }

    /// Takes the next point, and returns the row of the one before it if that does not
    /// stay.
    #[inline(always)]
    fn accept(&mut self, point: Point, deviation: f64) -> Option<usize> {
        // Compare signed timestamps directly so spans exceeding i64::MAX (>292 years) stay forward.
        let is_forward = point.time > self.last.time && point.time > self.anchor.time;
        let passing = if is_forward {
            slopes(self.anchor, point, deviation)
        } else {
            None
        };
        let Some((lo, hi)) = passing else {
            *self = Self::new(point);
            return None;
        };
        let (lo, hi) = (lo.max(self.lo), hi.min(self.hi));
        if lo <= hi {
            let inner = if self.last.row != self.anchor.row {
                Some(self.last.row)
            } else {
                None
            };
            self.last = point;
            self.lo = lo;
            self.hi = hi;
            return inner;
        }
        let anchor = self.last;
        *self = match slopes(anchor, point, deviation) {
            Some((lo, hi)) => Self { anchor, last: point, lo, hi },
            None => Self::new(point),
        };
        None
    }
}

/// The slopes of the lines from `anchor` that pass the later `point` within `deviation`, if
/// there is one for sure.
///
/// Computes both the lower and upper corridor slopes with a single 2-lane SIMD floating-point
/// division (`fdiv.2d` on NEON, `divpd` on SSE2/AVX) while preserving exact IEEE-754 inward
/// rounding via `next_down()` / `next_up()`.
#[inline(always)]
fn slopes(anchor: Point, point: Point, deviation: f64) -> Option<(f64, f64)> {
    if point.time <= anchor.time {
        return None;
    }
    let time = point.time.abs_diff(anchor.time);
    let rise = point.value - anchor.value;
    let (lo, hi) = if deviation == 0.0 {
        // points are in line when their slopes are the same double
        let slope = rise / time as f64;
        (slope, slope)
    } else {
        if !rise.is_finite() {
            return None;
        }
        let raw_top =
            Simd::from_array([(-rise).next_down(), rise.next_down()]) + Simd::splat(deviation);
        let (t0, t1) = (raw_top[0], raw_top[1]);
        if !t0.is_finite() || !t1.is_finite() {
            return None;
        }
        let top = Simd::from_array([t0.next_down(), t1.next_down()]);
        let w = time as f64;
        let width = if time > (1u64 << 53) {
            let up = w.next_up();
            let down = w.next_down();
            Simd::from_array([
                if top[0] >= 0.0 { up } else { down },
                if top[1] >= 0.0 { up } else { down },
            ])
        } else {
            Simd::splat(w)
        };
        let q = top / width;
        (-q[0].next_down(), q[1].next_down())
    };
    if lo.is_finite() && hi.is_finite() && lo <= hi {
        Some((lo, hi))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn highest_scalar(rise: f64, time: u64, deviation: f64) -> f64 {
        let top = rise.next_down() + deviation;
        if !rise.is_finite() || !top.is_finite() {
            return f64::NAN;
        }
        let top = top.next_down();
        let mut width = time as f64;
        if time > (1u64 << 53) {
            width = if top >= 0.0 {
                width.next_up()
            } else {
                width.next_down()
            };
        }
        (top / width).next_down()
    }

    fn slopes_scalar(anchor: Point, point: Point, deviation: f64) -> Option<(f64, f64)> {
        if point.time <= anchor.time {
            return None;
        }
        let time = point.time.abs_diff(anchor.time);
        let rise = point.value - anchor.value;
        let (lo, hi) = if deviation == 0.0 {
            let slope = rise / time as f64;
            (slope, slope)
        } else {
            (
                -highest_scalar(-rise, time, deviation),
                highest_scalar(rise, time, deviation),
            )
        };
        (lo.is_finite() && hi.is_finite() && lo <= hi).then_some((lo, hi))
    }

    #[test]
    fn sdt_simd_slopes_matches_scalar_reference() {
        let values = [
            0.0f64,
            -0.0,
            f64::MIN_POSITIVE,
            -f64::MIN_POSITIVE,
            f64::from_bits(1),
            -f64::from_bits(1),
            1.0,
            -1.0,
            1e100,
            -1e100,
            f64::MAX,
            f64::MIN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
        ];
        let deviations = [
            0.0f64,
            -0.0,
            f64::from_bits(1),
            1e-12,
            0.5,
            1e10,
            f64::MAX,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
        ];
        let time_pairs: &[(i64, i64)] = &[
            (0, 1),
            (0, 1000),
            (0, 1 << 53),
            (0, (1 << 53) + 1),
            (0, (1 << 53) + 7),
            (0, i64::MAX / 2),
            (0, i64::MAX),
            (i64::MIN + 1, i64::MIN + 2),
            (i64::MIN + 1, 0),
            (i64::MIN + 1, i64::MAX),
            (i64::MIN / 2, i64::MAX / 2),
            (-1_000_000, i64::MAX - 1_000_000),
            (10, 10),
            (10, 5),
        ];
        for &(a_time, p_time) in time_pairs {
            for &a_val in &values {
                for &p_val in &values {
                    let a = Point { row: 0, time: a_time, value: a_val };
                    let p = Point { row: 1, time: p_time, value: p_val };
                    for &dev in &deviations {
                        let actual = slopes(a, p, dev);
                        let expected = slopes_scalar(a, p, dev);
                        match (actual, expected) {
                            (None, None) => {}
                            (Some((al, ah)), Some((el, eh))) => {
                                assert_eq!(al.to_bits(), el.to_bits(), "lo mismatch t=({a_time},{p_time}) a={a_val} p={p_val} dev={dev}");
                                assert_eq!(ah.to_bits(), eh.to_bits(), "hi mismatch t=({a_time},{p_time}) a={a_val} p={p_val} dev={dev}");
                            }
                            _ => panic!("Some/None mismatch: actual={actual:?} expected={expected:?} t=({a_time},{p_time}) a={a_val} p={p_val} dev={dev}"),
                        }
                    }
                }
            }
        }
        // Verify full SDT corridor evaluation with extreme timestamps and non-finite deviations.
        for &dev in &[0.0, -0.0, 0.5, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            let mut door = Door::new(Point { row: 0, time: i64::MIN + 1, value: 0.0 });
            let r1 = door.accept(Point { row: 1, time: 0, value: 1.0 }, dev);
            assert_eq!(
                r1, None,
                "first point after anchor never drops an inner point (dev={dev})"
            );
            if dev.is_finite() {
                assert_eq!(
                    door.anchor.row, 0,
                    "finite dev={dev} keeps anchor 0 across i64::MAX span"
                );
            } else {
                assert_eq!(
                    door.anchor.row, 1,
                    "non-finite dev={dev} resets anchor to 1"
                );
            }
            // Unsigned `abs_diff` handles spans exceeding i64::MAX (>292 years):
            // `(i64::MIN+1, 0.0)`, `(0, 1.0)`, `(i64::MAX, 2.0)` are collinear so finite dev
            // drops inner row 1 and keeps anchor 0; non-finite dev resets anchor to row 2.
            let r2 = door.accept(Point { row: 2, time: i64::MAX, value: 2.0 }, dev);
            if dev.is_finite() {
                assert_eq!(
                    r2,
                    Some(1),
                    "unsigned >292y collinear span must drop inner row 1 (dev={dev})"
                );
                assert_eq!(
                    door.anchor.row, 0,
                    "anchor must stay at row 0 across >292y span (dev={dev})"
                );
            } else {
                assert_eq!(r2, None, "non-finite dev must return None (dev={dev})");
                assert_eq!(
                    door.anchor.row, 2,
                    "anchor must advance to row 2 on non-finite dev (dev={dev})"
                );
            }

            // 3-point collinear series: finite deviations drop inner row 1; non-finite deviations keep it.
            let mut col_door = Door::new(Point { row: 0, time: 0, value: 0.0 });
            assert_eq!(
                col_door.accept(Point { row: 1, time: 10, value: 10.0 }, dev),
                None
            );
            let c2 = col_door.accept(Point { row: 2, time: 20, value: 20.0 }, dev);
            if dev.is_finite() {
                assert_eq!(
                    c2,
                    Some(1),
                    "finite dev={dev} must drop collinear middle row 1"
                );
                assert_eq!(col_door.anchor.row, 0);
            } else {
                assert_eq!(c2, None, "non-finite dev={dev} must not drop middle row 1");
                assert_eq!(col_door.anchor.row, 2);
            }
        }
    }
}
