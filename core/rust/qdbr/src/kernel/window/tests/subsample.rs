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

//! The functions of SUBSAMPLE against their definitions, over partitions that lie in one
//! task and in many.

use super::*;
use crate::kernel::expr::types::SqlType;
use crate::kernel::simd::Tier;
use crate::kernel::window::create::{create, Call, Family};
use std::collections::BTreeSet;

pub const NO_LIMIT: i64 = i64::MAX;

pub type Point = (i64, f64);

/// The rows of a test: a timestamp and a value each, which may be NULL.
struct Input {
    layout: Layout,
    times: Vec<i64>,
    values: Vec<f64>,
    is_integral: bool,
}

impl Input {
    /// Ascending timestamps and small values, of which `nulls` are NULL.
    fn new(rng: &mut StdRng, kind: Kind, lengths: &[usize], nulls: f64) -> Self {
        let layout = Layout::new(kind, lengths, rng, TestAllocatorState::new().allocator());
        let mut times = vec![0; layout.len];
        let gap = [1, 7, 1000, i64::MAX / 200][rng.random_range(0..4)];
        for &start in &layout.starts {
            let mut now = [0, i64::MIN + 1][rng.random_range(0..2)];
            // some have nearly all rows close together, far from the first ones
            let has_jumps = rng.random_bool(0.3);
            for time in &mut times[start..layout.partition(start).1] {
                if has_jumps && rng.random_bool(0.01) {
                    now = now.saturating_add(gap.saturating_mul(100_000));
                }
                if rng.random_bool(0.7) {
                    now = i64::saturating_add(now, rng.random_range(0..=gap));
                }
                *time = now;
            }
        }
        let most = [2, 1000][rng.random_range(0..2)];
        let mut value = |_| rng.random_range(-most..=most) as f64;
        let mut values: Vec<f64> = (0..layout.len).map(&mut value).collect();
        for row in 0..layout.len {
            if rng.random_bool(nulls) {
                match rng.random_range(0..3) {
                    0 => times[row] = i64::MIN,
                    1 => values[row] = f64::NAN,
                    _ => values[row] = f64::NEG_INFINITY,
                }
            }
        }
        Self { layout, times, values, is_integral: rng.random() }
    }

    /// The flags that a function writes, or its error with where it points at.
    fn flags(
        &mut self,
        rng: &mut StdRng,
        family: Family,
        params: &[i64],
        is_ignoring_nulls: bool,
    ) -> Result<Vec<bool>, (String, i32)> {
        let is_integral = self.is_integral && family != Family::Sdt;
        let times = self.layout.store(0, &self.times);
        let values = if is_integral {
            let bits = self.values.iter().map(|value| match value.is_finite() {
                true => *value as i64,
                false => i64::MIN,
            });
            self.layout.store(1, &bits.collect::<Vec<i64>>())
        } else {
            self.layout.store(1, &self.values)
        };
        let results = self.layout.store(2, &vec![0xA5u8; self.layout.len]);
        let value = if is_integral {
            SqlType::LONG
        } else {
            SqlType::DOUBLE
        };
        let args = [SqlType::TIMESTAMP_NANO, value];
        let has_series = !matches!(family, Family::Cadence | Family::Uniform);
        let call = Call {
            family,
            args: if has_series { &args } else { &[] },
            result: SqlType::BOOLEAN,
            frame: Frame::WHOLE,
            is_partitioned: true,
            is_ignoring_nulls,
            params,
            position: 42,
        };
        assert!(!call.is_stream(true));
        let partitions = self.layout.marks(&self.layout.starts);
        let rows = Rows {
            order: self.layout.order(),
            partitions: &partitions,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        // SAFETY: the layout has a value of each type for each row.
        let function = unsafe {
            create(
                call,
                &[times, values],
                results,
                &rows,
                Tier::detect(),
                &self.layout.allocator,
            )
        };
        let mut function = function.unwrap();
        let error = |error: crate::kernel::error::KernelError| {
            assert!(error.is_query());
            (error.message().to_string(), error.position())
        };
        if function.is_prepared() {
            (0..tasks_of(rows.len()))
                .try_for_each(|task| function.prepare(&rows, task))
                .map_err(error)?;
            function.link(&rows).map_err(error)?;
            (0..tasks_of(rows.len()))
                .try_for_each(|task| evaluate_task(function.as_ref(), &rows, task))
                .map_err(error)?;
            // a fresh one with its tasks in any order
            // SAFETY: as above.
            function = unsafe {
                create(
                    call,
                    &[times, values],
                    results,
                    &rows,
                    Tier::detect(),
                    &self.layout.allocator,
                )
            }
            .unwrap();
        } else {
            (0..tasks_of(rows.len()))
                .try_for_each(|task| evaluate_task(function.as_ref(), &rows, task))
                .map_err(error)?;
        }
        run(function.as_mut(), &rows, rng);
        let flags = self.layout.load::<u8>(2);
        assert!(
            flags.iter().all(|&flag| flag <= 1),
            "a flag without a value"
        );
        Ok(flags.iter().map(|&flag| flag != 0).collect())
    }

    /// Whether the row at `position` has a point.
    fn is_point(&self, position: usize) -> bool {
        self.times[position] != i64::MIN && self.values[position].is_finite()
    }

    /// The flags when `keep` returns the points that stay of a partition with these points,
    /// by their number.
    fn kept(&self, mut keep: impl FnMut(&[Point]) -> BTreeSet<usize>) -> Vec<bool> {
        let mut flags = vec![false; self.layout.len];
        for &start in &self.layout.starts {
            let rows = (start..self.layout.partition(start).1).filter(|&row| self.is_point(row));
            let rows: Vec<usize> = rows.collect();
            let points: Vec<Point> = rows
                .iter()
                .map(|&row| (self.times[row], self.values[row]))
                .collect();
            keep(&points)
                .iter()
                .for_each(|&point| flags[rows[point]] = true);
        }
        flags
    }
}

/// Inputs of every kind: with partitions of many and of few rows, and with many NULLs and
/// none.
fn inputs(mut test: impl FnMut(&mut StdRng, &mut Input)) {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for round in 0..240 {
        let len = [0, 1, 5, 200, 700, 1500][round % 6];
        let lengths = lengths(&mut rng, len);
        let nulls = [0.0, 0.05, 0.9][rng.random_range(0..3)];
        let mut input = Input::new(&mut rng, KINDS[round / 6 % 3], &lengths, nulls);
        test(&mut rng, &mut input);
    }
}

fn assert_flags(actual: Vec<bool>, expected: Vec<bool>, what: impl std::fmt::Debug) {
    let first = actual
        .iter()
        .zip(&expected)
        .position(|(actual, expected)| actual != expected);
    assert_eq!(first, None, "the flag of this row, {what:?}");
    assert_eq!(actual.len(), expected.len());
}

/// Between two points and more than any partition has.
fn target(rng: &mut StdRng) -> usize {
    let most = [4, 40, 2000][rng.random_range(0..3)];
    rng.random_range(2..=most)
}

#[test]
fn cadence_keeps_every_nth_row() {
    inputs(|rng, input| {
        let most = [3, 70, 3000][rng.random_range(0..3)];
        let stride = rng.random_range(1..=most);
        let offset = if rng.random() {
            0
        } else {
            rng.random_range(0..stride)
        };
        let params = [stride as i64, NO_LIMIT, offset as i64];
        let actual = input.flags(rng, Family::Cadence, &params, false).unwrap();
        let expected = (0..input.layout.len).map(|position| {
            let (start, end) = input.layout.partition(position);
            let (row, rows) = (position - start, end - start);
            let is_step = row >= stride + offset && (row - offset) % stride == 0;
            stride == 1 || row == 0 || stride <= rows && (is_step || row == rows - 1)
        });
        assert_flags(actual, expected.collect(), (stride, offset));
    });
}

#[test]
fn uniform_keeps_rows_evenly() {
    inputs(|rng, input| {
        let target = target(rng);
        let params = [target as i64, NO_LIMIT];
        let actual = input.flags(rng, Family::Uniform, &params, false).unwrap();
        let mut expected = vec![false; input.layout.len];
        for &start in &input.layout.starts {
            let rows = input.layout.partition(start).1 - start;
            for step in 0..target.min(rows) {
                // the nearest row to an equal part of the way, the later one of two
                let steps = (target.min(rows) - 1).max(1);
                expected[start + (2 * step * (rows - 1) + steps) / (2 * steps)] = true;
            }
        }
        assert_flags(actual, expected, target);
    });
}

/// The points that `m4` or `minmax` keep.
fn extremes_of(points: &[Point], target: usize, is_m4: bool) -> BTreeSet<usize> {
    if points.len() <= target {
        return (0..points.len()).collect();
    }
    let first = points[0].0 as i128;
    let span = points[points.len() - 1].0 as i128 - first;
    let buckets = if span == 0 {
        1
    } else {
        (target / if is_m4 { 4 } else { 2 }).max(1)
    } as i128;
    let bucket_of = |point: &Point| {
        let starts = |bucket: &i128| first + span * bucket / buckets <= point.0 as i128;
        (0..buckets).rev().find(starts).unwrap()
    };
    let mut kept = BTreeSet::new();
    let mut start = 0;
    while start < points.len() {
        let bucket = bucket_of(&points[start]);
        let end = (start..points.len()).find(|&at| bucket_of(&points[at]) != bucket);
        let end = end.unwrap_or(points.len());
        let least = (start..end).reduce(|a, b| if points[b].1 < points[a].1 { b } else { a });
        let most = (start..end).reduce(|a, b| if points[b].1 > points[a].1 { b } else { a });
        kept.extend([least.unwrap(), most.unwrap()]);
        if is_m4 {
            kept.extend([start, end - 1]);
        }
        start = end;
    }
    kept.into_iter().take(target).collect()
}

#[test]
fn m4_and_minmax_keep_the_extremes_of_buckets() {
    inputs(|rng, input| {
        for (family, is_m4) in [(Family::M4, true), (Family::MinMax, false)] {
            let target = target(rng);
            let actual = input
                .flags(rng, family, &[target as i64, NO_LIMIT], false)
                .unwrap();
            let expected = input.kept(|points| extremes_of(points, target, is_m4));
            assert_flags(actual, expected, (family, target));
        }
    });
}

/// The points that `lttb` keeps of a segment.
pub fn triangles_of(points: &[Point], target: usize) -> BTreeSet<usize> {
    let len = points.len();
    if len <= target {
        return (0..len).collect();
    }
    if target == 2 {
        return [0, len - 1].into();
    }
    let mut seen: Vec<usize> = (0..len).collect();
    if len - 2 > 8 * (target - 2) {
        let bins = 2 * (target - 2);
        let mut binned = BTreeSet::from([0, len - 1]);
        for bin in 0..bins {
            let bin = 1 + bin * (len - 2) / bins..1 + (bin + 1) * (len - 2) / bins;
            let least = bin
                .clone()
                .reduce(|a, b| if points[b].1 < points[a].1 { b } else { a });
            let most = bin.reduce(|a, b| if points[b].1 > points[a].1 { b } else { a });
            binned.extend([least.unwrap(), most.unwrap()]);
        }
        seen = binned.into_iter().collect();
    }
    let size = (seen.len() - 2) as f64 / (target - 2) as f64;
    // the buckets between the ends, each with its points
    let bound = |bucket: usize| (1 + (bucket as f64 * size) as usize).min(seen.len() - 1);
    let buckets: Vec<&[usize]> = (0..target - 2)
        .map(|bucket| &seen[bound(bucket)..bound(bucket + 1)])
        .collect();
    let mut kept = BTreeSet::from([0, len - 1]);
    let mut from = 0;
    for bucket in 0..target - 2 {
        let next = buckets
            .get(bucket + 1)
            .copied()
            .unwrap_or(&seen[bound(target - 2)..]);
        let time = |point: usize| (points[point].0 as i128 - points[from].0 as i128) as f64;
        let mean = |of: &dyn Fn(usize) -> f64| {
            next.iter()
                .map(|&point| of(point))
                .fold(0.0, |sum, value| sum + value)
                / next.len() as f64
        };
        let (mean_time, mean_value) = (mean(&time), mean(&|point| points[point].1));
        let area = |point: usize| {
            let rise = points[point].1 - points[from].1;
            (time(point) * (mean_value - points[from].1) - mean_time * rise).abs()
        };
        let own = buckets[bucket].iter().copied();
        from = own
            .reduce(|a, b| if area(b) > area(a) { b } else { a })
            .unwrap();
        kept.insert(from);
    }
    kept
}

#[test]
fn lttb_keeps_the_largest_triangles() {
    inputs(|rng, input| {
        let target = target(rng);
        let actual = input
            .flags(rng, Family::Lttb, &[target as i64, NO_LIMIT, 0], false)
            .unwrap();
        let expected = input.kept(|points| triangles_of(points, target));
        assert_flags(actual, expected, target);
        // values so large that areas and sums overflow, and exactly as many times larger
        if !input.is_integral {
            let scale = 2f64.powi(1013);
            input.values.iter_mut().for_each(|value| *value *= scale);
            let actual = input.flags(rng, Family::Lttb, &[target as i64, NO_LIMIT, 0], false);
            input.values.iter_mut().for_each(|value| *value /= scale);
            let expected = input.kept(|points| triangles_of(points, target));
            assert_flags(actual.unwrap(), expected, ("large values", target));
        }
    });
}

#[test]
fn lttb_keeps_the_ends_of_gaps() {
    inputs(|rng, input| {
        let target = target(rng);
        let gap = [1u64, 5, 900, u64::MAX][rng.random_range(0..4)];
        let params = [target as i64, NO_LIMIT, gap as i64];
        let actual = input.flags(rng, Family::Lttb, &params, false).unwrap();
        let expected = input.kept(|points| {
            let mut starts = vec![0];
            starts.extend((1..points.len()).filter(|&point| {
                points[point].0 as i128 - points[point - 1].0 as i128 > gap as i128
            }));
            let ends = starts.iter().skip(1).copied().chain([points.len()]);
            let segments: Vec<_> = starts.iter().copied().zip(ends).collect();
            let all_ends = segments
                .iter()
                .map(|(start, end)| (end - start).min(2))
                .sum::<usize>();
            let mut kept = BTreeSet::new();
            for (start, end) in segments {
                let len = end - start;
                let shared = target.saturating_sub(all_ends);
                let own = len.min(2)
                    + if len == 0 {
                        0
                    } else {
                        len * shared / points.len()
                    };
                kept.extend(
                    triangles_of(&points[start..end], own)
                        .iter()
                        .map(|point| start + point),
                );
            }
            if points.len() <= target {
                (0..points.len()).collect()
            } else {
                kept
            }
        });
        assert_flags(actual, expected, (target, gap));
    });
}

/// Compares `a / b` with `c / d`, whose divisors are positive.
fn compare(a: (i128, i128), c: (i128, i128)) -> std::cmp::Ordering {
    (a.0 * c.1).cmp(&(c.0 * a.1))
}

/// Whether `sdt` keeps each row of a partition, of which those without a point are `None`. The
/// timestamps and values are small integers, for which the model is exact.
pub fn corridor_of(rows: &[Option<Point>], deviation: i128, is_ignoring_nulls: bool) -> Vec<bool> {
    let mut kept = vec![false; rows.len()];
    // the last point that stays for good, and the points after it
    let mut open: Vec<(usize, Point)> = vec![];
    for (row, point) in rows.iter().enumerate() {
        let Some(point) = *point else {
            kept[row] = !is_ignoring_nulls;
            if !is_ignoring_nulls {
                open.clear();
            }
            continue;
        };
        kept[row] = true;
        if open.last().is_some_and(|(_, last)| point.0 <= last.0) {
            open.clear();
        }
        open.push((row, point));
        let slope = |to: &(usize, Point), by: i128| {
            let ((time, value), (to_time, to_value)) = (open[0].1, to.1);
            (
                to_value as i128 - value as i128 + by,
                to_time as i128 - time as i128,
            )
        };
        let after = open[1..].iter();
        let lo = after.clone().map(|to| slope(to, -deviation));
        let hi = after.map(|to| slope(to, deviation));
        let lo = lo.max_by(|a, b| compare(*a, *b));
        let hi = hi.min_by(|a, b| compare(*a, *b));
        // slopes that only just pass do so for points in line alone
        let passes = lo.zip(hi).is_none_or(|(lo, hi)| match deviation {
            0 => compare(lo, hi).is_eq(),
            _ => compare(lo, hi).is_lt(),
        });
        if passes {
            let inner = open.len().saturating_sub(2);
            if inner > 0 {
                kept[open[inner].0] = false;
            }
        } else {
            open.drain(..open.len() - 2);
        }
    }
    kept
}

#[test]
fn sdt_keeps_the_corridor() {
    inputs(|rng, input| {
        // so that the model is exact
        let times = input.times.iter_mut().filter(|time| **time != i64::MIN);
        times.for_each(|time| *time %= 1 << 30);
        let deviation = [0, 1, 3, 700][rng.random_range(0..4)];
        let is_ignoring_nulls: bool = rng.random();
        let params = [(deviation as f64).to_bits() as i64];
        let actual = input
            .flags(rng, Family::Sdt, &params, is_ignoring_nulls)
            .unwrap();
        let mut expected = vec![];
        for &start in &input.layout.starts {
            let rows = start..input.layout.partition(start).1;
            let point = |row| {
                input
                    .is_point(row)
                    .then(|| (input.times[row], input.values[row]))
            };
            let points: Vec<_> = rows.map(point).collect();
            expected.extend(corridor_of(&points, deviation, is_ignoring_nulls));
        }
        assert_flags(actual, expected, (deviation, is_ignoring_nulls));
    });
}

#[test]
fn slopes_that_no_double_holds_start_a_series() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let huge = f64::MAX;
    for (values, expected) in [
        // the difference of the values overflows, so each point stays
        ([-huge, huge, -huge, huge], [true; 4]),
        // unsigned 64-bit time span (>292 years) keeps collinear corridor without overflow reset
        ([0.0, 0.0, 0.0, 0.0], [true, false, false, true]),
    ] {
        for deviation in [0.0f64, 1.0] {
            let mut input = Input::new(&mut rng, Kind::Same, &[4], 0.0);
            input.times = vec![i64::MIN + 1, -5, 0, 5];
            input.values = values.to_vec();
            let params = [deviation.to_bits() as i64];
            let flags = input.flags(&mut rng, Family::Sdt, &params, false).unwrap();
            assert_eq!(flags, expected, "{values:?} {deviation}");
        }
    }
}

#[test]
fn rows_past_the_limit_fail() {
    let message =
        "SUBSAMPLE input exceeds maximum of 600 rows (raise cairo.sql.subsample.max.rows)";
    let mut rng = StdRng::seed_from_u64(test_seed());
    for family in [
        Family::Cadence,
        Family::Uniform,
        Family::M4,
        Family::MinMax,
        Family::Lttb,
    ] {
        for (len, is_ok) in [(600, true), (601, false)] {
            let mut input = Input::new(&mut rng, Kind::Wide, &[10, len, 3], 0.1);
            let result = input
                .flags(&mut rng, family, &[5, 600, 0], false)
                .map(|_| ());
            let expected = if is_ok {
                Ok(())
            } else {
                Err((message.to_string(), 42))
            };
            assert_eq!(result, expected, "{family:?} of {len}");
        }
    }
}

#[test]
fn timestamps_that_fall_fail() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let series = [
        (Family::M4, "m4"),
        (Family::MinMax, "minmax"),
        (Family::Lttb, "lttb"),
    ];
    for (family, name) in series {
        // within a task, at the start of one, and across rows without a point
        for (fall, nulls) in [(5, 0), (255, 0), (256, 0), (257, 0), (700, 300)] {
            let mut input = Input::new(&mut rng, Kind::Narrow, &[900, 40], 0.0);
            input.times = (0..940).collect();
            input.times[fall] = fall as i64 - nulls as i64 - 2;
            input.values[fall - nulls..fall].fill(f64::NAN);
            let result = input.flags(&mut rng, family, &[4, NO_LIMIT, 0], false);
            let message =
                format!("{name}() requires the timestamp argument in ascending ORDER BY order");
            assert_eq!(result, Err((message, 42)), "{fall}");
        }
        // a partition may start before the one ahead of it ends
        let mut input = Input::new(&mut rng, Kind::Narrow, &[300, 300], 0.0);
        input.times = (0..300).chain(0..300).collect();
        assert!(input
            .flags(&mut rng, family, &[4, NO_LIMIT, 0], false)
            .is_ok());
    }
}
