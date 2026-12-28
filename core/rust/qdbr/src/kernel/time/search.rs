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

//! The search for the rows up to a time, among rows in time order: the step that every
//! join by time is made of.
//!
//! There is one question, [`count_through`]: how many of the ascending `times` are at
//! most a target. [`Clocks`](crate::kernel::time::clocks::Clocks) turns every bound of a
//! join into such a target: a time that is excluded into the one before it, and a time of
//! the other precision into the last one of this precision that is not after it.
//!
//! - The latest row at or before a time is the one before the count.
//! - A window from `a` to `b` is what lies between the count of the times before `a` and
//!   that of the times through `b`.
//! - Among rows of one time the last one is found, which is the last one read.
//!
//! # How it searches
//!
//! A search starts at the place that a nearby target led to. It compares a block of
//! [`LANES`] times at once, looks at the last time of each of the next [`STRIDES`] blocks,
//! and then gallops on and halves the range it knows down to a block. So a step of any
//! length costs the logarithm of its length, and a short one costs one vector comparison.
//!
//! The strides are there because their addresses do not depend on what they read: the core
//! and its prefetcher run ahead. Per target, among 20 million times of which every `step`-th
//! one or so is the next target, on an M4 Pro at a load of 20:
//!
//! | step | gallop only | 16 strides | 32 strides | 16 whole blocks |
//! |-----:|------------:|-----------:|-----------:|----------------:|
//! |    3 |       11 ns |      11 ns |      11 ns |           12 ns |
//! |   30 |       19 ns |      16 ns |      16 ns |           46 ns |
//! |  100 |       27 ns |      21 ns |      19 ns |          104 ns |
//! |  300 |       65 ns |      48 ns |      41 ns |          178 ns |
//! | 1000 |      413 ns |     355 ns |     272 ns |          469 ns |
//! | 10^4 |      114 ns |     140 ns |     219 ns |          342 ns |
//!
//! To start as far ahead as the last step went is six times faster when all steps are the
//! same, and slower when they are not.
//!
//! [`count_all`] answers for ascending targets. [`LANES`] of them that lie among the next
//! [`CLOSE`] times compare with one time after the other, all at once. No branch depends on
//! where a time falls between two targets, which nobody can predict. Otherwise it gallops
//! through both lists in turn: through the times up to a target, and through the targets
//! that lie before the next time. Whichever list is the denser one, long stretches of it
//! cost a few comparisons, and a batch that lies between two times, or before or after all
//! of them, costs one. Nanoseconds per target, for even and for random steps, on an M4 Pro
//! at a load of 20:
//!
//! | times per target | gallop only | **64 close times** | 32 |
//! |-----------------:|------------:|-------------------:|---:|
//! |  1/3 |  3.6,  7.4 |  1.1,  1.1 |  1.1,  1.1 |
//! |    1 |  9.2, 11.4 |  1.8,  1.4 |  1.8,  1.5 |
//! |    4 |  8.4, 11.7 |  3.5,  3.2 |  9.0,  6.5 |
//! |    7 |  8.4, 15.5 |  5.2,  6.2 |  9.2, 14.5 |
//! |   12 | 10.6, 14.5 | 10.3, 13.1 | 10.4, 15.1 |

use std::simd::prelude::*;
use std::simd::Simd as Vector;

use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};

/// The times that one step compares.
pub const LANES: usize = 8;
/// The blocks that a search looks at one after the other before it gallops.
const STRIDES: usize = 16;
/// The times among which [`LANES`] targets are close to each other.
const CLOSE: usize = 64;

/// [`count_through`] dispatched to the active SIMD [`Tier`] for call sites that are not
/// already inside a [`SimdTask`].
pub fn count_through_tiered(tier: Tier, times: &[i64], target: i64, near: usize) -> usize {
    dispatch(tier, CountThrough { times, target, near })
}

struct CountThrough<'a> {
    times: &'a [i64],
    target: i64,
    near: usize,
}

impl SimdTask for CountThrough<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        count_through(self.times, self.target, self.near)
    }
}

/// The number of `times`, which ascend, that are at most `target`. `near` is where the
/// search starts: any number is right, and the count for a nearby target is fast.
#[inline(always)]
pub fn count_through(times: &[i64], target: i64, near: usize) -> usize {
    let near = near.min(times.len());
    if let Some(&last) = near.checked_sub(1).and_then(|last| times.get(last)) {
        if last > target {
            return gallop_back(times, target, near - 1);
        }
    }
    let count = block_count(times, target, near);
    if count < LANES {
        return near + count;
    }
    let mut low = near + LANES;
    for _ in 0..STRIDES {
        match times.get(low + LANES - 1) {
            Some(&last) if last <= target => low += LANES,
            _ => return low + block_count(times, target, low),
        }
    }
    gallop(times, target, low)
}

/// The number of the [`LANES`] times from `at` on, or of those there are, that are at most
/// `target`.
#[inline(always)]
fn block_count(times: &[i64], target: i64, at: usize) -> usize {
    let rest = times.get(at..).unwrap_or_default();
    match rest.first_chunk::<LANES>() {
        Some(block) => {
            let through = Vector::from_array(*block).simd_le(Vector::splat(target));
            // the times ascend, so the lanes that hold come first
            through.to_bitmask().trailing_ones() as usize
        }
        None => rest.iter().filter(|&&time| time <= target).count(),
    }
}

/// [`count_through`] when the `from` first times are known to be at most `target`.
#[inline(always)]
fn gallop(times: &[i64], target: i64, from: usize) -> usize {
    let mut low = from;
    let mut step = LANES;
    while times
        .get(low + step - 1)
        .is_some_and(|&time| time <= target)
    {
        low += step;
        step *= 2;
    }
    narrow(times, target, low, (low + step - 1).min(times.len()))
}

/// [`count_through`] when the time at `end` is known to be after `target`.
#[inline(always)]
fn gallop_back(times: &[i64], target: i64, end: usize) -> usize {
    let mut high = end;
    let mut step = LANES;
    while high >= step && times.get(high - step).is_some_and(|&time| time > target) {
        high -= step;
        step *= 2;
    }
    narrow(times, target, (high + 1).saturating_sub(step), high)
}

/// [`count_through`] when the count is known to be from `low` to `high`.
#[inline(always)]
fn narrow(times: &[i64], target: i64, mut low: usize, high: usize) -> usize {
    let high = high.min(times.len());
    low = low.min(high);
    let mut size = high - low;
    while size > LANES {
        let half = size / 2;
        // SAFETY: `low + size <= high <= times.len()` holds inductively, and `size > LANES >= 8`
        // guarantees `1 <= half < size`, so `low + half - 1 < times.len()`.
        let is_through = unsafe { *times.get_unchecked(low + half - 1) } <= target;
        // the halving has no branch that the data decides
        low = std::hint::select_unpredictable(is_through, low + half, low);
        size -= half;
    }
    low + block_count(times, target, low).min(size)
}

/// Writes [`count_through`] for each of `targets`, which ascend, to `counts`, which is as
/// long. `near` is as for [`count_through`]. Returns the last count, or `near` without a
/// target.
pub fn count_all(
    tier: Tier,
    times: &[i64],
    targets: &[i64],
    near: usize,
    counts: &mut [u64],
) -> usize {
    dispatch(tier, CountAll { times, targets, near, counts })
}

/// Replaces each ascending target in `through` with `(start + count_through(times, target)) as i64`
/// inside a single [`SimdTask`] dispatch, using `i64x8` vector addition for the frame offset.
pub fn count_all_in_place(
    tier: Tier,
    times: &[i64],
    start: u64,
    near: usize,
    through: &mut [i64],
) -> usize {
    dispatch(tier, CountAllInPlace { times, start, near, through })
}

struct CountAll<'a> {
    times: &'a [i64],
    targets: &'a [i64],
    near: usize,
    counts: &'a mut [u64],
}

impl SimdTask for CountAll<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        count_all_inner(simd, self.times, self.targets, self.near, self.counts)
    }
}

struct CountAllInPlace<'a> {
    times: &'a [i64],
    start: u64,
    near: usize,
    through: &'a mut [i64],
}

impl SimdTask for CountAllInPlace<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        const PART: usize = 64;
        let mut near = self.near.min(self.times.len());
        let start_v = i64x8::splat(self.start as i64);
        let mut places = [0u64; PART];
        for own in self.through.chunks_mut(PART) {
            let places = &mut places[..own.len()];
            near = count_all_inner(simd, self.times, own, near, places);
            let (own_chunks, own_tail) = own.as_chunks_mut::<8>();
            let (pl_chunks, pl_tail) = places.as_chunks::<8>();
            for (o, p) in own_chunks.iter_mut().zip(pl_chunks) {
                *o = (u64x8::from_array(*p).cast::<i64>() + start_v).to_array();
            }
            for (o, &p) in own_tail.iter_mut().zip(pl_tail) {
                *o = self.start.wrapping_add(p) as i64;
            }
        }
        near
    }
}

#[inline(always)]
fn count_all_inner<S: Simd>(
    simd: S,
    times: &[i64],
    targets: &[i64],
    near: usize,
    counts: &mut [u64],
) -> usize {
    let Some(&first) = targets.first() else {
        return near;
    };
    // from here on it is the count of a target at or before the next one
    let mut count = count_through(times, first, near);
    let mut done = 0;
    while let Some(&target) = targets.get(done) {
        if let Some(close) = count_close(simd, times, targets, count, done, counts) {
            count = close;
            done += LANES;
            continue;
        }
        count = count_through(times, target, count);
        // the targets before the next time have the same count
        let through = match times.get(count) {
            None => targets.len(),
            Some(&next) => count_through(targets, next.wrapping_sub(1), done + 1),
        };
        let same = counts.get_mut(done..through).unwrap_or_default();
        same.fill(count as u64);
        done = through.max(done + 1);
    }
    count
}

/// Writes the counts of the [`LANES`] targets from `done` on and returns the last one, if
/// they lie among the [`CLOSE`] times behind the first `count`, which are at most any of them.
#[inline(always)]
fn count_close<S: Simd>(
    simd: S,
    times: &[i64],
    targets: &[i64],
    count: usize,
    done: usize,
    counts: &mut [u64],
) -> Option<usize> {
    let targets = targets.get(done..)?.first_chunk::<LANES>()?;
    let counts = counts.get_mut(done..)?.first_chunk_mut::<LANES>()?;
    let times = times.get(count..)?.first_chunk::<CLOSE>()?;
    let last = targets[LANES - 1];
    if times[0] > last || times[CLOSE - 1] <= last {
        return None;
    }
    let targets = Vector::from_array(*targets);
    // Two accumulators halve the 8-step sequential dependency chain across each block.
    let mut through_a = Vector::splat(count as i64);
    let mut through_b = Vector::splat(0i64);
    for block in times.as_chunks::<LANES>().0 {
        for pair in block.as_chunks::<2>().0 {
            through_a = simd.add_mask(through_a, Vector::splat(pair[0]).simd_le(targets));
            through_b = simd.add_mask(through_b, Vector::splat(pair[1]).simd_le(targets));
        }
        if block[LANES - 1] > last {
            break;
        }
    }
    let through = through_a + through_b;
    *counts = through.cast::<u64>().to_array();
    counts.last().map(|&last| last as usize)
}

/// Whether `times` never fall.
pub fn is_ascending(tier: Tier, times: &[i64]) -> bool {
    dispatch(tier, IsAscending(times))
}

struct IsAscending<'a>(&'a [i64]);

impl SimdTask for IsAscending<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        const BLOCK: usize = 64;
        let times = self.0;
        let Some(next) = times.get(1..) else {
            return true;
        };
        let pairs = next.len();
        let (a_blocks, a_rest) = times[..pairs].as_chunks::<BLOCK>();
        let (b_blocks, b_rest) = next.as_chunks::<BLOCK>();
        for (a_block, b_block) in a_blocks.iter().zip(b_blocks) {
            let mut ok = Mask::splat(true);
            for (a, b) in a_block
                .as_chunks::<LANES>()
                .0
                .iter()
                .zip(b_block.as_chunks::<LANES>().0)
            {
                ok &= Vector::from_array(*a).simd_le(Vector::from_array(*b));
            }
            if !ok.all() {
                return false;
            }
        }
        let (a_chunks, a_tail) = a_rest.as_chunks::<LANES>();
        let (b_chunks, b_tail) = b_rest.as_chunks::<LANES>();
        for (a, b) in a_chunks.iter().zip(b_chunks) {
            if !Vector::from_array(*a).simd_le(Vector::from_array(*b)).all() {
                return false;
            }
        }
        a_tail.iter().zip(b_tail).all(|(a, b)| a <= b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn count_all_close_path_matches_oracle_across_tiers() {
        // Ascending timestamps with duplicates, negative values, and boundaries so `count_close`
        // runs both full 8x8 blocks and early-break blocks.
        let times: Vec<i64> = (0..300).map(|i| -500 + (i / 3) * 5).collect();
        let targets: Vec<i64> = (-505..10).step_by(2).collect();
        let expected: Vec<u64> = targets
            .iter()
            .map(|&t| times.partition_point(|&x| x <= t) as u64)
            .collect();
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            let mut counts = vec![0u64; targets.len()];
            let last = count_all(tier, &times, &targets, 0, &mut counts);
            assert_eq!(counts, expected, "{}", tier.isa().name());
            assert_eq!(last, *expected.last().unwrap() as usize);
        }
    }

    #[test]
    fn count_through_near_boundary_cases_match_oracle() {
        // Empty slice.
        assert_eq!(count_through(&[], 0, 0), 0);
        assert_eq!(count_through(&[], i64::MIN, 5), 0);

        // Single element at i64 extremes.
        for single in [i64::MIN, i64::MIN + 1, 0, i64::MAX] {
            for target in [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX] {
                let expected = usize::from(single <= target);
                for near in [0, 1, 2, 10] {
                    assert_eq!(
                        count_through(&[single], target, near),
                        expected,
                        "single={single} target={target} near={near}"
                    );
                }
            }
        }

        // Duplicate timestamps, gaps, backward gallop (`times[near - 1] > target`),
        // short forward steps `near + 0..=8`, and forward gallop past `LANES`.
        let mut times = vec![i64::MIN, i64::MIN + 1];
        for i in 0..100i64 {
            times.push(-200 + (i / 4) * 10);
        }
        times.push(i64::MAX - 1);
        times.push(i64::MAX);

        let targets = [
            i64::MIN,
            i64::MIN + 1,
            i64::MIN + 2,
            -201,
            -200,
            -199,
            -190,
            -150,
            -100,
            0,
            40,
            49,
            50,
            i64::MAX - 2,
            i64::MAX - 1,
            i64::MAX,
        ];
        for &target in &targets {
            let expected = times.partition_point(|&t| t <= target);
            for near in [
                0,
                1,
                expected.saturating_sub(16),
                expected.saturating_sub(8),
                expected.saturating_sub(7),
                expected.saturating_sub(1),
                expected,
                expected + 1,
                expected + 9,
                times.len(),
                times.len() + 10,
            ] {
                assert_eq!(
                    count_through(&times, target, near),
                    expected,
                    "target={target} near={near}"
                );
            }
        }
    }

    #[test]
    fn count_all_in_place_matches_oracle_across_all_tiers() {
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();
        assert!(!tiers.is_empty());

        let times: Vec<i64> = (0..180i64).map(|i| -50 + (i / 3) * 5).collect();
        for &tier in &tiers {
            for start in [0u64, 1, 10_000, 1_000_000] {
                for len in [0usize, 1, 7, 8, 9, 63, 64, 65, 130] {
                    let targets: Vec<i64> = (0..len as i64).map(|i| -60 + i * 3).collect();
                    let expected: Vec<i64> = targets
                        .iter()
                        .map(|&t| {
                            start.wrapping_add(times.partition_point(|&x| x <= t) as u64) as i64
                        })
                        .collect();
                    let expected_near = targets
                        .last()
                        .map_or(7.min(times.len()), |&t| times.partition_point(|&x| x <= t));
                    let mut buf = targets.clone();
                    let near = count_all_in_place(tier, &times, start, 7, &mut buf);
                    assert_eq!(
                        buf,
                        expected,
                        "tier={} start={start} len={len}",
                        tier.isa().name()
                    );
                    assert_eq!(near, expected_near);
                }
            }
        }
    }
}
