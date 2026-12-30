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

//! The functions that take a value or a number from the place of a row, against a scan of
//! its partition.

use super::aggregates::Sample;
use super::*;
use crate::allocator::AcVec;
use crate::kernel::agg::lists::Lists;
use crate::kernel::agg::percentile::{Percentile, Percentiles};
use crate::kernel::agg::types::{Decimal128, Decimal256};
use crate::kernel::expr::array::Array;
use crate::kernel::expr::types::{null_bytes, SqlType};
use crate::kernel::expr::view::View;
use crate::kernel::simd::Tier;
use crate::kernel::window::arguments::Argument;
use crate::kernel::window::moving::{Alpha, MovingAverage};
use crate::kernel::window::ranking::{Place, Ranking};
use crate::kernel::window::values::{Missing, Pick, Values};
use crate::kernel::window::whole::WholePartition;
use crate::kernel::window::TASK;

/// Rows in partitions with peers and times, and the memory of the test.
pub struct Window {
    pub layout: Layout,
    partitions: Marks,
    peers: Marks,
    pub peer_starts: Vec<usize>,
    pub times: Vec<i64>,
    pub allocator: QdbAllocator,
}

impl Window {
    fn new(rng: &mut StdRng, round: usize, allocator: QdbAllocator) -> Self {
        let len = rng.random_range(1..4 * TASK);
        let lengths = match round % 5 {
            0 => vec![len],
            _ => lengths(rng, len),
        };
        let mut layout = Layout::new(KINDS[round % 3], &lengths, rng, allocator.clone());
        let times = times(&layout, rng);
        layout.store(3, &times);
        // from groups of one row to partitions of peers
        let peers = [0.0, 0.02, 0.5, 1.0][rng.random_range(0..4)];
        let peer_starts: Vec<usize> = (0..len)
            .filter(|position| layout.starts.contains(position) || rng.random_bool(peers))
            .collect();
        let partitions = layout.marks(&layout.starts);
        let peers = layout.marks(&peer_starts);
        Self {
            layout,
            partitions,
            peers,
            peer_starts,
            times,
            allocator,
        }
    }

    pub fn rows(&self, is_ordered: bool) -> Rows<'_> {
        Rows {
            order: self.layout.order(),
            partitions: &self.partitions,
            peers: is_ordered.then_some(&self.peers),
            times: Some(self.layout.cells::<i64>(3)),
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        }
    }
}

pub fn windows(mut test: impl FnMut(&mut StdRng, &mut Window)) {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    for round in 0..200 {
        let mut window = Window::new(&mut rng, round, state.allocator());
        test(&mut rng, &mut window);
    }
    assert_eq!(state.tagged_used(), 0);
}

/// The position of the row that `pick` names for the one at `position`.
fn picked(
    window: &Window,
    pick: Pick,
    position: usize,
    is_there: impl Fn(usize) -> bool,
) -> Option<usize> {
    let (start, end) = window.layout.partition(position);
    match pick {
        Pick::Before(0) | Pick::After(0) => Some(position),
        Pick::Before(offset) => (start..position)
            .rev()
            .filter(|&at| is_there(at))
            .nth(offset - 1),
        Pick::After(offset) => (position + 1..end)
            .filter(|&at| is_there(at))
            .nth(offset - 1),
        Pick::Nth(number, frame) => frame_rows(&window.layout, &window.times, frame, position)
            .into_iter()
            .filter(|&at| is_there(at))
            .nth(number),
        Pick::Last(frame) => frame_rows(&window.layout, &window.times, frame, position)
            .into_iter()
            .rfind(|&at| is_there(at)),
    }
}

fn check_values<T: Sample + PartialEq>(rng: &mut StdRng, window: &mut Window, ty: SqlType) {
    let len = window.layout.len;
    // runs of NULLs that span tasks, too
    let mut is_gap = false;
    let change = [0.5, 0.01, 0.002][rng.random_range(0..3)];
    let null = null_bytes(ty).unwrap();
    // SAFETY: a NULL is as wide as its type.
    let null: T = unsafe { (null.as_ptr() as *const T).read_unaligned() };
    let values: Vec<T> = (0..len)
        .map(|_| {
            is_gap ^= rng.random_bool(change);
            if is_gap {
                null
            } else {
                T::sample(rng)
            }
        })
        .collect();
    let defaults: Vec<T> = (0..len).map(|_| T::sample(rng)).collect();
    let cells = window.layout.store(0, &values);
    let default_cells = window.layout.store(1, &defaults);
    let offset = [0, 1, 2, 7, 100, 2 * TASK, usize::MAX][rng.random_range(0..7)];
    let frame = frame(rng);
    let pick = match rng.random_range(0..5) {
        0 => Pick::Before(offset),
        1 => Pick::After(offset),
        2 => Pick::Nth(0, frame),
        3 => Pick::Nth(offset, frame),
        _ => Pick::Last(frame),
    };
    let is_ignoring_nulls = rng.random() && !matches!(pick, Pick::Nth(1.., _));
    let missing = [Missing::Null, Missing::Own, Missing::OwnAfterFirst][rng.random_range(0..3)];
    let has_default = rng.random() && matches!(pick, Pick::Before(_) | Pick::After(_));
    let rows = window.rows(false);
    // SAFETY: each row has a value, a default and room for a result.
    let mut function = unsafe {
        Values::new(
            pick,
            is_ignoring_nulls,
            missing,
            ty,
            cells,
            window.layout.cells::<T>(2),
            &rows,
            Tier::detect(),
            &window.allocator,
        )
    }
    .unwrap();
    if has_default {
        // SAFETY: as above.
        unsafe { function.set_default(default_cells) };
    }
    run(&mut function, &rows, rng);
    let bits = |value: &T| format!("{value:?}");
    let is_first = |position: usize| window.layout.partition(position).0 == position;
    for (position, out) in window.layout.load::<T>(2).iter().enumerate() {
        let source = picked(window, pick, position, |at| {
            !is_ignoring_nulls || !values[at].is_none()
        });
        let expected = match source {
            Some(source) => values[source],
            None if has_default => defaults[position],
            None if missing == Missing::Own => values[position],
            None if missing == Missing::OwnAfterFirst && !is_first(position) => values[position],
            None => null,
        };
        assert_eq!(
            bits(out),
            bits(&expected),
            "{pick:?} at {position}, source {source:?}"
        );
    }
}

#[test]
fn values_of_other_rows() {
    windows(|rng, window| match rng.random_range(0..8) {
        0 => check_values::<f64>(rng, window, SqlType::DOUBLE),
        1 => check_values::<i32>(rng, window, SqlType::INT),
        2 => check_values::<i64>(rng, window, SqlType::TIMESTAMP_MICRO),
        3 => check_values::<i8>(rng, window, SqlType::decimal(2, 1)),
        4 => check_values::<i16>(rng, window, SqlType::decimal(4, 1)),
        5 => check_values::<i32>(rng, window, SqlType::SYMBOL),
        6 => check_values::<Decimal128>(rng, window, SqlType::decimal(38, 1)),
        _ => check_values::<Decimal256>(rng, window, SqlType::decimal(76, 1)),
    });
}

#[test]
fn places_of_rows() {
    windows(|rng, window| {
        let is_ordered = rng.random_range(0..5) != 0;
        let buckets = [1, 2, 3, 7, 100, 1 << 40][rng.random_range(0..6)];
        let places = [
            Place::RowNumber,
            Place::Rank,
            Place::DenseRank,
            Place::PercentRank,
            Place::CumeDist,
            Place::Ntile(buckets),
        ];
        for place in places {
            let results = window.layout.cells::<u64>(2);
            let rows = window.rows(is_ordered);
            // SAFETY: each row has room for a result.
            let mut function =
                unsafe { Ranking::new(place, results, Tier::detect(), &window.allocator) }.unwrap();
            run(&mut function, &rows, rng);
            for (position, out) in window.layout.load::<u64>(2).into_iter().enumerate() {
                let (start, end) = window.layout.partition(position);
                let (number, count) = (position - start + 1, end - start);
                let groups = window
                    .peer_starts
                    .iter()
                    .filter(|&&at| at >= start && at < end);
                let before = groups.clone().filter(|&&at| at <= position);
                let first = if is_ordered {
                    *before.clone().max().unwrap()
                } else {
                    start
                };
                let next = groups.clone().find(|&&at| at > position);
                let last = if is_ordered {
                    *next.unwrap_or(&end)
                } else {
                    end
                };
                let rank = first - start + 1;
                let whole = |value: usize| value as u64;
                let part = |part: usize, of: usize| (part as f64 / of as f64).to_bits();
                let expected = match place {
                    Place::RowNumber => whole(number),
                    Place::Rank => whole(rank),
                    Place::DenseRank if is_ordered => whole(before.count()),
                    Place::DenseRank => 1,
                    Place::PercentRank if count == 1 => 0f64.to_bits(),
                    Place::PercentRank => part(rank - 1, count - 1),
                    Place::CumeDist => part(last - start, count),
                    Place::Ntile(buckets) => {
                        // deals the rows out, a bucket after the other
                        let (mut bucket, mut dealt) = (0, 0);
                        while dealt < whole(number) {
                            let is_larger = bucket < whole(count) % buckets;
                            dealt += whole(count) / buckets + is_larger as u64;
                            bucket += 1;
                        }
                        bucket
                    }
                };
                assert_eq!(out, expected, "{place:?} of row {number} of {count}");
            }
        }
    });
}

#[test]
fn moving_averages() {
    windows(|rng, window| {
        let len = window.layout.len;
        let prices: Vec<f64> = (0..len).map(|_| f64::sample(rng)).collect();
        let volumes: Vec<f64> = (0..len).map(|_| f64::sample(rng)).collect();
        let is_weighted: bool = rng.random();
        let price_cells = window.layout.store(0, &prices);
        let volume_cells = window.layout.store(1, &volumes);
        let alpha = match rng.random_range(0..4) {
            0 => Alpha::Fixed(1.0),
            1 => Alpha::Fixed(0.001),
            2 => Alpha::Fixed(0.3),
            _ => Alpha::Decaying([1.0, 100.0, 1e6][rng.random_range(0..3)]),
        };
        let rows = window.rows(true);
        let results = window.layout.cells::<f64>(2);
        // SAFETY: each row has a price, a volume, a time and room for a result.
        let mut function = unsafe {
            let volumes = is_weighted.then_some(volume_cells);
            MovingAverage::new(
                price_cells,
                volumes,
                alpha,
                results,
                &rows,
                &window.allocator,
            )
        }
        .unwrap();
        run(&mut function, &rows, rng);
        let mut state: Option<(f64, f64)> = None;
        for (position, out) in window.layout.load::<f64>(2).into_iter().enumerate() {
            let is_first = window.layout.partition(position).0 == position;
            if is_first {
                state = None;
            }
            let alpha = match alpha {
                Alpha::Fixed(alpha) => alpha,
                Alpha::Decaying(_) if is_first => 1.0,
                Alpha::Decaying(tau) => {
                    let distance = window.times[position].wrapping_sub(window.times[position - 1]);
                    if distance <= 0 {
                        1.0
                    } else {
                        1.0 - (-(distance as f64) / tau).exp()
                    }
                }
            };
            let (price, volume) = (prices[position], volumes[position]);
            if price.is_finite() && (!is_weighted || volume.is_finite() && volume > 0.0) {
                let volume = if is_weighted { volume } else { 1.0 };
                let price = price * volume;
                state = Some(match state {
                    None => (price, volume),
                    Some((prices, volumes)) => (
                        alpha * price + (1.0 - alpha) * prices,
                        alpha * volume + (1.0 - alpha) * volumes,
                    ),
                });
            }
            match state {
                None => assert!(out.is_nan()),
                Some((prices, volumes)) => {
                    let expected = prices / volumes;
                    let is_close = (out - expected).abs() <= 1e-9 * expected.abs().max(1.0);
                    assert!(is_close, "{out} is not {expected} at {position}");
                }
            }
        }
    });
}

/// The smallest value with at least `fraction` of the values up to it.
fn discrete<T: Copy>(values: &[T], fraction: f64) -> T {
    let place = (fraction * values.len() as f64).ceil() as usize;
    values[place.max(1) - 1]
}

fn continuous(values: &[f64], fraction: f64) -> f64 {
    let place = fraction * (values.len() - 1) as f64;
    let (low, high) = (
        values[place.floor() as usize],
        values[place.ceil() as usize],
    );
    low + (high - low) * (place - place.floor())
}

#[test]
fn percentiles_of_partitions() {
    const POSITION: i64 = 42;
    let mut failures = 0;
    windows(|rng, window| {
        let len = window.layout.len;
        let doubles: Vec<f64> = (0..len).map(|_| f64::sample(rng)).collect();
        let longs: Vec<i64> = (0..len).map(|_| i64::sample(rng)).collect();
        let doubles_at = Argument { cells: window.layout.store(0, &doubles), width: 8 };
        let longs_at = Argument { cells: window.layout.store(1, &longs), width: 8 };
        let fractions = [0.0f64, 0.25, 0.5, 0.99, 1.0];
        let kind = rng.random_range(0..4);
        let is_bad = rng.random_range(0..5) == 0;
        let fraction = if is_bad {
            1.5
        } else {
            fractions[rng.random_range(0..5)]
        };
        let list = SqlType::double_array(1);
        let (params, ty) = match kind {
            0 => (
                vec![POSITION, 0, fraction.to_bits() as i64],
                SqlType::DOUBLE,
            ),
            1 => (
                vec![POSITION, 0, fraction.to_bits() as i64],
                SqlType::DOUBLE,
            ),
            2 => (vec![POSITION, 0, fraction.to_bits() as i64], SqlType::LONG),
            _ => (
                vec![
                    POSITION,
                    1,
                    0.5f64.to_bits() as i64,
                    fraction.to_bits() as i64,
                ],
                list,
            ),
        };
        let percentiles = Percentiles::new(&params, ty, &window.allocator).unwrap();
        let aggregate: Box<dyn crate::kernel::agg::Aggregate> = match kind {
            0 | 3 => Box::new(Lists(Percentile::<f64, true>::new(percentiles))),
            1 => Box::new(Lists(Percentile::<f64, false>::new(percentiles))),
            _ => Box::new(Lists(Percentile::<i64, false>::new(percentiles))),
        };
        let argument = if kind == 2 { longs_at } else { doubles_at };
        let results = if kind == 3 {
            window.layout.cells::<View>(2)
        } else {
            window.layout.cells::<u64>(2)
        };
        let rows = window.rows(false);
        let mut arguments = AcVec::new_in(window.allocator.clone());
        arguments.push(argument).unwrap();
        // SAFETY: each row has a value and room for a result.
        let mut function = unsafe {
            WholePartition::new(
                aggregate,
                arguments,
                ty,
                results,
                &rows,
                Tier::detect(),
                4,
                &window.allocator,
            )
        }
        .unwrap();
        run(&mut function, &rows, rng);
        let mut failed = FailedCells::new(&window.allocator);
        function
            .failures()
            .unwrap()
            .move_to(0, &mut failed)
            .unwrap();
        failed.sort();
        let is_failed: Vec<bool> = (0..len)
            .map(|position| failed.find(rows.order.row(position) as u64, 0).is_some())
            .collect();
        let singles = if kind == 3 {
            vec![]
        } else {
            window.layout.load::<u64>(2)
        };
        let views = if kind == 3 {
            window.layout.load::<View>(2)
        } else {
            vec![]
        };
        for position in 0..len {
            let (start, end) = window.layout.partition(position);
            let mut values: Vec<f64> = doubles[start..end].to_vec();
            values.retain(|value| !value.is_none());
            values.sort_by(f64::total_cmp);
            let mut whole: Vec<i64> = longs[start..end].to_vec();
            whole.retain(|value| !value.is_none());
            whole.sort_unstable();
            let is_empty = if kind == 2 {
                whole.is_empty()
            } else {
                values.is_empty()
            };
            assert_eq!(is_failed[position], is_bad && !is_empty);
            failures += is_failed[position] as usize;
            if kind == 3 {
                // SAFETY: the function keeps the arrays.
                let array = unsafe { Array::read(views[position], list) }.unwrap();
                assert_eq!(array.is_none(), is_empty || is_bad);
                if let Some(array) = array {
                    let mut out = [0.0; 2];
                    array.copy_to(&mut out).unwrap();
                    assert_eq!(
                        out,
                        [continuous(&values, 0.5), continuous(&values, fraction)]
                    );
                }
                continue;
            }
            let out = singles[position];
            if is_empty || is_bad {
                assert_eq!(
                    out,
                    if kind == 2 {
                        i64::MIN as u64
                    } else {
                        f64::NAN.to_bits()
                    }
                );
            } else if kind == 2 {
                assert_eq!(out as i64, discrete(&whole, fraction));
            } else {
                let expected = if kind == 0 {
                    continuous(&values, fraction)
                } else {
                    discrete(&values, fraction)
                };
                assert_eq!(f64::from_bits(out), expected);
            }
        }
    });
    assert!(failures > 0);
}
