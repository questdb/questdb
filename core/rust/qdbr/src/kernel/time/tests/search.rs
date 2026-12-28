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

//! The search by time against a count over all times, and the clocks against wide numbers.

use super::*;
use crate::kernel::agg::tests::tiers;
use crate::kernel::time::clocks::{Clocks, NULL_TIME};
use crate::kernel::time::search::{count_all, count_through, is_ascending};

fn counted(times: &[i64], target: i64) -> usize {
    times.iter().filter(|&&time| time <= target).count()
}

/// Ascending times with runs of equal ones.
fn ascending(rows: usize, gap: i64, rng: &mut StdRng) -> Vec<i64> {
    times(rows, gap, Shape::Ascending, rng)
}

#[test]
fn a_search_finds_the_count_from_any_place() {
    let rng = &mut rng();
    for rows in (0..40).chain([63, 64, 65, 200, 1_000]) {
        for gap in [0, 1, 3, 50] {
            let times = ascending(rows, gap, rng);
            let mut targets = vec![i64::MIN, i64::MAX];
            for &time in &times {
                targets.extend([time - 1, time, time + 1]);
            }
            for _ in 0..500 {
                let target = targets[rng.random_range(0..targets.len())];
                let near = rng.random_range(0..=rows + 2);
                let what = format!("{rows} rows, gap {gap}, {target} from {near}");
                assert_eq!(
                    count_through(&times, target, near),
                    counted(&times, target),
                    "{what}"
                );
            }
        }
    }
}

#[test]
fn a_search_takes_the_smallest_and_largest_times() {
    let times = [
        i64::MIN + 1,
        i64::MIN + 1,
        -1,
        0,
        i64::MAX - 1,
        i64::MAX,
        i64::MAX,
    ];
    let targets = [i64::MIN, i64::MIN + 1, -2, -1, 0, i64::MAX - 1, i64::MAX];
    for target in targets {
        for near in 0..=times.len() {
            assert_eq!(count_through(&times, target, near), counted(&times, target));
        }
    }
    for tier in tiers() {
        let mut counts = [9; 7];
        assert_eq!(count_all(tier, &times, &targets, 0, &mut counts), 7);
        assert_eq!(counts, [0, 2, 2, 3, 4, 5, 7]);
    }
}

#[test]
fn a_merge_finds_the_counts_of_all_targets() {
    let rng = &mut rng();
    for _ in 0..2_000 {
        let rows = rng.random_range(0..500);
        let gap = [0, 1, 5, 400][rng.random_range(0..4)];
        let times = ascending(rows, gap, rng);
        let len = rng.random_range(0..500);
        let gap = [0, 1, 5, 400][rng.random_range(0..4)];
        let targets = ascending(len, gap, rng);
        let near = rng.random_range(0..=rows + 1);
        let expected: Vec<u64> = targets
            .iter()
            .map(|&target| counted(&times, target) as u64)
            .collect();
        for tier in tiers() {
            let mut counts = vec![u64::MAX; targets.len()];
            let last = count_all(tier, &times, &targets, near, &mut counts);
            assert_eq!(counts, expected);
            assert_eq!(last as u64, expected.last().copied().unwrap_or(near as u64));
        }
    }
}

#[test]
fn an_order_breaks_at_any_row() {
    let rng = &mut rng();
    for rows in [0, 1, 2, 63, 64, 65, 66, 128, 129, 300] {
        let times = ascending(rows, 2, rng);
        for tier in tiers() {
            assert!(is_ascending(tier, &times));
            for at in 1..rows {
                let mut broken = times.clone();
                broken[at] = broken[at - 1] - 1;
                assert!(!is_ascending(tier, &broken), "{rows} rows, broken at {at}");
            }
        }
    }
}

#[test]
fn a_bound_becomes_a_time_of_the_right_side() {
    let rng = &mut rng();
    let edges = [
        i64::MIN + 1,
        -11_676_096_000_000_000, // year 1600 in micros (before NANO min)
        -9_223_372_036_854_776,  // just before NANO min in micros
        -9_223_372_036_854_775,  // just inside NANO min in micros
        -1_001,
        -1_000,
        -999,
        -1,
        0,
        1,
        999,
        1_000,
        1_001,
        9_223_372_036_854_775,  // max NANO floored to micros
        9_223_372_036_854_776,  // just past NANO max in micros
        20_000_000_000_000_000, // year 2603 in micros (past NANO max)
        i64::MAX,
    ];
    let exact_fine = |ty: SqlType, other: SqlType, time: i64| -> i128 {
        if ty == MICRO && other == NANO {
            time as i128 * 1_000
        } else {
            time as i128
        }
    };
    for (left, right) in [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO), (NANO, NANO)] {
        let clocks = Clocks::new(left, right).unwrap();
        // Exhaustively verify all edge-pair combinations (catches i64::MAX -> 294247 AD,
        // < 1677 -> NULL_TIME, and LT JOIN dropping i64::MAX).
        for &time in &edges {
            for &row in &edges {
                let bound = exact_fine(left, right, time);
                let own = exact_fine(right, left, row);
                assert_eq!(clocks.fine(time), Some(bound));
                let what = format!("{left} {time} and {right} {row}");
                assert_eq!(
                    row <= clocks.through(Some(bound)),
                    own <= bound,
                    "through {what}"
                );
                assert_eq!(
                    row <= clocks.before(Some(bound)),
                    own < bound,
                    "before {what}"
                );
            }
        }
        for _ in 0..20_000 {
            let edge = |rng: &mut StdRng| {
                let edge = edges[rng.random_range(0..edges.len())];
                edge.saturating_add(rng.random_range(-3..=3))
                    .max(i64::MIN + 1)
            };
            let (time, row) = (edge(rng), edge(rng));
            let bound = exact_fine(left, right, time);
            let own = exact_fine(right, left, row);
            assert_eq!(clocks.fine(time), Some(bound));
            let what = format!("{left} {time} and {right} {row}");
            assert_eq!(row <= clocks.through(Some(bound)), own <= bound, "{what}");
            assert_eq!(row <= clocks.before(Some(bound)), own < bound, "{what}");
        }
        assert_eq!(clocks.fine(NULL_TIME), None);
        assert_eq!(clocks.through(clocks.fine(NULL_TIME)), NULL_TIME);
        assert_eq!(clocks.before(clocks.fine(NULL_TIME)), NULL_TIME);
    }
    assert!(Clocks::new(MICRO, SqlType::LONG).is_err());
    assert!(Clocks::new(SqlType::DATE, NANO).is_err());
}

#[test]
fn count_through_tiered_and_is_ascending_match_oracle_across_tiers() {
    use crate::kernel::simd::{Isa, Tier};
    use crate::kernel::time::search::{count_through_tiered, is_ascending};

    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
        // Test every length 0..160 to hit scalar tails, 8-lane chunks, and 64-element blocks.
        for len in 0..=160 {
            let asc: Vec<i64> = (0..len as i64).map(|i| -1_000 + (i / 2) * 3).collect();
            assert!(
                is_ascending(tier, &asc),
                "expected ascending len={len} isa={}",
                tier.isa().name()
            );
            // Verify single inversion at every adjacent pair position.
            if len >= 2 {
                let positions = [0, 1, 7, 8, 63, 64, 65, len - 2];
                for &pos in &positions {
                    if pos + 1 < len {
                        let mut bad = asc.clone();
                        bad[pos] = bad[pos + 1] + 1;
                        assert!(
                            !is_ascending(tier, &bad),
                            "expected non-ascending len={len} pos={pos} isa={}",
                            tier.isa().name()
                        );
                    }
                }
            }
            // Verify count_through_tiered across near hints and boundary targets.
            for &target in &[i64::MIN, -1_001, -1_000, -900, 0, i64::MAX] {
                let expected = asc.partition_point(|&t| t <= target);
                for near in [0, len / 2, len] {
                    assert_eq!(
                        count_through_tiered(tier, &asc, target, near),
                        expected,
                        "len={len} target={target} near={near} isa={}",
                        tier.isa().name()
                    );
                }
            }
        }
    }
}
