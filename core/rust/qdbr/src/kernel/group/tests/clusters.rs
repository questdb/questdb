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
//! The rows of a batch by group.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::vector::Sel;
use crate::kernel::group::clusters::{self, Calls, Clusters};
use crate::kernel::group::values::Rows;
use crate::kernel::simd::Tier;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::SeedableRng as _;

/// `count` aggregates in which a row waits 2 ns for the one before it.
fn calls(count: usize) -> Calls {
    Calls::new((0..count).map(|_| (2.0, false)))
}

/// How a batch gets to its groups.
#[derive(Copy, Clone, Debug, PartialEq)]
enum Way {
    /// One by one.
    Alone,
    /// In the runs that it has.
    Runs,
    /// Moved into this number of clusters.
    Moved(usize),
}

/// Checks that `clusters` take the rows of `sel` for `count` aggregates as `way` tells: each
/// row once, with its group and in order.
fn check(clusters: &mut Clusters, count: usize, sel: Sel, numbers: &[u32], way: Way) {
    let groups = numbers.iter().max().unwrap() + 1;
    let has_clusters = clusters.find(calls(count), sel, numbers, groups as usize);
    let has_clusters = has_clusters.unwrap();
    let context = format!("{way:?} of {groups} groups, {} rows", sel.len());
    let expected = match way {
        Way::Alone => clusters::Way::Alone,
        _ => clusters::Way::Clusters,
    };
    assert_eq!(has_clusters, expected, "{context}");
    let mut expected = vec![];
    sel.for_each(|row| expected.push(row as u32));
    let mut found = vec![];
    let mut found_groups = vec![];
    for (group, rows) in clusters.iter(sel) {
        let rows = match rows {
            Rows::Run(from, to) => (from as u32..to as u32).collect(),
            Rows::Listed(rows) => rows.to_vec(),
        };
        assert!(!rows.is_empty() && rows.is_sorted(), "{context}");
        assert!(rows
            .iter()
            .all(|&row| numbers[row as usize] as usize == group));
        found.extend_from_slice(&rows);
        found_groups.push(group);
    }
    let mut others = vec![];
    clusters.others(sel).for_each(|row| others.push(row as u32));
    assert!(others.is_sorted(), "{context}");
    match way {
        Way::Alone => assert_eq!(others, expected),
        Way::Runs => {
            assert_eq!(found, expected, "{context}");
            assert!(found_groups.windows(2).all(|pair| pair[0] != pair[1]));
        }
        Way::Moved(count) => {
            assert!(found_groups.is_sorted_by(|one, next| one < next));
            assert_eq!(found_groups.len(), count, "{context}");
        }
    }
    if way != Way::Alone {
        found.extend_from_slice(&others);
        found.sort_unstable();
        assert_eq!(found, expected, "{context}");
    }
}

#[test]
fn takes_every_row_once_and_in_order() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut clusters = Clusters::new(Tier::detect(), &tas.allocator());
    // `share` of 100 rows have the group `hot`, the others one of `groups`
    for (groups, share, hot, count, way) in [
        (0..2, 0, 0, 1, Way::Moved(2)),
        (0..5, 0, 0, 3, Way::Moved(5)),
        (0..10, 0, 0, 8, Way::Moved(10)),
        // the groups with few rows go one by one
        (0..200, 70, 3, 8, Way::Moved(1)),
        (0..6, 98, 4, 8, Way::Moved(1)),
        // the others came too late for a cluster
        (100..100_000, 80, 3, 1, Way::Moved(1)),
        // no neighbours, or too few of them for the calls
        (0..100_000, 0, 0, 8, Way::Alone),
        (0..1_000, 0, 0, 8, Way::Alone),
        (0..60, 0, 0, 1, Way::Alone),
        (0..10, 0, 0, 1, Way::Alone),
        // the group with most rows has no cluster, as it came late
        (0..200, 80, 150, 8, Way::Alone),
        // nothing reads the rows
        (0..2, 0, 0, 0, Way::Alone),
    ] {
        let number = |_| match rng.random_range(0..100) < share {
            true => hot,
            false => rng.random_range(groups.clone()),
        };
        let numbers: Vec<u32> = (0..BATCH_ROWS).map(number).collect();
        let selected: Vec<u32> = (0..BATCH_ROWS as u32)
            .filter(|_| rng.random_range(0..10) > 0)
            .collect();
        for sel in [Sel::All(BATCH_ROWS), Sel::Rows(&selected)] {
            check(&mut clusters, count, sel, &numbers, way);
        }
    }
}

/// The rows of a few groups are listed by words, of which the last one may have few rows.
#[test]
fn lists_the_rows_of_batches_of_any_size() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut clusters = Clusters::new(Tier::detect(), &tas.allocator());
    let sizes = [
        1_023,
        1_024,
        1_025,
        1_000,
        BATCH_ROWS - 1,
        BATCH_ROWS,
        1_023,
    ];
    for (rows, groups) in sizes.into_iter().zip([2, 2, 2, 5, 6, 6, 2]) {
        let mut numbers: Vec<u32> = (0..rows).map(|_| rng.random_range(0..groups)).collect();
        let way = Way::Moved(groups as usize);
        check(&mut clusters, 8, Sel::All(rows), &numbers, way);
        numbers[rows / 2] = groups;
        let found = clusters.find(calls(8), Sel::All(rows), &numbers, groups as usize);
        assert!(found.is_err(), "a row without a group");
    }
}

#[test]
fn takes_runs_as_they_are() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut clusters = Clusters::new(Tier::detect(), &tas.allocator());
    for longest in [70, 200, BATCH_ROWS] {
        // the same groups come again, and each run is of another one than the run before
        let mut numbers = vec![];
        while numbers.len() < BATCH_ROWS {
            let group = (numbers.last().copied().unwrap_or(0) + rng.random_range(1..90)) % 90;
            let rows = rng.random_range(longest / 2..=longest);
            numbers.resize((numbers.len() + rows).min(BATCH_ROWS), group);
        }
        let selected: Vec<u32> = (0..BATCH_ROWS as u32)
            .filter(|_| rng.random_range(0..10) > 0)
            .collect();
        for sel in [
            Sel::All(BATCH_ROWS),
            Sel::Rows(&selected),
            Sel::All(BATCH_ROWS - 5),
        ] {
            check(&mut clusters, 2, sel, &numbers, Way::Runs);
        }
    }
}

/// Aggregates that take many ranges in one call take the runs of a batch as they are, however
/// short they are, but neither rows without neighbours nor a selection.
#[test]
fn takes_short_runs_in_one_call() {
    let tas = TestAllocatorState::new();
    let mut clusters = Clusters::new(Tier::detect(), &tas.allocator());
    let numbers: Vec<u32> = (0..BATCH_ROWS as u32).map(|row| row / 4).collect();
    let selected: Vec<u32> = (0..BATCH_ROWS as u32).collect();
    let (all, groups) = (Sel::All(BATCH_ROWS), BATCH_ROWS / 4);
    let mut find = |take_ranges: [bool; 2], sel: Sel, numbers: &[u32]| {
        let calls = Calls::new(
            take_ranges
                .map(|takes_ranges| (2.0, takes_ranges))
                .into_iter(),
        );
        let way = clusters.find(calls, sel, numbers, groups).unwrap();
        // the caller finds the runs, or the address of each row
        assert_eq!(clusters.iter(sel).count(), 0);
        assert_eq!(clusters.others(sel).len(), sel.len());
        way
    };
    assert_eq!(find([true, true], all, &numbers), clusters::Way::Runs);
    assert_eq!(find([true, false], all, &numbers), clusters::Way::Alone);
    let rows = Sel::Rows(&selected);
    assert_eq!(find([true, true], rows, &numbers), clusters::Way::Alone);
    let apart: Vec<u32> = (0..BATCH_ROWS as u32).map(|row| row % 500).collect();
    assert_eq!(find([true, true], all, &apart), clusters::Way::Alone);
}

#[test]
fn takes_batches_of_any_size() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut clusters = Clusters::new(Tier::detect(), &tas.allocator());
    let numbers: Vec<u32> = (0..BATCH_ROWS).map(|_| rng.random_range(0..2)).collect();
    // each batch after a larger one, whose rows and clusters it must not see
    check(
        &mut clusters,
        8,
        Sel::All(BATCH_ROWS),
        &numbers,
        Way::Moved(2),
    );
    check(&mut clusters, 8, Sel::All(303), &numbers, Way::Moved(2));
    check(&mut clusters, 8, Sel::All(40), &[7; 40], Way::Runs);
    check(&mut clusters, 8, Sel::All(1), &numbers, Way::Alone);
    check(&mut clusters, 8, Sel::All(0), &numbers, Way::Alone);
    check(&mut clusters, 8, Sel::Rows(&[]), &numbers, Way::Alone);
    // rows without a group
    assert!(clusters.find(calls(8), Sel::All(3), &[1, 1], 2).is_err());
    assert!(clusters
        .find(calls(8), Sel::Rows(&[0, 2]), &[1, 1], 2)
        .is_err());
    assert!(clusters
        .find(calls(8), Sel::All(BATCH_ROWS + 1), &[1; BATCH_ROWS + 1], 2)
        .is_err());
}

/// Aggregates take the way that others found for the same rows only if it is there for them, and
/// if more calls or longer waits would not have led to another one.
#[test]
fn aggregates_follow_others_with_as_much_to_do() {
    let calls = |count: usize, wait: f64, takes_ranges: bool| {
        Calls::new((0..count).map(|_| (wait, takes_ranges)))
    };
    for (own, others, follows) in [
        ((1, 1.0, true), (1, 1.0, true), true),
        ((1, 1.0, true), (4, 1.0, true), true),
        ((1, 0.0, false), (1, 1.0, false), true),
        ((2, 1.0, true), (1, 1.0, true), false),
        ((2, 0.0, true), (1, 0.0, true), false),
        ((1, 1.0, true), (1, 0.5, true), false),
        ((1, 1.0, false), (4, 1.0, true), false),
        ((1, 1.0, true), (4, 1.0, false), false),
    ] {
        let of = |(count, wait, takes_ranges)| calls(count, wait, takes_ranges);
        assert_eq!(of(own).follow(of(others)), follows, "{own:?} {others:?}");
    }
}

/// F2: 7..=64 groups with tallyable aggregates choose `Way::Tally`, narrow group numbers and count
/// exact histograms across all SIMD tiers, keep <=6 on `Clusters`, >64 off `Tally`, sorted runs on
/// `Runs`, selections off `Tally`, and reject out-of-range group numbers.
#[test]
fn tally_way_and_histograms_across_all_tiers() {
    use crate::kernel::simd::Isa;

    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let tally_calls = Calls::with_tally((0..3).map(|_| (2.0, true, true)));

    for &isa in Isa::ALL {
        if !isa.is_supported() {
            continue;
        }
        let tier = Tier::new(isa).unwrap();
        let mut clusters = Clusters::new(tier, &tas.allocator());

        // Tiny batches stay on `Alone` so tally setup cost is not wasted.
        let tiny: Vec<u32> = (0..17).map(|i| (i % 7) as u32).collect();
        assert_eq!(
            clusters.find(tally_calls, Sel::All(17), &tiny, 7).unwrap(),
            clusters::Way::Alone,
            "tier={isa:?} tiny batch should stay Alone"
        );

        for &groups in &[7usize, 8, 16, 32, 64] {
            for &rows in &[63usize, 64, 127, 511, 512, 513, BATCH_ROWS] {
                let numbers: Vec<u32> = (0..rows)
                    .map(|_| rng.random_range(0..groups as u32))
                    .collect();
                let way = clusters
                    .find(tally_calls, Sel::All(rows), &numbers, groups)
                    .unwrap();
                assert_eq!(
                    way,
                    clusters::Way::Tally,
                    "tier={isa:?} groups={groups} rows={rows}"
                );
                let (bytes, counts) = clusters.tally().expect("tally data must be present");
                assert_eq!(bytes.len(), rows);
                assert_eq!(counts.len(), groups);
                let mut expected_counts = vec![0u32; groups];
                for (i, &g) in numbers.iter().enumerate() {
                    assert_eq!(bytes[i], g as u8);
                    expected_counts[g as usize] += 1;
                }
                assert_eq!(counts, expected_counts.as_slice());
            }
        }

        // <= 6 groups stay on `Clusters` (list_rows), not `Tally`.
        let few: Vec<u32> = (0..BATCH_ROWS).map(|_| rng.random_range(0..6)).collect();
        assert_eq!(
            clusters
                .find(tally_calls, Sel::All(BATCH_ROWS), &few, 6)
                .unwrap(),
            clusters::Way::Clusters
        );
        assert!(clusters.tally().is_none());

        // > 64 groups do not choose `Tally`.
        let many: Vec<u32> = (0..BATCH_ROWS).map(|_| rng.random_range(0..65)).collect();
        assert_ne!(
            clusters
                .find(tally_calls, Sel::All(BATCH_ROWS), &many, 65)
                .unwrap(),
            clusters::Way::Tally
        );

        // Long sorted runs stay on `Way::Runs`.
        let runs: Vec<u32> = (0..BATCH_ROWS as u32).map(|r| r / 128).collect();
        assert_eq!(
            clusters
                .find(tally_calls, Sel::All(BATCH_ROWS), &runs, 16)
                .unwrap(),
            clusters::Way::Runs
        );

        // Filtered selections (`Sel::Rows`) do not choose `Way::Tally`.
        let sel_rows: Vec<u32> = (0..1024).map(|i| i * 2).collect();
        let rand16: Vec<u32> = (0..BATCH_ROWS).map(|_| rng.random_range(0..16)).collect();
        assert_ne!(
            clusters
                .find(tally_calls, Sel::Rows(&sel_rows), &rand16, 16)
                .unwrap(),
            clusters::Way::Tally
        );

        // Out-of-range group number (`>= groups`) returns an error.
        let mut bad = vec![0u32; 64];
        bad[37] = 16;
        assert!(clusters.find(tally_calls, Sel::All(64), &bad, 16).is_err());

        // `Renew::renew` resets `tally_groups`, `is_moved`, and `rows` so stale state never leaks.
        assert_eq!(
            clusters
                .find(tally_calls, Sel::All(BATCH_ROWS), &rand16, 16)
                .unwrap(),
            clusters::Way::Tally
        );
        assert!(clusters.tally().is_some());
        crate::kernel::lists::Renew::renew(
            &mut clusters,
            &mut crate::kernel::lists::Excess::new(0),
        );
        assert!(clusters.tally().is_none());
        assert!(matches!(clusters.others(Sel::All(16)), Sel::All(16)));
    }
}
