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

//! A query that reaches its memory limit in the middle of a join.

use super::hash::{random_case, Way, KINDS};
use super::table::{join_of, numbered};
use super::*;
use crate::kernel::hash::hash_word;
use crate::kernel::join::{Build, BuildDriver, ProbeDriver};
use crate::kernel::lists::{Excess, Renew};
use rand::SeedableRng;
use std::sync::Arc;

/// The most calls for memory of an execution of few rows whose objects are there: for the rows, as
/// the driver collects them and as the table has them, for the index, and for their lists of blocks.
const CALLS_FOR_ROWS: usize = 6;

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    for kind in KINDS {
        for keys in [&[SqlType::INT][..], &[SqlType::VARCHAR, SqlType::SYMBOL]] {
            let case = random_case(kind, keys, 700, &mut rng);
            let seed = rng.random();
            let way = Way { drivers: 2, ..Way::SERIAL };
            breach_everywhere(|tas| {
                let mut rng = StdRng::seed_from_u64(seed);
                case.run(way, &mut rng, tas).map(|_| ())
            });
        }
    }
}

/// A join makes its objects once and then runs without them, but for what holds the rows. They
/// free as much as the caller says was too much.
#[test]
fn a_renewed_join_keeps_its_memory() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let rows = |step: i64| numbered(SqlType::LONG, (0..100).map(|at| at * step * 1_000_003));
    for kind in KINDS {
        let case = join_of(kind, SqlType::LONG, rows(1), rows(2));
        let [probing, building] =
            [&case.probe, &case.build].map(|side| side.batch(&side.rows, &mut rng));
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let spec = case.spec(allocator).unwrap();
        let mut build = Build::new(Arc::clone(&spec), 0, 0, allocator).unwrap();
        let mut builder = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut probe = ProbeDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut output = RowBatch::new(allocator);
        // runs an execution, and returns the calls for memory and the bytes that it leaves
        let mut execute = |excess| {
            let calls = || tas.malloc_count() + tas.realloc_count();
            let before = calls();
            // SAFETY: the batches are there.
            unsafe {
                let by = build.partitioning();
                assert!(builder.push(by, &building.descs, 100, &[0, 0]).unwrap());
                build.finish(&mut builder).unwrap();
                assert_eq!(build.next_round(&[0, 0], 1).unwrap(), 0);
                probe.begin(&build, &probing.descs, 100).unwrap();
                while probe.next(&build, None, usize::MAX, &mut output).unwrap()
                    != Progress::NeedsInput
                {}
            }
            let taken = calls() - before;
            let mut excess = Excess::new(excess);
            build.renew(0, &mut excess).unwrap();
            builder.renew(&mut build, &mut excess);
            probe.renew(&mut excess);
            output.renew(&mut excess);
            (taken, tas.rss_mem_used())
        };
        execute(0);
        let (_, kept) = execute(0);
        let (taken, left) = execute(0);
        assert!(taken <= CALLS_FOR_ROWS, "{kind:?}: {taken}");
        assert_eq!(left, kept, "{kind:?}");
        assert!(execute(1).1 < kept, "{kind:?}");
        let (_, least) = execute(usize::MAX);
        assert!(least < 8 << 10, "{kind:?}: {least} of {kept}");
        assert!(execute(0).0 > taken, "{kind:?}");
    }
}

/// The driver of a probe and the batch of its output swap lists. When only one of them stays for
/// the next query, no list of the other one charges that any more.
#[test]
fn a_renewed_probe_and_its_output_have_memory_of_their_own() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let rows = |step: i64| numbered(SqlType::LONG, (0..100).map(|at| at * step * 1_000_003));
    for (kind, is_probe_kept) in KINDS
        .into_iter()
        .flat_map(|kind| [(kind, false), (kind, true)])
    {
        let case = join_of(kind, SqlType::LONG, rows(1), rows(2));
        let probing = case.probe.batch(&case.probe.rows, &mut rng);
        case.with_build(Way::SERIAL, &mut rng, |_, build| {
            let (query, kept) = (TestAllocatorState::new(), TestAllocatorState::new());
            let (own, other) = if is_probe_kept {
                (&kept, &query)
            } else {
                (&query, &kept)
            };
            let spec = case.spec(&own.allocator()).unwrap();
            let mut probe = ProbeDriver::new(spec, &own.allocator()).unwrap();
            let mut output = RowBatch::new(&other.allocator());
            for _ in 0..3 {
                // SAFETY: the batch and the build are there.
                unsafe {
                    probe.begin(build, &probing.descs, 100).unwrap();
                    while probe.next(build, None, usize::MAX, &mut output).unwrap()
                        != Progress::NeedsInput
                    {}
                }
            }
            if is_probe_kept {
                drop(output);
                probe.renew(&mut Excess::new(0));
            } else {
                drop(probe);
                output.renew(&mut Excess::new(0));
            }
            assert_eq!(query.rss_mem_used(), 0, "{kind:?}, {is_probe_kept}");
        });
        probing.end();
    }
}

/// The rows of the build of [`numbers_within`], and a step of its limits: a sixteenth of the memory
/// of the rows, three words each.
const ROWS: usize = 70_000;
const STEP: usize = ROWS * 24 / 16;

/// Builds a table of rows with `keys` and at most `limit` bytes, and returns the numbers of its rows,
/// which it can have when the join defers the columns of the build. Every call gives the drivers the
/// same batches.
fn numbers_within(
    way: Way,
    seed: u64,
    keys: &[i64],
    deferred: Option<usize>,
    limit: usize,
) -> KernelResult<Option<u32>> {
    let build = numbered(SqlType::LONG, keys.iter().copied());
    let mut case = join_of(JoinKind::INNER, SqlType::LONG, vec![], build);
    case.deferred = deferred;
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(limit);
    let mut rng = StdRng::seed_from_u64(seed);
    case.try_build(way, &mut rng, &tas, |_, build| build.row_numbers())?
}

/// The rows of a build have numbers when they lie in one piece of memory, which takes more at once
/// than the partitions on their own. A limit that allows these does not fail for the numbers, also
/// when one driver collected the rows that all of them lay out.
#[test]
fn numbers_need_no_higher_memory_limit() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let seed = rng.random();
    let keys: Vec<i64> = (0..ROWS as i64).map(|at| at * 1_000_003).collect();
    for (drivers, collectors) in [(2, 2), (4, 1), (14, 1)] {
        // the fewest partitions of a build that has some, and so the largest ones
        let way = Way {
            drivers,
            collectors,
            expected_rows: 1,
            ..Way::SERIAL
        };
        let mut limits = (1..).map(|at| at * STEP);
        let least = limits.find(|&limit| numbers_within(way, seed, &keys, None, limit).is_ok());
        // a specification with deferred columns has a list more
        let least = least.unwrap() + 1_024;
        let limits = (least..).step_by(STEP / 2);
        let has_numbers = |&limit: &usize| {
            let numbers = numbers_within(way, seed, &keys, Some(2), limit);
            numbers
                .unwrap_or_else(|_| panic!("{drivers}: {least} {limit}"))
                .is_some()
        };
        // twice the memory of the rows, and more
        assert_eq!(limits.take(64).filter(has_numbers).take(8).count(), 8);
    }
}

/// Even when a single driver collected every row, laying out partitions in one block reserves
/// scratch room for all drivers that merge them, not only the collecting drivers.
#[test]
fn numbers_reserve_memory_for_every_merging_driver() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let seed = rng.random();
    let keys: Vec<i64> = (0..ROWS as i64).map(|at| at * 1_000_003).collect();
    let least_with_numbers = |drivers| {
        let way = Way {
            drivers,
            collectors: 1,
            expected_rows: 1,
            ..Way::SERIAL
        };
        (1..)
            .map(|at| at * (STEP / 4))
            .find(|&limit| {
                matches!(
                    numbers_within(way, seed, &keys, Some(2), limit),
                    Ok(Some(_))
                )
            })
            .unwrap()
    };
    let one = least_with_numbers(1);
    let many = least_with_numbers(14);
    let expected = 13 * (ROWS / 64) * size_of::<(u64, (u64, u32))>();
    assert!(
        many >= one + expected - STEP / 2,
        "1 driver={one}, 14 drivers={many}, expected delta>={expected}"
    );
    assert!(
        many <= one + 2 * expected + STEP,
        "1 driver={one}, 14 drivers={many}, expected delta<={}",
        2 * expected
    );
}

/// The rows of a slot that a task sorts need memory which the plan of the build does not know of.
/// Still a limit that allows the partitions does not fail for the numbers, which rows with one key
/// do not get.
#[test]
fn a_long_slot_needs_no_higher_memory_limit() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let seed = rng.random();
    // the two keys whose hashes are the closest share a slot
    let mut keys: Vec<i64> = (0..ROWS as i64).map(|at| at * 1_000_003).collect();
    keys.sort_unstable_by_key(|&key| hash_word(key as u64));
    let far = |pair: &&[i64]| hash_word(pair[1] as u64) - hash_word(pair[0] as u64);
    let &[many, one] = keys.windows(2).min_by_key(far).unwrap() else {
        panic!("a pair");
    };
    // and their rows do not come in the order of the keys
    let long = [[many; ROWS / 4].as_slice(), &[one], &[many; ROWS / 4]].concat();
    keys.retain(|&key| key != many && key != one);
    keys.truncate(ROWS / 2);
    keys.extend(long);
    let way = Way { expected_rows: 1, ..Way::SERIAL };
    let within = |deferred, limit| numbers_within(way, seed, &keys, deferred, limit);
    let mut limits = (1..).map(|at| at * STEP);
    let least = limits.find(|&limit| within(None, limit).is_ok());
    let least = least.unwrap() + 1_024;
    for limit in (least..).step_by(STEP / 2).take(24) {
        let numbers = within(Some(2), limit);
        assert_eq!(numbers.unwrap_or_else(|_| panic!("{least} {limit}")), None);
    }
}

#[test]
fn wide_linked_build_breach_leaves_nothing_behind() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let probe_types = vec![SqlType::LONG, SqlType::INT];
    let mut build_types = vec![SqlType::LONG, SqlType::VARCHAR];
    for _ in 0..16 {
        build_types.push(SqlType::LONG);
    }
    let probe_rows: Vec<Row> = (0..200u64)
        .map(|i| {
            vec![
                value(SqlType::LONG, i * 1_000_003, true),
                value(SqlType::INT, i, false),
            ]
        })
        .collect();
    let build_rows: Vec<Row> = (0..200u64)
        .map(|i| {
            let mut row = Vec::with_capacity(build_types.len());
            row.push(value(SqlType::LONG, i * 1_000_003, true));
            row.push(value(SqlType::VARCHAR, i, false));
            for c in 0..16u64 {
                row.push(value(SqlType::LONG, i + c, false));
            }
            row
        })
        .collect();
    let case = super::hash::HashCase {
        kind: JoinKind::Pairs { keeps_probe: true, keeps_build: true },
        keys: vec![crate::kernel::join::KeyColumn {
            ty: SqlType::LONG,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }],
        probe: Relation::new(probe_types, probe_rows, 1, &mut rng),
        build: Relation::new(build_types.clone(), build_rows, 2, &mut rng),
        stored: (0..build_types.len() as u32).collect(),
        output: (0..build_types.len() as u32).collect(),
        deferred: None,
        numbers_near_keys: false,
        residual: None,
        extension: crate::kernel::join::Extension::ByKeys,
        is_marked: false,
        is_counting: false,
        has_extremes: false,
    };
    let seed = rng.random();
    let way = Way { drivers: 2, ..Way::SERIAL };
    breach_everywhere(|tas| {
        let mut rng = StdRng::seed_from_u64(seed);
        case.run(way, &mut rng, tas).map(|_| ())
    });
}

#[test]
fn parallel_free_parts_covers_hashed_ordered_and_set_builds_and_renews_cleanly() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    // 1) Hashed multi-partition build (sparse keys force Index::Hashed + 64 partitions),
    //    2) Ordered build (dense keys with INNER join force Index::Ordered),
    //    3) KeySet build (dense keys with SEMI join force Index::Set).
    let cases = [
        (
            "hashed",
            JoinKind::INNER,
            numbered(SqlType::LONG, (0..ROWS as i64).map(|i| i * 1_000_003)),
        ),
        (
            "ordered",
            JoinKind::INNER,
            numbered(SqlType::LONG, 0..ROWS as i64),
        ),
        (
            "set",
            JoinKind::Semi,
            numbered(SqlType::LONG, 0..ROWS as i64),
        ),
    ];

    for (label, kind, rows) in cases {
        let case = join_of(kind, SqlType::LONG, vec![], rows);
        let building = case.build.batch(&case.build.rows, &mut rng);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let spec = case.spec(allocator).unwrap();
        let mut build = Build::new(Arc::clone(&spec), ROWS as u64, 0, allocator).unwrap();

        // Before completion, free_parts and part_bytes report 0.
        assert_eq!(build.free_parts(), 0, "{label}");
        assert_eq!(build.part_bytes(), 0, "{label}");

        // Collect with 4 drivers and complete all merge rounds.
        let driver_count = 4usize;
        let mut drivers: Vec<_> = (0..driver_count)
            .map(|_| BuildDriver::new(Arc::clone(&spec), allocator).unwrap())
            .collect();
        let chunk = ROWS / driver_count;
        let by = build.partitioning();
        for (i, driver) in drivers.iter_mut().enumerate() {
            let from = i * chunk;
            let len = if i + 1 == driver_count {
                ROWS - from
            } else {
                chunk
            };
            let slice = case
                .build
                .batch(&case.build.rows[from..from + len], &mut rng);
            // SAFETY: `slice.descs` stays valid for `push`.
            assert!(unsafe { driver.push(by, &slice.descs, len, &[0, 0]) }.unwrap());
            slice.end();
            build.finish(driver).unwrap();
        }
        loop {
            // SAFETY: no SYMBOL columns; empty dictionaries.
            let tasks = unsafe { build.next_round(&[0, 0], driver_count) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                build
                    .merge(&mut drivers[task % driver_count], task)
                    .unwrap();
            }
        }

        let parts = build.free_parts();
        let bytes_before = build.part_bytes();
        assert!(parts > driver_count, "{label}: parts={parts}");
        assert!(bytes_before > 0, "{label}: bytes_before={bytes_before}");
        // Out-of-range part index must return an error.
        // SAFETY: `parts` is out of range.
        assert!(unsafe { build.free_part(parts) }.is_err(), "{label}");

        // Free all parts concurrently across 4 threads.
        let next = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..driver_count {
                let build_ref = &build;
                let next_ref = &next;
                scope.spawn(move || loop {
                    let part = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if part >= parts {
                        break;
                    }
                    // SAFETY: all probes ended and each thread takes distinct `part` indices.
                    unsafe { build_ref.free_part(part) }.unwrap();
                });
            }
        });
        assert_eq!(build.part_bytes(), 0, "{label}");

        // Idempotent second call on part 0 must succeed.
        // SAFETY: no concurrent readers.
        unsafe { build.free_part(0) }.unwrap();

        // Renew after parallel free and run a second build to prove clean reuse.
        let mut excess = Excess::new(usize::MAX);
        build.renew(0, &mut excess).unwrap();
        drivers[0].renew(&mut build, &mut excess);
        drivers.truncate(1);
        assert_eq!(build.free_parts(), 0, "{label}");
        // SAFETY: `building.descs` stays live for `push`.
        unsafe {
            assert!(drivers[0]
                .push(build.partitioning(), &building.descs, 100, &[0, 0])
                .unwrap());
            build.finish(&mut drivers[0]).unwrap();
            while build.next_round(&[0, 0], 1).unwrap() > 0 {}
        }
        assert_eq!(build.rows().unwrap(), 100, "{label}");

        drop((drivers, build, spec));
        building.end();
        assert_eq!(tas.rss_mem_used(), 0, "{label}");
    }
}

/// Under a tight query memory limit, laying out an `Index::Ordered` build must fall back cleanly
/// to recomputing places (`cached = None`) rather than OOMing on the optional 4-byte/row place cache.
#[test]
fn ordered_build_tight_memory_falls_back_without_place_cache() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let seed = rng.random();
    let n_rows = 40_000usize;
    let probe_rows = numbered(SqlType::LONG, (0..2_000i64).map(|i| i * 19));
    let build_rows = numbered(SqlType::LONG, 0..n_rows as i64);
    let case = join_of(JoinKind::INNER, SqlType::LONG, probe_rows, build_rows);
    let way = Way {
        drivers: 1,
        expected_rows: n_rows as u64,
        ..Way::SERIAL
    };

    // Find the exact minimum memory limit where the ordered build succeeds and verify probing
    // against it produces the exact oracle result with zero leaked memory.
    let probe_limit = |limit: usize| -> KernelResult<bool> {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let mut r = StdRng::seed_from_u64(seed);
        let ok = case.try_build(way, &mut r, &tas, |_, build| {
            KernelResult::Ok(build.rows()? == n_rows)
        })??;
        assert_eq!(tas.rss_mem_used(), 0);
        Ok(ok)
    };
    let mut lo = 0usize;
    let mut hi = 4 * 1024 * 1024;
    assert!(
        probe_limit(hi).unwrap(),
        "expected ordered build to fit within 4 MiB"
    );
    while hi - lo > 4_096 {
        let mid = lo + (hi - lo) / 2;
        if probe_limit(mid).is_ok() {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    // Verify the build succeeds cleanly at the tightest limit (where the 4B/row place cache of
    // ~160 KiB does not fit in headroom, forcing the uncached fallback) AND produces exact join rows.
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(hi + 16_384);
    let mut r = StdRng::seed_from_u64(seed);
    let joined = case.run(way, &mut r, &tas).unwrap();
    assert_eq!(joined.rows.len(), 2_000);
    assert_eq!(tas.rss_mem_used(), 0);
}
