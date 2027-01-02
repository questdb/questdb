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

//! What one call of a probe does: how many rows it returns, and how far it goes.

use super::hash::Way;
use super::table::join_of;
use super::*;
use crate::kernel::join::{Build, Extension, ProbeDriver, ResidualReads};
use rand::SeedableRng;

fn seeded() -> StdRng {
    StdRng::seed_from_u64(crate::kernel::test_seed())
}

const RIGHT: JoinKind = JoinKind::Pairs { keeps_probe: false, keeps_build: true };

/// The progress and the rows of each call for the next batch.
fn calls_of(
    driver: &mut ProbeDriver,
    build: &Build,
    relation: &Relation,
    residual: Residual,
    rng: &mut StdRng,
) -> Vec<(Progress, usize)> {
    let own = TestAllocatorState::new();
    let mut state = residual.state(&own).unwrap();
    let batch = relation.batch(&relation.rows, rng);
    let mut output = RowBatch::new(&own.allocator());
    let mut calls = vec![];
    // SAFETY: the batch outlives its probe, in this block.
    unsafe {
        driver
            .begin(build, &batch.descs, relation.rows.len())
            .unwrap();
        while calls
            .last()
            .is_none_or(|&(progress, _)| progress != Progress::NeedsInput)
        {
            let progress = driver
                .next(build, Some(&mut state), usize::MAX, &mut output)
                .unwrap();
            calls.push((progress, output.rows()));
        }
    }
    batch.end();
    calls
}

/// A residual that few of many pairs pass leaves no small batches to the next steps.
#[test]
fn a_selective_residual_fills_the_output() {
    let mut rng = seeded();
    for kind in [
        JoinKind::INNER,
        RIGHT,
        JoinKind::Pairs { keeps_probe: true, keeps_build: false },
    ] {
        // of the 1,000 rows of each key the last 10 pass
        let probe = (0..2_048).map(|at| vec![long(at % 4), long(989)]).collect();
        let build = (0..4_000)
            .map(|at| vec![long(at % 4), long(at / 4)])
            .collect();
        let mut case = join_of(kind, SqlType::LONG, probe, build);
        let residual = Residual::new(Some(1), Some(1), 0);
        case.residual = Some(residual);
        case.check(Way::SERIAL, &mut rng);
        let sizes = case.with_build(Way::SERIAL, &mut seeded(), |_, build| {
            let tas = TestAllocatorState::new();
            let spec = case.spec(&tas.allocator()).unwrap();
            let mut driver = ProbeDriver::new(spec, &tas.allocator()).unwrap();
            let calls = calls_of(&mut driver, build, &case.probe, residual, &mut rng);
            let rows = calls.into_iter().map(|(_, rows)| rows);
            rows.filter(|&rows| rows > 0).collect::<Vec<_>>()
        });
        assert_eq!(sizes.iter().sum::<usize>(), 20_480);
        let (_, full) = sizes.split_last().unwrap();
        assert!(
            full.iter().all(|&rows| rows >= BATCH_ROWS / 4 * 3),
            "{kind:?} {sizes:?}"
        );
    }
}

/// The pairs that a driver tests until it returns rows of `relation`, whose consumer has enough
/// with `wanted`.
fn pairs_tested(
    driver: &mut ProbeDriver,
    build: &Build,
    relation: &Relation,
    residual: Residual,
    wanted: usize,
    rng: &mut StdRng,
) -> usize {
    let tas = TestAllocatorState::new();
    let batch = relation.batch(&relation.rows, rng);
    let mut output = RowBatch::new(&tas.allocator());
    let mut tested = 0;
    // SAFETY: the batch outlives its probe, in this block.
    unsafe {
        driver
            .begin(build, &batch.descs, relation.rows.len())
            .unwrap();
        while output.rows() == 0 {
            let progress = driver.next(build, None, wanted, &mut output).unwrap();
            if progress == Progress::Evaluate {
                tested += driver.pairs().rows();
                let (passing, errors) = residual.evaluate(driver.pairs());
                driver.resolve(build, &passing, &errors).unwrap();
            }
        }
    }
    batch.end();
    tested
}

/// A driver tests no more pairs for a consumer that has enough with the rows it found, as that
/// of a LIMIT.
#[test]
fn a_driver_that_has_enough_tests_no_more_pairs() {
    const KEY_ROWS: usize = 20_000;
    let mut rng = seeded();
    for kind in [JoinKind::INNER, RIGHT] {
        // a pair in 10,000 passes, the last two of each probing row
        let last = KEY_ROWS as i64 - 3;
        let probe = vec![vec![long(1), long(last)]; BATCH_ROWS];
        let build = (0..KEY_ROWS as i64).map(|at| vec![long(1), long(at)]);
        let mut case = join_of(kind, SqlType::LONG, probe, build.collect());
        let residual = Residual::new(Some(1), Some(1), 0);
        case.residual = Some(residual);
        case.with_build(Way::SERIAL, &mut seeded(), |_, build| {
            let tas = TestAllocatorState::new();
            let spec = case.spec(&tas.allocator()).unwrap();
            let mut driver = ProbeDriver::new(spec, &tas.allocator()).unwrap();
            let mut tested = |wanted: usize| {
                pairs_tested(&mut driver, build, &case.probe, residual, wanted, &mut rng)
            };
            for (wanted, rows) in [(0, 1), (1, 1), (2, 1), (10, 5)] {
                let pairs = tested(wanted);
                let least = rows * KEY_ROWS - 1;
                assert!(
                    (least..least + 2 * BATCH_ROWS).contains(&pairs),
                    "{wanted}: {pairs}"
                );
            }
            // others wait, but not for as many as a full batch needs
            assert!((500_000..1_200_000).contains(&tested(usize::MAX)));
        });
    }
}

/// A residual that takes long tests the pairs of a proposal over many calls, whatever rows the
/// join returns.
#[test]
fn a_slow_residual_ends_its_call() {
    let mut rng = seeded();
    let kinds = [
        JoinKind::INNER,
        RIGHT,
        JoinKind::Pairs { keeps_probe: true, keeps_build: true },
        JoinKind::Semi,
        JoinKind::Anti,
        JoinKind::BuildSemi,
        JoinKind::BuildAnti,
    ];
    for kind in kinds {
        let probe = (0..40).map(|at| vec![long(at % 5), long(at % 7)]).collect();
        let build = (0..30).map(|at| vec![long(at % 6), long(at % 9)]).collect();
        let mut case = join_of(kind, SqlType::LONG, probe, build);
        let residual = Residual {
            is_slow: true,
            ..Residual::new(Some(1), Some(1), 0)
        };
        case.residual = Some(residual);
        case.check(Way::SERIAL, &mut rng);
        let calls = case.with_build(Way::SERIAL, &mut seeded(), |_, build| {
            let tas = TestAllocatorState::new();
            let spec = case.spec(&tas.allocator()).unwrap();
            let mut driver = ProbeDriver::new(spec, &tas.allocator()).unwrap();
            calls_of(&mut driver, build, &case.probe, residual, &mut rng)
        });
        let open = calls.iter().filter(|call| **call == (Progress::NotDone, 0));
        assert!(open.count() >= 10, "{kind:?} {calls:?}");
    }
}

/// A driver passes over the build rows with a NULL key that matched once, a bounded number of
/// them per call. Later batches do not look at them.
#[test]
fn a_batch_passes_over_null_keys_that_matched() {
    const ROWS: usize = 40_000;
    let mut rng = seeded();
    let null = null_of(SqlType::LONG);
    let build = vec![vec![null, long(7)]; ROWS];
    let probe = vec![vec![long(1), long(3)]];
    let mut case = join_of(RIGHT, SqlType::LONG, probe, build);
    let residual = Residual::new(Some(1), Some(1), 0);
    case.residual = Some(residual);
    case.extension = Extension::ByResidual(ResidualReads::Both);
    case.with_build(Way::SERIAL, &mut seeded(), |_, build| {
        let tas = TestAllocatorState::new();
        let spec = case.spec(&tas.allocator()).unwrap();
        let new_driver = || ProbeDriver::new(spec.clone(), &tas.allocator()).unwrap();
        let (mut first, mut second) = (new_driver(), new_driver());
        let mut calls =
            |driver: &mut ProbeDriver| calls_of(driver, build, &case.probe, residual, &mut rng);
        // each row takes a pair of its own
        assert!(calls(&mut first).len() > ROWS / 8);
        for driver in [&mut first, &mut second] {
            let steps = calls(driver);
            assert!((3..=6).contains(&steps.len()), "{steps:?}");
            assert_eq!(calls(driver), [(Progress::NeedsInput, 0)]);
        }
    });
}

/// For `Extension::ByResidual` (`LEFT`, `RIGHT`, `FULL`), `(null_probe, null_build)` pairs MUST
/// be evaluated strictly once (never in both `Stage::Extend` and `Stage::Test`, nor in both
/// `Stage::Test` and `Stage::MatchNullKey`), so volatile residuals like `rnd_boolean()` never
/// silently drop rows.
#[test]
fn implied_key_outer_join_evaluates_null_key_pairs_strictly_once_under_volatile_residual() {
    use crate::kernel::join::BuildReader;
    use std::collections::HashSet;

    const LEFT: JoinKind = JoinKind::Pairs { keeps_probe: true, keeps_build: false };
    const FULL: JoinKind = JoinKind::Pairs { keeps_probe: true, keeps_build: true };

    for kind in [LEFT, RIGHT, FULL] {
        for is_limited in [false, true] {
            // 1. Pure NULL-key sides (100 x 1 for LEFT/FULL, 1 x 100 for RIGHT) with a volatile
            //    alternating residual (true, false, true, false, ...):
            //    - Every `(probe_id, build_id)` pair MUST be evaluated strictly once!
            //    - LEFT & RIGHT MUST emit exactly 100 rows; FULL MUST emit >= 100 rows!
            let null = null_of(SqlType::LONG);
            let (probe_rows, build_rows) = if kind == RIGHT {
                (
                    vec![vec![null.clone(), long(0)]],
                    (0..100).map(|i| vec![null.clone(), long(i)]).collect(),
                )
            } else {
                (
                    (0..100).map(|i| vec![null.clone(), long(i)]).collect(),
                    vec![vec![null.clone(), long(0)]],
                )
            };
            let mut case = join_of(kind, SqlType::LONG, probe_rows, build_rows);
            case.keys[0].is_null_equal = true;
            case.residual = Some(Residual::new(Some(1), Some(1), 0));
            case.extension = Extension::ByResidual(ResidualReads::Both);
            case.with_build(Way::SERIAL, &mut seeded(), |_, build| {
                let tas = TestAllocatorState::new();
                let spec = case.spec(&tas.allocator()).unwrap();
                let mut driver = ProbeDriver::new(spec.clone(), &tas.allocator()).unwrap();
                if is_limited {
                    driver.limit_tests();
                }
                let mut batch = RowBatch::new(&tas.allocator());
                let input = case.probe.batch(&case.probe.rows, &mut seeded());
                // SAFETY: `input.descs` live for the probe.
                unsafe { driver.begin(build, &input.descs, case.probe.rows.len()) }.unwrap();

                let mut seen_pairs: HashSet<(i64, i64)> = HashSet::new();
                let mut flip = 0usize;
                let mut emitted = 0usize;
                loop {
                    let progress =
                        unsafe { driver.next(build, None, usize::MAX, &mut batch) }.unwrap();
                    emitted += batch.rows();
                    match progress {
                        Progress::NeedsInput | Progress::DoneEarly => break,
                        Progress::HasOutput | Progress::NotDone => {}
                        Progress::Evaluate => {
                            let pairs = read(driver.pairs().columns(), driver.pairs().rows());
                            let mut passing = Vec::new();
                            for (at, pair) in pairs.iter().enumerate() {
                                let pid = as_long(&pair[0]).unwrap();
                                let bid = as_long(&pair[1]).unwrap();
                                assert!(
                                    seen_pairs.insert((pid, bid)),
                                    "duplicate residual eval for ({pid}, {bid}) kind={kind:?} limited={is_limited}"
                                );
                                // Volatile alternating outcome: 50% pass, 50% fail!
                                if flip.is_multiple_of(2) {
                                    passing.push(at as u32);
                                }
                                flip += 1;
                            }
                            unsafe { driver.resolve(build, &passing, &[]) }.unwrap();
                        }
                        Progress::Failed => panic!("unexpected failure"),
                    }
                }
                if kind.keeps_build() {
                    let mut reader = BuildReader::new(spec, &tas.allocator()).unwrap();
                    for unit in 0..build.units().unwrap() {
                        reader.begin(build, unit).unwrap();
                        loop {
                            let p = unsafe { reader.next(build, &mut batch) }.unwrap();
                            emitted += batch.rows();
                            if p == Progress::NeedsInput {
                                break;
                            }
                        }
                    }
                }
                input.end();
                assert_eq!(
                    seen_pairs.len(),
                    100,
                    "expected exactly 100 unique pair evaluations, kind={kind:?} limited={is_limited}"
                );
                if kind == FULL {
                    assert!(
                        emitted >= 100,
                        "FULL join dropped rows: emitted={emitted} limited={is_limited}"
                    );
                } else {
                    assert_eq!(
                        emitted, 100,
                        "dropped rows for kind={kind:?} limited={is_limited}"
                    );
                }
            });

            // 2. Mixed NULL-key and non-NULL-key rows on BOTH sides: verify ZERO duplicate
            //    `(probe_id, build_id)` evaluations across Stage::Extend, Stage::Test, and
            //    Stage::MatchNullKey!
            let probe_mixed = vec![
                vec![null.clone(), long(0)],
                vec![long(10), long(1)],
                vec![null.clone(), long(2)],
                vec![long(20), long(3)],
            ];
            let build_mixed = vec![
                vec![null.clone(), long(100)],
                vec![long(10), long(101)],
                vec![null.clone(), long(102)],
                vec![long(30), long(103)],
            ];
            let mut case_mix = join_of(kind, SqlType::LONG, probe_mixed, build_mixed);
            case_mix.keys[0].is_null_equal = true;
            case_mix.residual = Some(Residual::new(Some(1), Some(1), 0));
            case_mix.extension = Extension::ByResidual(ResidualReads::Both);
            case_mix.with_build(Way::SERIAL, &mut seeded(), |_, build| {
                let tas = TestAllocatorState::new();
                let spec = case_mix.spec(&tas.allocator()).unwrap();
                let mut driver = ProbeDriver::new(spec, &tas.allocator()).unwrap();
                if is_limited {
                    driver.limit_tests();
                }
                let mut batch = RowBatch::new(&tas.allocator());
                let input = case_mix.probe.batch(&case_mix.probe.rows, &mut seeded());
                unsafe { driver.begin(build, &input.descs, case_mix.probe.rows.len()) }.unwrap();

                let mut seen_pairs: HashSet<(i64, i64)> = HashSet::new();
                loop {
                    let progress =
                        unsafe { driver.next(build, None, usize::MAX, &mut batch) }.unwrap();
                    match progress {
                        Progress::NeedsInput | Progress::DoneEarly => break,
                        Progress::HasOutput | Progress::NotDone => {}
                        Progress::Evaluate => {
                            let pairs = read(driver.pairs().columns(), driver.pairs().rows());
                            for pair in &pairs {
                                let pid = as_long(&pair[0]).unwrap();
                                let bid = as_long(&pair[1]).unwrap();
                                assert!(
                                    seen_pairs.insert((pid, bid)),
                                    "mixed: duplicate eval for ({pid}, {bid}) kind={kind:?} limited={is_limited}"
                                );
                            }
                            // All fail so every stage runs to completion and tries all candidates!
                            unsafe { driver.resolve(build, &[], &[]) }.unwrap();
                        }
                        Progress::Failed => panic!("unexpected failure"),
                    }
                }
                input.end();
            });
        }
    }
}

/// Verifies `Build::next_round_with_maps_step` yields bounded `Ok(None)` (`NotDone`) quanta
/// on large multi-driver builds, resumes to exact probe results, and leaks zero bytes when
/// dropped or renewed mid-round.
#[test]
fn bounded_join_next_round_step_yields_resumes_and_drops_cleanly() {
    use crate::kernel::join::BuildDriver;
    use crate::kernel::lists::Excess;
    use std::sync::Arc;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    {
        let mut rng = seeded();
        let n_rows = 80_000i64;
        let build_rows: Vec<Row> = (0..n_rows).map(|i| vec![long(i), long(i * 3)]).collect();
        let probe_rows: Vec<Row> = (0..1_000i64).map(|i| vec![long(i * 79), long(i)]).collect();
        let case = join_of(JoinKind::INNER, SqlType::LONG, probe_rows, build_rows);
        let spec = case.spec(allocator).unwrap();
        let rel = &case.build;
        let half = rel.rows.len() / 2;
        let batch0 = rel.batch(&rel.rows[..half], &mut rng);
        let batch1 = rel.batch(&rel.rows[half..], &mut rng);
        let lasting = [0u8, 0u8];

        // 1. Mid-round drop: advance one step, then drop build without finishing -> zero leaks.
        {
            let build_drop = Build::new(Arc::clone(&spec), n_rows as u64, 0, allocator).unwrap();
            let mut bd0 = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
            let mut bd1 = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
            // SAFETY: batches live for push.
            unsafe {
                bd0.push(build_drop.partitioning(), &batch0.descs, half, &lasting)
                    .unwrap();
                bd1.push(
                    build_drop.partitioning(),
                    &batch1.descs,
                    rel.rows.len() - half,
                    &lasting,
                )
                .unwrap();
            }
            build_drop.finish(&mut bd0).unwrap();
            build_drop.finish(&mut bd1).unwrap();
            // SAFETY: no symbol dictionaries/maps needed for LONG keys.
            let _ = unsafe { build_drop.next_round_with_maps_step(&[], &[], 2) }.unwrap();
            drop((bd0, bd1, build_drop));
        }

        // 2. Full step-by-step resumption via `next_round_with_maps_step`.
        let mut build = Build::new(Arc::clone(&spec), n_rows as u64, 0, allocator).unwrap();
        let mut bd0 = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut bd1 = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
        // SAFETY: batches live for push.
        unsafe {
            bd0.push(build.partitioning(), &batch0.descs, half, &lasting)
                .unwrap();
            bd1.push(
                build.partitioning(),
                &batch1.descs,
                rel.rows.len() - half,
                &lasting,
            )
            .unwrap();
        }
        build.finish(&mut bd0).unwrap();
        build.finish(&mut bd1).unwrap();
        batch0.end();
        batch1.end();

        let mut saw_not_done = false;
        loop {
            // SAFETY: no symbol dictionaries/maps needed for LONG keys.
            match unsafe { build.next_round_with_maps_step(&[], &[], 2) }.unwrap() {
                None => saw_not_done = true,
                Some(0) => break,
                Some(tasks) => {
                    for task in 0..tasks {
                        build.merge(&mut bd0, task).unwrap();
                    }
                }
            }
        }
        assert!(
            saw_not_done,
            "expected at least one NotDone yield in join next_round_with_maps_step"
        );
        assert_eq!(build.rows().unwrap(), n_rows as usize);

        // Probe and confirm exact 1_000 matched rows.
        let mut probe = ProbeDriver::new(Arc::clone(&spec), allocator).unwrap();
        let p_batch = case.probe.batch(&case.probe.rows, &mut rng);
        let mut out = RowBatch::new(allocator);
        let mut matched = 0usize;
        // SAFETY: `p_batch` outlives probe.
        unsafe {
            probe
                .begin(&build, &p_batch.descs, case.probe.rows.len())
                .unwrap();
            loop {
                let progress = probe.next(&build, None, usize::MAX, &mut out).unwrap();
                matched += out.rows();
                if progress == Progress::NeedsInput || progress == Progress::DoneEarly {
                    break;
                }
            }
        }
        p_batch.end();
        assert_eq!(matched, 1_000);

        let mut excess = Excess::new(0);
        build.renew(0, &mut excess).unwrap();
        bd0.renew(&mut build, &mut excess);
        bd1.renew(&mut build, &mut excess);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
