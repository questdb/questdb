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

//! The join without an equality.

use super::hash::{random_rows, KINDS};
use super::*;
use crate::allocator::QdbAllocator;
use crate::kernel::join::block::{
    BlockDriver, BlockParts, BlockSpec, Side, SideDriver, SideReader, SideSpec,
};
use crate::kernel::join::PairColumn;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::Tier;
use crate::kernel::test_seed;
use rand::SeedableRng;
use std::sync::{Arc, Mutex};

/// A join of two relations whose first column is the LONG of the residual. The second
/// column of the probing side is a BOOLEAN.
struct BlockCase {
    kind: JoinKind,
    probe: Relation,
    build: Relation,
    output: Vec<u32>,
    residual: Option<Residual>,
    is_paired: bool,
    is_marked: bool,
    is_counting: bool,
    is_ordered: bool,
}

#[derive(Copy, Clone, Debug)]
struct Way {
    drivers: usize,
    has_threads: bool,
    is_lasting: bool,
    has_state: bool,
    /// As those of a hash join.
    wanted: usize,
    is_observed: bool,
    /// Whether the join runs twice, the second time with what the first one left.
    is_renewed: bool,
}

impl BlockCase {
    fn collect(
        relation: &Relation,
        is_marked: bool,
        way: Way,
        rng: &mut StdRng,
        kept: &Mutex<Vec<Passed<Batch>>>,
        allocator: &QdbAllocator,
    ) -> KernelResult<(Side, Vec<SideDriver>)> {
        let columns: Vec<_> = (0..).zip(relation.types.iter().copied()).collect();
        let spec = SideSpec::new(&columns, is_marked, allocator)?;
        let spec = Arc::try_new_in(spec, allocator.clone())?;
        let side = Side::new(Arc::clone(&spec), allocator);
        let mut drivers = vec![];
        for _ in 0..way.drivers {
            drivers.push(SideDriver::new(Arc::clone(&spec), allocator)?);
        }
        Self::fill(&side, &mut drivers, relation, way, rng, kept)?;
        Ok((side, drivers))
    }

    /// Has the drivers collect the rows of `relation` for the side, and ends it.
    fn fill(
        side: &Side,
        drivers: &mut [SideDriver],
        relation: &Relation,
        way: Way,
        rng: &mut StdRng,
        kept: &Mutex<Vec<Passed<Batch>>>,
    ) -> KernelResult<()> {
        let mut drivers: Vec<_> = drivers.iter_mut().map(|driver| (driver, vec![])).collect();
        for range in cut(relation.rows.len(), 5_000, rng) {
            let batch = relation.batch(&relation.rows[range.clone()], rng);
            let driver = rng.random_range(0..drivers.len());
            drivers[driver].1.push((batch, range.len()));
        }
        let lasting = vec![way.is_lasting as u8; relation.types.len()];
        for_each_driver(drivers, way.has_threads, |_, (driver, batches)| {
            for (batch, rows) in batches {
                // SAFETY: the batch is there for the call, and with `lasting` for longer.
                unsafe { driver.push(&batch.descs, rows, &lasting) }?;
                if way.is_lasting {
                    kept.lock().unwrap().push(Passed(batch));
                } else {
                    batch.end();
                }
            }
            side.finish(driver)
        })?;
        side.seal(&relation.symbols())?;
        assert_eq!(side.rows()?, relation.rows.len());
        Ok(())
    }

    fn run(&self, way: Way, rng: &mut StdRng, tas: &TestAllocatorState) -> KernelResult<Returned> {
        let allocator = &tas.allocator();
        let kept = Mutex::new(vec![]);
        let residual: Option<Vec<_>> = self.residual.map(|residual| {
            let probe = residual.probe.map(|at| PairColumn::Probe(at as u32));
            let build = residual.build.map(|at| PairColumn::Build(at as u32));
            probe.into_iter().chain(build).collect()
        });
        let parts = BlockParts {
            kind: self.kind,
            output: &self.output,
            residual: residual.as_deref(),
            paired: self.is_paired.then_some(1),
            is_marked: self.is_marked,
            is_counting: self.is_counting,
            is_ordered: self.is_ordered,
        };
        let spec = Arc::try_new_in(BlockSpec::new(parts, allocator)?, allocator.clone())?;
        let is_marked = self.kind.marks_build();
        let (mut build, mut builders) =
            Self::collect(&self.build, is_marked, way, rng, &kept, allocator)?;
        let mut drivers = vec![];
        for _ in 0..way.drivers {
            let mut driver = BlockDriver::new(Arc::clone(&spec), allocator)?;
            if way.is_observed && !way.has_state {
                driver.limit_tests();
            }
            drivers.push(driver);
        }
        let returned = self.execute(&build, &mut drivers, way, rng, allocator)?;
        if !way.is_renewed || returned.is_failed {
            return Ok(returned);
        }
        let mut excess = Excess::new([0, 1, 5_000, usize::MAX][rng.random_range(0..4)]);
        build.renew(&mut excess);
        builders
            .iter_mut()
            .for_each(|driver| driver.renew(&mut excess));
        drivers
            .iter_mut()
            .for_each(|driver| driver.renew(&mut excess));
        Self::fill(&build, &mut builders, &self.build, way, rng, &kept)?;
        self.execute(&build, &mut drivers, way, rng, allocator)
    }

    /// Joins the probing rows with a side, by `drivers`.
    fn execute(
        &self,
        build: &Side,
        drivers: &mut [BlockDriver],
        way: Way,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<Returned> {
        let mut units: Vec<(Batch, usize)> = vec![];
        for range in cut(self.probe.rows.len(), BATCH_ROWS, rng) {
            let mut batch = self.probe.batch(&self.probe.rows[range.clone()], rng);
            batch.add_row_ids(range.clone(), rng);
            units.push((batch, range.len()));
        }
        let units = Passed(Mutex::new(units));
        let returned = Mutex::new(Returned::default());
        let units = &units;
        for_each_driver(
            drivers.iter_mut().collect(),
            way.has_threads,
            |_, driver| {
                let own = TestAllocatorState::new();
                let residual = self.residual.filter(|_| way.has_state);
                let mut state = residual.and_then(|residual| residual.state(&own));
                let mut outputs = Outputs::new(allocator);
                loop {
                    let Some((batch, rows)) = units.0.lock().unwrap().pop() else {
                        returned.lock().unwrap().count += driver.take_count();
                        return Ok(());
                    };
                    let state = state.as_mut();
                    let wanted = way.wanted;
                    let (outputs, returned) = (&mut outputs, &returned);
                    if !self.join(
                        driver, &batch, rows, build, state, wanted, outputs, returned,
                    )? {
                        returned.lock().unwrap().is_failed = true;
                        return Ok(());
                    }
                }
            },
        )?;

        let mut returned = returned.into_inner().unwrap();
        if returned.is_failed {
            return Ok(returned);
        }
        if !self.kind.marks_build() {
            return Ok(returned);
        }
        let null_probe: Row = self.probe.types.iter().map(|&ty| null_of(ty)).collect();
        let wants_matched = self.kind == JoinKind::BuildSemi;
        let mut reader = SideReader::new(&self.output, wants_matched, allocator)?;
        let mut outputs = Outputs::new(allocator);
        for unit in 0..build.units()? {
            reader.read(build, unit, outputs.batch())?;
            let rows = outputs.take();
            returned.count += rows.len() as u64;
            for own in rows {
                let mut row = [null_probe.clone(), own].concat();
                if self.is_marked {
                    row.push(Some(vec![1]));
                }
                returned.rows.push(row);
            }
        }
        Ok(returned)
    }

    /// Joins one batch, and returns whether no row failed.
    #[allow(clippy::too_many_arguments)]
    fn join(
        &self,
        driver: &mut BlockDriver,
        batch: &Batch,
        rows: usize,
        build: &Side,
        mut state: Option<&mut State>,
        wanted: usize,
        outputs: &mut Outputs,
        returned: &Mutex<Returned>,
    ) -> KernelResult<bool> {
        // SAFETY: the batch and the side are there until the driver is done, in all calls.
        unsafe { driver.begin(build, &batch.descs, rows) }?;
        let mut last = -1;
        loop {
            let batch = outputs.batch();
            let progress = unsafe { driver.next(build, state.as_deref_mut(), wanted, batch) }?;
            assert_eq!(progress == Progress::Failed, batch.failure().is_some());
            if progress == Progress::Evaluate {
                // it waits for the test
                let again = unsafe { driver.next(build, None, wanted, batch) }?;
                assert_eq!((again, batch.rows()), (Progress::Evaluate, 0));
                let (passing, errors) = self.residual.unwrap().evaluate(driver.pairs());
                unsafe { driver.resolve(build, &passing, &errors) }?;
                continue;
            }
            if progress == Progress::Failed {
                return Ok(false);
            }
            let mut rows = outputs.take();
            let columns = self.probe.types.len();
            for row in &mut rows {
                let at = as_long(&row.remove(columns)).unwrap();
                assert_eq!(row[..columns], self.probe.rows[at as usize]);
                assert!(!self.is_ordered || at >= last, "{at} after {last}");
                last = at;
            }
            returned.lock().unwrap().rows.extend(rows);
            if progress == Progress::NeedsInput {
                outputs.end();
                return Ok(true);
            }
        }
    }

    fn expected(&self) -> Expected {
        let test = |probe: &Row, build: &Row| match self.residual {
            Some(residual) => residual.of_rows(probe, build),
            None => Verdict::Passes,
        };
        let meets_none = |i: usize| self.is_paired && self.probe.rows[i][1] == Some(vec![0]);
        let fails = |i: usize| self.is_paired && is_failed(&self.probe.rows[i][1]);
        let candidates = |i: usize| -> Vec<usize> {
            let is_paired = !meets_none(i) && !fails(i);
            (0..self.build.rows.len()).filter(|_| is_paired).collect()
        };
        let (keeps_probe, keeps_build) = match self.kind {
            JoinKind::Pairs { keeps_probe, keeps_build } => (keeps_probe, keeps_build),
            _ => (false, false),
        };
        let output = self.output.iter();
        NestedLoop {
            kind: self.kind,
            probe: &self.probe,
            build: &self.build,
            output: output
                .map(|&at| (at as usize, self.build.types[at as usize]))
                .collect(),
            is_marked: self.is_marked,
            returns_probe: &|i| keeps_probe || meets_none(i),
            returns_build: &|_| keeps_build,
            fails: &fails,
        }
        .run(&candidates, &test)
    }

    fn check(&self, way: Way, rng: &mut StdRng) {
        let tas = TestAllocatorState::new();
        let returned = self
            .run(way, rng, &tas)
            .unwrap_or_else(|e| panic!("{}", e.message()));
        let sizes = (self.probe.rows.len(), self.build.rows.len());
        let what = format!(
            "{:?}, paired {}, ordered {}, {way:?}, {:?}, rows {sizes:?}",
            self.kind, self.is_paired, self.is_ordered, self.residual
        );
        check(returned, self.expected(), self.is_counting, &what);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// A join that `rng` picks but for its kind.
fn random_case(
    kind: JoinKind,
    probe_rows: usize,
    build_rows: usize,
    rng: &mut StdRng,
) -> BlockCase {
    let all = types();
    let mut probe_types = vec![SqlType::LONG, SqlType::BOOLEAN];
    let mut build_types = vec![SqlType::LONG];
    for types in [&mut probe_types, &mut build_types] {
        for _ in 0..rng.random_range(0..3) {
            types.push(all[rng.random_range(0..all.len())]);
        }
    }
    let domain = [4, 200, 100_000][rng.random_range(0..3)];
    let mut probe = random_rows(&probe_types, 1, probe_rows, domain, false, rng);
    let mut build = random_rows(&build_types, 1, build_rows, domain, false, rng);
    if rng.random_range(0..3) == 0 {
        // any cell, rarely one that the join reads
        for (at, row) in probe.iter_mut().chain(&mut build).enumerate() {
            let column = rng.random_range(0..row.len());
            if rng.random_range(0..if column < 2 { 500 } else { 10 }) == 0 {
                row[column] = failed(at as i32);
            }
        }
    }
    let is_pairs = matches!(kind, JoinKind::Pairs { .. });
    let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
    let is_counting = is_pairs && rng.random_range(0..4) == 0;
    let residual = (rng.random_range(0..5) > 0).then(|| {
        let probe = (rng.random_range(0..5) > 0).then_some(0);
        let build = (rng.random_range(0..5) > 0).then_some(0);
        let fails_at = if rng.random_range(0..4) == 0 {
            90_001
        } else {
            0
        };
        Residual::new(probe, build, fails_at)
    });
    let output = (0..build_types.len() as u32).filter(|_| !is_filter && !is_counting);
    let is_paired = is_pairs && rng.random_range(0..4) == 0;
    BlockCase {
        kind,
        output: output.collect(),
        probe: Relation::new(probe_types, probe, 1, rng),
        build: Relation::new(build_types, build, 2, rng),
        residual: residual.filter(|residual| residual.probe.is_some() || residual.build.is_some()),
        is_paired,
        is_marked: is_pairs && !is_counting && rng.random(),
        is_counting,
        is_ordered: !is_paired && rng.random(),
    }
}

fn random_way(rng: &mut StdRng) -> Way {
    Way {
        drivers: rng.random_range(1..4),
        has_threads: rng.random_range(0..4) == 0,
        is_lasting: rng.random(),
        has_state: rng.random(),
        wanted: [usize::MAX, 5_000, 7, 1][rng.random_range(0..4)],
        is_observed: rng.random(),
        is_renewed: rng.random(),
    }
}

#[test]
fn a_join_without_an_equality_returns_what_a_nested_loop_does() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for _ in 0..25 {
        for kind in KINDS {
            let mut rows = || match rng.random_range(0..8) {
                0 => 0,
                1 => 1,
                _ => rng.random_range(0..250),
            };
            let (probe_rows, build_rows) = (rows(), rows());
            let case = random_case(kind, probe_rows, build_rows, &mut rng);
            case.check(random_way(&mut rng), &mut rng);
        }
    }
}

#[test]
fn a_side_of_several_batches_meets_every_row_once() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for kind in KINDS {
        for (probe_rows, build_rows) in [(9_000, 12), (12, 9_000), (3_000, 1), (300, 1_500)] {
            for is_ordered in [false, true] {
                let mut case = random_case(kind, probe_rows, build_rows, &mut rng);
                case.is_ordered = is_ordered && !case.is_paired;
                case.check(random_way(&mut rng), &mut rng);
            }
        }
    }
}

/// The rows of the batch that an output has room for, and those that are left, depend on how
/// often the side goes into it.
#[test]
fn an_ordered_product_is_whole_for_a_side_of_any_size() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for kind in KINDS {
        for part in 1..=4 {
            for build_rows in [
                BATCH_ROWS / part - 1,
                BATCH_ROWS / part,
                BATCH_ROWS / part + 1,
            ] {
                let mut case = random_case(kind, 6, build_rows, &mut rng);
                (case.residual, case.is_paired) = (None, false);
                case.is_ordered = true;
                case.check(random_way(&mut rng), &mut rng);
            }
        }
    }
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for kind in KINDS {
        let case = random_case(kind, 100, 100, &mut rng);
        let way = Way {
            drivers: 2,
            has_threads: false,
            is_lasting: false,
            has_state: true,
            wanted: usize::MAX,
            is_observed: false,
            is_renewed: false,
        };
        let seed = rng.random();
        breach_everywhere(|tas| {
            let mut rng = StdRng::seed_from_u64(seed);
            case.run(way, &mut rng, tas).map(|_| ())
        });
    }
}

/// The outputs of an INNER join on `probe < build` of one batch of LONG values with a side,
/// for a consumer that has enough with `wanted` rows: the rows of each, and the calls it took.
fn outputs_of(
    probe: &[i64],
    build: &[i64],
    wanted: usize,
    is_ordered: bool,
) -> Vec<(usize, usize)> {
    let mut outputs = vec![];
    let mut calls = 0;
    let residual = Residual::new(Some(0), Some(0), 0);
    for rows in calls_of(
        JoinKind::INNER,
        probe,
        build,
        Some(residual),
        wanted,
        is_ordered,
    ) {
        calls += 1;
        if rows > 0 {
            outputs.push((rows, std::mem::take(&mut calls)));
        }
    }
    outputs
}

/// The rows that each call returns for one batch of LONG values that a join meets with a side:
/// on `residual`, for a consumer that has enough with `wanted` rows, or on nothing.
fn calls_of(
    kind: JoinKind,
    probe: &[i64],
    build: &[i64],
    residual: Option<Residual>,
    wanted: usize,
    is_ordered: bool,
) -> Vec<usize> {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut relation = |values: &[i64], id: i64| {
        let rows = values.iter().map(|&value| vec![long(value)]).collect();
        Relation::new(vec![SqlType::LONG], rows, id, &mut rng)
    };
    let (probe, build) = (relation(probe, 1), relation(build, 2));
    let parts = BlockParts {
        kind,
        output: &[0],
        residual: residual
            .is_some()
            .then_some(&[PairColumn::Probe(0), PairColumn::Build(0)]),
        paired: None,
        is_marked: false,
        is_counting: false,
        is_ordered,
    };
    let way = Way {
        drivers: 1,
        has_threads: false,
        is_lasting: false,
        has_state: true,
        wanted: usize::MAX,
        is_observed: false,
        is_renewed: false,
    };
    let kept = Mutex::new(vec![]);
    let is_marked = kind.marks_build();
    let (side, _) = BlockCase::collect(&build, is_marked, way, &mut rng, &kept, allocator).unwrap();
    let spec = Arc::new_in(BlockSpec::new(parts, allocator).unwrap(), allocator.clone());
    let mut driver = BlockDriver::new(spec, allocator).unwrap();
    let mut state = residual.and_then(|residual| residual.state(&tas));
    let mut output = RowBatch::new(allocator);
    let batch = probe.batch(&probe.rows, &mut rng);
    let mut calls = vec![];
    // SAFETY: the batch and the side are there to the end, in this block.
    unsafe { driver.begin(&side, &batch.descs, probe.rows.len()) }.unwrap();
    loop {
        let progress = unsafe { driver.next(&side, state.as_mut(), wanted, &mut output) }.unwrap();
        calls.push(output.rows());
        if progress == Progress::NeedsInput {
            return calls;
        }
    }
}

#[test]
fn a_selective_join_fills_its_outputs() {
    let build: Vec<i64> = (0..9_000).map(|row| row % 100).collect();
    for is_ordered in [false, true] {
        let outputs = outputs_of(&[98; BATCH_ROWS], &build, usize::MAX, is_ordered);
        assert_eq!(
            outputs.iter().map(|output| output.0).sum::<usize>(),
            90 * BATCH_ROWS
        );
        let (_, full) = outputs.split_last().unwrap();
        for &(rows, _) in full {
            assert!(rows >= BATCH_ROWS / 4 * 3, "{rows}, ordered {is_ordered}");
        }
    }
}

/// A batch that meets the only build row without a condition, as that of a scalar sub-query,
/// takes one call.
#[test]
fn a_batch_meets_one_build_row_in_one_call() {
    let probe = [5; 2_000];
    for (keeps_probe, keeps_build) in [(false, false), (true, false), (false, true), (true, true)] {
        let kind = JoinKind::Pairs { keeps_probe, keeps_build };
        for is_ordered in [false, true] {
            assert_eq!(
                calls_of(kind, &probe, &[7], None, usize::MAX, is_ordered),
                [2_000]
            );
            let calls = calls_of(kind, &probe, &[7, 8, 9], None, usize::MAX, is_ordered);
            assert_eq!((calls.len(), calls.iter().sum::<usize>()), (3, 6_000));
            // no row has a match on a side without rows
            let rest = if keeps_probe { 2_000 } else { 0 };
            assert_eq!(
                calls_of(kind, &probe, &[], None, usize::MAX, is_ordered),
                [rest]
            );
        }
    }
}

/// The first row waits for others only so long, and not at all for a consumer that needs no more.
#[test]
fn a_lone_match_does_not_wait_for_the_end_of_its_batch() {
    let mut probe = [9; BATCH_ROWS];
    probe[0] = 7;
    let mut build = vec![5; 9_000];
    build[0] = 8;
    for is_ordered in [false, true] {
        for (wanted, expected) in [(usize::MAX, 2..=33), (2, 2..=33), (1, 1..=1), (0, 1..=1)] {
            let outputs = outputs_of(&probe, &build, wanted, is_ordered);
            let (rows, calls) = outputs[0];
            assert_eq!((outputs.len(), rows), (1, 1));
            assert!(expected.contains(&calls), "{calls}, {wanted}, {is_ordered}");
        }
    }
}

#[test]
fn a_side_holds_one_copy_of_its_strings() {
    let tas = TestAllocatorState::new();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let text = Some(utf16(&"x".repeat(200)));
    let rows = vec![vec![long(1), text]; 5_000];
    let build = Relation::new(vec![SqlType::LONG, SqlType::STRING], rows, 1, &mut rng);
    let way = Way {
        drivers: 3,
        has_threads: false,
        is_lasting: false,
        has_state: false,
        wanted: usize::MAX,
        is_observed: false,
        is_renewed: false,
    };
    let kept = Mutex::new(vec![]);
    let (side, _) =
        BlockCase::collect(&build, false, way, &mut rng, &kept, &tas.allocator()).unwrap();
    let used = tas.rss_mem_used();
    assert!((2_000_000..2_400_000).contains(&used), "{used}");
    drop(side);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// As for a join on a key: a LIMIT may end the query with the other pairs of the test in which
/// one fails.
#[test]
fn the_pairs_beside_one_that_fails_come_out() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let kinds = [(false, false), (true, false), (false, true), (true, true)];
    for (keeps_probe, keeps_build) in kinds {
        for (is_ordered, has_state) in [(false, false), (false, true), (true, false), (true, true)]
        {
            let mut case = random_case(JoinKind::INNER, 0, 0, &mut rng);
            let mut relation = |values: &[Cell], id: i64| {
                let rows = values.iter().map(|value| vec![value.clone()]).collect();
                Relation::new(vec![SqlType::LONG], rows, id, &mut rng)
            };
            case.kind = JoinKind::Pairs { keeps_probe, keeps_build };
            case.probe = relation(&[long(5)], 1);
            case.build = relation(&[failed(3), long(7), long(4), long(8)], 2);
            case.output = vec![0];
            case.residual = Some(Residual::new(Some(0), Some(0), 0));
            (case.is_paired, case.is_marked, case.is_counting) = (false, false, false);
            case.is_ordered = is_ordered;
            let way = Way {
                drivers: 1,
                has_threads: false,
                is_lasting: false,
                has_state,
                wanted: usize::MAX,
                is_observed: false,
                is_renewed: false,
            };
            let tas = TestAllocatorState::new();
            let returned = case.run(way, &mut rng, &tas).unwrap();
            assert!(returned.is_failed);
            let expected = [7, 8].map(|value| vec![long(5), long(value)]);
            assert_eq!(returned.rows, expected, "{:?}, {is_ordered}", case.kind);
        }
    }
}

/// A residual that takes long tests the pairs of a proposal over many calls.
#[test]
fn a_slow_residual_ends_its_call() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let kinds = [
        JoinKind::INNER,
        JoinKind::Pairs { keeps_probe: true, keeps_build: true },
        JoinKind::Semi,
        JoinKind::Anti,
        JoinKind::BuildSemi,
        JoinKind::BuildAnti,
    ];
    for kind in kinds {
        for _ in 0..4 {
            let mut case = random_case(kind, 20, 12, &mut rng);
            case.residual = Some(Residual {
                is_slow: true,
                ..Residual::new(Some(0), Some(0), 0)
            });
            let way = Way { has_state: true, ..random_way(&mut rng) };
            case.check(way, &mut rng);
        }
    }
    let values: Vec<i64> = (0..12).collect();
    let calls = |is_slow: bool| {
        let residual = Residual { is_slow, ..Residual::new(Some(0), Some(0), 0) };
        calls_of(
            JoinKind::INNER,
            &values,
            &values,
            Some(residual),
            usize::MAX,
            false,
        )
    };
    let (fast, slow) = (calls(false), calls(true));
    assert_eq!(fast.iter().sum::<usize>(), 66);
    assert_eq!(slow.iter().sum::<usize>(), 66);
    let empty = |calls: &[usize]| calls.iter().filter(|&&rows| rows == 0).count();
    assert!(empty(&slow) >= empty(&fast) + 10, "{slow:?}");
}

/// Batches that meet build rows which others matched, and a cell that fails in the column
/// that says which rows pair.
#[test]
fn build_rows_that_matched_meet_no_later_batch() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for kind in [JoinKind::BuildSemi, JoinKind::BuildAnti] {
        for _ in 0..10 {
            let mut case = random_case(kind, 3_000, 20, &mut rng);
            case.residual = Some(Residual::new(Some(0), Some(0), 0));
            case.check(random_way(&mut rng), &mut rng);
        }
    }
    let mut case = random_case(JoinKind::INNER, 300, 5, &mut rng);
    (case.is_paired, case.is_ordered) = (true, false);
    case.probe.rows[270][1] = failed(3);
    case.check(random_way(&mut rng), &mut rng);
}

#[test]
fn calls_out_of_order_are_errors() {
    fn message<T>(result: KernelResult<T>) -> String {
        result.map(|_| ()).unwrap_err().message().to_string()
    }
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let good = BlockParts {
        kind: JoinKind::INNER,
        output: &[0],
        residual: None,
        paired: None,
        is_marked: false,
        is_counting: false,
        is_ordered: false,
    };
    let ordered = BlockParts { paired: Some(0), is_ordered: true, ..good };
    assert_eq!(
        message(BlockSpec::new(ordered, allocator)),
        "an order of rows that pair with none"
    );
    let counting = BlockParts { kind: JoinKind::Semi, is_counting: true, ..good };
    assert_eq!(
        message(BlockSpec::new(counting, allocator)),
        "a join that returns no pairs"
    );

    let types = vec![SqlType::LONG];
    let side_spec = SideSpec::new(&[(0, SqlType::LONG)], false, allocator).unwrap();
    let side_spec = Arc::new_in(side_spec, allocator.clone());
    let side = Side::new(Arc::clone(&side_spec), allocator);
    let mut driver = SideDriver::new(Arc::clone(&side_spec), allocator).unwrap();
    let relation = Relation::new(types, vec![vec![long(7)]; 10], 1, &mut rng);
    let batch = relation.batch(&relation.rows, &mut rng);
    assert_eq!(
        message(side.rows()),
        "a join reads a side that is not sealed"
    );
    // SAFETY: the batch is there to the end of the test, in this block.
    unsafe {
        assert_eq!(
            message(driver.push(&[], 10, &[0])),
            "a batch lacks a column of the join"
        );
    }
    let mut driver = SideDriver::new(side_spec, allocator).unwrap();
    // SAFETY: as above.
    unsafe { driver.push(&batch.descs, 10, &[0]) }.unwrap();
    side.finish(&mut driver).unwrap();
    side.seal(&[0]).unwrap();
    side.seal(&[0]).unwrap();
    assert_eq!((side.rows().unwrap(), side.units().unwrap()), (10, 1));
    assert_eq!(
        message(side.finish(&mut driver)),
        "a driver finished after its side"
    );

    let spec = Arc::new_in(BlockSpec::new(good, allocator).unwrap(), allocator.clone());
    let mut driver = BlockDriver::new(spec, allocator).unwrap();
    let mut output = RowBatch::new(allocator);
    // SAFETY: as above.
    unsafe {
        assert_eq!(
            message(driver.begin(&side, &batch.descs, BATCH_ROWS + 1)),
            "a batch of 2049 rows"
        );
        let next = driver.next(&side, None, usize::MAX, &mut output);
        assert_eq!(next.unwrap(), Progress::NeedsInput);
        driver.begin(&side, &batch.descs, 10).unwrap();
        assert_eq!(
            message(driver.resolve(&side, &[], &[])),
            "a test of other pairs"
        );
        for _ in 0..9 {
            let next = driver.next(&side, None, usize::MAX, &mut output);
            assert_eq!((next.unwrap(), output.rows()), (Progress::HasOutput, 10));
        }
        let next = driver.next(&side, None, usize::MAX, &mut output);
        assert_eq!((next.unwrap(), output.rows()), (Progress::NeedsInput, 10));
        let next = driver.next(&side, None, usize::MAX, &mut output);
        assert_eq!((next.unwrap(), output.rows()), (Progress::NeedsInput, 0));
    }
}

/// Limited SEMI, ANTI, and MARK joins test one probe row at a time so a consumer with a LIMIT
/// stops without testing rows past its limit, handles empty build sides, emits incremental
/// marks accurately, and delivers rows before a later failing row.
#[test]
fn limited_filter_joins_stop_at_wanted_rows() {
    let tas = TestAllocatorState::new();
    {
        let allocator = &tas.allocator();
        let mut rng = StdRng::seed_from_u64(test_seed());
        let make_rel = |values: &[i64], id: i64, rng: &mut StdRng| {
            let rows = values.iter().map(|&v| vec![long(v)]).collect();
            Relation::new(vec![SqlType::LONG], rows, id, rng)
        };
        let way = Way {
            drivers: 1,
            has_threads: false,
            is_lasting: false,
            has_state: false,
            wanted: usize::MAX,
            is_observed: true,
            is_renewed: false,
        };

        let probe_vals: Vec<i64> = (1..=20).collect();
        let build_vals: Vec<i64> = (1..=5).collect();
        let probe = make_rel(&probe_vals, 1, &mut rng);
        let build = make_rel(&build_vals, 2, &mut rng);
        let kept = Mutex::new(vec![]);
        let (side, _) = BlockCase::collect(&build, false, way, &mut rng, &kept, allocator).unwrap();
        let pbatch = probe.batch(&probe.rows, &mut rng);

        // 1. SEMI (all pairs pass, wanted=2): must stop after exactly 2 pair tests.
        // 2. ANTI (no pairs pass, wanted=2): must stop after exactly 10 pair tests.
        for (kind, passes, expected_tests) in
            [(JoinKind::Semi, true, 2), (JoinKind::Anti, false, 10)]
        {
            let parts = BlockParts {
                kind,
                output: &[],
                residual: Some(&[PairColumn::Probe(0), PairColumn::Build(0)]),
                paired: None,
                is_marked: false,
                is_counting: false,
                is_ordered: true,
            };
            let spec = Arc::new_in(BlockSpec::new(parts, allocator).unwrap(), allocator.clone());
            let mut driver = BlockDriver::new(spec, allocator).unwrap();
            driver.limit_tests();
            let mut out = RowBatch::new(allocator);
            let mut tests = 0usize;
            // SAFETY: side and batch stay alive for the test.
            unsafe {
                driver
                    .begin(&side, &pbatch.descs, probe.rows.len())
                    .unwrap();
                loop {
                    match driver.next(&side, None, 2, &mut out).unwrap() {
                        Progress::Evaluate => {
                            assert_eq!(driver.pairs().rows(), 1);
                            tests += 1;
                            let passing: &[u32] = if passes { &[0] } else { &[] };
                            driver.resolve(&side, passing, &[]).unwrap();
                        }
                        Progress::HasOutput => break,
                        Progress::NotDone => {}
                        other => panic!("unexpected progress {other:?}"),
                    }
                }
            }
            assert_eq!(tests, expected_tests, "{kind:?}");
            assert_eq!(out.rows(), 2, "{kind:?}");
            let mut col = ColumnReader::new(SqlType::LONG, allocator).unwrap();
            // SAFETY: out holds valid descriptors.
            unsafe { col.read(&out.columns()[0], 0, 2, Tier::detect()) }.unwrap();
            assert_eq!(col.vector().values::<i64>().unwrap(), &[1, 2]);
        }

        // 3. Empty build side with limit_tests(): 0 residual tests for SEMI and ANTI.
        let probe6 = make_rel(&[10, 11, 12, 13, 14, 15], 3, &mut rng);
        let build3 = make_rel(&[1, 2, 3], 4, &mut rng);
        let (side3, _) =
            BlockCase::collect(&build3, false, way, &mut rng, &kept, allocator).unwrap();
        let pbatch6 = probe6.batch(&probe6.rows, &mut rng);
        let mut out = RowBatch::new(allocator);
        let empty_build = make_rel(&[], 5, &mut rng);
        let (empty_side, _) =
            BlockCase::collect(&empty_build, false, way, &mut rng, &kept, allocator).unwrap();
        for (kind, expected_rows) in [(JoinKind::Semi, 0), (JoinKind::Anti, 6)] {
            let parts = BlockParts {
                kind,
                output: &[],
                residual: Some(&[PairColumn::Probe(0), PairColumn::Build(0)]),
                paired: None,
                is_marked: false,
                is_counting: false,
                is_ordered: false,
            };
            let spec = Arc::new_in(BlockSpec::new(parts, allocator).unwrap(), allocator.clone());
            let mut driver = BlockDriver::new(spec, allocator).unwrap();
            driver.limit_tests();
            // SAFETY: empty_side and pbatch6 stay alive for the test.
            unsafe {
                driver
                    .begin(&empty_side, &pbatch6.descs, probe6.rows.len())
                    .unwrap();
                let progress = driver.next(&empty_side, None, 2, &mut out).unwrap();
                assert_eq!(progress, Progress::NeedsInput, "{kind:?}");
                assert_eq!(out.rows(), expected_rows, "{kind:?}");
            }
        }

        // 5. SEMI with error on row 1 after row 0 matched: delivers row 0 first, then Failed.
        let parts = BlockParts {
            kind: JoinKind::Semi,
            output: &[],
            residual: Some(&[PairColumn::Probe(0), PairColumn::Build(0)]),
            paired: None,
            is_marked: false,
            is_counting: false,
            is_ordered: true,
        };
        let spec = Arc::new_in(BlockSpec::new(parts, allocator).unwrap(), allocator.clone());
        let mut driver = BlockDriver::new(spec, allocator).unwrap();
        driver.limit_tests();
        let msg = b"boom";
        let err = CellError {
            row: 0,
            kind: 1,
            data_size: msg.len() as u32,
            data: msg.as_ptr() as u64,
            ..CellError::default()
        };
        let mut step = 0usize;
        let mut got_row0 = false;
        // SAFETY: side3, pbatch6, and msg stay alive for the test.
        unsafe {
            driver.begin(&side3, &pbatch6.descs, 6).unwrap();
            loop {
                match driver.next(&side3, None, 2, &mut out).unwrap() {
                    Progress::Evaluate => {
                        step += 1;
                        if step == 1 {
                            driver.resolve(&side3, &[0], &[]).unwrap();
                        } else {
                            driver.resolve(&side3, &[], &[err]).unwrap();
                        }
                    }
                    Progress::HasOutput => {
                        assert_eq!(out.rows(), 1);
                        got_row0 = true;
                    }
                    Progress::Failed => break,
                    Progress::NotDone => {}
                    other => panic!("unexpected progress {other:?}"),
                }
            }
        }
        assert!(got_row0);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
