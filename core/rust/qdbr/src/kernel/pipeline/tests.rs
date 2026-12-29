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

//! Pipelines of random steps against the same steps over one row after another.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::tests::{slow_truth, state, Writer};
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::*;
use crate::kernel::join::{
    EitherBuildDriver, EitherSpec, Extension, JoinKind, KeyColumn, PairColumn, SpecParts,
};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::{HashMap, HashSet};

#[cfg(feature = "jni-exports")]
mod calls;

const LONG: SqlType = SqlType::LONG;
/// The columns of the input and of the build sides.
const TYPES: [SqlType; 5] = [LONG, LONG, SqlType::VARCHAR, SqlType::SYMBOL, LONG];
const UNLIMITED: Sizing = Sizing { bytes: 0, is_first: true };
const LEFT: JoinKind = JoinKind::Pairs { keeps_probe: true, keeps_build: false };

/// The caller keeps the output for `lifetime`, and reads all of it.
fn all_rows(lifetime: Lifetime) -> Use {
    Use { lifetime, rows: usize::MAX }
}

/// A column of a projection.
#[derive(Copy, Clone, Debug)]
enum Pick {
    Column(usize),
    /// The sum of two LONG columns.
    Sum(usize, usize),
    /// The digits of a LONG column.
    Text(usize),
}

/// A step, as the tests run it row by row.
#[derive(Clone, Debug)]
enum Plan {
    /// Keeps the rows where the first of two LONG columns is less.
    Filter(usize, usize),
    Project(Vec<Pick>),
    Probe(Join),
}

/// Joins a build side by the LONG column `key` and its first one.
#[derive(Clone, Debug)]
struct Join {
    kind: JoinKind,
    key: usize,
    /// The LONG column of the input that is less than the last one of the build side.
    less: Option<usize>,
    build: usize,
    /// The columns of the output among those of the input, of the build side and the mark, and
    /// -1 for one that is true. A SEMI or ANTI join has those of the input alone.
    columns: Vec<i32>,
}

/// The rows of a build side.
struct Side {
    relation: Relation,
    rows_by_key: HashMap<Cell, Vec<Row>>,
}

fn long_of(cell: &Cell) -> Option<i64> {
    let value = i64::from_le_bytes(cell.as_ref().unwrap()[..].try_into().unwrap());
    (value != i64::MIN).then_some(value)
}

fn is_less(a: &Cell, b: &Cell) -> bool {
    let both = long_of(a).zip(long_of(b));
    both.is_some_and(|(a, b)| a < b)
}

impl Plan {
    /// The types of the output of the step over an input of `types`.
    fn output(&self, types: &[SqlType]) -> Vec<SqlType> {
        let of_pick = |pick: &Pick| match *pick {
            Pick::Column(at) => types[at],
            Pick::Sum(..) => LONG,
            Pick::Text(_) => SqlType::VARCHAR,
        };
        match self {
            Plan::Filter(..) => types.to_vec(),
            Plan::Project(picks) => picks.iter().map(of_pick).collect(),
            Plan::Probe(join) => {
                let mut all = types.to_vec();
                all.extend(TYPES);
                all.push(SqlType::BOOLEAN);
                let of = |&at: &i32| usize::try_from(at).map_or(SqlType::BOOLEAN, |at| all[at]);
                join.columns.iter().map(of).collect()
            }
        }
    }

    /// Whether the step is a join that returns the pairs for which a residual holds.
    fn returns_tested_pairs(&self) -> bool {
        matches!(self, Plan::Probe(join) if join.returns_pairs() && join.less.is_some())
    }

    /// The rows that the step returns for `row`, or `None` when it fails.
    fn run(&self, row: &Row, sides: &[Side]) -> Option<Vec<Row>> {
        match self {
            Plan::Filter(a, b) => {
                let (a, b) = (&row[*a], &row[*b]);
                let is_kept = !is_failed(a) && !is_failed(b) && is_less(a, b);
                let rows = if is_kept { vec![row.clone()] } else { vec![] };
                (!is_failed(a) && !is_failed(b)).then_some(rows)
            }
            Plan::Project(picks) => {
                let value = |pick: &Pick| match *pick {
                    Pick::Column(at) => row[at].clone(),
                    Pick::Sum(a, _) | Pick::Text(a) if is_failed(&row[a]) => row[a].clone(),
                    Pick::Sum(_, b) if is_failed(&row[b]) => row[b].clone(),
                    Pick::Sum(a, b) => match long_of(&row[a]).zip(long_of(&row[b])) {
                        Some((a, b)) => long(a.wrapping_add(b)),
                        None => null_of(LONG),
                    },
                    Pick::Text(at) => long_of(&row[at]).map(|value| value.to_string().into_bytes()),
                };
                Some(vec![picks.iter().map(value).collect()])
            }
            Plan::Probe(join) => join.run(row, &sides[join.build]),
        }
    }

    /// Adds the output of `steps` for `row` to `rows`, and tells whether no row failed.
    fn run_all(steps: &[Plan], row: &Row, sides: &[Side], rows: &mut Vec<Row>) -> bool {
        let Some((step, later)) = steps.split_first() else {
            rows.push(row.clone());
            return true;
        };
        let output = step.run(row, sides);
        output.is_some_and(|output| {
            output
                .iter()
                .all(|row| Plan::run_all(later, row, sides, rows))
        })
    }
}

impl Join {
    fn returns_pairs(&self) -> bool {
        matches!(self.kind, JoinKind::Pairs { .. })
    }

    fn run(&self, row: &Row, side: &Side) -> Option<Vec<Row>> {
        if is_failed(&row[self.key]) {
            return None;
        }
        let candidates = side.rows_by_key.get(&row[self.key]);
        let mut matches: Vec<&Row> = candidates.map_or(vec![], |rows| rows.iter().collect());
        if let Some(less) = self.less {
            if !matches.is_empty() && is_failed(&row[less]) {
                return None;
            }
            matches.retain(|other| is_less(&row[less], &other[4]));
        }
        let mark = |is_true: bool| Some(vec![is_true as u8]);
        let joined = |other: &Row, is_matched: bool| -> Row {
            let mut all = row.clone();
            all.extend(other.iter().cloned());
            all.push(mark(is_matched));
            let of = |&at: &i32| usize::try_from(at).map_or(mark(true), |at| all[at].clone());
            self.columns.iter().map(of).collect()
        };
        let none: Row = TYPES.iter().map(|&ty| null_of(ty)).collect();
        Some(match self.kind {
            JoinKind::Semi if matches.is_empty() => vec![],
            JoinKind::Anti if !matches.is_empty() => vec![],
            JoinKind::Semi | JoinKind::Anti => vec![joined(&none, false)],
            LEFT if matches.is_empty() => vec![joined(&none, false)],
            _ => matches.iter().map(|other| joined(other, true)).collect(),
        })
    }
}

/// `rows` rows, whose LONGs have one of `keys` values, NULL among them. Of a thousand `fails`
/// fail.
fn relation(rows: usize, keys: u64, fails: u32, id: i64, rng: &mut StdRng) -> Relation {
    let mut cell = |ty: SqlType| match rng.random_range(0..keys) {
        _ if ty != LONG => value(ty, rng.random_range(0..12), false),
        _ if rng.random_range(0..1_000) < fails => failed(rng.random_range(1..99)),
        0 => null_of(ty),
        n => long(n as i64),
    };
    let mut row = || TYPES.iter().map(|&ty| cell(ty)).collect();
    let rows = (0..rows).map(|_| row()).collect();
    Relation::new(TYPES.to_vec(), rows, id, rng)
}

fn side(rows: usize, keys: u64, is_unique: bool, id: i64, rng: &mut StdRng) -> Side {
    let mut relation = relation(rows, keys, 0, id, rng);
    if is_unique {
        let mut seen = HashSet::new();
        relation.rows.retain(|row| seen.insert(row[0].clone()));
    }
    let mut rows_by_key: HashMap<Cell, Vec<Row>> = HashMap::new();
    for row in relation.rows.iter().filter(|row| !is_null(LONG, &row[0])) {
        rows_by_key
            .entry(row[0].clone())
            .or_default()
            .push(row.clone());
    }
    Side { relation, rows_by_key }
}

/// A step, as the pipeline runs it.
enum Part {
    Filter(State),
    Project(Option<State>, Vec<i32>),
    Probe(Box<Prober>),
}

struct Prober {
    probe: EitherProbe,
    build: EitherBuild,
    residual: Option<State>,
    columns: Vec<i32>,
}

/// The state of a program that tells whether the first LONG column is less than the other. It
/// takes its time with `is_slow`.
fn less(a: usize, b: usize, is_slow: bool, tas: &TestAllocatorState) -> State {
    let mut w = Writer::default();
    let (left, right) = (w.column(a as u32, LONG), w.column(b as u32, LONG));
    let mut root = w.call("LT_LONG", SqlType::BOOLEAN, &[left, right]);
    if is_slow {
        let value = w.column(b as u32, LONG);
        let truth = slow_truth(&mut w, value);
        root = w.call("AND", SqlType::BOOLEAN, &[truth, root]);
    }
    w.root(root);
    let mut state = state(&w, tas);
    state.open().unwrap();
    state
}

fn project(picks: &[Pick], is_slow: bool, tas: &TestAllocatorState) -> Part {
    let mut w = Writer::default();
    let mut roots = 0;
    let mut columns = vec![];
    if is_slow {
        // a value that no column of the output shows
        let value = w.column(0, LONG);
        let truth = slow_truth(&mut w, value);
        w.root(truth);
        roots += 1;
    }
    for pick in picks {
        let root = match *pick {
            Pick::Column(at) => {
                columns.push(at as i32);
                continue;
            }
            Pick::Sum(a, b) => {
                let (a, b) = (w.column(a as u32, LONG), w.column(b as u32, LONG));
                w.call("ADD_LONG", LONG, &[a, b])
            }
            Pick::Text(at) => {
                let column = w.column(at as u32, LONG);
                w.call("CAST", SqlType::VARCHAR, &[column])
            }
        };
        w.root(root);
        columns.push(!roots);
        roots += 1;
    }
    let state = (roots > 0).then(|| {
        let mut state = state(&w, tas);
        state.open().unwrap();
        state
    });
    Part::Project(state, columns)
}

fn probe(
    join: &Join,
    sides: &[Side],
    is_slow: bool,
    allocator: &QdbAllocator,
    tas: &TestAllocatorState,
) -> KernelResult<Prober> {
    let keys = [KeyColumn {
        ty: LONG,
        build: 0,
        probe: join.key as u32,
        is_null_equal: false,
    }];
    let is_pairs = join.returns_pairs();
    let stored: &[(u32, SqlType)] = match (is_pairs, join.less) {
        (true, _) => &[
            (0, TYPES[0]),
            (1, TYPES[1]),
            (2, TYPES[2]),
            (3, TYPES[3]),
            (4, TYPES[4]),
        ],
        (false, Some(_)) => &[(4, TYPES[4])],
        _ => &[],
    };
    let residual = join.less.map(|column| {
        [
            PairColumn::Probe(column as u32),
            PairColumn::Build(stored.len() as u32 - 1),
        ]
    });
    let parts = SpecParts {
        kind: join.kind,
        keys: &keys,
        stored,
        output: if is_pairs { &[0, 1, 2, 3, 4] } else { &[] },
        residual: residual.as_ref().map(|columns| &columns[..]),
        extension: Extension::ByKeys,
        is_marked: is_pairs,
        is_counting: false,
        extremes: None,
        deferred: None,
    };
    let spec = EitherSpec::new(parts, None, false, allocator)?;
    let build = EitherBuild::new(&spec, 0, 0, allocator)?;
    let mut driver = EitherBuildDriver::new(&spec, allocator)?;
    let relation = &sides[join.build].relation;
    let mut rng = StdRng::seed_from_u64(1);
    for rows in relation.rows.chunks(BATCH_ROWS) {
        let batch = relation.batch(rows, &mut rng);
        // SAFETY: the batch is there for the call.
        let is_done =
            unsafe { driver.push(&build, &batch.descs, rows.len(), &[0; 5][..stored.len()]) }?;
        assert!(is_done);
    }
    build.finish(&mut driver)?;
    let symbols: Vec<u64> = stored
        .iter()
        .map(|&(at, _)| relation.symbols()[at as usize])
        .collect();
    loop {
        // SAFETY: the dictionaries of the relation last.
        let tasks = unsafe { build.next_round(&symbols, 1) }?;
        for task in 0..tasks {
            build.merge(&mut driver, task)?;
        }
        if tasks == 0 {
            break;
        }
    }
    Ok(Prober {
        probe: EitherProbe::new(&spec, allocator)?,
        build,
        residual: join.less.map(|_| less(0, 1, is_slow, tas)),
        columns: join.columns.clone(),
    })
}

/// The parts of `plan`, whose states take their memory from `tas`, and the joins from
/// `allocator`.
fn parts(
    plan: &[Plan],
    sides: &[Side],
    allocator: &QdbAllocator,
    tas: &TestAllocatorState,
) -> KernelResult<Vec<Part>> {
    plan.iter()
        .map(|step| part(step, sides, false, allocator, tas))
        .collect()
}

/// The part of `step`, whose rows take long with `is_slow`.
fn part(
    step: &Plan,
    sides: &[Side],
    is_slow: bool,
    allocator: &QdbAllocator,
    tas: &TestAllocatorState,
) -> KernelResult<Part> {
    Ok(match step {
        Plan::Filter(a, b) => Part::Filter(less(*a, *b, is_slow, tas)),
        Plan::Project(picks) => project(picks, is_slow, tas),
        Plan::Probe(join) => Part::Probe(Box::new(probe(join, sides, is_slow, allocator, tas)?)),
    })
}

/// The step `at` of `parts`.
///
/// # Safety
/// The parts live, and no one uses an earlier step.
unsafe fn step_of<'a>(parts: *mut Vec<Part>, at: usize, share: usize) -> Step<'a> {
    // SAFETY: forwarded to the caller.
    match unsafe { &mut (&mut *parts)[at] } {
        Part::Filter(state) => Step::Filter { state, share },
        Part::Project(state, columns) => Step::Project { state: state.as_mut(), share, columns },
        Part::Probe(prober) => {
            let Prober { probe, build, residual, columns } = &mut **prober;
            Step::Probe { probe, build, residual: residual.as_mut(), columns }
        }
    }
}

/// What a pipeline returned for a batch.
#[derive(Default)]
struct Returned {
    rows: Vec<Row>,
    is_failed: bool,
    calls: usize,
    /// The bytes of each output with rows, and how many rows it had.
    batches: Vec<(usize, usize)>,
}

/// Runs a batch of `rows` rows. The reader of the output keeps every batch to the end with
/// [`Lifetime::Values`].
fn run(
    pipeline: &mut Pipeline,
    parts: &mut Vec<Part>,
    columns: &[ColumnDesc],
    rows: usize,
    (lifetime, share, batch_bytes): (Lifetime, usize, usize),
    allocator: &QdbAllocator,
) -> KernelResult<Returned> {
    let mut returned = Returned::default();
    let steps = parts.len();
    let parts = &raw mut *parts;
    // SAFETY: the caller keeps the batch, and the pipeline uses one step at a time.
    let mut step = |at: usize| Ok(unsafe { step_of(parts, at, share) });
    let mut kept = vec![];
    let mut target = RowBatch::new(allocator);
    // SAFETY: as above.
    unsafe {
        pipeline.begin(
            columns,
            rows,
            steps,
            Sizing { bytes: batch_bytes, is_first: true },
        )
    }?;
    loop {
        // SAFETY: as above.
        let progress = unsafe { pipeline.next(&mut step, all_rows(lifetime), &mut target) }?;
        returned.calls += 1;
        if target.rows() > 0 {
            returned.batches.push((target.written(), target.rows()));
        }
        returned.is_failed = progress == Progress::Failed;
        assert_eq!(target.failure().is_some(), returned.is_failed);
        assert!(progress != Progress::HasOutput || target.rows() > 0);
        assert!(
            target.rows() == 0 || matches!(progress, Progress::HasOutput | Progress::NeedsInput)
        );
        if lifetime == Lifetime::Values {
            kept.push(std::mem::replace(&mut target, RowBatch::new(allocator)));
        } else {
            returned.rows.extend(read(target.columns(), target.rows()));
        }
        if matches!(progress, Progress::Failed | Progress::NeedsInput) {
            break;
        }
    }
    for batch in kept {
        returned.rows.extend(read(batch.columns(), batch.rows()));
    }
    Ok(returned)
}

/// The columns of `types` that are a LONG.
fn longs(types: &[SqlType]) -> Vec<usize> {
    (0..types.len()).filter(|&at| types[at] == LONG).collect()
}

fn random_plan(steps: usize, sides: usize, rng: &mut StdRng) -> Vec<Plan> {
    let mut types = TYPES.to_vec();
    let mut plan = vec![];
    while plan.len() < steps {
        let longs = longs(&types);
        let mut a_long = || longs[rng.random_range(0..longs.len())];
        let (a, b) = (a_long(), a_long());
        let count = types.len();
        let step = match rng.random_range(0..3) {
            0 => Plan::Filter(a, b),
            1 => {
                // the first column stays a LONG
                let mut picks = vec![Pick::Column(a)];
                for _ in 0..rng.random_range(0..6) {
                    picks.push(match rng.random_range(0..5) {
                        0 => Pick::Sum(a, b),
                        1 => Pick::Text(b),
                        _ => Pick::Column(rng.random_range(0..count)),
                    });
                }
                Plan::Project(picks)
            }
            _ => {
                let kinds = [JoinKind::INNER, LEFT, JoinKind::Semi, JoinKind::Anti];
                let kind = kinds[rng.random_range(0..4)];
                let is_pairs = matches!(kind, JoinKind::Pairs { .. });
                let most = if is_pairs {
                    count + TYPES.len() + 1
                } else {
                    count
                } as i32;
                let mut columns = vec![b as i32];
                columns.extend((0..rng.random_range(0..8)).map(|_| rng.random_range(-1..most)));
                let less = rng.random::<bool>().then_some(b);
                let build = rng.random_range(0..sides);
                Plan::Probe(Join { kind, key: a, less, build, columns })
            }
        };
        types = step.output(&types);
        plan.push(step);
    }
    plan
}

#[test]
fn steps_return_what_they_return_row_by_row() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let (mut returned, mut failed) = (0, 0);
    for case in 0..80 {
        // the matches of a row come in any order, so an error has a place only without a choice
        let fails = if case % 2 == 0 { 0 } else { 2 };
        let keys = rng.random_range(2..60);
        let side_of = |id: i64, rng: &mut StdRng| {
            let rows = rng.random_range(0..150);
            side(rows, keys, fails > 0, id, rng)
        };
        let sides = [side_of(1, &mut rng), side_of(2, &mut rng)];
        let steps = rng.random_range(1..6);
        let plan = random_plan(steps, sides.len(), &mut rng);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let mut parts = parts(&plan, &sides, allocator, &tas).unwrap();
        let mut pipeline = Pipeline::new(allocator);
        for _ in 0..4 {
            let excess = [0, rng.random_range(0..100_000), usize::MAX][rng.random_range(0..3)];
            pipeline.renew(&mut Excess::new(excess));
            let rows = [0, 1, 300, BATCH_ROWS, 5_000, 20_000][rng.random_range(0..6)];
            let input = relation(rows, keys, fails, 3, &mut rng);
            let mut expected = vec![];
            let mut rows_of_input = input.rows.iter();
            let is_expected_to_fail =
                !rows_of_input.all(|row| Plan::run_all(&plan, row, &sides, &mut expected));
            // the rows behind the first that fails
            let mut later = vec![];
            for row in rows_of_input {
                Plan::run_all(&plan, row, &sides, &mut later);
            }
            let batch = input.batch(&input.rows, &mut rng);
            let lifetime = if rng.random() {
                Lifetime::Values
            } else {
                Lifetime::Batch
            };
            let share = [0, 4_000][rng.random_range(0..2)];
            let options = (lifetime, share, [0, 1, 3_000][rng.random_range(0..3)]);
            let mut actual = run(
                &mut pipeline,
                &mut parts,
                &batch.descs,
                rows,
                options,
                allocator,
            )
            .unwrap();
            assert_eq!(actual.is_failed, is_expected_to_fail, "{plan:?}");
            if fails == 0 {
                actual.rows.sort();
                expected.sort();
            }
            if is_expected_to_fail && plan.iter().any(Plan::returns_tested_pairs) {
                // the pairs that a join tested with the one that fails come out, too
                let behind = actual.rows.split_off(expected.len().min(actual.rows.len()));
                let mut later = later.iter();
                assert!(
                    behind.iter().all(|row| later.any(|other| other == row)),
                    "{plan:?}: {} rows behind the error",
                    behind.len()
                );
            }
            assert!(
                actual.rows == expected,
                "{plan:?}: {} rows, not {}",
                actual.rows.len(),
                expected.len()
            );
            returned += expected.len();
            failed += is_expected_to_fail as usize;
        }
    }
    assert!(
        returned > 10_000 && failed > 10,
        "{returned} rows, {failed} failures"
    );
}

/// The rows that pass count from the first row of the batch, whichever piece of it they are in.
#[test]
fn rows_of_a_later_piece_count_from_the_first_row() {
    let last = u32::MAX as usize;
    for count in [0, 1, 3, 4, 7, 16, 33, BATCH_ROWS] {
        let rows: Vec<u32> = (0..count as u32).map(|row| row * 3).collect();
        for first in [0, 1, BATCH_ROWS, 1_000_000, last - 3 * count] {
            let mut moved = rows.clone();
            shift(&mut moved, first, 3 * count).unwrap();
            let expected = rows.iter().map(|&row| row as usize + first);
            assert!(
                moved.iter().map(|&row| row as usize).eq(expected),
                "{count} rows from {first}"
            );
        }
    }
    let error = shift(&mut [0], last - 7, 8).unwrap_err();
    assert_eq!(
        error.to_string(),
        "too many rows in a batch [first=4294967288, rows=8]"
    );
}

#[test]
fn a_projection_behind_a_join_keeps_to_the_size_of_a_batch() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // each row of the input finds all 3,000 of the build side
    let mut side = side(3_000, 2, false, 1, &mut rng);
    side.relation
        .rows
        .iter_mut()
        .for_each(|row| row[0] = long(1));
    side.rows_by_key = HashMap::from([(long(1), side.relation.rows.clone())]);
    let sides = [side];
    let join = Join {
        kind: JoinKind::Pairs { keeps_probe: false, keeps_build: false },
        key: 0,
        less: None,
        build: 0,
        columns: vec![1, 5, 9],
    };
    let plan = [
        Plan::Probe(join),
        Plan::Project(vec![Pick::Text(0), Pick::Text(2), Pick::Column(1)]),
    ];
    let mut input = relation(3, 1_000_000, 0, 2, &mut rng);
    input.rows.iter_mut().for_each(|row| row[0] = long(1));
    let mut expected = vec![];
    for row in &input.rows {
        assert!(Plan::run_all(&plan, row, &sides, &mut expected));
    }
    expected.sort();
    let batch = input.batch(&input.rows, &mut rng);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut parts = parts(&plan, &sides, allocator, &tas).unwrap();
    let mut pipeline = Pipeline::new(allocator);
    let mut run = |batch_bytes| {
        let options = (Lifetime::Batch, 0, batch_bytes);
        let returned = run(
            &mut pipeline,
            &mut parts,
            &batch.descs,
            3,
            options,
            allocator,
        );
        let mut returned = returned.unwrap();
        returned.rows.sort();
        assert!(returned.rows == expected);
        returned.batches
    };
    let all: Vec<usize> = run(0).iter().map(|batch| batch.1).collect();
    assert!(all.contains(&BATCH_ROWS), "{all:?}");
    for batch_bytes in [1, 4_000, 16_000] {
        // the pairs of the join itself, which the output holds, take 8 bytes a row of 2,048
        let batches = run(batch_bytes);
        assert_eq!(batches[0].1, FIRST_ROWS);
        for &(_, rows) in &batches[1..] {
            // a row has at least 16 bytes for the views of its two texts
            assert!(rows <= (batch_bytes / 16).max(1), "{rows} of {batch_bytes}");
        }
        let rows: usize = batches.iter().map(|batch| batch.1).sum();
        assert_eq!(rows, 9_000);
        assert!(
            batch_bytes == 1 || batches.len() < 9_000 / 16,
            "{}",
            batches.len()
        );
    }
}

/// The projections of `step`, whose rows a later one reads, and joins, filters after them.
fn plan_of_all_steps() -> (Vec<Plan>, Vec<Side>) {
    let mut rng = StdRng::seed_from_u64(7);
    let sides = vec![side(300, 40, false, 1, &mut rng)];
    let join = |kind, columns: &[i32]| Join {
        kind,
        key: 0,
        less: Some(1),
        build: 0,
        columns: columns.to_vec(),
    };
    let plan = vec![
        Plan::Project(vec![
            Pick::Column(0),
            Pick::Sum(1, 4),
            Pick::Text(1),
            Pick::Column(2),
        ]),
        Plan::Probe(join(LEFT, &[0, 1, 2, 3, 6, 9, -1])),
        Plan::Filter(0, 1),
        Plan::Project(vec![
            Pick::Column(0),
            Pick::Text(1),
            Pick::Column(3),
            Pick::Column(2),
        ]),
        Plan::Probe(Join { less: None, ..join(JoinKind::Semi, &[0, 1, 2, 3]) }),
    ];
    (plan, sides)
}

#[test]
fn an_output_that_a_reader_keeps_outlives_the_pipeline() {
    let (plan, sides) = plan_of_all_steps();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut parts = parts(&plan, &sides, allocator, &tas).unwrap();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let input = relation(4_000, 40, 0, 2, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);
    let mut pipeline = Pipeline::new(allocator);
    let mut kept = vec![];
    let steps = &raw mut parts;
    let mut step = |at: usize| Ok(unsafe { step_of(steps, at, 0) });
    // SAFETY: the batch and the steps are there, and the pipeline uses one at a time.
    unsafe { pipeline.begin(&batch.descs, 4_000, plan.len(), UNLIMITED) }.unwrap();
    loop {
        let mut target = RowBatch::new(allocator);
        // SAFETY: as above.
        let usage = all_rows(Lifetime::Values);
        let progress = unsafe { pipeline.next(&mut step, usage, &mut target) };
        kept.push(target);
        if progress.unwrap() == Progress::NeedsInput {
            break;
        }
    }
    drop(pipeline);
    let mut rows: Vec<Row> = vec![];
    for batch in &kept {
        rows.extend(read(batch.columns(), batch.rows()));
    }
    let mut expected = vec![];
    for row in &input.rows {
        assert!(Plan::run_all(&plan, row, &sides, &mut expected));
    }
    assert!(expected.len() > BATCH_ROWS);
    rows.sort();
    expected.sort();
    assert!(rows == expected);
}

/// An execution computes in the memory that the one before left, and in other memory where that
/// was too much. The caller ends its batches before the pipeline or after it.
#[test]
fn a_renewed_pipeline_keeps_its_memory() {
    let (plan, sides) = plan_of_all_steps();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let of_steps = TestAllocatorState::new();
    let mut parts = parts(&plan, &sides, &of_steps.allocator(), &of_steps).unwrap();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let input = relation(4_000, 40, 0, 2, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);
    let mut expected = vec![];
    for row in &input.rows {
        assert!(Plan::run_all(&plan, row, &sides, &mut expected));
    }
    expected.sort();
    let mut pipeline = Pipeline::new(allocator);
    let mut target = RowBatch::new(allocator);
    let steps = &raw mut parts;
    let mut step = |at: usize| Ok(unsafe { step_of(steps, at, 0) });
    // runs an execution, and returns the calls for memory and the bytes that it leaves
    let mut execute = |usage: Use, excess: usize, is_target_first: bool| {
        let calls = || tas.malloc_count() + tas.realloc_count();
        let (before, mut rows) = (calls(), vec![]);
        // SAFETY: the batch and the steps are there, and the pipeline uses one at a time.
        unsafe { pipeline.begin(&batch.descs, 4_000, plan.len(), UNLIMITED) }.unwrap();
        loop {
            // SAFETY: as above.
            let progress = unsafe { pipeline.next(&mut step, usage, &mut target) }.unwrap();
            rows.extend(read(target.columns(), target.rows()));
            if progress == Progress::NeedsInput {
                break;
            }
        }
        rows.sort();
        assert!(rows == expected);
        let taken = calls() - before;
        if is_target_first {
            target.renew(&mut Excess::new(excess));
        }
        pipeline.renew(&mut Excess::new(excess));
        if !is_target_first {
            target.renew(&mut Excess::new(excess));
        }
        assert_eq!((target.rows(), target.columns().len()), (0, 0));
        (taken, tas.rss_mem_used())
    };
    for lifetime in [Lifetime::Batch, Lifetime::Values] {
        let usage = all_rows(lifetime);
        execute(usage, 0, true);
        let (_, kept) = execute(usage, 0, true);
        assert_eq!(execute(usage, 0, true), (0, kept));
        assert_eq!(execute(usage, 0, false), (0, kept));
        assert!(execute(usage, 1, true).1 < kept);
        let (_, left) = execute(usage, usize::MAX, true);
        assert!(left < 16 << 10, "{left} of {kept}");
        assert!(execute(usage, 0, true).0 > 0);
    }
}

/// A step, a pipeline and a batch that take their memory from different allocators swap lists,
/// and none that stays keeps those of another one.
#[test]
fn a_renewed_pipeline_keeps_no_memory_of_its_reader() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let input = relation(4_000, 40, 0, 2, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);
    let sides = [side(300, 40, false, 1, &mut rng)];
    let join = Join {
        kind: LEFT,
        key: 0,
        less: None,
        build: 0,
        columns: vec![4, 5, 0],
    };
    for step in [Plan::Filter(0, 1), Plan::Probe(join)] {
        for keeps_pipeline in [true, false] {
            let [of_steps, of_pipeline, of_reader] = [(); 3].map(|_| TestAllocatorState::new());
            let plan = [step.clone()];
            let mut parts = parts(&plan, &sides, &of_steps.allocator(), &of_steps).unwrap();
            let mut pipeline = Pipeline::new(&of_pipeline.allocator());
            let mut target = RowBatch::new(&of_reader.allocator());
            let steps = &raw mut parts;
            let mut step = |at: usize| Ok(unsafe { step_of(steps, at, 0) });
            let usage = all_rows(Lifetime::Batch);
            // SAFETY: the batch and the steps are there, and the pipeline uses one at a time.
            unsafe { pipeline.begin(&batch.descs, 4_000, 1, UNLIMITED) }.unwrap();
            // SAFETY: as above.
            while unsafe { pipeline.next(&mut step, usage, &mut target) }.unwrap()
                != Progress::NeedsInput
            {}
            assert!(target.rows() > 0);
            pipeline.renew(&mut Excess::new(0));
            target.renew(&mut Excess::new(0));
            drop(parts);
            let used = |of: &TestAllocatorState| of.rss_mem_used() > 0;
            if keeps_pipeline {
                drop(target);
                assert_eq!(
                    [&of_steps, &of_pipeline, &of_reader].map(used),
                    [false, true, false]
                );
            } else {
                drop(pipeline);
                assert_eq!(
                    [&of_steps, &of_pipeline, &of_reader].map(used),
                    [false, false, true]
                );
            }
        }
    }
}

#[test]
fn a_breach_of_the_limit_leaves_nothing_behind() {
    let (plan, sides) = plan_of_all_steps();
    let mut rng = StdRng::seed_from_u64(9);
    let input = relation(3_000, 40, 0, 2, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);
    for lifetime in [Lifetime::Batch, Lifetime::Values] {
        breach_everywhere(|tas| {
            // the states open without a limit
            let states = TestAllocatorState::new();
            let allocator = &tas.allocator();
            let mut parts = parts(&plan, &sides, allocator, &states)?;
            let mut pipeline = Pipeline::new(allocator);
            let options = (lifetime, 0, 0);
            let columns = &batch.descs;
            run(
                &mut pipeline,
                &mut parts,
                columns,
                3_000,
                options,
                allocator,
            )
            .map(|_| ())
        });
    }
}

#[test]
fn a_call_ends_after_a_number_of_batches_without_a_row() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    // nothing is less than itself
    let mut parts = parts(&[Plan::Filter(0, 0)], &[], allocator, &tas).unwrap();
    let value = 5i64;
    let column = ColumnDesc {
        layout: crate::kernel::expr::input::layout::FIXED,
        ty: LONG.code(),
        data: &raw const value as u64,
        data_size: 8,
        ..ColumnDesc::default()
    };
    let mut pipeline = Pipeline::new(allocator);
    for batches in [1, ROUNDS - 1, ROUNDS, ROUNDS + 1, 3 * ROUNDS] {
        let rows = batches * BATCH_ROWS;
        let options = (Lifetime::Batch, 0, 0);
        let returned = run(
            &mut pipeline,
            &mut parts,
            &[column],
            rows,
            options,
            allocator,
        );
        let returned = returned.unwrap();
        assert!(returned.rows.is_empty() && !returned.is_failed);
        assert_eq!(returned.calls, batches.div_ceil(ROUNDS));
    }
}

/// A step whose rows take long ends the call, so that the caller sees a cancelled query, and
/// goes on with the next.
#[test]
fn a_call_ends_with_a_step_that_takes_long() {
    const ROWS: usize = 120;
    let mut rng = StdRng::seed_from_u64(test_seed());
    let (plan, sides) = plan_of_all_steps();
    let input = relation(ROWS, 40, 0, 3, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);
    let mut expected = vec![];
    for row in &input.rows {
        assert!(Plan::run_all(&plan, row, &sides, &mut expected));
    }
    expected.sort();
    assert!(!expected.is_empty());
    let is_testing = |step: &Plan| !matches!(step, Plan::Probe(Join { less: None, .. }));
    for slow in (0..plan.len()).filter(|&at| is_testing(&plan[at])) {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let steps = plan.iter().enumerate();
        let mut parts: Vec<Part> = steps
            .map(|(at, step)| part(step, &sides, at == slow, allocator, &tas).unwrap())
            .collect();
        let mut pipeline = Pipeline::new(allocator);
        for lifetime in [Lifetime::Batch, Lifetime::Values] {
            let returned = run(
                &mut pipeline,
                &mut parts,
                &batch.descs,
                ROWS,
                (lifetime, 0, 0),
                allocator,
            );
            let mut returned = returned.unwrap();
            returned.rows.sort();
            assert!(returned.rows == expected && !returned.is_failed);
            // a call has the time for a few rows
            assert!(returned.calls >= 10, "{slow}: {} calls", returned.calls);
        }
    }
}

/// A filter reads a long batch part by part, and hands on what passes in batches worth it.
#[test]
fn a_filter_goes_on_until_it_has_rows_enough() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut parts = parts(&[Plan::Filter(0, 1)], &[], allocator, &tas).unwrap();
    let steps = &raw mut parts;
    let mut target = RowBatch::new(allocator);
    let long_column = |data: &[i64]| ColumnDesc {
        layout: crate::kernel::expr::input::layout::FIXED,
        ty: LONG.code(),
        data: data.as_ptr() as u64,
        data_size: size_of_val(data) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    // of 1,000 rows as many pass as the limit says
    for limit in [0, 1, 20, 300, 700, 999, 1_000] {
        for rows in [BATCH_ROWS, BATCH_ROWS + 1, 32 * BATCH_ROWS] {
            let values: Vec<i64> = (0..rows).map(|_| rng.random_range(0..1_000)).collect();
            let limits = vec![limit; rows];
            let batch = [long_column(&values), long_column(&limits)];
            let kept = values.iter().filter(|&&value| value < limit);
            let expected: Vec<Row> = kept.map(|&value| vec![long(value), long(limit)]).collect();
            for wanted in [0, 1, 10, 5_000, usize::MAX] {
                let case = format!("{limit}, {rows}, {wanted}");
                // SAFETY: the pipeline uses one step at a time.
                let mut step = |_: usize| Ok(unsafe { step_of(steps, 0, 0) });
                let mut pipeline = Pipeline::new(allocator);
                // SAFETY: the batch and the step are there.
                unsafe { pipeline.begin(&batch, rows, 1, UNLIMITED) }.unwrap();
                let mut returned = vec![];
                loop {
                    let usage = Use { lifetime: Lifetime::Batch, rows: wanted };
                    // SAFETY: as above.
                    let progress = unsafe { pipeline.next(&mut step, usage, &mut target) }.unwrap();
                    let count = target.rows();
                    assert!(count <= BATCH_ROWS, "{case}");
                    // more than it has to find come out of the rows it looked at last
                    let enough = wanted.clamp(1, ENOUGH_ROWS);
                    assert!(
                        count >= enough || progress == Progress::NeedsInput,
                        "{case}"
                    );
                    returned.extend(read(target.columns(), count));
                    if progress == Progress::NeedsInput {
                        break;
                    }
                }
                assert!(returned == expected, "{case}");
            }
        }
    }
}

/// The columns of a range of a table start with the same physical row. A filter lists the rows as
/// they lie in that memory, so that the list serves all of these columns, whichever part of the
/// batch it is of. A column that starts elsewhere has a list of its own, and one without values has
/// none.
#[test]
fn a_filter_lists_the_rows_of_the_memory_that_a_range_lies_in() {
    const ROWS: usize = 3 * BATCH_ROWS + 17;
    const FAR: i32 = 700;
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut parts = parts(&[Plan::Filter(1, 2)], &[], allocator, &tas).unwrap();
    let steps = &raw mut parts;
    let values: Vec<i64> = (0..ROWS as i64 + 800)
        .map(|row| row * 7919 % 1_000)
        .collect();
    let limits = vec![600i64; ROWS + 800];
    let index: Vec<i32> = (0..ROWS as i32).map(|row| ROWS as i32 - 1 - row).collect();
    let column = |data: &[i64], start: i32, step: i32| ColumnDesc {
        layout: crate::kernel::expr::input::layout::FIXED,
        ty: LONG.code(),
        data: data.as_ptr() as u64,
        data_size: size_of_val(data) as u64,
        identity_start: start,
        identity_step: step,
        ..ColumnDesc::default()
    };
    let absent = ColumnDesc {
        ty: LONG.code(),
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let listed = ColumnDesc {
        index: index.as_ptr() as u64,
        ..column(&values, 0, 1)
    };
    let backward = column(&values, ROWS as i32 - 1, -1);
    let (own, limit) = (column(&values, FAR, 1), column(&limits, FAR, 1));
    // a column beside those of the filter, the lists that the output takes, and the physical row of
    // each row of the batch in the memory of that column
    type Physical<'a> = &'a dyn Fn(usize) -> usize;
    let cases: [(ColumnDesc, usize, Physical); 7] = [
        (own, 1, &|row| row + FAR as usize),
        (absent, 1, &|_| 0),
        (column(&limits, 5, 0), 1, &|_| 5),
        (column(&values, 3, 1), 2, &|row| row + 3),
        // the first column decides, so the others share the second list
        (column(&values, 0, 1), 2, &|row| row),
        (listed, 2, &|row| ROWS - 1 - row),
        (backward, 2, &|row| ROWS - 1 - row),
    ];
    for (at, (first, lists, physical)) in cases.into_iter().enumerate() {
        let batch = [first, own, limit];
        // SAFETY: the pipeline uses one step at a time.
        let mut step = |_: usize| Ok(unsafe { step_of(steps, 0, 0) });
        let mut pipeline = Pipeline::new(allocator);
        let mut target = RowBatch::new(allocator);
        // SAFETY: the batch and the step are there.
        unsafe { pipeline.begin(&batch, ROWS, 1, UNLIMITED) }.unwrap();
        let mut found = vec![];
        loop {
            let usage = all_rows(Lifetime::Batch);
            // SAFETY: as above.
            let progress = unsafe { pipeline.next(&mut step, usage, &mut target) }.unwrap();
            let count = target.rows();
            assert!(count > 0, "case {at}");
            let rows = |column: usize| {
                let index = target.columns()[column].index as *const u32;
                // SAFETY: the list has a row for each one of the batch.
                unsafe { std::slice::from_raw_parts(index, count) }.to_vec()
            };
            let own = rows(1);
            assert_eq!(rows(2), own, "case {at}");
            let used = lists * count * size_of::<u32>();
            assert_eq!(target.written(), used, "case {at}");
            let of_batch = own.iter().map(|&row| row as usize - FAR as usize);
            if lists == 2 {
                let physical: Vec<u32> = of_batch.clone().map(|row| physical(row) as u32).collect();
                assert_eq!(rows(0), physical, "case {at}");
            }
            found.extend(of_batch);
            if progress == Progress::NeedsInput {
                break;
            }
        }
        let expected = (0..ROWS).filter(|&row| values[row + FAR as usize] < 600);
        assert!(expected.eq(found), "case {at}");
    }
}

/// A probe tests no more pairs once the caller has enough with the rows that passed, whatever steps
/// come before it. If a step behind it may drop some, it fills its batches.
#[test]
fn a_probe_stops_early_where_its_rows_are_those_of_the_caller() {
    const INNER: JoinKind = JoinKind::Pairs { keeps_probe: false, keeps_build: false };
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let row = |longs: [i64; 3]| -> Row {
        let [a, b, c] = longs.map(long);
        vec![a, b, null_of(TYPES[2]), null_of(TYPES[3]), c]
    };
    let side_of = |rows: Vec<Row>, id: i64, rng: &mut StdRng| Side {
        rows_by_key: HashMap::from([(long(1), rows.clone())]),
        relation: Relation::new(TYPES.to_vec(), rows, id, rng),
    };
    // of 20,000 pairs of a row one in 100 passes
    let many = (0..20_000).map(|at| row([1, at, (at % 100 == 7) as i64]));
    let sides = [
        side_of(many.collect(), 1, &mut rng),
        side_of(vec![row([1, 5, 5])], 2, &mut rng),
    ];
    // every row passes the filters, and three have a match, one in each of the first batches
    let rows = (0..7_000).map(|at| row([(at % 2_500 == 0) as i64, 0, 1]));
    let rows: Vec<Row> = rows.collect();
    let input = Relation::new(TYPES.to_vec(), rows, 3, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);

    let join = |less: Option<usize>, build: usize, columns: &[i32]| {
        let columns = columns.to_vec();
        Plan::Probe(Join { kind: INNER, key: 0, less, build, columns })
    };
    let probe = || join(Some(1), 0, &[0, 1, 4, 6]);
    let lookup = |columns: &[i32]| join(None, 1, columns);
    let project = || Plan::Project(vec![Pick::Column(0), Pick::Column(1), Pick::Sum(2, 3)]);
    let text = || Plan::Project(vec![Pick::Text(2)]);
    let filter = || Plan::Filter(1, 2);
    for (plan, is_early) in [
        (vec![probe()], true),
        (vec![probe(), project(), text()], true),
        (vec![Plan::Filter(1, 4), probe()], true),
        (vec![Plan::Filter(1, 4), probe(), project()], true),
        (vec![lookup(&[0, 1, 2, 3, 4]), probe(), project()], true),
        (vec![probe(), filter()], false),
        (vec![probe(), project(), filter()], false),
        (vec![probe(), lookup(&[1, 3])], false),
        (vec![probe(), lookup(&[0, 1, 2, 3]), project()], false),
    ] {
        let mut expected = vec![];
        for row in &input.rows {
            assert!(Plan::run_all(&plan, row, &sides, &mut expected));
        }
        assert_eq!(expected.len(), 600);
        let mut parts = parts(&plan, &sides, allocator, &tas).unwrap();
        let parts = &raw mut parts;
        for wanted in [0, 1, 50, usize::MAX] {
            let case = format!("{plan:?}, {wanted}");
            // SAFETY: the pipeline uses one step at a time.
            let mut step = |at: usize| Ok(unsafe { step_of(parts, at, 0) });
            let mut pipeline = Pipeline::new(allocator);
            let mut target = RowBatch::new(allocator);
            // SAFETY: the batch and the steps are there.
            unsafe { pipeline.begin(&batch.descs, input.rows.len(), plan.len(), UNLIMITED) }
                .unwrap();
            let mut returned = vec![];
            loop {
                let usage = Use { lifetime: Lifetime::Batch, rows: wanted };
                // SAFETY: as above.
                let progress = unsafe { pipeline.next(&mut step, usage, &mut target) }.unwrap();
                let count = target.rows();
                if returned.is_empty() && count > 0 {
                    // the 200 rows of the first match (or all 600 when a selective lookup before it
                    // collected the 3 single-row matches together), or those of a round of tests more than enough
                    let is_enough = if is_early && wanted <= 50 {
                        (wanted.max(1)..wanted + 100).contains(&count)
                    } else {
                        count >= 200
                    };
                    assert!(is_enough, "{case}: {count}");
                }
                returned.extend(read(target.columns(), count));
                if progress == Progress::NeedsInput {
                    break;
                }
            }
            returned.sort();
            expected.sort();
            assert!(returned == expected, "{case}");
        }
    }
}

#[test]
fn a_step_that_picks_no_column_is_an_error() {
    let mut rng = StdRng::seed_from_u64(3);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let sides = [side(20, 5, false, 1, &mut rng)];
    let join = Join {
        kind: LEFT,
        key: 0,
        less: None,
        build: 0,
        columns: vec![0, 11],
    };
    let input = relation(10, 5, 0, 2, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);
    let picks = |last| vec![Pick::Sum(0, 1), Pick::Column(last)];
    for (plan, message) in [
        (Plan::Project(vec![Pick::Column(5)]), "no such column"),
        (Plan::Project(picks(5)), "no such column"),
        (Plan::Probe(join), "no such column"),
    ] {
        let mut parts = parts(&[plan], &sides, allocator, &tas).unwrap();
        let mut pipeline = Pipeline::new(allocator);
        let options = (Lifetime::Batch, 0, 0);
        let returned = run(
            &mut pipeline,
            &mut parts,
            &batch.descs,
            10,
            options,
            allocator,
        );
        assert_eq!(returned.map(|_| ()).unwrap_err().message(), message);
    }
    // a root that the program does not have
    let mut parts = [project(&picks(0), false, &tas)]
        .into_iter()
        .collect::<Vec<_>>();
    if let Part::Project(_, columns) = &mut parts[0] {
        columns[0] = !1;
    }
    let options = (Lifetime::Batch, 0, 0);
    let mut pipeline = Pipeline::new(allocator);
    let returned = run(
        &mut pipeline,
        &mut parts,
        &batch.descs,
        10,
        options,
        allocator,
    );
    assert_eq!(
        returned.map(|_| ()).unwrap_err().message(),
        "no such column"
    );
}

#[test]
fn begin_rejects_rows_above_u32_max() {
    let tas = TestAllocatorState::new();
    let mut pipeline = Pipeline::new(&tas.allocator());
    // SAFETY: rejected before accessing any columns.
    let err = unsafe {
        pipeline.begin(
            &[],
            u32::MAX as usize + 1,
            0,
            Sizing { bytes: 0, is_first: true },
        )
    }
    .unwrap_err();
    assert!(
        err.message().contains("too many rows"),
        "unexpected error: {}",
        err.message()
    );
    drop(pipeline);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// The rows that each output of `plan` has, for a caller that wants `wanted_rows`, and what the
/// steps return row by row.
fn outputs_of(
    plan: &[Plan],
    sides: &[Side],
    input: &Relation,
    wanted_rows: usize,
    rng: &mut StdRng,
) -> (Vec<usize>, Vec<Row>, Vec<Row>) {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut parts = parts(plan, sides, allocator, &tas).unwrap();
    let batch = input.batch(&input.rows, rng);
    let steps = &raw mut parts;
    let mut step = |at: usize| Ok(unsafe { step_of(steps, at, 0) });
    let mut pipeline = Pipeline::new(allocator);
    let mut target = RowBatch::new(allocator);
    let (mut counts, mut returned, mut expected) = (vec![], vec![], vec![]);
    // SAFETY: the batch and the steps are there, and the pipeline uses one at a time.
    unsafe { pipeline.begin(&batch.descs, input.rows.len(), plan.len(), UNLIMITED) }.unwrap();
    loop {
        let usage = Use { lifetime: Lifetime::Batch, rows: wanted_rows };
        // SAFETY: as above.
        let progress = unsafe { pipeline.next(&mut step, usage, &mut target) }.unwrap();
        if target.rows() > 0 {
            counts.push(target.rows());
            returned.extend(read(target.columns(), target.rows()));
        }
        if progress == Progress::NeedsInput {
            break;
        }
    }
    for row in &input.rows {
        assert!(Plan::run_all(plan, row, sides, &mut expected));
    }
    (counts, returned, expected)
}

/// The rows of small batches wait for each other behind a join and behind a filter over it, but
/// not for a caller that needs only some.
#[test]
fn few_rows_of_each_batch_come_out_together() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let side = loop {
        let mut candidate = side(300, 1_000, true, 1, &mut rng);
        candidate
            .relation
            .rows
            .retain(|row| long_of(&row[0]).is_some_and(|key| key < 12));
        candidate
            .rows_by_key
            .retain(|key, _| long_of(key).is_some_and(|key| key < 12));
        if candidate.relation.rows.len() >= 3 {
            break candidate;
        }
    };
    let sides = [side];
    let join =
        |kind, columns: Vec<i32>| Plan::Probe(Join { kind, key: 0, less: None, build: 0, columns });
    // columns of the input and of the build side
    let columns = vec![0, 1, 6, 7, 8, 9, 2, 3];
    let input = relation(24 * BATCH_ROWS, 1_000, 0, 2, &mut rng);
    for plan in [
        vec![join(JoinKind::INNER, columns.clone())],
        vec![
            join(JoinKind::Semi, vec![0, 1, 2, 3, 4]),
            Plan::Project(vec![Pick::Sum(0, 1)]),
        ],
        vec![
            join(JoinKind::INNER, columns.clone()),
            Plan::Filter(0, 1),
            join(LEFT, vec![0, 9, 10, 2, 3, 4, 5, 6]),
        ],
        // a computed text, which the next batch of the projection overwrites
        vec![
            Plan::Project(vec![Pick::Column(0), Pick::Text(1), Pick::Column(3)]),
            join(JoinKind::INNER, vec![0, 1, 2, 4, 5]),
        ],
    ] {
        let (counts, returned, expected) = outputs_of(&plan, &sides, &input, usize::MAX, &mut rng);
        assert!(expected.len() > 100, "{}", expected.len());
        assert!(returned == expected, "{plan:?}");
        assert_eq!(counts, [expected.len()], "{plan:?}");
        // the first ones come from the first batch
        let (counts, returned, expected) = outputs_of(&plan, &sides, &input, 5, &mut rng);
        assert!(returned == expected, "{plan:?}");
        assert!(counts.len() >= 12, "{plan:?}: {counts:?}");
    }
}

/// Batches with rows enough go on at once, after the few that wait.
#[test]
fn few_rows_come_before_the_batch_behind_them() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let sides = [side(300, 100, true, 1, &mut rng)];
    let mut input = relation(12 * BATCH_ROWS, 100, 0, 2, &mut rng);
    for (at, row) in input.rows.iter_mut().enumerate() {
        // of the first 2 of 4 batches few rows find a key
        if at / BATCH_ROWS % 4 < 2 && at % 500 > 0 {
            row[0] = long(1_000);
        }
    }
    let join = Join {
        kind: JoinKind::INNER,
        key: 0,
        less: None,
        build: 0,
        columns: vec![0, 1, 2, 3, 9],
    };
    for later in [
        vec![],
        vec![Plan::Project(vec![Pick::Sum(0, 4), Pick::Column(2)])],
    ] {
        let plan = [vec![Plan::Probe(join.clone())], later].concat();
        let (counts, returned, expected) = outputs_of(&plan, &sides, &input, usize::MAX, &mut rng);
        assert!(returned == expected, "{plan:?}");
        let few = counts.iter().filter(|&&count| count < FEW_ROWS).count();
        assert_eq!((counts.len(), few), (9, 3), "{counts:?}");
    }
}

/// A selective step before a second filter collects 1-row trickles up to the caller's LIMIT
/// (`usage.rows`) before passing them on, and never buffers the whole morsel once a batch already
/// reaches `usage.rows`.
#[test]
fn few_rows_collects_trickle_up_to_limit_before_second_filter() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut build_row: Row = TYPES.iter().map(|&ty| value(ty, 1, false)).collect();
    build_row[0] = long(1);
    let rows_by_key = HashMap::from([(long(1), vec![build_row.clone()])]);
    let sides = [Side {
        relation: Relation::new(TYPES.to_vec(), vec![build_row], 1, &mut rng),
        rows_by_key,
    }];
    // Exactly 1 matching probe row per BATCH_ROWS chunk -> each chunk yields 1 row (< LIMIT 5).
    let mut input = relation(16 * BATCH_ROWS, 1_000, 0, 2, &mut rng);
    for (at, row) in input.rows.iter_mut().enumerate() {
        row[0] = long(if at % BATCH_ROWS == 0 { 1 } else { 999 });
        row[1] = long(10);
        row[4] = long(50);
    }
    let join = Plan::Probe(Join {
        kind: JoinKind::INNER,
        key: 0,
        less: None,
        build: 0,
        columns: vec![0, 1, 2, 3, 4],
    });
    let plan = vec![join, Plan::Filter(1, 4)];
    let (counts, returned, expected) = outputs_of(&plan, &sides, &input, 5, &mut rng);
    assert!(returned == expected);
    // 16 single-row chunks collected into batches of 5 + 5 + 5 + 1 = 4 outputs (not 16 single-row outputs).
    assert_eq!(counts, vec![5, 5, 5, 1]);
}

#[test]
fn wave4a_weak_and_moderate_filter_projection_and_filter_count() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    // Build a multi-width relation covering 1/2/4/8-byte fixed columns + >32 KiB sparse gather.
    let total_rows = 5_000usize;
    let types = [
        SqlType::BYTE,
        SqlType::SHORT,
        SqlType::INT,
        SqlType::LONG,
        SqlType::LONG,
    ];
    let mut raw_rows = Vec::with_capacity(total_rows);
    for i in 0..total_rows {
        let key = (i % 100) as i64;
        let b = (i % 120) as i8;
        let s = ((i * 7) % 30_000) as i16;
        let n = (i as i32) * 3 - 500;
        let l = (i as i64) * 11 + 17;
        raw_rows.push(vec![
            Some(vec![b as u8]),
            Some(s.to_le_bytes().to_vec()),
            Some(n.to_le_bytes().to_vec()),
            Some(l.to_le_bytes().to_vec()),
            Some(key.to_le_bytes().to_vec()),
        ]);
    }
    let rel = Relation::new(types.to_vec(), raw_rows, 1, &mut rng);
    let batch = rel.batch(&rel.rows, &mut rng);

    // Projection program: compute root 0 = col3 + col4 (infallible), root 1 = col2 + 5 (INT),
    // and emit duplicate root [!0, !0, !1, 0, 1, 2, 3] to verify duplicate roots compact once.
    let mut proj_writer = Writer::default();
    let c2 = proj_writer.column(2, SqlType::INT);
    let c3 = proj_writer.column(3, SqlType::LONG);
    let c4 = proj_writer.column(4, SqlType::LONG);
    let r0 = proj_writer.call("ADD_LONG", SqlType::LONG, &[c3, c4]);
    let k5 = proj_writer.constant(SqlType::INT, &5i32.to_le_bytes());
    let r1 = proj_writer.call("ADD_INT", SqlType::INT, &[c2, k5]);
    proj_writer.root(r0);
    proj_writer.root(r1);
    let mut proj_state = state(&proj_writer, &tas);
    proj_state.open().unwrap();
    let picked = [!0i32, !0i32, !1i32, 0, 1, 2, 3];

    // Test across 3 selectivity regimes:
    //   90% kept -> weak-filter dense eval + in-place SIMD compaction
    //   25% kept -> moderate-filter SIMD 64-bit mask compression
    //    2% kept -> sparse gather with software prefetch (>32 KiB data_size)
    // plus 0% and 100% boundary cases!
    for threshold in [0i64, 2, 25, 90, 100] {
        let mut flt_writer = Writer::default();
        let fc4 = flt_writer.column(4, SqlType::LONG);
        let thr = flt_writer.long(threshold);
        let cmp = flt_writer.call("LT_LONG", SqlType::BOOLEAN, &[fc4, thr]);
        flt_writer.root(cmp);
        let mut flt_state = state(&flt_writer, &tas);
        flt_state.open().unwrap();
        let mut flt_count_state = state(&flt_writer, &tas);
        flt_count_state.open().unwrap();

        let mut expected: Vec<Row> = Vec::new();
        for i in 0..total_rows {
            let key = (i % 100) as i64;
            if key < threshold {
                let b = (i % 120) as i8;
                let s = ((i * 7) % 30_000) as i16;
                let n = (i as i32) * 3 - 500;
                let l = (i as i64) * 11 + 17;
                let sum_l = l + key;
                let sum_n = n + 5;
                expected.push(vec![
                    Some(sum_l.to_le_bytes().to_vec()),
                    Some(sum_l.to_le_bytes().to_vec()),
                    Some(sum_n.to_le_bytes().to_vec()),
                    Some(vec![b as u8]),
                    Some(s.to_le_bytes().to_vec()),
                    Some(n.to_le_bytes().to_vec()),
                    Some(l.to_le_bytes().to_vec()),
                ]);
            }
        }

        // Run Filter -> Project through Pipeline
        let mut pipeline = Pipeline::new(&allocator);
        let mut target = RowBatch::new(&allocator);
        let flt_ptr = &raw mut flt_state;
        let proj_ptr = &raw mut proj_state;
        let mut make_step = |at: usize| -> KernelResult<Step<'_>> {
            match at {
                0 => Ok(Step::Filter { state: unsafe { &mut *flt_ptr }, share: 0 }),
                _ => Ok(Step::Project {
                    state: Some(unsafe { &mut *proj_ptr }),
                    share: 0,
                    columns: &picked,
                }),
            }
        };
        let mut actual: Vec<Row> = Vec::new();
        unsafe { pipeline.begin(&batch.descs, total_rows, 2, UNLIMITED) }.unwrap();
        loop {
            let p =
                unsafe { pipeline.next(&mut make_step, all_rows(Lifetime::Batch), &mut target) }
                    .unwrap();
            actual.extend(read(target.columns(), target.rows()));
            if p == Progress::NeedsInput {
                break;
            }
        }
        assert_eq!(actual, expected, "mismatch at threshold={threshold}");

        // Run Step::FilterCount and verify exact count without materializing columns
        let mut count_pipeline = Pipeline::new(&allocator);
        let mut count_target = RowBatch::new(&allocator);
        let count_ptr = &raw mut flt_count_state;
        let mut count_step = |_: usize| -> KernelResult<Step<'_>> {
            Ok(Step::FilterCount { state: unsafe { &mut *count_ptr }, share: 0 })
        };
        let mut counted = 0usize;
        unsafe { count_pipeline.begin(&batch.descs, total_rows, 1, UNLIMITED) }.unwrap();
        loop {
            let p = unsafe {
                count_pipeline.next(
                    &mut count_step,
                    all_rows(Lifetime::Batch),
                    &mut count_target,
                )
            }
            .unwrap();
            assert!(count_target.columns().is_empty());
            counted += count_target.rows();
            if p == Progress::NeedsInput {
                break;
            }
        }
        assert_eq!(
            counted,
            expected.len(),
            "FilterCount mismatch at threshold={threshold}"
        );
    }

    // Safety guardrail: fallible projection (CHAR -> INT cast where dropped rows have non-digit
    // CHAR 'X') MUST NOT fail under weak filter (>= 90% kept)!
    let guard_rows = 1_000usize;
    let guard_types = [SqlType::LONG, SqlType::CHAR];
    let mut g_rows = Vec::with_capacity(guard_rows);
    for i in 0..guard_rows {
        let keep = (i % 10 != 0) as i64; // 90% kept!
        let ch: u16 = if keep == 1 { b'5' as u16 } else { b'X' as u16 };
        g_rows.push(vec![
            Some(keep.to_le_bytes().to_vec()),
            Some(ch.to_le_bytes().to_vec()),
        ]);
    }
    let g_rel = Relation::new(guard_types.to_vec(), g_rows, 1, &mut rng);
    let g_batch = g_rel.batch(&g_rel.rows, &mut rng);

    let mut gf_w = Writer::default();
    let gc0 = gf_w.column(0, SqlType::LONG);
    let one = gf_w.long(1);
    let geq = gf_w.call("EQ_LONG", SqlType::BOOLEAN, &[gc0, one]);
    gf_w.root(geq);
    let mut gf_state = state(&gf_w, &tas);
    gf_state.open().unwrap();

    let mut gp_w = Writer::default();
    let gch = gp_w.column(1, SqlType::CHAR);
    let gcast = gp_w.call("CAST", SqlType::INT, &[gch]);
    gp_w.root(gcast);
    let mut gp_state = state(&gp_w, &tas);
    gp_state.open().unwrap();
    let g_picked = [!0i32];

    let mut g_pipe = Pipeline::new(&allocator);
    let mut g_target = RowBatch::new(&allocator);
    let gf_ptr = &raw mut gf_state;
    let gp_ptr = &raw mut gp_state;
    let mut g_step = |at: usize| -> KernelResult<Step<'_>> {
        match at {
            0 => Ok(Step::Filter { state: unsafe { &mut *gf_ptr }, share: 0 }),
            _ => Ok(Step::Project {
                state: Some(unsafe { &mut *gp_ptr }),
                share: 0,
                columns: &g_picked,
            }),
        }
    };
    let mut kept_rows = 0usize;
    unsafe { g_pipe.begin(&g_batch.descs, guard_rows, 2, UNLIMITED) }.unwrap();
    loop {
        let p =
            unsafe { g_pipe.next(&mut g_step, all_rows(Lifetime::Batch), &mut g_target) }.unwrap();
        assert_ne!(
            p,
            Progress::Failed,
            "dropped non-digit CHAR must not fail projection"
        );
        for row in read(g_target.columns(), g_target.rows()) {
            assert_eq!(row, vec![Some(5i32.to_le_bytes().to_vec())]);
            kept_rows += 1;
        }
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(kept_rows, 900);
}

/// Regression test for `[H1]`: a fixed-width root over a variable-width intermediate
/// (`LENGTH_VARCHAR(UPPER(big_varchar))`) MUST be rejected by `can_eval_dense_masked` so dropped
/// rows with huge strings never allocate arena memory or trigger spurious OOM under a tight query
/// memory limit.
#[test]
fn wave4a_dense_masked_rejects_variable_intermediates_under_tight_memory_limit() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let total_rows = 1_000usize;
    let small = b"abcd".to_vec();
    let huge = vec![b'x'; 64 * 1024]; // 200 dropped rows * 64 KiB = 12.8 MiB if evaluated densely
    let mut rows = Vec::with_capacity(total_rows);
    for i in 0..total_rows {
        let is_kept = i % 5 != 0; // 80% kept (>= 50% weak-filter threshold)
        rows.push(vec![
            Some((is_kept as i32).to_le_bytes().to_vec()),
            Some(if is_kept { small.clone() } else { huge.clone() }),
        ]);
    }
    let rel = Relation::new(vec![SqlType::INT, SqlType::VARCHAR], rows, 1, &mut rng);
    let batch = rel.batch(&rel.rows, &mut rng);

    // 2 MiB query limit easily fits 800 * 4-byte outputs (~3 KiB), but would immediately OOM if
    // `UPPER` ran densely on the 200 dropped 64 KiB strings (~12.8 MiB).
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(2 << 20);
    let allocator = tas.allocator();

    let mut flt_w = Writer::default();
    let f_flag = flt_w.column(0, SqlType::INT);
    let f_one = flt_w.constant(SqlType::INT, &1i32.to_le_bytes());
    let f_eq = flt_w.call("EQ_INT", SqlType::BOOLEAN, &[f_flag, f_one]);
    flt_w.root(f_eq);
    let mut flt_state = state(&flt_w, &tas);
    flt_state.open().unwrap();

    let mut proj_w = Writer::default();
    let p_vc = proj_w.column(1, SqlType::VARCHAR);
    let p_upper = proj_w.call("UPPER", SqlType::STRING, &[p_vc]);
    let p_len = proj_w.call("LENGTH_STR", SqlType::INT, &[p_upper]);
    proj_w.root(p_len);
    let mut proj_state = state(&proj_w, &tas);
    proj_state.open().unwrap();

    // Verify `can_eval_dense_masked` explicitly rejects variable-width intermediates.
    let dummy_mask = FilterMask {
        words: [u64::MAX; BATCH_ROWS / 64],
        base_row: 0,
        total_rows,
        kept_rows: 800,
        index_ptr: 0,
    };
    let mut dense_cols = AcVec::new_in(allocator.clone());
    assert!(
        !can_eval_dense_masked(&proj_state, &batch.descs, &dummy_mask, &mut dense_cols).unwrap(),
        "program with variable-width intermediate must not use dense masked evaluation"
    );

    let picked = [!0i32];
    let mut pipeline = Pipeline::new(&allocator);
    let mut target = RowBatch::new(&allocator);
    let flt_ptr = &raw mut flt_state;
    let proj_ptr = &raw mut proj_state;
    let mut step = |at: usize| -> KernelResult<Step<'_>> {
        match at {
            0 => Ok(Step::Filter { state: unsafe { &mut *flt_ptr }, share: 0 }),
            _ => Ok(Step::Project {
                state: Some(unsafe { &mut *proj_ptr }),
                share: 0,
                columns: &picked,
            }),
        }
    };
    let mut kept = 0usize;
    unsafe { pipeline.begin(&batch.descs, total_rows, 2, UNLIMITED) }.unwrap();
    loop {
        let p =
            unsafe { pipeline.next(&mut step, all_rows(Lifetime::Batch), &mut target) }.unwrap();
        assert_ne!(p, Progress::Failed);
        for row in read(target.columns(), target.rows()) {
            assert_eq!(row, vec![Some(4i32.to_le_bytes().to_vec())]);
            kept += 1;
        }
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(kept, 800);
    drop((dense_cols, target, pipeline, proj_state, flt_state));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Covers `Step::FilterCount` edge cases: fallible filter fallback (`Progress::Failed`),
/// `wanted < rows` (`LIMIT`), empty batch (`rows == 0`), and long batches exceeding
/// `ROUNDS * BATCH_ROWS = 16_384` rows.
#[test]
fn wave4a_filter_count_edge_cases() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    // 1. Empty batch (`rows == 0`), `wanted < rows` (LIMIT), and long batch (> ROUNDS * BATCH_ROWS).
    let long_rows = ROUNDS * BATCH_ROWS + 5_000;
    let mut rows = Vec::with_capacity(long_rows);
    let mut expected_long = 0usize;
    for i in 0..long_rows {
        let v = (i % 7) as i64;
        if v < 3 {
            expected_long += 1;
        }
        rows.push(vec![Some(v.to_le_bytes().to_vec())]);
    }
    let rel = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
    let batch = rel.batch(&rel.rows, &mut rng);

    let mut w = Writer::default();
    let c0 = w.column(0, SqlType::LONG);
    let three = w.long(3);
    let lt = w.call("LT_LONG", SqlType::BOOLEAN, &[c0, three]);
    w.root(lt);
    let mut flt = state(&w, &tas);
    flt.open().unwrap();

    // Empty batch
    {
        let mut pipeline = Pipeline::new(&allocator);
        let mut target = RowBatch::new(&allocator);
        let ptr = &raw mut flt;
        let mut step = |_: usize| -> KernelResult<Step<'_>> {
            Ok(Step::FilterCount { state: unsafe { &mut *ptr }, share: 0 })
        };
        unsafe { pipeline.begin(&batch.descs, 0, 1, UNLIMITED) }.unwrap();
        let p =
            unsafe { pipeline.next(&mut step, all_rows(Lifetime::Batch), &mut target) }.unwrap();
        assert_eq!(p, Progress::NeedsInput);
        assert_eq!(target.rows(), 0);
        assert!(target.columns().is_empty());
    }

    // `wanted < rows` (LIMIT 123)
    {
        let mut pipeline = Pipeline::new(&allocator);
        let mut target = RowBatch::new(&allocator);
        let ptr = &raw mut flt;
        let mut step = |_: usize| -> KernelResult<Step<'_>> {
            Ok(Step::FilterCount { state: unsafe { &mut *ptr }, share: 0 })
        };
        unsafe { pipeline.begin(&batch.descs, 1_000, 1, UNLIMITED) }.unwrap();
        let limited = Use { rows: 123, lifetime: Lifetime::Batch };
        let p = unsafe { pipeline.next(&mut step, limited, &mut target) }.unwrap();
        assert_eq!(target.rows(), 123);
        assert!(target.columns().is_empty());
        assert_eq!(p, Progress::HasOutput);
    }

    // Long batch > ROUNDS * BATCH_ROWS (20_000 rows)
    {
        let mut pipeline = Pipeline::new(&allocator);
        let mut target = RowBatch::new(&allocator);
        let ptr = &raw mut flt;
        let mut step = |_: usize| -> KernelResult<Step<'_>> {
            Ok(Step::FilterCount { state: unsafe { &mut *ptr }, share: 0 })
        };
        let mut total = 0usize;
        let mut calls = 0usize;
        unsafe { pipeline.begin(&batch.descs, long_rows, 1, UNLIMITED) }.unwrap();
        loop {
            calls += 1;
            let p = unsafe { pipeline.next(&mut step, all_rows(Lifetime::Batch), &mut target) }
                .unwrap();
            assert!(target.columns().is_empty());
            total += target.rows();
            if p == Progress::NeedsInput {
                break;
            }
        }
        assert!(
            calls >= 2,
            "long batch exceeding ROUNDS * BATCH_ROWS must span multiple FilterCount calls"
        );
        assert_eq!(total, expected_long);
    }

    // 2. Fallible filter predicate falls back to `filter` and reports `Progress::Failed`.
    {
        let fail_rows = 128usize;
        let mut f_rows = Vec::with_capacity(fail_rows);
        for i in 0..fail_rows {
            let ch: u16 = if i == 50 { b'X' as u16 } else { b'5' as u16 };
            f_rows.push(vec![Some(ch.to_le_bytes().to_vec())]);
        }
        let f_rel = Relation::new(vec![SqlType::CHAR], f_rows, 1, &mut rng);
        let f_batch = f_rel.batch(&f_rel.rows, &mut rng);

        let mut fw = Writer::default();
        let fc0 = fw.column(0, SqlType::CHAR);
        let cast = fw.call("CAST", SqlType::INT, &[fc0]);
        let zero = fw.constant(SqlType::INT, &0i32.to_le_bytes());
        let gt = fw.call("LT_INT", SqlType::BOOLEAN, &[zero, cast]);
        fw.root(gt);
        let mut f_state = state(&fw, &tas);
        f_state.open().unwrap();

        let mut pipeline = Pipeline::new(&allocator);
        let mut target = RowBatch::new(&allocator);
        let ptr = &raw mut f_state;
        let mut step = |_: usize| -> KernelResult<Step<'_>> {
            Ok(Step::FilterCount { state: unsafe { &mut *ptr }, share: 0 })
        };
        unsafe { pipeline.begin(&f_batch.descs, fail_rows, 1, UNLIMITED) }.unwrap();
        // Call 1 yields the 50 valid rows preceding the failure, then Call 2 reports `Failed`.
        let p1 =
            unsafe { pipeline.next(&mut step, all_rows(Lifetime::Batch), &mut target) }.unwrap();
        assert_eq!(p1, Progress::HasOutput);
        assert_eq!(target.rows(), 50);
        let p2 =
            unsafe { pipeline.next(&mut step, all_rows(Lifetime::Batch), &mut target) }.unwrap();
        assert_eq!(p2, Progress::Failed);
        let err = target.failure().expect("expected cell failure on row 50");
        assert_eq!(err.row, 50);
    }
    drop(flt);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn tail_group_push_fuses_filter_project_empty_all_filtered_tokens_and_errors() {
    use crate::kernel::agg::create::Function;
    use crate::kernel::group::{AggregateCall, GroupDriver, GroupReader, GroupSpec, Grouping};

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0x5B2_0003);

    // 1. Filter (col0 % 2 == 0) -> Project (col0, col1 * 2) -> GroupPush (GROUP BY col0, sum, count, first, last)
    let total_rows = 5_000usize;
    let mut rows = Vec::with_capacity(total_rows);
    let mut expected: std::collections::BTreeMap<i64, (i64, i64, i64, i64)> =
        std::collections::BTreeMap::new();
    for i in 0..total_rows {
        let key = (i % 17) as i64;
        let val = (i as i64) * 3 - 500;
        let pass = i % 2 == 0;
        rows.push(vec![
            Some(key.to_le_bytes().to_vec()),
            Some(val.to_le_bytes().to_vec()),
            Some((pass as u8).to_le_bytes().to_vec()),
        ]);
        if pass {
            let doubled = val * 2;
            expected
                .entry(key)
                .and_modify(|(s, c, _, l)| {
                    *s += doubled;
                    *c += 1;
                    *l = doubled;
                })
                .or_insert((doubled, 1, doubled, doubled));
        }
    }
    let rel = Relation::new(
        vec![SqlType::LONG, SqlType::LONG, SqlType::BOOLEAN],
        rows,
        1,
        &mut rng,
    );
    let batch = rel.batch(&rel.rows, &mut rng);

    // Filter on col 2 (BOOLEAN)
    let mut fw = Writer::default();
    let f_col = fw.column(2, SqlType::BOOLEAN);
    fw.root(f_col);
    let mut flt_state = state(&fw, &tas);
    flt_state.open().unwrap();

    // Project: [col0, col1 * 2]
    let mut pw = Writer::default();
    let p_c1 = pw.column(1, SqlType::LONG);
    let two = pw.constant(SqlType::LONG, &2i64.to_le_bytes());
    let mul = pw.call("MUL_LONG", SqlType::LONG, &[p_c1, two]);
    pw.root(mul);
    let mut proj_state = state(&pw, &tas);
    proj_state.open().unwrap();
    let proj_cols = [0i32, !0i32];

    let args = [(1u32, SqlType::LONG)];
    let calls = [
        AggregateCall {
            function: Function::Sum,
            args: &args,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::First,
            args: &args,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::Last,
            args: &args,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
    ];
    let spec = Arc::try_new_in(
        GroupSpec::new(&[(0u32, SqlType::LONG)], &calls, &allocator).unwrap(),
        allocator.clone(),
    )
    .unwrap();
    let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, &allocator).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

    let mut pipeline = Pipeline::new(&allocator);
    let mut target = RowBatch::new(&allocator);
    let flt_ptr = &raw mut flt_state;
    let proj_ptr = &raw mut proj_state;
    let grp_ptr = &raw const grouping;
    let drv_ptr = &raw mut driver;
    let lasting = [0u8, 0u8];

    // Push full 5_000-row batch across multiple internal chunks in a single pipeline execution.
    let mut step = |at: usize| -> KernelResult<Step<'_>> {
        match at {
            0 => Ok(Step::Filter { state: unsafe { &mut *flt_ptr }, share: 0 }),
            1 => Ok(Step::Project {
                state: Some(unsafe { &mut *proj_ptr }),
                share: 0,
                columns: &proj_cols,
            }),
            2 => Ok(Step::GroupPush {
                grouping: unsafe { &*grp_ptr },
                driver: unsafe { &mut *drv_ptr },
                lasting: &lasting,
                first_token: 100,
                is_backward: false,
            }),
            _ => Err(KernelError::invalid("unexpected step")),
        }
    };

    unsafe { pipeline.begin(&batch.descs, total_rows, 3, UNLIMITED) }.unwrap();
    let mut calls_count = 0usize;
    loop {
        calls_count += 1;
        let p =
            unsafe { pipeline.next(&mut step, all_rows(Lifetime::Batch), &mut target) }.unwrap();
        assert_eq!(
            target.rows(),
            0,
            "tail GroupPush must not emit rows to target"
        );
        if p == Progress::NeedsInput {
            break;
        }
        assert_eq!(p, Progress::NotDone);
    }
    assert_eq!(
        calls_count, 1,
        "5_000-row filtered batch must fuse into a single next() call"
    );
    assert_eq!(pipeline.group_pushed_rows(), (total_rows / 2) as u64);

    // Empty batch (0 rows) and all-filtered batch must push 0 rows cleanly.
    unsafe { pipeline.begin(&batch.descs, 0, 3, UNLIMITED) }.unwrap();
    let p_empty =
        unsafe { pipeline.next(&mut step, all_rows(Lifetime::Batch), &mut target) }.unwrap();
    assert_eq!(p_empty, Progress::NeedsInput);
    assert_eq!(pipeline.group_pushed_rows(), 0);

    // Reject GroupPush when placed at non-tail position.
    let mut bad_step = |at: usize| -> KernelResult<Step<'_>> {
        match at {
            0 => Ok(Step::GroupPush {
                grouping: unsafe { &*grp_ptr },
                driver: unsafe { &mut *drv_ptr },
                lasting: &lasting,
                first_token: 0,
                is_backward: false,
            }),
            1 => Ok(Step::Filter { state: unsafe { &mut *flt_ptr }, share: 0 }),
            _ => Err(KernelError::invalid("unexpected step")),
        }
    };
    unsafe { pipeline.begin(&batch.descs, 16, 2, UNLIMITED) }.unwrap();
    let err = unsafe { pipeline.next(&mut bad_step, all_rows(Lifetime::Batch), &mut target) }
        .unwrap_err();
    assert!(
        err.message().contains("last step"),
        "unexpected error: {err}"
    );

    // Finish grouping and verify exact aggregate results (including multi-chunk first/last tokens).
    grouping.finish(&mut driver).unwrap();
    while grouping.next_round().unwrap() > 0 {}
    let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
    let mut out_batch = RowBatch::new(&allocator);
    let mut actual = std::collections::BTreeMap::new();
    for part in 0..grouping.parts().unwrap() {
        reader.begin(part);
        loop {
            let p = unsafe { reader.next(&grouping, &mut out_batch) }.unwrap();
            let n = out_batch.rows();
            if n > 0 {
                let cols = out_batch.columns();
                for r in 0..n {
                    let read_i64 = |c: usize| unsafe {
                        let d = &cols[c];
                        let idx = if d.index != 0 {
                            *(d.index as *const u32).add(r) as usize
                        } else {
                            (d.identity_start as isize + (r as isize) * (d.identity_step as isize))
                                as usize
                        };
                        *(d.data as *const i64).add(idx)
                    };
                    actual.insert(
                        read_i64(0),
                        (read_i64(1), read_i64(2), read_i64(3), read_i64(4)),
                    );
                }
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
    }
    assert_eq!(actual, expected);

    drop(out_batch);
    drop(reader);
    drop(target);
    drop(pipeline);
    drop(driver);
    drop(grouping);
    drop(spec);
    drop(proj_state);
    drop(flt_state);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn stage_few_preserves_group_lasting_for_input_columns_only() {
    use crate::kernel::agg::create::Function;
    use crate::kernel::group::{AggregateCall, GroupDriver, GroupReader, GroupSpec, Grouping};
    use std::sync::Arc;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0x637_0001);

    // 1. Highly selective Filter (~2% pass -> guaranteed Active::Few accumulation) -> Project
    //    (pass-through VARCHAR col0 + computed VARCHAR `concat(col0, '_x')` col1) -> GroupPush.
    //    Pass `lasting = [1, 1]` (deliberately flagging computed col1 too) to verify that
    //    `Pipeline` preserves `lasting[0] = 1` for the pass-through input column while clearing
    //    `lasting[1] = 0` for the StageFew-materialized computed column so multi-batch reuse
    //    never reads overwritten StageFew arena bytes.
    let total_rows = 4_096usize;
    let mut rows = Vec::with_capacity(total_rows);
    let mut expected: std::collections::BTreeMap<(Vec<u8>, Vec<u8>), i64> =
        std::collections::BTreeMap::new();
    for r in 0..total_rows {
        let pass = r % 50 == 7;
        let text = format!(
            "  https://questdb.io/url/{:04}/{}  ",
            r % 19,
            "a".repeat(96)
        );
        if pass {
            let k0 = text.as_bytes().to_vec();
            let k1 = text.trim().as_bytes().to_vec();
            *expected.entry((k0, k1)).or_insert(0) += 1;
        }
        rows.push(vec![Some(text.into_bytes()), Some(vec![u8::from(pass)])]);
    }
    let rel = Relation::new(vec![SqlType::VARCHAR, SqlType::BOOLEAN], rows, 1, &mut rng);
    let batch = rel.batch(&rel.rows, &mut rng);

    let mut fw = Writer::default();
    let f_col = fw.column(1, SqlType::BOOLEAN);
    fw.root(f_col);
    let mut flt_state = state(&fw, &tas);
    flt_state.open().unwrap();

    let mut pw = Writer::default();
    let p_c0 = pw.column(0, SqlType::VARCHAR);
    let trimmed = pw.call("TRIM", SqlType::VARCHAR, &[p_c0]);
    pw.root(trimmed);
    let mut proj_state = state(&pw, &tas);
    proj_state.open().unwrap();
    let proj_cols = [0i32, !0i32];

    let calls = [AggregateCall {
        function: Function::CountStar,
        args: &[],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    }];
    let spec = Arc::try_new_in(
        GroupSpec::new(
            &[(0u32, SqlType::VARCHAR), (1u32, SqlType::VARCHAR)],
            &calls,
            &allocator,
        )
        .unwrap(),
        allocator.clone(),
    )
    .unwrap();
    let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, &allocator).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let mut pipeline = Pipeline::new(&allocator);
    let mut target = RowBatch::new(&allocator);
    let flt_ptr = &raw mut flt_state;
    let proj_ptr = &raw mut proj_state;
    let grp_ptr = &raw const grouping;
    let drv_ptr = &raw mut driver;
    let lasting = [1u8, 1u8];

    let mut step = |at: usize| -> KernelResult<Step<'_>> {
        match at {
            0 => Ok(Step::Filter { state: unsafe { &mut *flt_ptr }, share: 0 }),
            1 => Ok(Step::Project {
                state: Some(unsafe { &mut *proj_ptr }),
                share: 0,
                columns: &proj_cols,
            }),
            2 => Ok(Step::GroupPush {
                grouping: unsafe { &*grp_ptr },
                driver: unsafe { &mut *drv_ptr },
                lasting: &lasting,
                first_token: 0,
                is_backward: false,
            }),
            _ => Err(KernelError::invalid("unexpected step")),
        }
    };

    // Push the batch twice so StageFew reuses its Value buffers across batches.
    for _ in 0..2 {
        unsafe { pipeline.begin(&batch.descs, total_rows, 3, UNLIMITED) }.unwrap();
        loop {
            let p = unsafe { pipeline.next(&mut step, all_rows(Lifetime::Batch), &mut target) }
                .unwrap();
            if p == Progress::NeedsInput {
                break;
            }
            assert_eq!(p, Progress::NotDone);
        }
    }
    grouping.finish(&mut driver).unwrap();
    while grouping.next_round().unwrap() > 0 {}
    let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
    let mut out_batch = RowBatch::new(&allocator);
    let mut actual: std::collections::BTreeMap<(Vec<u8>, Vec<u8>), i64> =
        std::collections::BTreeMap::new();
    for part in 0..grouping.parts().unwrap() {
        reader.begin(part);
        loop {
            let p = unsafe { reader.next(&grouping, &mut out_batch) }.unwrap();
            let n = out_batch.rows();
            if n > 0 {
                let decoded = read(out_batch.columns(), n);
                for row in decoded {
                    let k0 = row[0].clone().unwrap();
                    let k1 = row[1].clone().unwrap();
                    let cnt =
                        i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
                    actual.insert((k0, k1), cnt);
                }
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
    }
    let doubled_expected: std::collections::BTreeMap<_, _> =
        expected.into_iter().map(|(k, v)| (k, v * 2)).collect();
    assert_eq!(actual, doubled_expected);

    drop((
        out_batch, reader, target, pipeline, driver, grouping, spec, proj_state, flt_state,
    ));

    // 2. Verify zero-copy RSS savings through StageFew when `lasting = [1]` vs `lasting = [0]`,
    //    and exercise `lasting_scratch` (> 64 columns).
    let run_lasting_rss = |lasting_flag: u8, extra_cols: usize| -> usize {
        let sub_tas = TestAllocatorState::new();
        let sub_alloc = sub_tas.allocator();
        let mut sub_rng = StdRng::seed_from_u64(0x637_0002);
        let n_rows = 4_096usize;
        let mut types = vec![SqlType::VARCHAR, SqlType::BOOLEAN];
        types.resize(2 + extra_cols, SqlType::INT);
        let mut r_data = Vec::with_capacity(n_rows);
        for r in 0..n_rows {
            let pass = r % 16 == 3; // 256 distinct 512-byte keys (~128 KiB payload!)
            let mut row = Vec::with_capacity(2 + extra_cols);
            row.push(Some(format!("url/{r:06}/{}", "z".repeat(500)).into_bytes()));
            row.push(Some(vec![u8::from(pass)]));
            for _ in 0..extra_cols {
                row.push(Some(0i32.to_le_bytes().to_vec()));
            }
            r_data.push(row);
        }
        let rel = Relation::new(types, r_data, 1, &mut sub_rng);
        let batch = rel.batch(&rel.rows, &mut sub_rng);

        let mut fw = Writer::default();
        let f_col = fw.column(1, SqlType::BOOLEAN);
        fw.root(f_col);
        let mut flt = state(&fw, &sub_tas);
        flt.open().unwrap();

        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = Arc::try_new_in(
            GroupSpec::new(&[(0u32, SqlType::VARCHAR)], &calls, &sub_alloc).unwrap(),
            sub_alloc.clone(),
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, &sub_alloc).unwrap();
        let mut driver = GroupDriver::new(Arc::clone(&spec), &sub_alloc).unwrap();
        let mut pipe = Pipeline::new(&sub_alloc);
        let mut tgt = RowBatch::new(&sub_alloc);
        let mut last = vec![0u8; 2 + extra_cols];
        last[0] = lasting_flag;

        let flt_p = &raw mut flt;
        let grp_p = &raw const grouping;
        let drv_p = &raw mut driver;
        let mut step = |at: usize| -> KernelResult<Step<'_>> {
            match at {
                0 => Ok(Step::Filter { state: unsafe { &mut *flt_p }, share: 0 }),
                1 => Ok(Step::GroupPush {
                    grouping: unsafe { &*grp_p },
                    driver: unsafe { &mut *drv_p },
                    lasting: &last,
                    first_token: 0,
                    is_backward: false,
                }),
                _ => Err(KernelError::invalid("unexpected step")),
            }
        };
        unsafe { pipe.begin(&batch.descs, n_rows, 2, UNLIMITED) }.unwrap();
        loop {
            let p = unsafe { pipe.next(&mut step, all_rows(Lifetime::Batch), &mut tgt) }.unwrap();
            if p == Progress::NeedsInput {
                break;
            }
        }
        assert_eq!(pipe.group_pushed_rows(), 256);
        let rss = sub_tas.rss_mem_used();
        drop((tgt, pipe, driver, grouping, spec, flt));
        assert_eq!(sub_tas.rss_mem_used(), 0);
        rss
    };

    let rss_copy = run_lasting_rss(0, 0);
    let rss_lasting = run_lasting_rss(1, 0);
    // 256 * ~512B = ~131 KiB saved when StageFew preserves `lasting[0] = 1`.
    assert!(
        rss_lasting + 100_000 < rss_copy,
        "expected lasting=1 through StageFew to avoid copying ~131 KiB of VARCHAR keys (copy={rss_copy}, lasting={rss_lasting})"
    );
    // Also exercise `lasting_scratch` heap fallback (> 64 columns).
    let rss_wide_copy = run_lasting_rss(0, 68);
    let rss_wide_lasting = run_lasting_rss(1, 68);
    assert!(
        rss_wide_lasting + 100_000 < rss_wide_copy,
        "expected lasting_scratch (>64 cols) to avoid copying VARCHAR keys (copy={rss_wide_copy}, lasting={rss_wide_lasting})"
    );

    assert_eq!(tas.rss_mem_used(), 0);
}
