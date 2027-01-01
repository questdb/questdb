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

//! Stream GROUP BY: morsels in any order, on any driver.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::error::KernelError;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::tests::fixed;
use crate::kernel::group::{GroupInput, StreamDriver, StreamGrouping, StreamSpec};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::tokens::Tokens;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::SeedableRng;
use std::slice::from_ref;
use std::sync::{Arc, Mutex};

/// What a driver does next with its morsels.
enum Step {
    Begin(usize),
    Push(Batch, Range<usize>),
    /// Takes the groups that are complete while the morsel goes on.
    Take,
    /// Ends the morsel before the one of this number, or before none.
    End(Option<usize>),
    /// Ends the morsels before the one of this number, which the driver read as one.
    Leave(usize),
    /// Ends the input, which had so many morsels.
    Seal(usize),
}

struct Worker<'a> {
    driver: StreamDriver,
    grouping: &'a StreamGrouping,
    /// The last step first.
    steps: Vec<Step>,
    is_backward: bool,
    morsel: usize,
    has_more: bool,
    outputs: Outputs,
    /// The rows of each batch of output, with the morsel they came with.
    output: &'a Mutex<Vec<(usize, Vec<Row>)>>,
}

impl Worker<'_> {
    /// Calls the driver once more. Returns the progress, or `None` when it has no more to do.
    fn step(&mut self) -> KernelResult<Option<Progress>> {
        let (driver, batch) = (&mut self.driver, self.outputs.batch());
        // a step whose output is not all out, and that of a `push` comes again
        let mut again = None;
        // SAFETY: the batches are there for their calls, and the texts that the aggregates point
        // at last.
        let progress = unsafe {
            if self.has_more {
                driver.next(self.grouping, batch)?
            } else {
                match self.steps.pop() {
                    None => return Ok(None),
                    Some(Step::Begin(morsel)) => {
                        driver.begin(morsel)?;
                        self.morsel = morsel;
                        return Ok(Some(Progress::NeedsInput));
                    }
                    Some(Step::Push(input, range)) => {
                        let progress = driver.push(
                            self.grouping,
                            &GroupInput {
                                columns: &input.descs,
                                rows: range.len(),
                                tokens: if self.is_backward {
                                    Tokens::Down(!(range.start as u64))
                                } else {
                                    Tokens::From(range.start as u64)
                                },
                                lasting: &[],
                            },
                            batch,
                        )?;
                        if progress == Progress::HasOutput {
                            again = Some(Step::Push(input, range));
                        } else {
                            input.end();
                        }
                        progress
                    }
                    Some(Step::Take) => driver.next(self.grouping, batch)?,
                    Some(Step::End(next)) => {
                        driver.end(next)?;
                        driver.next(self.grouping, batch)?
                    }
                    Some(Step::Leave(next)) => {
                        driver.leave(self.grouping, next)?;
                        return Ok(Some(Progress::NeedsInput));
                    }
                    Some(Step::Seal(morsels)) => {
                        driver.seal(self.grouping, morsels)?;
                        self.morsel = morsels;
                        driver.next(self.grouping, batch)?
                    }
                }
            }
        };
        let failure = self.outputs.batch().failure();
        assert_eq!(progress == Progress::Failed, failure.is_some());
        let rows = self.outputs.take();
        let has_output = progress == Progress::HasOutput;
        assert!(!has_output || !rows.is_empty());
        self.has_more = has_output && again.is_none();
        self.steps.extend(again);
        if !rows.is_empty() {
            self.output.lock().unwrap().push((self.morsel, rows));
        }
        Ok(Some(progress))
    }
}

/// How an execution goes.
struct Run<'a> {
    morsels: &'a [Range<usize>],
    has_threads: bool,
    /// The steps after which it ends, unless it goes on to the end of its input.
    stop: Option<usize>,
}

/// The states that compute the keys of the drivers.
struct OpenKeys(Vec<*mut State>);

impl Drop for OpenKeys {
    fn drop(&mut self) {
        for state in self.0.drain(..) {
            // SAFETY: the state came from a box, and its driver is gone.
            drop(unsafe { Box::from_raw(state) });
        }
    }
}

impl Case {
    /// Groups the rows of the relation, which are ordered by the first `ordered` keys, in
    /// `morsels`. Returns the output of the morsels, one after the other, and whether a cell
    /// failed: then its driver takes no other morsel, and the output is that before the first
    /// one that is missing. Another execution, which may have stopped at any time, may have
    /// used the objects before.
    pub(super) fn stream(
        &self,
        ordered: usize,
        morsels: &[Range<usize>],
        drivers: usize,
        has_threads: bool,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, bool)> {
        let allocator = &tas.allocator();
        let (first, others) = (
            self.key_columns(0..ordered),
            self.key_columns(ordered..self.keys),
        );
        let spec = self.with_calls(|calls| {
            StreamSpec::new(&first, &others, calls, self.is_backward, allocator)
        })?;
        assert_eq!(spec.columns(), self.keys + self.calls.len());
        let spec = shared(spec, allocator)?;
        let mut grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut keys = OpenKeys(vec![]);
        let mut own = vec![];
        for _ in 0..drivers {
            own.push(StreamDriver::new(Arc::clone(&spec), allocator)?);
        }
        if rng.random() {
            self.compute_keys(&first, &mut own, &mut keys, tas)?;
            let stop = Some(rng.random_range(0..3 * morsels.len()));
            let others = random_morsels(self.relation.rows.len(), 5, rng);
            let others = if rng.random() { morsels } else { &others };
            let run = Run { morsels: others, has_threads: false, stop };
            own = self.run_stream(run, &grouping, own, rng, tas)?.0;
            let excess = &mut Excess::new(random_excess(rng));
            own.iter_mut().for_each(|own| own.renew(excess));
            grouping.renew(excess);
        }
        self.compute_keys(&first, &mut own, &mut keys, tas)?;
        let run = Run { morsels, has_threads, stop: None };
        let (_, rows, has_failed) = self.run_stream(run, &grouping, own, rng, tas)?;
        Ok((rows, has_failed))
    }

    /// Opens the states of an execution whose drivers compute the ordered key.
    fn compute_keys(
        &self,
        ordered: &[(u32, SqlType)],
        drivers: &mut [StreamDriver],
        keys: &mut OpenKeys,
        tas: &TestAllocatorState,
    ) -> KernelResult<()> {
        if self.is_computed {
            for driver in drivers {
                let state = Box::into_raw(Box::new(same_key(ordered[0].1, tas)));
                keys.0.push(state);
                // SAFETY: `keys` closes the state behind the drivers, one of which uses it.
                unsafe { driver.compute_key(state) }?;
            }
        }
        Ok(())
    }

    fn run_stream(
        &self,
        run: Run,
        grouping: &StreamGrouping,
        drivers: Vec<StreamDriver>,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<StreamDriver>, Vec<Row>, bool)> {
        let Run { morsels, has_threads, stop } = run;
        let allocator = &tas.allocator();
        let output = &Mutex::new(vec![]);
        let new_worker = |driver| Worker {
            is_backward: self.is_backward,
            driver,
            grouping,
            steps: vec![],
            morsel: 0,
            has_more: false,
            outputs: Outputs::with_symbols(self.symbols(), allocator),
            output,
        };
        let mut workers: Vec<Worker> = drivers.into_iter().map(new_worker).collect();
        // the first driver may read the first morsels as one, while the others wait
        let joined = if rng.random() {
            rng.random_range(0..=morsels.len())
        } else {
            0
        };
        // they may be all, and end the input. Otherwise the others join it as it reads the last of
        // them, or behind that one
        let is_last = joined > 0 && joined == morsels.len() && rng.random();
        let leaves = joined > 0 && !is_last && rng.random();
        let push = |steps: &mut Vec<Step>, morsel: usize, rng: &mut StdRng| {
            let all = &morsels[morsel];
            for range in cut(all.len(), 3 * BATCH_ROWS, rng).into_iter().rev() {
                let range = all.start + range.start..all.start + range.end;
                let rows = &self.relation.rows[range.clone()];
                let batch = self.relation.batch(rows, rng);
                steps.push(Step::Push(batch, range));
            }
        };
        // drivers take the other morsels in any order
        let mut order: Vec<usize> = (joined..morsels.len()).collect();
        for i in (1..order.len()).rev() {
            order.swap(i, rng.random_range(0..=i));
        }
        for morsel in order {
            let count = workers.len();
            let steps = &mut workers[rng.random_range(0..count)].steps;
            steps.push(Step::End(Some(morsel + 1)));
            push(steps, morsel, rng);
            steps.push(Step::Begin(morsel));
        }
        let mut lead = vec![];
        if leaves {
            lead.push(Step::Leave(joined));
        } else if joined > 0 {
            let steps = &mut workers[0].steps;
            steps.push(Step::End((!is_last).then_some(joined)));
            push(steps, joined - 1, rng);
        }
        for morsel in (0..if leaves {
            joined
        } else {
            joined.saturating_sub(1)
        })
            .rev()
        {
            lead.push(Step::Take);
            push(&mut lead, morsel, rng);
        }
        if joined > 0 {
            lead.push(Step::Begin(0));
        }
        // the first morsel without all of its output, once a cell failed
        let cut = Mutex::new(None);
        let ended = Mutex::new(vec![]);
        // calls the worker once more, and tells whether it goes on
        let step = |worker: &mut Worker| -> KernelResult<bool> {
            let progress = worker.step()?;
            if progress == Some(Progress::Failed) {
                let begun = |step: &Step| match step {
                    Step::Begin(morsel) => Some(*morsel),
                    _ => None,
                };
                let left = worker.steps.iter().filter_map(begun);
                *cut.lock().unwrap() = left.chain([worker.morsel + 1]).min();
                return Ok(false);
            }
            Ok(progress.is_some())
        };
        let others = std::mem::replace(&mut workers[0].steps, lead);
        while step(&mut workers[0])? {}
        if cut.lock().unwrap().is_none() {
            workers[0].steps = others;
        } else {
            // the query fails before the others read a row
            let workers = workers.drain(..).map(Passed);
            ended.lock().unwrap().extend(workers);
        }
        if has_threads {
            for_each_driver(workers, true, |_, mut worker| {
                while step(&mut worker)? {}
                ended.lock().unwrap().push(Passed(worker));
                Ok(())
            })?;
        } else {
            let mut steps = 0;
            while !workers.is_empty() {
                let at = rng.random_range(0..workers.len());
                steps += 1;
                if stop.is_some_and(|stop| steps > stop) || !step(&mut workers[at])? {
                    let worker = workers.swap_remove(at);
                    ended.lock().unwrap().push(Passed(worker));
                }
            }
        }
        let cut = cut.into_inner().unwrap();
        let mut ended = ended.into_inner().unwrap();
        if cut.is_none() && !is_last && stop.is_none() {
            let last = &mut ended.last_mut().unwrap().0;
            last.steps.push(Step::Seal(morsels.len()));
            while last.step()?.is_some() {}
        }
        let drivers = ended.into_iter().map(|worker| worker.0.driver).collect();
        let mut output = std::mem::take(&mut *output.lock().unwrap());
        output.sort_by_key(|&(morsel, _)| morsel);
        output.retain(|&(morsel, _)| cut.is_none_or(|cut| morsel < cut));
        let rows = output.into_iter().flat_map(|(_, rows)| rows).collect();
        Ok((drivers, rows, cut.is_some()))
    }

    /// Streams the rows and checks the groups and their order.
    pub(super) fn check_stream(
        &self,
        ordered: usize,
        morsels: &[Range<usize>],
        drivers: usize,
        has_threads: bool,
        rng: &mut StdRng,
    ) {
        let tas = TestAllocatorState::new();
        self.check_stream_in(&tas, ordered, morsels, drivers, has_threads, rng);
    }

    fn check_stream_in(
        &self,
        tas: &TestAllocatorState,
        ordered: usize,
        morsels: &[Range<usize>],
        drivers: usize,
        has_threads: bool,
        rng: &mut StdRng,
    ) {
        let output = self.stream(ordered, morsels, drivers, has_threads, rng, tas);
        assert_eq!(tas.rss_mem_used(), 0);
        let (rows, has_failed) = output.unwrap();
        assert!(!has_failed);
        let expected = self.expected();
        for (at, (row, expected)) in rows.iter().zip(&expected).enumerate() {
            assert_eq!(row, expected, "group {at}");
        }
        assert_eq!(rows.len(), expected.len());
    }
}

/// Keys whose first `ordered` columns stay the same for up to `longest` rows, among
/// `others` values of each other column.
pub(super) fn ordered_keys(
    types: &[SqlType],
    ordered: usize,
    count: usize,
    longest: usize,
    others: u64,
    rng: &mut StdRng,
) -> Vec<Row> {
    let mut keys = vec![];
    let mut bucket = 0;
    while keys.len() < count {
        let rows = rng.random_range(1..=longest).min(count - keys.len());
        for mut other in random_keys(&types[ordered..], rows, others, false, rng) {
            let mut key: Row = types[..ordered]
                .iter()
                .enumerate()
                // of several columns the first ones change less often
                .map(|(at, &ty)| value(ty, bucket >> (2 * (ordered - 1 - at)), false))
                .collect();
            key.append(&mut other);
            keys.push(key);
        }
        bucket += 1;
    }
    keys
}

/// Replaces the first column of `keys`, a LONG or an INT, by numbers that go up along the rows,
/// or down, as those of a key that a driver computes do.
fn order_numbers(keys: &mut [Row], ty: SqlType, rng: &mut StdRng) {
    let step = [1, 7][rng.random_range(0..2)] * [1, -1][rng.random_range(0..2)];
    let has_gaps = rng.random();
    let mut number = rng.random_range(-1_000..1_000);
    let mut known: Option<Cell> = None;
    for key in keys {
        if known.as_ref().is_some_and(|known| *known != key[0]) {
            number += step * if has_gaps { rng.random_range(1..4) } else { 1 };
        }
        let cell = if ty == SqlType::LONG {
            i64::from(number).to_le_bytes().to_vec()
        } else {
            i32::to_le_bytes(number).to_vec()
        };
        known = Some(key[0].replace(cell));
    }
}

/// `rows` rows in `count` morsels, some of which are empty.
pub(super) fn random_morsels(rows: usize, count: usize, rng: &mut StdRng) -> Vec<Range<usize>> {
    let mut ends: Vec<usize> = (1..count).map(|_| rng.random_range(0..=rows)).collect();
    ends.push(rows);
    ends.sort_unstable();
    let mut start = 0;
    ends.into_iter()
        .map(|end| std::mem::replace(&mut start, end)..end)
        .collect()
}

#[test]
fn buckets_go_out_in_the_order_of_the_input() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    use SqlType as T;
    for (types, ordered) in [
        (vec![T::TIMESTAMP_MICRO], 1),
        (vec![T::INT], 1),
        (vec![T::LONG], 1),
        (vec![T::LONG, T::INT], 1),
        (vec![T::VARCHAR], 1),
        (vec![T::LONG, T::LONG], 2),
        (vec![T::TIMESTAMP_MICRO, T::SYMBOL], 1),
        (vec![T::TIMESTAMP_MICRO, T::VARCHAR], 1),
        (vec![T::SYMBOL, T::UUID, T::INT, T::LONG], 2),
    ] {
        for (count, longest) in [(0, 1), (1, 1), (9_000, 1), (9_000, 60), (20_000, 9_000)] {
            for _ in 0..3 {
                let others = [2, 40, 5_000][rng.random_range(0..3)];
                let mut keys = ordered_keys(&types, ordered, count, longest, others, &mut rng);
                let is_computed =
                    matches!(types[0], T::LONG | T::INT) && ordered == 1 && rng.random();
                if is_computed {
                    order_numbers(&mut keys, types[0], &mut rng);
                }
                let is_backward: bool = rng.random();
                let ordered_call = (!is_backward).then_some(ORDERED);
                let calls = ALL_CALLS.into_iter().chain(ordered_call);
                let calls: Vec<Call> = calls.filter(|_| rng.random_range(0..3) == 0).collect();
                let mut case = Case::new(&types, keys, &calls, &mut rng);
                case.is_backward = is_backward;
                case.is_computed = is_computed;
                let morsels = rng.random_range(1..12);
                let morsels = random_morsels(count, morsels, &mut rng);
                let drivers = rng.random_range(1..4);
                let has_threads = rng.random();
                println!(
                    "{types:?} by {ordered}, {calls:?}, {count} rows, up to {longest} a bucket, \
                     {others} others, {morsels:?}, {drivers} drivers, threads: {has_threads}, \
                     backward: {is_backward}, computed: {is_computed}"
                );
                case.check_stream(ordered, &morsels, drivers, has_threads, &mut rng);
            }
        }
    }
}

/// Morsels of a few rows, or none, so that buckets begin, end and go on at any boundary.
#[test]
fn buckets_over_many_morsels_meet_in_any_order() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let types = [SqlType::VARCHAR, SqlType::INT];
    for round in 0..400 {
        let (count, longest) = (rng.random_range(0..40), rng.random_range(1..12));
        let ordered = rng.random_range(1..=2);
        let keys = ordered_keys(&types, ordered, count, longest, 3, &mut rng);
        let calls = [
            (Aggregated::Rows, false),
            (Aggregated::Joined, false),
            ORDERED,
        ];
        let case = Case::new(&types, keys, &calls, &mut rng);
        let morsels = rng.random_range(1..30);
        let morsels = random_morsels(count, morsels, &mut rng);
        let drivers = rng.random_range(1..8);
        println!("round {round}: {count} rows by {ordered}, {morsels:?}, {drivers} drivers");
        case.check_stream(ordered, &morsels, drivers, false, &mut rng);
    }
}

/// A driver keeps the other keys of a morsel for the next one, but not many.
#[test]
fn a_driver_forgets_the_keys_of_a_large_morsel() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let keys = (0..150_000).map(|row| vec![long(row / 40_000), long(row * 7 % 100_000)]);
    let calls = [(Aggregated::Rows, false), (Aggregated::Sum, false)];
    let types = [SqlType::LONG, SqlType::LONG];
    let case = Case::new(&types, keys.collect(), &calls, &mut rng);
    let morsels = [0..70_000, 70_000..71_000, 71_000..150_000];
    case.check_stream(1, &morsels, 1, false, &mut rng);
}

/// A driver needs the memory of the groups that are not out, however long its morsel is: the
/// other keys, the texts of the ordered keys and the states of all groups do not fit the limit.
#[test]
fn a_long_morsel_takes_the_memory_of_its_open_groups() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let count = 200_000;
    let unique = |row| vec![long(row / 100), long(row)];
    let texts = |row: i64| vec![Some(format!("the key of the bucket {row}").into_bytes())];
    let states = |row| vec![long(row / 100)];
    let types = [SqlType::LONG, SqlType::LONG];
    let growing = [(Aggregated::Distinct, false), (Aggregated::Joined, false)];
    let cases: [(&[SqlType], Vec<Row>, &[Call]); 3] = [
        (&types, (0..count).map(unique).collect(), &ALL_CALLS[..1]),
        (&[SqlType::VARCHAR], (0..count).map(texts).collect(), &[]),
        (&types[..1], (0..count).map(states).collect(), &growing),
    ];
    for (types, keys, calls) in cases {
        let case = Case::new(types, keys, calls, &mut rng);
        for morsels in [1, 2] {
            let morsels = random_morsels(200_000, morsels, &mut rng);
            println!("{types:?}, {calls:?}, {morsels:?}");
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(1 << 22);
            case.check_stream_in(&tas, 1, &morsels, 1, false, &mut rng);
            assert_eq!(tas.tracker_used(), 0);
        }
    }
}

/// The keys of the groups that stay when the others go get new numbers.
#[test]
fn a_driver_that_drops_keys_knows_those_of_its_groups() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for ty in [SqlType::LONG, SqlType::VARCHAR] {
        let types = [SqlType::LONG, ty];
        for (longest, others) in [(300, 100_000), (20_000, 100_000), (20_000, 3_000)] {
            let keys = ordered_keys(&types, 1, 60_000, longest, others, &mut rng);
            let calls = [(Aggregated::Rows, false), (Aggregated::Joined, false)];
            let case = Case::new(&types, keys, &calls, &mut rng);
            let morsels = random_morsels(60_000, 3, &mut rng);
            println!("{ty:?}, up to {longest} a bucket, {others} others, {morsels:?}");
            // the driver keeps few keys
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(1 << 26);
            case.check_stream_in(&tas, 1, &morsels, 2, false, &mut rng);
        }
    }
}

/// A morsel has more groups than the places of the other keys count.
#[test]
fn a_morsel_has_any_number_of_groups() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let types = [SqlType::LONG, SqlType::LONG];
    let keys = ordered_keys(&types, 1, 300_000, 5, 3, &mut rng);
    let case = Case::new(&types, keys, &ALL_CALLS[..1], &mut rng);
    let all = 0..300_000;
    case.check_stream(1, from_ref(&all), 1, false, &mut rng);
}

#[test]
fn an_input_without_a_morsel_has_no_groups() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &[], false, allocator).unwrap();
    let spec = shared(spec, allocator).unwrap();
    let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let mut driver = StreamDriver::new(spec, allocator).unwrap();
    let mut output = RowBatch::new(allocator);
    driver.seal(&grouping, 0).unwrap();
    // SAFETY: there is no batch.
    let progress = unsafe { driver.next(&grouping, &mut output) }.unwrap();
    assert_eq!((progress, output.rows()), (Progress::NeedsInput, 0));
}

/// Buckets next to each other whose keys have the same hash.
#[test]
fn buckets_that_share_a_hash_stay_apart() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let types = [SqlType::LONG, SqlType::LONG];
    let mut keys: Vec<Row> = vec![];
    for a in 0..300u64 {
        let b = rng.random::<u64>();
        for other in [a, a + 1_000, a + 2_000] {
            let key = vec![long(other as i64), long(colliding(a, b, other) as i64)];
            for _ in 0..rng.random_range(1..9) {
                keys.push(key.clone());
            }
        }
    }
    let count = keys.len();
    let calls = [(Aggregated::Rows, false), (Aggregated::Joined, false)];
    let case = Case::new(&types, keys, &calls, &mut rng);
    for _ in 0..5 {
        let morsels = random_morsels(count, 30, &mut rng);
        case.check_stream(2, &morsels, 2, true, &mut rng);
    }
}

/// The groups before a cell that fails the query go out first, as a LIMIT may need no more.
#[test]
fn a_cell_that_the_result_needs_fails_the_stream_behind_the_groups_before_it() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let types = [SqlType::LONG, SqlType::VARCHAR];
    let calls = [(Aggregated::Sum, true), (Aggregated::Joined, false)];
    let tas = TestAllocatorState::new();
    for _ in 0..40 {
        let longest = [3, 100, 4_000][rng.random_range(0..3)];
        let mut keys = ordered_keys(&types, 1, 9_000, longest, 5, &mut rng);
        let is_computed = rng.random();
        if is_computed {
            order_numbers(&mut keys, types[0], &mut rng);
        }
        let mut case = Case::new(&types, keys, &calls, &mut rng);
        let morsels = random_morsels(9_000, rng.random_range(1..9), &mut rng);
        let drivers = rng.random_range(1..4);
        case.is_computed = is_computed;
        let (value, text, condition_at) = (2, 3, 4);
        // cells that no aggregate reads, as the condition is false
        for _ in 0..30 {
            let row = &mut case.relation.rows[rng.random_range(0..9_000)];
            row[value] = failed(3);
            row[condition_at] = condition(false);
        }
        println!("up to {longest} a bucket, {morsels:?}, {drivers} drivers");
        case.check_stream(1, &morsels, drivers, true, &mut rng);
        let mut good = case.expected();
        let at = rng.random_range(0..9_000);
        let bucket = case.relation.rows[at][0].clone();
        let first = case.relation.rows.iter().position(|row| row[0] == bucket);
        let before = case.relation.rows[..first.unwrap()].iter();
        let before: HashSet<&[Cell]> = before.map(|row| &row[..2]).collect();
        good.truncate(before.len());
        for column in [0, 1, value, text, condition_at] {
            let mut row = case.relation.rows[at].clone();
            row[column] = failed(4);
            if column != condition_at {
                row[condition_at] = condition(true);
            }
            let row = std::mem::replace(&mut case.relation.rows[at], row);
            let output = case.stream(1, &morsels, drivers, rng.random(), &mut rng, &tas);
            case.relation.rows[at] = row;
            let (rows, has_failed) = output.unwrap();
            assert!(has_failed);
            assert!(
                rows.iter().eq(good.iter().take(rows.len())),
                "column {column}"
            );
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// What an execution over few rows needs, those before it left. Two of them make the batch for
/// the output each, which take turns.
#[test]
fn executions_of_few_ordered_rows_allocate_nothing_in_the_end() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let others = [None, Some(SqlType::INT), Some(SqlType::VARCHAR)];
    for (other, is_backward) in others
        .into_iter()
        .flat_map(|own| [(own, false), (own, true)])
    {
        let types: Vec<SqlType> = [SqlType::LONG].into_iter().chain(other).collect();
        let calls = [
            (Aggregated::Rows, false),
            (Aggregated::Sum, false),
            (Aggregated::Sum, true),
            (Aggregated::Last, false),
        ];
        let keys = ordered_keys(&types, 1, 50, 20, 5, &mut rng);
        let case = Case::new(&types, keys, &calls, &mut rng);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let (first, others) = (case.key_columns(0..1), case.key_columns(1..case.keys));
        let spec = case
            .with_calls(|calls| StreamSpec::new(&first, &others, calls, is_backward, allocator))
            .unwrap();
        let spec = shared(spec, allocator).unwrap();
        let used = tas.rss_mem_used();
        let mut grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let new = tas.rss_mem_used() - used;
        let batch = case.relation.batch(&case.relation.rows, &mut rng);
        let input = GroupInput {
            columns: &batch.descs,
            rows: 50,
            tokens: if is_backward {
                Tokens::Down(!0)
            } else {
                Tokens::From(0)
            },
            lasting: &[],
        };
        let mut outputs = Outputs::with_symbols(case.symbols(), allocator);
        let mut counts = vec![];
        for _ in 0..4 {
            let before = tas.malloc_count() + tas.realloc_count();
            driver.begin(0).unwrap();
            let mut rows = 0;
            // SAFETY: the batch is there for the calls, here and below.
            while unsafe { driver.push(&grouping, &input, outputs.batch()) }.unwrap()
                == Progress::HasOutput
            {
                rows += outputs.batch().rows();
            }
            rows += outputs.batch().rows();
            driver.end(None).unwrap();
            loop {
                let progress = unsafe { driver.next(&grouping, outputs.batch()) }.unwrap();
                rows += outputs.batch().rows();
                if progress == Progress::NeedsInput {
                    break;
                }
            }
            counts.push(tas.malloc_count() + tas.realloc_count() - before);
            assert_eq!(rows, case.expected().len());
            driver.renew(&mut Excess::new(0));
            grouping.renew(&mut Excess::new(0));
        }
        assert_eq!(counts[2..], [0, 0], "{other:?}, {is_backward}: {counts:?}");
        assert_frees_the_excess(&tas, |excess| {
            let excess = &mut Excess::new(excess);
            driver.renew(excess);
            grouping.renew(excess);
        });
        let used = tas.rss_mem_used();
        drop((driver, grouping));
        let kept = used - tas.rss_mem_used();
        assert!(
            kept <= new,
            "{other:?}, {is_backward} keeps {kept} bytes, new {new}"
        );
        batch.end();
    }
}

/// The texts of all buckets together may pass the limit of a call, as the query may not need all of
/// them. Those of a bucket alone do not, and the buckets before it go out.
#[test]
fn the_joined_texts_of_a_bucket_have_a_limit() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 6_000;
    let keys = (0..rows).map(|row| vec![long(row / 100)]).collect();
    let calls = [(Aggregated::Joined, false)];
    let case = Case::new(&[SqlType::LONG], keys, &calls, &mut rng);
    let expected = case.expected();
    let sizes = expected.iter().map(|row| row[1].as_ref().unwrap().len());
    let largest = sizes.clone().max().unwrap();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    for (max, count) in [
        (largest, expected.len()),
        (
            largest - 1,
            sizes.clone().position(|size| size == largest).unwrap(),
        ),
    ] {
        let spec = case.with_calls(|calls| {
            let params = &[b',' as i64, max as i64, 7];
            let calls = [AggregateCall { params, ..calls[0] }];
            StreamSpec::new(&case.key_columns(0..1), &[], &calls, false, allocator)
        });
        let spec = shared(spec.unwrap(), allocator).unwrap();
        for (drivers, has_threads) in [(1, false), (3, false), (3, true)] {
            let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
            let own = (0..drivers).map(|_| StreamDriver::new(Arc::clone(&spec), allocator));
            let own = own.collect::<Result<_, _>>().unwrap();
            let morsels = &random_morsels(rows as usize, 8, &mut rng);
            let run = Run { morsels, has_threads, stop: None };
            let output = case.run_stream(run, &grouping, own, &mut rng, &tas);
            let (_, rows, has_failed) = output.unwrap();
            assert!(!has_failed);
            assert_eq!(rows.len(), expected.len());
            for (row, expected) in rows.iter().zip(&expected) {
                assert_eq!(row[0], expected[0]);
                if expected[1].as_ref().unwrap().len() > max {
                    assert_eq!(row[1], failed(7));
                } else {
                    assert_eq!(row[1], expected[1]);
                }
            }
            if max < largest {
                assert_eq!(rows[count][1], failed(7));
                assert_eq!(&rows[..count], &expected[..count]);
            }
        }
    }
}

/// The memory that an execution leaves for the next one is not that of its groups: a driver
/// that took it for such would stop after fewer rows.
#[test]
fn later_executions_take_the_steps_of_the_first() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 60_000;
    let types = [SqlType::LONG];
    let keys = (0..rows).map(|row| vec![long(row / 200)]).collect();
    let calls = [(Aggregated::Distinct, false), (Aggregated::Joined, false)];
    let case = Case::new(&types, keys, &calls, &mut rng);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = case
        .with_calls(|calls| StreamSpec::new(&case.key_columns(0..1), &[], calls, false, allocator))
        .unwrap();
    let spec = shared(spec, allocator).unwrap();
    let mut grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let mut driver = StreamDriver::new(spec, allocator).unwrap();
    let batch = case.relation.batch(&case.relation.rows, &mut rng);
    let mut output = RowBatch::new(allocator);
    // the groups that each call of an execution puts out
    let mut steps = |stop: usize| {
        let mut steps = vec![];
        driver.begin(0).unwrap();
        let input = GroupInput {
            columns: &batch.descs,
            rows: rows as usize,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: the batch is there for the calls.
        while steps.len() < stop
            && unsafe { driver.push(&grouping, &input, &mut output) }.unwrap()
                == Progress::HasOutput
        {
            steps.push(output.rows());
        }
        driver.renew(&mut Excess::new(0));
        grouping.renew(&mut Excess::new(0));
        steps
    };
    let first = steps(usize::MAX);
    assert!(first.len() > 2, "{first:?}");
    // the states of an execution that stops early are still in the heaps
    for stop in [usize::MAX, 1, first.len() / 2] {
        assert_eq!(steps(stop), first[..stop.min(first.len())]);
    }
    assert_eq!(steps(usize::MAX), first);
    batch.end();
}

#[test]
fn the_first_groups_go_out_soon() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &[], false, allocator).unwrap();
    let spec = shared(spec, allocator).unwrap();
    let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let mut driver = StreamDriver::new(spec, allocator).unwrap();
    let mut output = RowBatch::new(allocator);
    driver.begin(0).unwrap();
    // the rows read before each output, and the groups in it
    let mut outputs = vec![];
    for row in 0..5_000i64 {
        let keys = [row];
        let columns = [fixed(SqlType::LONG, &keys)];
        let input = GroupInput {
            columns: &columns,
            rows: 1,
            tokens: Tokens::From(row as u64),
            lasting: &[],
        };
        // SAFETY: the batch is there for the call.
        let progress = unsafe { driver.push(&grouping, &input, &mut output) }.unwrap();
        assert_eq!(progress, Progress::NeedsInput);
        if output.rows() > 0 {
            outputs.push((row + 1, output.rows()));
        }
    }
    // the last group of all is still open
    let doubled = (0..11).map(|n| (2 << n, 1 << n));
    let expected: Vec<(i64, usize)> = doubled.chain([(4_096, 2_048)]).collect();
    assert_eq!(outputs, expected);
}

/// The driver stops within a long input, too.
#[test]
fn the_first_groups_of_a_long_input_go_out_soon() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &[], false, allocator).unwrap();
    let spec = shared(spec, allocator).unwrap();
    let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let mut driver = StreamDriver::new(spec, allocator).unwrap();
    let mut output = RowBatch::new(allocator);
    driver.begin(0).unwrap();
    let keys: Vec<i64> = (0..5_000).collect();
    let columns = [fixed(SqlType::LONG, &keys)];
    let input = GroupInput {
        columns: &columns,
        rows: 5_000,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    let mut outputs = vec![];
    loop {
        // SAFETY: the batch is there for the call.
        let progress = unsafe { driver.push(&grouping, &input, &mut output) }.unwrap();
        outputs.push(output.rows());
        if progress == Progress::NeedsInput {
            break;
        }
        assert_eq!(progress, Progress::HasOutput);
    }
    // of each part, but for the last group, which is still open
    assert_eq!(outputs, [63, 128, 256, 512, 1_024, 2_048, 968]);
    driver.end(None).unwrap();
    // SAFETY: there is no batch.
    let progress = unsafe { driver.next(&grouping, &mut output) }.unwrap();
    assert_eq!((progress, output.rows()), (Progress::NeedsInput, 1));
}

#[test]
fn refuses_calls_out_of_order() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &[], false, allocator).unwrap();
    let spec = shared(spec, allocator).unwrap();
    let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut output = RowBatch::new(allocator);
    let mut rng = StdRng::seed_from_u64(test_seed());
    let relation = Relation::new(vec![SqlType::LONG], vec![vec![long(5)]], 1, &mut rng);
    let batch = relation.batch(&relation.rows, &mut rng);
    let input = GroupInput {
        columns: &batch.descs,
        rows: 1,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    let message = |result: KernelResult<Progress>| result.unwrap_err().message().to_string();
    // SAFETY: the batch is there, in the whole test.
    assert_eq!(
        message(unsafe { driver.push(&grouping, &input, &mut output) }),
        "a driver of a GROUP BY that Idle instead of Reads"
    );
    driver.begin(1).unwrap();
    assert_eq!(
        driver.begin(2).unwrap_err().message(),
        "a driver of a GROUP BY that Reads instead of Idle"
    );
    assert_eq!(
        unsafe { driver.push(&grouping, &input, &mut output) }.unwrap(),
        Progress::NeedsInput
    );
    // the bucket may go on in the morsel 0
    assert_eq!(
        driver.leave(&grouping, 2).unwrap_err().message(),
        "a driver of a GROUP BY leaves groups"
    );
    driver.end(Some(2)).unwrap();
    while unsafe { driver.next(&grouping, &mut output) }.unwrap() == Progress::HasOutput {}
    // the morsel 0 did not end
    let error = driver.seal(&grouping, 2).unwrap_err();
    assert_eq!(error.message(), "a GROUP BY that lacks a morsel");
    let error = StreamSpec::new(&[], &[], &[], false, allocator).err();
    assert_eq!(error.unwrap().message(), "a key without a column");
    let columns = GroupInput { columns: &[], ..input };
    driver.begin(3).unwrap();
    assert_eq!(
        message(unsafe { driver.push(&grouping, &columns, &mut output) }),
        "a batch without its key column 0"
    );
    assert_eq!(
        message(unsafe { driver.next(&grouping, &mut output) }),
        "a driver of a GROUP BY goes on after it failed"
    );
    let other = StreamSpec::new(&[(0, SqlType::LONG)], &[], &[], false, allocator).unwrap();
    let mut driver = StreamDriver::new(shared(other, allocator).unwrap(), allocator).unwrap();
    driver.begin(4).unwrap();
    for error in [
        message(unsafe { driver.push(&grouping, &input, &mut output) }),
        message(unsafe { driver.next(&grouping, &mut output) }),
    ] {
        assert_eq!(error, "a driver of another GROUP BY");
    }
    batch.end();
}

/// Complete buckets before a failing bucket still go out before a query error (array_agg limit in
/// update/merge and DECIMAL256 256-bit overflow in finish).
#[test]
fn complete_groups_go_out_before_query_error() {
    use crate::kernel::agg::create::Function;
    use crate::kernel::agg::types::Decimal256;
    use crate::kernel::expr::ops::decimal::wide::{pow10, U256};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1. array_agg update query error: single-key (runs and non-runs) and multi-key, both whole
    // batch and split mid-bucket so the open bucket continues into the failing batch.
    for (has_other, run_size, split_at) in [
        (false, 2usize, None),
        (false, 2, Some(3)),
        (false, 40, None),
        (true, 2, None),
        (true, 2, Some(3)),
    ] {
        let max_elems = run_size as i64;
        let mut buckets = Vec::new();
        let mut others = Vec::new();
        let mut values = Vec::new();
        // Buckets 0 and 1 fit `max_elems`; bucket 2 has `max_elems + 1` elements (fails); bucket 3 fits.
        for (bucket, count) in [
            (0i64, run_size),
            (1, run_size),
            (2, run_size + 1),
            (3, run_size),
        ] {
            for i in 0..count {
                buckets.push(bucket);
                others.push(0i64);
                values.push((bucket * 100 + i as i64) as f64);
            }
        }
        let array_ty = SqlType::double_array(1);
        let other_keys: &[(u32, SqlType)] = if has_other {
            &[(1, SqlType::LONG)]
        } else {
            &[]
        };
        let params = [max_elems];
        let calls = [AggregateCall {
            function: Function::ArrayAgg,
            args: &[(2, SqlType::DOUBLE)],
            result: array_ty,
            params: &params,
            condition: None,
            position: 11,
        }];
        let spec =
            StreamSpec::new(&[(0, SqlType::LONG)], other_keys, &calls, false, allocator).unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(spec, allocator).unwrap();
        let mut output = RowBatch::new(allocator);
        driver.begin(0).unwrap();

        let ranges: Vec<Range<usize>> = match split_at {
            Some(at) => vec![0..at, at..buckets.len()],
            None => std::iter::once(0..buckets.len()).collect(),
        };
        let mut emitted = 0usize;
        let mut error = None;
        for range in ranges {
            let columns = [
                fixed(SqlType::LONG, &buckets[range.clone()]),
                fixed(SqlType::LONG, &others[range.clone()]),
                fixed(SqlType::DOUBLE, &values[range.clone()]),
            ];
            let input = GroupInput {
                columns: &columns,
                rows: range.len(),
                tokens: Tokens::From(range.start as u64),
                lasting: &[],
            };
            loop {
                // SAFETY: columns stay alive for the call.
                match unsafe { driver.push(&grouping, &input, &mut output) } {
                    Ok(Progress::HasOutput) => emitted += output.rows(),
                    Ok(Progress::NeedsInput) => {
                        emitted += output.rows();
                        break;
                    }
                    Ok(other) => panic!("unexpected progress {other:?}"),
                    Err(err) => {
                        error = Some(err);
                        break;
                    }
                }
            }
            if error.is_some() {
                break;
            }
        }
        let err = error.expect("expected array_agg limit error");
        assert!(err.is_query());
        assert_eq!(err.position(), 11);
        assert!(err.message().contains("maxArrayElementCount="));
        assert_eq!(
            emitted, 2,
            "has_other={has_other}, run_size={run_size}, split_at={split_at:?}"
        );
    }

    // 2. Cross-morsel merge query error in edges::meet: morsel 0 has bucket 0 (valid) and bucket 1
    // (2 elems); morsel 1 has bucket 1 (2 elems, overflowing max=3 on merge). Bucket 0 still goes out.
    {
        let array_ty = SqlType::double_array(1);
        let params = [3i64];
        let calls = [AggregateCall {
            function: Function::ArrayAgg,
            args: &[(1, SqlType::DOUBLE)],
            result: array_ty,
            params: &params,
            condition: None,
            position: 13,
        }];
        let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &calls, false, allocator).unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d1 = StreamDriver::new(spec, allocator).unwrap();
        let mut output = RowBatch::new(allocator);

        // Morsel 0: bucket 0 (2 rows), bucket 1 (2 rows).
        d0.begin(0).unwrap();
        let b0 = [0i64, 0, 1, 1];
        let v0 = [1.0, 2.0, 3.0, 4.0];
        let cols0 = [fixed(SqlType::LONG, &b0), fixed(SqlType::DOUBLE, &v0)];
        let in0 = GroupInput {
            columns: &cols0,
            rows: 4,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let mut emitted0 = 0;
        // SAFETY: cols0 lives for the calls.
        while unsafe { d0.push(&grouping, &in0, &mut output) }.unwrap() == Progress::HasOutput {
            emitted0 += output.rows();
        }
        emitted0 += output.rows();
        d0.end(Some(1)).unwrap();
        while unsafe { d0.next(&grouping, &mut output) }.unwrap() == Progress::HasOutput {
            emitted0 += output.rows();
        }
        emitted0 += output.rows();
        assert_eq!(emitted0, 1); // bucket 0 emitted cleanly

        // Morsel 1: bucket 1 (2 rows) -> merges with morsel 0's bucket 1 and overflows max=3.
        d1.begin(1).unwrap();
        let b1 = [1i64, 1];
        let v1 = [5.0, 6.0];
        let cols1 = [fixed(SqlType::LONG, &b1), fixed(SqlType::DOUBLE, &v1)];
        let in1 = GroupInput {
            columns: &cols1,
            rows: 2,
            tokens: Tokens::From(4),
            lasting: &[],
        };
        // SAFETY: cols1 lives for the calls.
        while unsafe { d1.push(&grouping, &in1, &mut output) }.unwrap() == Progress::HasOutput {}
        d1.end(None).unwrap();
        let err = unsafe { d1.next(&grouping, &mut output) }.unwrap_err();
        assert!(err.is_query());
        assert_eq!(err.position(), 13);
    }

    // 3. Decimal256 256-bit overflow in finish(): buckets 0 and 1 succeed, bucket 2 overflows 256
    // bits, bucket 3 succeeds. Buckets 0 and 1 go out before the query error.
    {
        let dec_ty = SqlType::decimal(76, 0);
        let one = Decimal256(U256::ONE.signed(false).words());
        let huge = Decimal256(pow10(76).wrapping_sub(U256::ONE).signed(false).words());
        let mut buckets = vec![0i64, 1];
        let mut vals = vec![one, one];
        for _ in 0..10 {
            buckets.push(2);
            vals.push(huge);
        }
        buckets.push(3);
        vals.push(one);
        let params = [19i64];
        let calls = [AggregateCall {
            function: Function::Sum,
            args: &[(1, dec_ty)],
            result: dec_ty,
            params: &params,
            condition: None,
            position: 19,
        }];
        let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &calls, false, allocator).unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(spec, allocator).unwrap();
        let mut output = RowBatch::new(allocator);
        driver.begin(0).unwrap();
        let columns = [fixed(SqlType::LONG, &buckets), fixed(dec_ty, &vals)];
        let input = GroupInput {
            columns: &columns,
            rows: buckets.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let mut emitted = 0usize;
        let mut error = None;
        loop {
            // SAFETY: columns stay alive for the call.
            match unsafe { driver.push(&grouping, &input, &mut output) } {
                Ok(Progress::HasOutput) => emitted += output.rows(),
                Ok(Progress::NeedsInput) => {
                    emitted += output.rows();
                    break;
                }
                Ok(other) => panic!("unexpected progress {other:?}"),
                Err(err) => {
                    error = Some(err);
                    break;
                }
            }
        }
        if error.is_none() {
            driver.end(None).unwrap();
            loop {
                match unsafe { driver.next(&grouping, &mut output) } {
                    Ok(Progress::HasOutput) => emitted += output.rows(),
                    Ok(Progress::NeedsInput) => {
                        emitted += output.rows();
                        break;
                    }
                    Ok(other) => panic!("unexpected progress {other:?}"),
                    Err(err) => {
                        error = Some(err);
                        break;
                    }
                }
            }
        }
        let err = error.expect("expected decimal256 overflow error");
        assert!(err.is_query());
        assert_eq!(err.position(), 19);
        assert!(err.message().contains("sum aggregation failed:"));
        assert_eq!(emitted, 2);
    }

    // 4. Out-of-order morsels with a cross-morsel overflow or a first-bucket overflow in a later
    // morsel still close and emit complete earlier buckets regardless of morsel arrival order.
    {
        let array_ty = SqlType::double_array(1);
        let params = [3i64];
        let calls = [AggregateCall {
            function: Function::ArrayAgg,
            args: &[(1, SqlType::DOUBLE)],
            result: array_ty,
            params: &params,
            condition: None,
            position: 17,
        }];
        let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &calls, false, allocator).unwrap();
        let spec = shared(spec, allocator).unwrap();

        let run_morsel = |grouping: &StreamGrouping,
                          morsel: usize,
                          buckets: &[i64],
                          vals: &[f64]|
         -> (usize, Option<KernelError>) {
            let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
            let mut output = RowBatch::new(allocator);
            let cols = [fixed(SqlType::LONG, buckets), fixed(SqlType::DOUBLE, vals)];
            let input = GroupInput {
                columns: &cols,
                rows: buckets.len(),
                tokens: Tokens::From((morsel * 10) as u64),
                lasting: &[],
            };
            driver.begin(morsel).unwrap();
            let mut emitted = 0usize;
            loop {
                // SAFETY: `cols` stay alive for the call.
                match unsafe { driver.push(grouping, &input, &mut output) } {
                    Ok(Progress::HasOutput) => emitted += output.rows(),
                    Ok(Progress::NeedsInput) => {
                        emitted += output.rows();
                        break;
                    }
                    Ok(other) => panic!("unexpected progress {other:?}"),
                    Err(err) => return (emitted, Some(err)),
                }
            }
            driver.end(Some(morsel + 1)).unwrap();
            loop {
                // SAFETY: `cols` stay alive for the call.
                match unsafe { driver.next(grouping, &mut output) } {
                    Ok(Progress::HasOutput) => emitted += output.rows(),
                    Ok(Progress::NeedsInput) => {
                        emitted += output.rows();
                        break;
                    }
                    Ok(other) => panic!("unexpected progress {other:?}"),
                    Err(err) => return (emitted, Some(err)),
                }
            }
            (emitted, None)
        };

        // Morsel 0 & 1 form bucket 0 (1 + 1 = 2 <= 3); morsel 2 & 3 form bucket 1 (2 + 2 = 4 > 3).
        let morsels: [(&[i64], &[f64]); 4] = [
            (&[0], &[1.0]),
            (&[0], &[2.0]),
            (&[1, 1], &[3.0, 4.0]),
            (&[1, 1], &[5.0, 6.0]),
        ];
        for order in [[3, 0, 1, 2], [3, 2, 0, 1], [0, 1, 3, 2], [2, 3, 1, 0]] {
            let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
            let mut emitted = 0;
            let mut errors = 0;
            for m in order {
                let (rows, err) = run_morsel(&grouping, m, morsels[m].0, morsels[m].1);
                emitted += rows;
                if let Some(err) = err {
                    assert!(err.is_query());
                    assert_eq!(err.position(), 17);
                    errors += 1;
                }
            }
            assert_eq!((emitted, errors), (1, 1), "order={order:?}");
        }

        // Morsel 2 overflows inside push() on its first bucket (4 > 3).
        let push_morsels: [(&[i64], &[f64]); 3] = [
            (&[0], &[1.0]),
            (&[0], &[2.0]),
            (&[1, 1, 1, 1], &[3.0, 4.0, 5.0, 6.0]),
        ];
        for order in [[0, 1, 2], [2, 0, 1], [2, 1, 0]] {
            let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
            let mut emitted = 0;
            let mut errors = 0;
            for m in order {
                let (rows, err) = run_morsel(&grouping, m, push_morsels[m].0, push_morsels[m].1);
                emitted += rows;
                if let Some(err) = err {
                    assert!(err.is_query());
                    assert_eq!(err.position(), 17);
                    errors += 1;
                }
            }
            assert_eq!((emitted, errors), (1, 1), "push order={order:?}");
        }
    }
}

/// Findings #1 and #2: a `CellError` in morsel `m > 0`'s first bucket (row > 0 or row 0 with a
/// clean bucket key) and `drain_before_error` after an upstream row error both close and emit a
/// waiting different bucket from morsel `m - 1`, while keeping a matching open bucket suppressed.
#[test]
fn cell_error_and_upstream_drain_in_later_morsel_close_earlier_bucket() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let calls = [AggregateCall {
        function: Function::Sum,
        args: &[(1, SqlType::LONG)],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 5,
    }];
    let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &calls, false, allocator).unwrap();
    let spec = shared(spec, allocator).unwrap();

    let fixed = |ty: SqlType, data: &[i64]| ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: data.as_ptr() as u64,
        data_size: std::mem::size_of_val(data) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    // Helper: run morsel 0 with bucket 0 (sum = 10), leaving it waiting in `grouping`.
    let park_morsel_0 = |grouping: &StreamGrouping| {
        let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        d0.begin(0).unwrap();
        let b0 = [0i64, 0];
        let v0 = [3i64, 7];
        let cols0 = [fixed(SqlType::LONG, &b0), fixed(SqlType::LONG, &v0)];
        let in0 = GroupInput {
            columns: &cols0,
            rows: 2,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: `cols0` stays alive for the call.
        assert_eq!(
            unsafe { d0.push(grouping, &in0, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(out.rows(), 0);
        d0.end(Some(1)).unwrap();
        assert_eq!(
            unsafe { d0.next(grouping, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(out.rows(), 0);
    };

    let read_long_col = |batch: &RowBatch, col: usize, row: usize| -> i64 {
        let desc = batch.columns()[col];
        // SAFETY: `batch` holds dense LONG output rows.
        unsafe { *(desc.data as *const i64).add(row) }
    };

    // 1. Finding #2: upstream error in morsel 1 after batch 0 (bucket 1 != bucket 0) ->
    // `drain_before_error` closes and emits bucket 0 (sum = 10) without emitting open bucket 1.
    {
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        park_morsel_0(&grouping);
        let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        d1.begin(1).unwrap();
        let b1 = [1i64, 1];
        let v1 = [100i64, 200];
        let cols1 = [fixed(SqlType::LONG, &b1), fixed(SqlType::LONG, &v1)];
        let in1 = GroupInput {
            columns: &cols1,
            rows: 2,
            tokens: Tokens::From(2),
            lasting: &[],
        };
        // SAFETY: `cols1` lives for the call.
        assert_eq!(
            unsafe { d1.push(&grouping, &in1, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(out.rows(), 0);
        assert_eq!(
            unsafe { d1.drain_before_error(&grouping, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(out.rows(), 1);
        assert_eq!(read_long_col(&out, 0, 0), 0);
        assert_eq!(read_long_col(&out, 1, 0), 10);
    }

    // 1b. Same bucket on morsel 1 (bucket 0 == bucket 0): `drain_before_error` suppresses open bucket 0.
    {
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        park_morsel_0(&grouping);
        let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        d1.begin(1).unwrap();
        let b1 = [0i64];
        let v1 = [5i64];
        let cols1 = [fixed(SqlType::LONG, &b1), fixed(SqlType::LONG, &v1)];
        let in1 = GroupInput {
            columns: &cols1,
            rows: 1,
            tokens: Tokens::From(2),
            lasting: &[],
        };
        // SAFETY: `cols1` lives for the call.
        assert_eq!(
            unsafe { d1.push(&grouping, &in1, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(
            unsafe { d1.drain_before_error(&grouping, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(out.rows(), 0);
    }

    // 2. Finding #1: CellError on row > 0 AND on row 0 (with valid bucket key) of morsel 1's first
    // bucket (bucket 1 != bucket 0) closes and emits bucket 0 before reporting Progress::Failed.
    for fail_row in [1usize, 0usize] {
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        park_morsel_0(&grouping);
        let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        d1.begin(1).unwrap();
        let b1 = [1i64, 1];
        let v1 = [100i64, 200];
        let msg = b"division by zero";
        let err_rec = [CellError {
            row: fail_row as u32,
            position: 42,
            data_size: msg.len() as u32,
            data: msg.as_ptr() as u64,
            ..CellError::default()
        }];
        let mut val_col = fixed(SqlType::LONG, &v1);
        val_col.errors = err_rec.as_ptr() as u64;
        val_col.error_count = 1;
        let cols1 = [fixed(SqlType::LONG, &b1), val_col];
        let in1 = GroupInput {
            columns: &cols1,
            rows: 2,
            tokens: Tokens::From(2),
            lasting: &[],
        };
        // SAFETY: `cols1`, `err_rec`, and `msg` live for the calls.
        let p1 = unsafe { d1.push(&grouping, &in1, &mut out) }.unwrap();
        assert_eq!(p1, Progress::HasOutput, "fail_row={fail_row}");
        assert_eq!(out.rows(), 1);
        assert_eq!(read_long_col(&out, 0, 0), 0);
        assert_eq!(read_long_col(&out, 1, 0), 10);

        let p2 = unsafe { d1.push(&grouping, &in1, &mut out) }.unwrap();
        assert_eq!(p2, Progress::Failed, "fail_row={fail_row}");
        let cell_err = out.failure().expect("expected CellError");
        assert_eq!(cell_err.position, 42);
    }

    // 3. When row 0's bucket key ITSELF has a CellError, morsel 0's open bucket cannot close.
    {
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        park_morsel_0(&grouping);
        let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        d1.begin(1).unwrap();
        let b1 = [1i64];
        let v1 = [100i64];
        let msg = b"bad bucket key";
        let err_rec = [CellError {
            row: 0,
            position: 99,
            data_size: msg.len() as u32,
            data: msg.as_ptr() as u64,
            ..CellError::default()
        }];
        let mut key_col = fixed(SqlType::LONG, &b1);
        key_col.errors = err_rec.as_ptr() as u64;
        key_col.error_count = 1;
        let cols1 = [key_col, fixed(SqlType::LONG, &v1)];
        let in1 = GroupInput {
            columns: &cols1,
            rows: 1,
            tokens: Tokens::From(2),
            lasting: &[],
        };
        // SAFETY: `cols1`, `err_rec`, and `msg` live for the call.
        assert_eq!(
            unsafe { d1.push(&grouping, &in1, &mut out) }.unwrap(),
            Progress::Failed
        );
        assert_eq!(out.rows(), 0);
        assert_eq!(out.failure().expect("expected CellError").position, 99);
    }
}

#[test]
fn stream_spec_rejects_zero_ordered_columns_even_with_other_keys() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let err = StreamSpec::new(&[], &[(0, SqlType::LONG)], &[], false, allocator)
        .err()
        .unwrap();
    assert_eq!(err.message(), "a key without a column");
    assert_eq!(tas.rss_mem_used(), 0);

    #[cfg(feature = "jni-exports")]
    {
        use crate::kernel::fixtures::calls::FAILED_CALL;
        use crate::kernel::group::ffi::{qdb_stream_group_create_spec, SpecDesc};
        use crate::kernel::held::TypedColumn;
        use std::ptr::null;

        let key = TypedColumn { column: 0, ty: SqlType::LONG.code() };
        let desc = SpecDesc {
            keys: &raw const key,
            key_count: 1,
            ordered_count: 0,
            calls: null(),
            call_count: 0,
            is_backward: 0,
        };
        assert_eq!(
            qdb_stream_group_create_spec(&desc, &tas.allocator()),
            FAILED_CALL
        );
    }
}

#[test]
fn push_runs_resets_growing_heaps_within_a_long_morsel() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(1 << 20);
    {
        let allocator = &tas.allocator();
        let buckets = 200usize;
        let per_bucket = 500usize;
        let rows = buckets * per_bucket;
        let mut keys = Vec::with_capacity(rows);
        let mut values = Vec::with_capacity(rows);
        for bucket in 0..buckets {
            for offset in 0..per_bucket {
                keys.push(bucket as i64);
                values.push((bucket * per_bucket + offset) as i64);
            }
        }
        let arg = [(1u32, SqlType::LONG)];
        let call = AggregateCall {
            function: Function::CountDistinct,
            args: &arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        };
        let spec = shared(
            StreamSpec::new(&[(0, SqlType::LONG)], &[], &[call], false, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut key_state = same_key(SqlType::LONG, &tas);
        // SAFETY: `key_state` outlives `driver`.
        unsafe { driver.compute_key(&raw mut key_state) }.unwrap();
        let mut out = RowBatch::new(allocator);
        let cols = [fixed(SqlType::LONG, &keys), fixed(SqlType::LONG, &values)];
        let input = GroupInput {
            columns: &cols,
            rows,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let mut emitted = 0usize;
        let mut read_batch = |batch: &RowBatch| {
            let count = batch.rows();
            if count == 0 {
                return;
            }
            let key_col = batch.columns()[0];
            let cd_col = batch.columns()[1];
            // SAFETY: `RowBatch` wrote `count` LONG values to each output column.
            let out_keys = unsafe { std::slice::from_raw_parts(key_col.data as *const i64, count) };
            let out_cds = unsafe { std::slice::from_raw_parts(cd_col.data as *const i64, count) };
            for i in 0..count {
                assert_eq!(out_keys[i], (emitted + i) as i64);
                assert_eq!(out_cds[i], per_bucket as i64);
            }
            emitted += count;
        };

        driver.begin(0).unwrap();
        loop {
            // SAFETY: `cols` and `key_state` stay live for the call.
            let progress = unsafe { driver.push(&grouping, &input, &mut out) }.unwrap();
            read_batch(&out);
            if progress == Progress::NeedsInput {
                break;
            }
            assert_eq!(progress, Progress::HasOutput);
        }
        driver.end(None).unwrap();
        loop {
            // SAFETY: `key_state` stays live for the call.
            let progress = unsafe { driver.next(&grouping, &mut out) }.unwrap();
            read_batch(&out);
            if progress == Progress::NeedsInput {
                break;
            }
            assert_eq!(progress, Progress::HasOutput);
        }
        assert_eq!(emitted, buckets);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn leave_rejects_zero_next_and_already_met_boundary() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1. `leave(..., 0)` fails without breaking the driver; a subsequent valid `leave(..., 1)` works.
    {
        let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &[], false, allocator).unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(spec, allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        let keys = [10i64];
        let cols = [fixed(SqlType::LONG, &keys)];
        let input = GroupInput {
            columns: &cols,
            rows: 1,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        driver.begin(0).unwrap();
        // SAFETY: `cols` stays live for the call.
        assert_eq!(
            unsafe { driver.push(&grouping, &input, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(
            driver.leave(&grouping, 0).unwrap_err().message(),
            "a driver of a GROUP BY leaves no morsel"
        );
        driver.leave(&grouping, 1).unwrap();
    }

    // 2. `leave(..., next)` after a neighbour already arrived at boundary `next` and completed
    //    buckets must fail (instead of silently dropping `self.ready`) and mark the driver broken.
    {
        let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &[], false, allocator).unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d1 = StreamDriver::new(spec, allocator).unwrap();
        let mut out = RowBatch::new(allocator);

        // Morsel 1 runs first and parks at left boundary 1 (right = None).
        let k1 = [20i64];
        let cols1 = [fixed(SqlType::LONG, &k1)];
        let in1 = GroupInput {
            columns: &cols1,
            rows: 1,
            tokens: Tokens::From(1),
            lasting: &[],
        };
        d1.begin(1).unwrap();
        // SAFETY: `cols1` stays live for the calls.
        unsafe {
            assert_eq!(
                d1.push(&grouping, &in1, &mut out).unwrap(),
                Progress::NeedsInput
            );
            d1.end(None).unwrap();
            assert_eq!(d1.next(&grouping, &mut out).unwrap(), Progress::NeedsInput);
        }

        // Morsel 0 pushes bucket 10 and calls `leave(..., 1)` after morsel 1 already met boundary 1.
        let k0 = [10i64];
        let cols0 = [fixed(SqlType::LONG, &k0)];
        let in0 = GroupInput {
            columns: &cols0,
            rows: 1,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        d0.begin(0).unwrap();
        // SAFETY: `cols0` stays live for the call.
        assert_eq!(
            unsafe { d0.push(&grouping, &in0, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(
            d0.leave(&grouping, 1).unwrap_err().message(),
            "a driver of a GROUP BY leaves after its neighbour"
        );
        // Driver stays broken so no further call proceeds silently.
        assert_eq!(
            unsafe { d0.next(&grouping, &mut out) }
                .unwrap_err()
                .message(),
            "a driver of a GROUP BY goes on after it failed"
        );
    }

    // 3. `leave(..., next)` after a neighbour already met boundary `next` and merging produces a
    //    query error (`stage == Stage::Fails`, `left() == 0`) must also fail and break the driver.
    {
        let array_ty = SqlType::double_array(1);
        let params = [3i64];
        let calls = [AggregateCall {
            function: Function::ArrayAgg,
            args: &[(1, SqlType::DOUBLE)],
            result: array_ty,
            params: &params,
            condition: None,
            position: 21,
        }];
        let spec = StreamSpec::new(&[(0, SqlType::LONG)], &[], &calls, false, allocator).unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d1 = StreamDriver::new(spec, allocator).unwrap();
        let mut out = RowBatch::new(allocator);

        // Morsel 1 parks bucket 1 (2 elems) open on both sides (left = Some(1), right = Some(2)).
        let b1 = [1i64, 1];
        let v1 = [1.0, 2.0];
        let cols1 = [fixed(SqlType::LONG, &b1), fixed(SqlType::DOUBLE, &v1)];
        let in1 = GroupInput {
            columns: &cols1,
            rows: 2,
            tokens: Tokens::From(2),
            lasting: &[],
        };
        d1.begin(1).unwrap();
        // SAFETY: `cols1` stays live for the calls.
        unsafe {
            d1.push(&grouping, &in1, &mut out).unwrap();
            d1.end(Some(2)).unwrap();
            assert_eq!(d1.next(&grouping, &mut out).unwrap(), Progress::NeedsInput);
        }

        // Morsel 0 pushes bucket 1 (2 elems) and leaves at 1; merge overflows max=3 -> Stage::Fails.
        let b0 = [1i64, 1];
        let v0 = [3.0, 4.0];
        let cols0 = [fixed(SqlType::LONG, &b0), fixed(SqlType::DOUBLE, &v0)];
        let in0 = GroupInput {
            columns: &cols0,
            rows: 2,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        d0.begin(0).unwrap();
        // SAFETY: `cols0` stays live for the call.
        unsafe { d0.push(&grouping, &in0, &mut out) }.unwrap();
        assert_eq!(
            d0.leave(&grouping, 1).unwrap_err().message(),
            "a driver of a GROUP BY leaves after its neighbour"
        );
        assert_eq!(
            unsafe { d0.next(&grouping, &mut out) }
                .unwrap_err()
                .message(),
            "a driver of a GROUP BY goes on after it failed"
        );
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

/// Keyless boundary pieces with small keys and states stay inline across morsels: once drivers
/// warm up, repeated multi-morsel executions allocate zero heap memory.
#[test]
fn inline_boundary_pieces_allocate_zero_heap_across_morsels() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let sum_arg = [(1, SqlType::LONG)];
    let call = AggregateCall {
        function: Function::Sum,
        args: &sum_arg,
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    };
    let spec = shared(
        StreamSpec::new(
            &[(0, SqlType::TIMESTAMP_MICRO)],
            &[],
            &[call],
            false,
            allocator,
        )
        .unwrap(),
        allocator,
    )
    .unwrap();
    let mut grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let mut drivers: Vec<StreamDriver> = (0..4)
        .map(|_| StreamDriver::new(Arc::clone(&spec), allocator).unwrap())
        .collect();
    let mut outputs: Vec<RowBatch> = (0..4).map(|_| RowBatch::new(allocator)).collect();

    // 8 morsels of 12 rows each; every boundary splits a bucket so meet() merges inline pieces.
    let morsels = 8usize;
    let per_morsel = 12usize;
    let total_rows = morsels * per_morsel;
    let ts: Vec<i64> = (0..total_rows)
        .map(|i| (i as i64 / 10) * 3_600_000_000)
        .collect();
    let vals: Vec<i64> = (1..=total_rows as i64).collect();
    let mut expected: std::collections::BTreeMap<i64, i64> = std::collections::BTreeMap::new();
    for (&k, &v) in ts.iter().zip(&vals) {
        *expected.entry(k).or_default() += v;
    }

    let read_rows = |batch: &RowBatch, out: &mut Vec<(i64, i64)>| {
        let rows = batch.rows();
        if rows == 0 {
            return;
        }
        let cols = batch.columns();
        // SAFETY: batch holds dense TIMESTAMP_MICRO and LONG output columns.
        unsafe {
            let ks = std::slice::from_raw_parts(cols[0].data as *const i64, rows);
            let vs = std::slice::from_raw_parts(cols[1].data as *const i64, rows);
            for i in 0..rows {
                out.push((ks[i], vs[i]));
            }
        }
    };

    let mut allocs = Vec::new();
    for _ in 0..4 {
        let before = tas.malloc_count() + tas.realloc_count();
        let mut got = Vec::new();
        // Interleave morsel order across drivers to exercise both left and right joins.
        let order = [2, 0, 5, 1, 3, 7, 4, 6];
        let mut per_morsel_rows: Vec<Vec<(i64, i64)>> = vec![Vec::new(); morsels + 1];
        for (step, &m) in order.iter().enumerate() {
            let d = step % drivers.len();
            let lo = m * per_morsel;
            let hi = lo + per_morsel;
            let cols = [
                fixed(SqlType::TIMESTAMP_MICRO, &ts[lo..hi]),
                fixed(SqlType::LONG, &vals[lo..hi]),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: per_morsel,
                tokens: Tokens::From(lo as u64),
                lasting: &[],
            };
            drivers[d].begin(m).unwrap();
            // SAFETY: `cols` stays alive for the calls.
            loop {
                let p = unsafe { drivers[d].push_mode(&grouping, &input, &mut outputs[d], true) }
                    .unwrap();
                read_rows(&outputs[d], &mut per_morsel_rows[m]);
                if p == Progress::NeedsInput {
                    break;
                }
            }
            drivers[d].end(Some(m + 1)).unwrap();
            let mut drain_calls = 0;
            loop {
                drain_calls += 1;
                let p = unsafe { drivers[d].next(&grouping, &mut outputs[d]) }.unwrap();
                read_rows(&outputs[d], &mut per_morsel_rows[m]);
                if p == Progress::NeedsInput {
                    break;
                }
            }
            // Folding close_last() into put_out() finishes small morsels in one next() call.
            assert_eq!(drain_calls, 1, "morsel={m}");
        }
        drivers[0].seal(&grouping, morsels).unwrap();
        loop {
            // SAFETY: driver holds the sealed last bucket.
            let p = unsafe { drivers[0].next(&grouping, &mut outputs[0]) }.unwrap();
            read_rows(&outputs[0], &mut per_morsel_rows[morsels]);
            if p == Progress::NeedsInput {
                break;
            }
        }
        for chunk in per_morsel_rows {
            got.extend(chunk);
        }
        let expected_vec: Vec<(i64, i64)> = expected.iter().map(|(&k, &v)| (k, v)).collect();
        assert_eq!(got, expected_vec);
        allocs.push(tas.malloc_count() + tas.realloc_count() - before);
        grouping.renew(&mut Excess::new(0));
        for driver in &mut drivers {
            driver.renew(&mut Excess::new(0));
        }
    }
    assert_eq!(&allocs[2..], &[0, 0], "allocs={allocs:?}");
    drop((outputs, drivers, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Direct `push_runs()` handles 8-byte sampler keys across open-bucket batch continuations,
/// 4-byte signed INT computed keys, and mid-run query errors without leaking memory.
#[test]
fn push_runs_direct_handles_4byte_8byte_open_bucket_and_query_error() {
    use crate::kernel::expr::ops::time::buckets::{Clock, GridSpec};
    use crate::kernel::sample_by::Sampler;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1. 8-byte TIMESTAMP_MICRO via Sampler across two batches continuing the open bucket.
    {
        let sum_arg = [(1, SqlType::LONG)];
        let call = AggregateCall {
            function: Function::Sum,
            args: &sum_arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        };
        let spec = shared(
            StreamSpec::new(
                &[(0, SqlType::TIMESTAMP_MICRO)],
                &[],
                &[call],
                false,
                allocator,
            )
            .unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut sampler = Sampler::new(SqlType::TIMESTAMP_MICRO, false, false, allocator).unwrap();
        sampler
            .lay(&GridSpec {
                is_nano: false,
                unit: b'U',
                stride: 100,
                clock: Clock::Ahead(0),
                origin: 0,
                first: 0,
                end: 0,
            })
            .unwrap();
        // SAFETY: `sampler` outlives `driver`.
        unsafe { driver.sample_key(&raw mut sampler) }.unwrap();
        let mut out = RowBatch::new(allocator);
        // Batch 1: timestamps 0..350 (buckets 0, 100, 200, open 300).
        // Batch 2: timestamps 350..650 (continues open bucket 300, then 400, 500, 600).
        let ts1: Vec<i64> = (0..350).collect();
        let v1: Vec<i64> = (1..=350).collect();
        let ts2: Vec<i64> = (350..650).collect();
        let v2: Vec<i64> = (351..=650).collect();
        let mut expected: std::collections::BTreeMap<i64, i64> = std::collections::BTreeMap::new();
        for (&t, &v) in ts1.iter().chain(&ts2).zip(v1.iter().chain(&v2)) {
            *expected.entry((t / 100) * 100).or_default() += v;
        }
        driver.begin(0).unwrap();
        let mut got = Vec::new();
        for (ts_slice, v_slice, base) in [(&ts1[..], &v1[..], 0u64), (&ts2[..], &v2[..], 350u64)] {
            let cols = [
                fixed(SqlType::TIMESTAMP_MICRO, ts_slice),
                fixed(SqlType::LONG, v_slice),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: ts_slice.len(),
                tokens: Tokens::From(base),
                lasting: &[],
            };
            // SAFETY: `cols` stays alive for the calls.
            loop {
                let p = unsafe { driver.push_mode(&grouping, &input, &mut out, true) }.unwrap();
                let n = out.rows();
                if n > 0 {
                    let c = out.columns();
                    unsafe {
                        let ks = std::slice::from_raw_parts(c[0].data as *const i64, n);
                        let vs = std::slice::from_raw_parts(c[1].data as *const i64, n);
                        for i in 0..n {
                            got.push((ks[i], vs[i]));
                        }
                    }
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        driver.end(None).unwrap();
        loop {
            // SAFETY: driver is draining its own window.
            let p = unsafe { driver.next(&grouping, &mut out) }.unwrap();
            let n = out.rows();
            if n > 0 {
                let c = out.columns();
                unsafe {
                    let ks = std::slice::from_raw_parts(c[0].data as *const i64, n);
                    let vs = std::slice::from_raw_parts(c[1].data as *const i64, n);
                    for i in 0..n {
                        got.push((ks[i], vs[i]));
                    }
                }
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
        let expected_vec: Vec<(i64, i64)> = expected.into_iter().collect();
        assert_eq!(got, expected_vec);
        drop((out, driver, grouping, sampler, spec));
    }

    // 2. 4-byte signed INT computed key spanning boundary values (NULL/MIN, MIN+1, -1, 0, 1, MAX).
    {
        let mut state = same_key(SqlType::INT, &tas);
        let sum_arg = [(1, SqlType::LONG)];
        let call = AggregateCall {
            function: Function::Sum,
            args: &sum_arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        };
        let spec = shared(
            StreamSpec::new(&[(0, SqlType::INT)], &[], &[call], false, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        // SAFETY: `state` outlives `driver`.
        unsafe { driver.compute_key(&raw mut state) }.unwrap();
        let mut out = RowBatch::new(allocator);
        let bucket_vals = [i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX];
        let mut ks = Vec::with_capacity(bucket_vals.len() * 100);
        let mut vs = Vec::with_capacity(bucket_vals.len() * 100);
        let mut expected = Vec::new();
        for (bi, &b) in bucket_vals.iter().enumerate() {
            let mut sum = 0i64;
            for j in 0..100 {
                let v = (bi * 100 + j + 1) as i64;
                ks.push(b);
                vs.push(v);
                sum += v;
            }
            expected.push((b, sum));
        }
        let cols = [fixed(SqlType::INT, &ks), fixed(SqlType::LONG, &vs)];
        let input = GroupInput {
            columns: &cols,
            rows: ks.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        driver.begin(0).unwrap();
        let mut got = Vec::new();
        // SAFETY: `cols` stays alive for the calls.
        loop {
            let p = unsafe { driver.push_mode(&grouping, &input, &mut out, true) }.unwrap();
            let n = out.rows();
            if n > 0 {
                let c = out.columns();
                unsafe {
                    let b = std::slice::from_raw_parts(c[0].data as *const i32, n);
                    let s = std::slice::from_raw_parts(c[1].data as *const i64, n);
                    for i in 0..n {
                        got.push((b[i], s[i]));
                    }
                }
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
        driver.end(None).unwrap();
        loop {
            // SAFETY: driver drains its own window.
            let p = unsafe { driver.next(&grouping, &mut out) }.unwrap();
            let n = out.rows();
            if n > 0 {
                let c = out.columns();
                unsafe {
                    let b = std::slice::from_raw_parts(c[0].data as *const i32, n);
                    let s = std::slice::from_raw_parts(c[1].data as *const i64, n);
                    for i in 0..n {
                        got.push((b[i], s[i]));
                    }
                }
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
        assert_eq!(got, expected);
        drop((out, driver, grouping, state, spec));
    }

    // 3. 8-byte signed LONG computed key spanning boundary values (NULL/MIN, MIN+1, -1, 0, 1, MAX).
    {
        let mut state = same_key(SqlType::LONG, &tas);
        let sum_arg = [(1, SqlType::LONG)];
        let call = AggregateCall {
            function: Function::Sum,
            args: &sum_arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        };
        let spec = shared(
            StreamSpec::new(&[(0, SqlType::LONG)], &[], &[call], false, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        // SAFETY: `state` outlives `driver`.
        unsafe { driver.compute_key(&raw mut state) }.unwrap();
        let mut out = RowBatch::new(allocator);
        let bucket_vals = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX];
        let mut ks = Vec::with_capacity(bucket_vals.len() * 100);
        let mut vs = Vec::with_capacity(bucket_vals.len() * 100);
        let mut expected = Vec::new();
        for (bi, &b) in bucket_vals.iter().enumerate() {
            let mut sum = 0i64;
            for j in 0..100 {
                let v = (bi * 100 + j + 1) as i64;
                ks.push(b);
                vs.push(v);
                sum += v;
            }
            expected.push((b, sum));
        }
        let cols = [fixed(SqlType::LONG, &ks), fixed(SqlType::LONG, &vs)];
        let input = GroupInput {
            columns: &cols,
            rows: ks.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        driver.begin(0).unwrap();
        let mut got = Vec::new();
        // SAFETY: `cols` stays alive for the calls.
        loop {
            let p = unsafe { driver.push_mode(&grouping, &input, &mut out, true) }.unwrap();
            let n = out.rows();
            if n > 0 {
                let c = out.columns();
                unsafe {
                    let b = std::slice::from_raw_parts(c[0].data as *const i64, n);
                    let s = std::slice::from_raw_parts(c[1].data as *const i64, n);
                    for i in 0..n {
                        got.push((b[i], s[i]));
                    }
                }
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
        driver.end(None).unwrap();
        loop {
            // SAFETY: driver drains its own window.
            let p = unsafe { driver.next(&grouping, &mut out) }.unwrap();
            let n = out.rows();
            if n > 0 {
                let c = out.columns();
                unsafe {
                    let b = std::slice::from_raw_parts(c[0].data as *const i64, n);
                    let s = std::slice::from_raw_parts(c[1].data as *const i64, n);
                    for i in 0..n {
                        got.push((b[i], s[i]));
                    }
                }
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
        assert_eq!(got, expected);
        drop((out, driver, grouping, state, spec));
    }

    // 4. Mid-run non-strict query error through direct `push_runs()` (ArrayAgg element limit):
    //    complete buckets before the failing bucket emit before the error is returned.
    {
        let mut state = same_key(SqlType::LONG, &tas);
        let max_elems = 40i64;
        let params = [max_elems];
        let call = AggregateCall {
            function: Function::ArrayAgg,
            args: &[(1, SqlType::DOUBLE)],
            result: SqlType::double_array(1),
            params: &params,
            condition: None,
            position: 7,
        };
        let spec = shared(
            StreamSpec::new(&[(0, SqlType::LONG)], &[], &[call], false, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        // SAFETY: `state` outlives `driver`.
        unsafe { driver.compute_key(&raw mut state) }.unwrap();
        let mut out = RowBatch::new(allocator);
        // 161 rows (>= 128, runs of >= 40) exercises `push_runs()` directly; bucket 2 overflows.
        let mut ks = Vec::new();
        let mut ds = Vec::new();
        for (bucket, count) in [(10i64, 40usize), (20, 40), (30, 41), (40, 40)] {
            for i in 0..count {
                ks.push(bucket);
                ds.push((bucket + i as i64) as f64);
            }
        }
        let cols = [fixed(SqlType::LONG, &ks), fixed(SqlType::DOUBLE, &ds)];
        let input = GroupInput {
            columns: &cols,
            rows: ks.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        driver.begin(0).unwrap();
        let mut emitted_buckets = Vec::new();
        let mut got_err = None;
        loop {
            // SAFETY: `cols` stays alive for the call.
            match unsafe { driver.push_mode(&grouping, &input, &mut out, true) } {
                Ok(p) => {
                    let n = out.rows();
                    if n > 0 {
                        let c = out.columns();
                        // SAFETY: column 0 holds LONG bucket keys.
                        let b = unsafe { std::slice::from_raw_parts(c[0].data as *const i64, n) };
                        emitted_buckets.extend_from_slice(b);
                    }
                    if p == Progress::NeedsInput {
                        break;
                    }
                }
                Err(err) => {
                    got_err = Some(err);
                    break;
                }
            }
        }
        if got_err.is_none() {
            loop {
                // SAFETY: driver drains its own window.
                match unsafe { driver.next(&grouping, &mut out) } {
                    Ok(p) => {
                        let n = out.rows();
                        if n > 0 {
                            let c = out.columns();
                            // SAFETY: column 0 holds LONG bucket keys.
                            let b =
                                unsafe { std::slice::from_raw_parts(c[0].data as *const i64, n) };
                            emitted_buckets.extend_from_slice(b);
                        }
                        if p == Progress::NeedsInput {
                            break;
                        }
                    }
                    Err(err) => {
                        got_err = Some(err);
                        break;
                    }
                }
            }
        }
        assert_eq!(emitted_buckets, vec![10, 20]);
        let err = got_err.expect("expected ArrayAgg element-limit query error");
        assert!(err.is_query(), "expected query error, got {err:?}");
        drop((out, driver, grouping, state, spec));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

/// When `close_last()` meets a query error (such as strict descending bucket order across
/// morsels) while `put_out()` already buffered earlier complete buckets in `output`, `next()`
/// emits those earlier buckets first and defers the error to the next call.
#[test]
fn close_last_defers_merge_query_error_after_complete_buckets() {
    use crate::kernel::expr::ops::time::buckets::{Clock, GridSpec};
    use crate::kernel::sample_by::Sampler;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let sum_arg = [(1, SqlType::LONG)];
    let call = AggregateCall {
        function: Function::Sum,
        args: &sum_arg,
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    };
    let spec = shared(
        StreamSpec::new(
            &[(0, SqlType::TIMESTAMP_MICRO)],
            &[],
            &[call],
            false,
            allocator,
        )
        .unwrap(),
        allocator,
    )
    .unwrap();
    let grid = GridSpec {
        is_nano: false,
        unit: b'U',
        stride: 10,
        clock: Clock::Ahead(0),
        origin: 0,
        first: 0,
        end: 0,
    };
    let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let mut s0 = Sampler::new(SqlType::TIMESTAMP_MICRO, true, false, allocator).unwrap();
    let mut s1 = Sampler::new(SqlType::TIMESTAMP_MICRO, true, false, allocator).unwrap();
    s0.lay(&grid).unwrap();
    s1.lay(&grid).unwrap();
    let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
    // SAFETY: `s0` and `s1` outlive `d0` and `d1`.
    unsafe {
        d0.sample_key(&raw mut s0).unwrap();
        d1.sample_key(&raw mut s1).unwrap();
    }
    let mut out = RowBatch::new(allocator);

    // Morsel 1 arrives first with open bucket 50 and parks it at boundary 1.
    let ts1 = [50i64, 100];
    let v1 = [5i64, 10];
    let cols1 = [
        fixed(SqlType::TIMESTAMP_MICRO, &ts1),
        fixed(SqlType::LONG, &v1),
    ];
    d1.begin(1).unwrap();
    let in1 = GroupInput {
        columns: &cols1,
        rows: 2,
        tokens: Tokens::From(2),
        lasting: &[],
    };
    // SAFETY: `cols1` and `cols0` stay alive for the calls.
    assert_eq!(
        unsafe { d1.push_mode(&grouping, &in1, &mut out, true) }.unwrap(),
        Progress::NeedsInput
    );

    // Morsel 0 has complete bucket 10 (sum = 7) and trailing bucket 80 (> morsel 1's bucket 50),
    // so `close_last()` fails with the strict ascending-order query error.
    let ts0 = [10i64, 80];
    let v0 = [7i64, 8];
    let cols0 = [
        fixed(SqlType::TIMESTAMP_MICRO, &ts0),
        fixed(SqlType::LONG, &v0),
    ];
    d0.begin(0).unwrap();
    let in0 = GroupInput {
        columns: &cols0,
        rows: 2,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    assert_eq!(
        unsafe { d0.push_mode(&grouping, &in0, &mut out, true) }.unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(out.rows(), 0);
    d0.end(Some(1)).unwrap();
    // First next() emits bucket 10 and defers the strict-order query error from close_last().
    let p1 = unsafe { d0.next(&grouping, &mut out) }.unwrap();
    assert_eq!(p1, Progress::HasOutput);
    assert_eq!(out.rows(), 1);
    let (emitted_key, emitted_sum) = unsafe {
        (
            *(out.columns()[0].data as *const i64),
            *(out.columns()[1].data as *const i64),
        )
    };
    assert_eq!((emitted_key, emitted_sum), (10, 7));
    // Second next() reports the deferred query error.
    let err = unsafe { d0.next(&grouping, &mut out) }.unwrap_err();
    assert!(err.is_query(), "expected query error, got {err:?}");
    assert_eq!(
        err.message(),
        "SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order"
    );
    drop((out, d0, d1, s0, s1, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Keyed boundary pieces recycle their `RowArray` buffers across executions and free spares plus
/// merge scratch completely when `renew()` sees excess.
#[test]
fn keyed_boundary_piece_recycling_reuses_arrays_and_frees_on_excess() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let sum_arg = [(2, SqlType::LONG)];
    let call = AggregateCall {
        function: Function::Sum,
        args: &sum_arg,
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    };
    let spec = shared(
        StreamSpec::new(
            &[(0, SqlType::LONG)],
            &[(1, SqlType::INT)],
            &[call],
            false,
            allocator,
        )
        .unwrap(),
        allocator,
    )
    .unwrap();
    let mut grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
    let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut out = RowBatch::new(allocator);

    let b0 = [0i64, 0, 1, 1, 1, 1];
    let k0 = [1i32, 2, 1, 2, 3, 4];
    let v0 = [10i64, 20, 1, 2, 3, 4];
    let b1 = [1i64, 1, 1, 2, 2];
    let k1 = [2i32, 3, 5, 1, 2];
    let v1 = [20i64, 30, 50, 7, 8];

    let expected = vec![
        (0i64, 1i32, 10i64),
        (0, 2, 20),
        (1, 1, 1),
        (1, 2, 22),
        (1, 3, 33),
        (1, 4, 4),
        (1, 5, 50),
        (2, 1, 7),
        (2, 2, 8),
    ];

    let read_tuples = |batch: &RowBatch, dest: &mut Vec<(i64, i32, i64)>| {
        let n = batch.rows();
        if n == 0 {
            return;
        }
        let c = batch.columns();
        // SAFETY: batch holds dense LONG bucket, INT key, LONG sum columns.
        unsafe {
            let bs = std::slice::from_raw_parts(c[0].data as *const i64, n);
            let ks = std::slice::from_raw_parts(c[1].data as *const i32, n);
            let vs = std::slice::from_raw_parts(c[2].data as *const i64, n);
            for i in 0..n {
                dest.push((bs[i], ks[i], vs[i]));
            }
        }
    };

    let mut run_once = |d0: &mut StreamDriver, d1: &mut StreamDriver, g: &StreamGrouping| {
        let mut got = Vec::new();
        let cols0 = [
            fixed(SqlType::LONG, &b0),
            fixed(SqlType::INT, &k0),
            fixed(SqlType::LONG, &v0),
        ];
        let cols1 = [
            fixed(SqlType::LONG, &b1),
            fixed(SqlType::INT, &k1),
            fixed(SqlType::LONG, &v1),
        ];
        d0.begin(0).unwrap();
        let in0 = GroupInput {
            columns: &cols0,
            rows: b0.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: `cols0` and `cols1` stay alive for the calls.
        while unsafe { d0.push_mode(g, &in0, &mut out, true) }.unwrap() == Progress::HasOutput {
            read_tuples(&out, &mut got);
        }
        read_tuples(&out, &mut got);
        d0.end(Some(1)).unwrap();
        loop {
            let p = unsafe { d0.next(g, &mut out) }.unwrap();
            read_tuples(&out, &mut got);
            if p == Progress::NeedsInput {
                break;
            }
        }
        d1.begin(1).unwrap();
        let in1 = GroupInput {
            columns: &cols1,
            rows: b1.len(),
            tokens: Tokens::From(b0.len() as u64),
            lasting: &[],
        };
        while unsafe { d1.push_mode(g, &in1, &mut out, true) }.unwrap() == Progress::HasOutput {
            read_tuples(&out, &mut got);
        }
        read_tuples(&out, &mut got);
        d1.end(Some(2)).unwrap();
        loop {
            let p = unsafe { d1.next(g, &mut out) }.unwrap();
            read_tuples(&out, &mut got);
            if p == Progress::NeedsInput {
                break;
            }
        }
        d0.seal(g, 2).unwrap();
        loop {
            let p = unsafe { d0.next(g, &mut out) }.unwrap();
            read_tuples(&out, &mut got);
            if p == Progress::NeedsInput {
                break;
            }
        }
        // Verify buckets arrive in non-decreasing bucket order and match exact (bucket, key, sum).
        assert!(got.windows(2).all(|w| w[0].0 <= w[1].0), "got={got:?}");
        got.sort_unstable();
        assert_eq!(got, expected);
    };

    for _ in 0..3 {
        run_once(&mut d0, &mut d1, &grouping);
        grouping.renew(&mut Excess::new(0));
        d0.renew(&mut Excess::new(0));
        d1.renew(&mut Excess::new(0));
    }
    assert_frees_the_excess(&tas, |excess| {
        let mut ex = Excess::new(excess);
        grouping.renew(&mut ex);
        d0.renew(&mut ex);
        d1.renew(&mut ex);
    });
    drop((out, d0, d1, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// `put_out()` folds `close_last()` before borrowing `self.ready`, emitting `pre_ready` ->
/// `window` -> `post_ready` in strict bucket order (including when `post_ready` spills across
/// batches), and `StreamDriver::renew()` clears `ComputedKey::source` so an unopened driver fails
/// closed instead of dereferencing a stale pointer.
#[test]
fn put_out_emits_pre_ready_window_and_post_ready_in_order_and_clears_source_on_renew() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let allocator = &tas.allocator();

    // 1. Pre-ready (close_first) + window + post-ready (close_last) spill across batch_rows = 256
    //    (clamped to CHUNK = 256 via tracker limit 256 KiB).
    {
        tas.set_tracker_limit(256 * 1024);
        let sum_arg = [(1, SqlType::LONG)];
        let call = AggregateCall {
            function: Function::Sum,
            args: &sum_arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        };
        let spec = shared(
            StreamSpec::new(&[(0, SqlType::LONG)], &[], &[call], false, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d2 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);

        let read_pairs = |batch: &RowBatch, dest: &mut Vec<(i64, i64)>| {
            let n = batch.rows();
            if n == 0 {
                return;
            }
            let c = batch.columns();
            // SAFETY: batch holds LONG bucket and LONG sum.
            unsafe {
                let bs = std::slice::from_raw_parts(c[0].data as *const i64, n);
                let vs = std::slice::from_raw_parts(c[1].data as *const i64, n);
                for i in 0..n {
                    dest.push((bs[i], vs[i]));
                }
            }
        };

        // Morsel 0 ends with open bucket 10 (sum 1) parked at boundary 1.
        let b0 = [10i64];
        let v0 = [1i64];
        let cols0 = [fixed(SqlType::LONG, &b0), fixed(SqlType::LONG, &v0)];
        let in0 = GroupInput {
            columns: &cols0,
            rows: 1,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        d0.begin(0).unwrap();
        // SAFETY: columns stay alive for the calls.
        assert_eq!(
            unsafe { d0.push_mode(&grouping, &in0, &mut out, true) }.unwrap(),
            Progress::NeedsInput
        );
        d0.end(Some(1)).unwrap();
        assert_eq!(
            unsafe { d0.next(&grouping, &mut out) }.unwrap(),
            Progress::NeedsInput
        );

        // Morsel 2 starts with open bucket 2570 (sum 2570) parked at boundary 2 (bucket 2560 != 2570).
        let b2 = [2570i64, 2580];
        let v2 = [2570i64, 2580];
        let cols2 = [fixed(SqlType::LONG, &b2), fixed(SqlType::LONG, &v2)];
        let in2 = GroupInput {
            columns: &cols2,
            rows: 2,
            tokens: Tokens::From(400),
            lasting: &[],
        };
        d2.begin(2).unwrap();
        assert_eq!(
            unsafe { d2.push_mode(&grouping, &in2, &mut out, true) }.unwrap(),
            Progress::NeedsInput
        );

        // With tracker limit 256 KiB, batch_rows clamps to CHUNK = 256.
        // Morsel 1 has 256 buckets:
        // - bucket 10 (merges with m0 -> pre_ready (10, 11))
        // - 254 complete window buckets: 20, 30, ..., 2550
        // - trailing bucket 2560 (meets m2's 2570 -> post_ready (2560, 2560) and (2570, 2570))
        // pre_left = 1 + 254 = 255 < 256, so close_last() runs before take_ready/take_window:
        // batch 1 emits 256 groups [(10, 11), (20, 20), ..., (2560, 2560)] and batch 2 emits [(2570, 2570)].
        let b1: Vec<i64> = (1..=256).map(|i| i * 10).collect();
        let v1: Vec<i64> = (1..=256).map(|i| i * 10).collect();
        let cols1 = [fixed(SqlType::LONG, &b1), fixed(SqlType::LONG, &v1)];
        let in1 = GroupInput {
            columns: &cols1,
            rows: b1.len(),
            tokens: Tokens::From(1),
            lasting: &[],
        };
        d1.begin(1).unwrap();
        assert_eq!(
            unsafe { d1.push_mode(&grouping, &in1, &mut out, true) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(out.rows(), 0);
        d1.end(Some(2)).unwrap();

        let mut batch1 = Vec::new();
        let p1 = unsafe { d1.next(&grouping, &mut out) }.unwrap();
        read_pairs(&out, &mut batch1);
        assert_eq!(p1, Progress::HasOutput);
        let mut expected1 = vec![(10i64, 11i64)];
        for i in 2..=256 {
            expected1.push((i * 10, i * 10));
        }
        assert_eq!(batch1, expected1);

        let mut batch2 = Vec::new();
        let p2 = unsafe { d1.next(&grouping, &mut out) }.unwrap();
        read_pairs(&out, &mut batch2);
        assert_eq!(p2, Progress::NeedsInput);
        assert_eq!(batch2, vec![(2570, 2570)]);

        drop((out, d0, d1, d2, grouping, spec));
        tas.set_tracker_limit(usize::MAX);
    }

    // 2. StreamDriver::renew() clears ComputedKey::source so pushing without re-setting source
    //    fails closed instead of dereferencing a destroyed State/Sampler.
    {
        let sum_arg = [(1, SqlType::LONG)];
        let call = AggregateCall {
            function: Function::Sum,
            args: &sum_arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        };
        let spec = shared(
            StreamSpec::new(&[(0, SqlType::LONG)], &[], &[call], false, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut driver = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        {
            let mut state = same_key(SqlType::LONG, &tas);
            // SAFETY: `state` is alive while used before `renew()`.
            unsafe { driver.compute_key(&raw mut state) }.unwrap();
            let bs = [1i64, 2];
            let vs = [10i64, 20];
            let cols = [fixed(SqlType::LONG, &bs), fixed(SqlType::LONG, &vs)];
            let input = GroupInput {
                columns: &cols,
                rows: 2,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            driver.begin(0).unwrap();
            unsafe { driver.push_mode(&grouping, &input, &mut out, true) }.unwrap();
            driver.end(None).unwrap();
            while unsafe { driver.next(&grouping, &mut out) }.unwrap() == Progress::HasOutput {}
            driver.renew(&mut Excess::new(0));
            // `state` drops here; `driver.computed.source` must already be None.
        }
        let bs = [1i64, 2];
        let vs = [10i64, 20];
        let cols = [fixed(SqlType::LONG, &bs), fixed(SqlType::LONG, &vs)];
        let input = GroupInput {
            columns: &cols,
            rows: 2,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        driver.begin(0).unwrap();
        // SAFETY: `cols` stays alive; `driver` must fail cleanly on missing source.
        let err = unsafe { driver.push_mode(&grouping, &input, &mut out, true) }.unwrap_err();
        assert_eq!(err.message(), "missing computed bucket key source");
        driver.renew(&mut Excess::new(usize::MAX));
        drop((out, driver, grouping, spec));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

/// #11B: Short-bucket fused `StreamDriver::add_runs` matches exact reference results across
/// 1..2048 rows/bucket, OHLC+sum (`first`/`last`/`min`/`max`/`sum`), `first_not_null`,
/// `first(varchar)`, FILTER conditions, cross-morsel merges, and keeps growing-aggregate heap
/// memory bounded across many buckets.
#[test]
fn short_bucket_fused_runs_oracle_and_heap_bound() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let ohlc_calls = [
        (Aggregated::First, false),
        (Aggregated::Last, false),
        (Aggregated::Sum, false),
        (Aggregated::Mean, false),
        (Aggregated::Rows, false),
        (Aggregated::First, true),
        (Aggregated::Sum, true),
    ];

    for &per_bucket in &[1usize, 5, 20, 64, 128, 256, 2_048] {
        let rows = (per_bucket * 40).min(8_192).max(per_bucket * 3);
        let keys: Vec<Row> = (0..rows)
            .map(|row| vec![long((row / per_bucket) as i64 * 1_000_000)])
            .collect();
        let case = Case::new(&[SqlType::TIMESTAMP_MICRO], keys, &ohlc_calls, &mut rng);
        for (drivers, has_threads) in [(1, false), (3, false)] {
            let tas = TestAllocatorState::new();
            let allocator = &tas.allocator();
            let spec = case
                .with_calls(|calls| {
                    StreamSpec::new(&case.key_columns(0..1), &[], calls, false, allocator)
                })
                .unwrap();
            let spec = shared(spec, allocator).unwrap();
            let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
            let own: Vec<_> = (0..drivers)
                .map(|_| StreamDriver::new(Arc::clone(&spec), allocator).unwrap())
                .collect();
            let morsels = random_morsels(rows, 6, &mut rng);
            let run = Run { morsels: &morsels, has_threads, stop: None };
            let (_, actual, has_failed) = case
                .run_stream(run, &grouping, own, &mut rng, &tas)
                .unwrap();
            assert!(!has_failed, "per_bucket={per_bucket} drivers={drivers}");
            assert_eq!(
                actual,
                case.expected(),
                "per_bucket={per_bucket} drivers={drivers}"
            );
            drop((grouping, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }

    // Verify growing aggregates (`count_distinct`) still flush and reset heap memory periodically
    // under fused runs instead of accumulating unbounded memory across thousands of buckets.
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let rows = 40_000usize;
        let keys: Vec<Row> = (0..rows).map(|row| vec![long((row / 10) as i64)]).collect();
        let calls = [(Aggregated::Distinct, false), (Aggregated::Sum, false)];
        let case = Case::new(&[SqlType::LONG], keys, &calls, &mut rng);
        let spec = case
            .with_calls(|calls| {
                StreamSpec::new(&case.key_columns(0..1), &[], calls, false, allocator)
            })
            .unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let own = vec![StreamDriver::new(Arc::clone(&spec), allocator).unwrap()];
        let full = 0..rows;
        let run = Run {
            morsels: std::slice::from_ref(&full),
            has_threads: false,
            stop: None,
        };
        let (_, actual, has_failed) = case
            .run_stream(run, &grouping, own, &mut rng, &tas)
            .unwrap();
        assert!(!has_failed);
        assert_eq!(actual, case.expected());
        drop((grouping, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// P0-5 / C1 / C2 / M3 regression: multi-morsel single-bucket `SAMPLE BY` with growing
/// aggregates (`count_distinct`) keeps peak memory bounded (~O(distinct), not O(morsels * distinct))
/// and out-of-order non-adjacent morsels (`0`, `2`, `1`) merge strictly by boundary without
/// cross-gap borrowing or bogus ordering errors.
#[test]
fn round2_sample_by_long_bucket_bounded_memory_and_strict_adjacency() {
    use crate::kernel::agg::create::Function;
    use crate::kernel::group::AggregateCall;

    // 1. Keyless 32-morsel single-bucket `mode(LONG)` + `count_distinct(LONG)` over 2,048 distinct
    //    keys repeated in every morsel: peak RSS must stay well below 32x single-morsel heap.
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        const MORSELS: usize = 32;
        const DISTINCT: i64 = 2_048;
        const ROWS_PER_MORSEL: usize = 4_096;

        let calls = [
            AggregateCall {
                function: Function::Mode,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[f64::to_bits(0.6) as i64],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
        ];
        let spec = shared(
            StreamSpec::new(
                &[(0, SqlType::TIMESTAMP_MICRO)],
                &[],
                &calls,
                false,
                allocator,
            )
            .unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut drivers: Vec<_> = (0..4)
            .map(|_| StreamDriver::new(Arc::clone(&spec), allocator).unwrap())
            .collect();
        let mut out = RowBatch::new(allocator);

        let ts_vals = vec![0i64; ROWS_PER_MORSEL];
        // Value 7 appears twice per cycle so mode is uniquely 7; all values 0..DISTINCT appear.
        let v_vals: Vec<i64> = (0..ROWS_PER_MORSEL)
            .map(|i| if i == 0 { 7 } else { (i as i64) % DISTINCT })
            .collect();
        let cols = [
            fixed(SqlType::TIMESTAMP_MICRO, &ts_vals),
            fixed(SqlType::LONG, &v_vals),
        ];

        let mut peak_rss = 0usize;
        // Feed morsels out-of-order in chunks (`0, 2, 1, 3, 5, 4, ...`) across 4 drivers to
        // exercise BOTH strict-adjacency borrowing (C2) and non-adjacent boundary merges (M3).
        let mut order: Vec<usize> = Vec::with_capacity(MORSELS);
        let mut m = 0;
        while m < MORSELS {
            order.push(m);
            if m + 2 < MORSELS {
                order.push(m + 2);
            }
            if m + 1 < MORSELS {
                order.push(m + 1);
            }
            m += 3;
        }
        let driver_count = drivers.len();
        for (idx, &morsel) in order.iter().enumerate() {
            let driver = &mut drivers[idx % driver_count];
            driver.begin(morsel).unwrap();
            let input = GroupInput {
                columns: &cols,
                rows: ROWS_PER_MORSEL,
                tokens: Tokens::From((morsel * ROWS_PER_MORSEL) as u64),
                lasting: &[],
            };
            // SAFETY: `cols` stays alive for the call.
            unsafe { driver.push(&grouping, &input, &mut out) }.unwrap();
            driver.end(Some(morsel + 1)).unwrap();
            loop {
                match unsafe { driver.next(&grouping, &mut out) }.unwrap() {
                    Progress::HasOutput | Progress::NotDone => {}
                    Progress::NeedsInput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
            peak_rss = peak_rss.max(tas.rss_mem_used());
        }
        let mut emitted = Vec::new();
        drivers[0].seal(&grouping, MORSELS).unwrap();
        loop {
            let p = unsafe { drivers[0].next(&grouping, &mut out) }.unwrap();
            if out.rows() > 0 {
                emitted.extend(read(out.columns(), out.rows()));
            }
            match p {
                Progress::HasOutput | Progress::NotDone => {}
                Progress::NeedsInput => break,
                other => panic!("unexpected progress after seal: {other:?}"),
            }
        }
        assert_eq!(emitted.len(), 1);
        let mode_val = i64::from_le_bytes(emitted[0][1].as_ref().unwrap()[..8].try_into().unwrap());
        let distinct_val =
            i64::from_le_bytes(emitted[0][2].as_ref().unwrap()[..8].try_into().unwrap());
        assert_eq!(mode_val, 7);
        assert_eq!(distinct_val, DISTINCT);
        // Without P0-5 fix, 32 morsels retain 32 distinct heaps (>4 MiB for 2,048 keys);
        // with immediate drop & borrow, peak RSS stays well under 1.5 MiB.
        assert!(
            peak_rss < 1_500_000,
            "multi-morsel single-bucket peak RSS too high: {peak_rss} bytes"
        );
        drop((out, drivers, grouping, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 2. Keyed multi-morsel single-bucket `count_distinct(LONG)` with overlapping + new keys (M3):
    //    verifies exact results, immediate reclamation, and zero leaks.
    {
        let mut rng = StdRng::seed_from_u64(0x52_0005);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let rows = 12_000usize;
        let keys: Vec<Row> = (0..rows)
            .map(|r| vec![long(0), long((r % 8) as i64)])
            .collect();
        let calls = [(Aggregated::Distinct, false), (Aggregated::Sum, false)];
        let case = Case::new(
            &[SqlType::TIMESTAMP_MICRO, SqlType::LONG],
            keys,
            &calls,
            &mut rng,
        );
        let spec = case
            .with_calls(|calls| {
                StreamSpec::new(
                    &case.key_columns(0..1),
                    &case.key_columns(1..2),
                    calls,
                    false,
                    allocator,
                )
            })
            .unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let own: Vec<_> = (0..3)
            .map(|_| StreamDriver::new(Arc::clone(&spec), allocator).unwrap())
            .collect();
        let morsels: Vec<Range<usize>> = (0..12).map(|m| m * 1_000..(m + 1) * 1_000).collect();
        let run = Run { morsels: &morsels, has_threads: false, stop: None };
        let (_, actual, has_failed) = case
            .run_stream(run, &grouping, own, &mut rng, &tas)
            .unwrap();
        assert!(!has_failed);
        assert_eq!(actual, case.expected());
        drop((grouping, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Blocker 5 regression: when an empty middle morsel on a fresh or renewed `StreamDriver` bridges
/// morsel 0 (inline singleton `left_owned == None`) and morsel 2 (multi-element `Set` containing
/// that overlapping value), `StreamGrouping::meet` and `StreamDriver` entry points must sync the
/// driver's `Exchange` hash seed to `grouping.hash_seed` so deduplication never corrupts
/// `COUNT(DISTINCT)` (both keyless and keyed buckets).
#[test]
fn stream_count_distinct_empty_middle_morsel_preserves_hash_seed() {
    use crate::kernel::agg::create::Function;
    use crate::kernel::group::AggregateCall;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    for keyed in [false, true] {
        let calls = [
            AggregateCall {
                function: Function::CountDistinct,
                args: if keyed {
                    &[(2, SqlType::LONG)]
                } else {
                    &[(1, SqlType::LONG)]
                },
                params: &[],
                result: SqlType::LONG,
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Mode,
                args: if keyed {
                    &[(2, SqlType::LONG)]
                } else {
                    &[(1, SqlType::LONG)]
                },
                params: &[f64::to_bits(0.6) as i64],
                result: SqlType::LONG,
                condition: None,
                position: 0,
            },
        ];
        let spec = shared(
            if keyed {
                StreamSpec::new(
                    &[(0, SqlType::TIMESTAMP_MICRO)],
                    &[(1, SqlType::LONG)],
                    &calls,
                    false,
                    allocator,
                )
                .unwrap()
            } else {
                StreamSpec::new(
                    &[(0, SqlType::TIMESTAMP_MICRO)],
                    &[],
                    &calls,
                    false,
                    allocator,
                )
                .unwrap()
            },
            allocator,
        )
        .unwrap();

        let mut grouping = StreamGrouping::new(Arc::clone(&spec), allocator);
        let mut d0 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        // `d1` is fresh (seed == process_seed()) on execution 0, and renewed (seed == prev
        // execution's seed) on execution 1 — in both cases `d1.exchange.hash_seed != grouping.hash_seed`.
        let mut d1 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d2 = StreamDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);

        // Execute twice: first on fresh drivers, second after `grouping.renew` + `d*.renew`.
        for run_idx in 0..2 {
            if run_idx > 0 {
                let mut excess = Excess::new(0);
                grouping.renew(&mut excess);
                d0.renew(&mut excess);
                d1.renew(&mut excess);
                d2.renew(&mut excess);
            }

            // Morsel 0: single row with value `42` -> inline singleton state (`left_owned == None`).
            let ts0 = [0i64];
            let k0 = [7i64];
            let v0 = [42i64];
            let cols0_keyless = [
                fixed(SqlType::TIMESTAMP_MICRO, &ts0),
                fixed(SqlType::LONG, &v0),
            ];
            let cols0_keyed = [
                fixed(SqlType::TIMESTAMP_MICRO, &ts0),
                fixed(SqlType::LONG, &k0),
                fixed(SqlType::LONG, &v0),
            ];
            d0.begin(0).unwrap();
            let input0 = GroupInput {
                columns: if keyed { &cols0_keyed } else { &cols0_keyless },
                rows: 1,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d0.push(&grouping, &input0, &mut out) }.unwrap();
            d0.end(Some(1)).unwrap();
            while unsafe { d0.next(&grouping, &mut out) }.unwrap() != Progress::NeedsInput {}

            // Morsel 2 (pushed BEFORE morsel 1): 256 rows in the same bucket with 128 distinct
            // values `0..128` (overlapping `42` twice so `42` is also the unique mode!).
            let ts2 = vec![0i64; 257];
            let k2 = vec![7i64; 257];
            let mut v2: Vec<i64> = (0..256i64).map(|i| i % 128).collect();
            v2.push(42);
            let cols2_keyless = [
                fixed(SqlType::TIMESTAMP_MICRO, &ts2),
                fixed(SqlType::LONG, &v2),
            ];
            let cols2_keyed = [
                fixed(SqlType::TIMESTAMP_MICRO, &ts2),
                fixed(SqlType::LONG, &k2),
                fixed(SqlType::LONG, &v2),
            ];
            d2.begin(2).unwrap();
            let input2 = GroupInput {
                columns: if keyed { &cols2_keyed } else { &cols2_keyless },
                rows: ts2.len(),
                tokens: Tokens::From(10),
                lasting: &[],
            };
            unsafe { d2.push(&grouping, &input2, &mut out) }.unwrap();
            d2.end(Some(3)).unwrap();
            while unsafe { d2.next(&grouping, &mut out) }.unwrap() != Progress::NeedsInput {}

            // Morsel 1 on `d1`: 0 rows pushed, then `end(Some(2))` + `next` triggers
            // `StreamGrouping::meet` to merge morsel 0 (`left_owned == None`) + morsel 2 (`Set`).
            d1.begin(1).unwrap();
            let empty_cols0_keyless = [
                fixed(SqlType::TIMESTAMP_MICRO, &ts0[..0]),
                fixed(SqlType::LONG, &v0[..0]),
            ];
            let empty_cols0_keyed = [
                fixed(SqlType::TIMESTAMP_MICRO, &ts0[..0]),
                fixed(SqlType::LONG, &k0[..0]),
                fixed(SqlType::LONG, &v0[..0]),
            ];
            let empty_input = GroupInput {
                columns: if keyed {
                    &empty_cols0_keyed
                } else {
                    &empty_cols0_keyless
                },
                rows: 0,
                tokens: Tokens::From(5),
                lasting: &[],
            };
            unsafe { d1.push(&grouping, &empty_input, &mut out) }.unwrap();
            d1.end(Some(2)).unwrap();
            while unsafe { d1.next(&grouping, &mut out) }.unwrap() != Progress::NeedsInput {}

            let mut emitted = Vec::new();
            d1.seal(&grouping, 3).unwrap();
            loop {
                let p = unsafe { d1.next(&grouping, &mut out) }.unwrap();
                if out.rows() > 0 {
                    emitted.extend(read(out.columns(), out.rows()));
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
            assert_eq!(emitted.len(), 1, "keyed={keyed} run={run_idx}");
            let dist_col = if keyed { 2 } else { 1 };
            let mode_col = dist_col + 1;
            let distinct_val = i64::from_le_bytes(
                emitted[0][dist_col].as_ref().unwrap()[..8]
                    .try_into()
                    .unwrap(),
            );
            let mode_val = i64::from_le_bytes(
                emitted[0][mode_col].as_ref().unwrap()[..8]
                    .try_into()
                    .unwrap(),
            );
            assert_eq!(
                distinct_val, 128,
                "COUNT(DISTINCT) mismatch across empty bridging morsel (keyed={keyed} run={run_idx})"
            );
            assert_eq!(
                mode_val, 42,
                "MODE mismatch across empty bridging morsel (keyed={keyed} run={run_idx})"
            );
        }

        drop((out, d0, d1, d2, grouping, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
