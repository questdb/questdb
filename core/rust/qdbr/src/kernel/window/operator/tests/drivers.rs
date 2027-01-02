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

//! The drivers of a stream: one alone, several that take turns in one thread, so that their
//! calls come in any order, and threads whose calls overlap.

use super::*;
use crate::kernel::error::KernelError;
use crate::kernel::window::frame::UNBOUNDED_PRECEDING;
use std::collections::VecDeque;
use std::sync::Condvar;
use std::time::Duration;

/// How many batches a driver keeps before it waits for the turn.
const MOST_KEPT: usize = 4;

/// Streams the rows of `case` in batches of up to `longest` rows, and returns those that came
/// out with their results, before the error that ended the stream.
pub fn stream(
    case: &Case,
    spec: &Spec,
    longest: usize,
    rng: &mut StdRng,
    allocator: &QdbAllocator,
) -> KernelResult<(Vec<Row>, Option<i32>)> {
    let result = stream_alone(case, spec, longest, rng, allocator)?;
    for together in [
        (1, false, 0),
        (3, false, usize::MAX),
        (3, false, 0),
        (4, true, usize::MAX),
        (4, true, 0),
    ] {
        let other = stream_together(case, spec, longest, together, rng, allocator)?;
        let other = (other.rows, other.failure.transpose()?);
        assert!(
            result == other,
            "drivers, threads and most bytes {together:?}"
        );
    }
    Ok(result)
}

/// The same with one driver, and once more with the stream made as new, unless an error ended it.
fn stream_alone(
    case: &Case,
    spec: &Spec,
    longest: usize,
    rng: &mut StdRng,
    allocator: &QdbAllocator,
) -> KernelResult<(Vec<Row>, Option<i32>)> {
    let mut stream = WindowStream::new(Arc::clone(spec), 1, 0, allocator)?;
    let result = stream_once(case, &stream, longest, rng, allocator)?;
    assert_eq!(stream.renew(), result.1.is_none());
    if result.1.is_none() {
        assert!(result == stream_once(case, &stream, longest, rng, allocator)?);
    }
    Ok(result)
}

/// Streams the rows with one driver, in a morsel that never ends.
fn stream_once(
    case: &Case,
    stream: &WindowStream,
    longest: usize,
    rng: &mut StdRng,
    allocator: &QdbAllocator,
) -> KernelResult<(Vec<Row>, Option<i32>)> {
    let mut outputs = Outputs::new(allocator);
    let mut out = vec![];
    // SAFETY: one thread calls the stream, here and below.
    unsafe { stream.begin(0, 0) }?;
    for rows in cut(case.relation.rows.len(), longest, rng) {
        let own = &case.relation.rows[rows];
        let batch = case.relation.batch(own, rng);
        let input = input_of(&batch, own.len());
        // SAFETY: the batch describes its memory, and ends after its rows were read.
        let mut progress = unsafe { stream.push(0, &input, outputs.batch()) }?;
        while progress == Progress::HasOutput {
            out.extend(outputs.take());
            progress = unsafe { stream.next(0, outputs.batch()) }?;
        }
        let failure = outputs.batch().failure().map(|error| error.position);
        out.extend(outputs.take());
        outputs.end();
        assert_eq!(failure.is_some(), progress == Progress::Failed);
        if failure.is_some() {
            // SAFETY: as above. The stream takes no batch any more.
            assert!(unsafe { stream.push(0, &input, outputs.batch()) }.is_err());
            return Ok((out, failure));
        }
        batch.end();
    }
    Ok((out, None))
}

fn input_of(batch: &Batch, rows: usize) -> WindowInput<'_> {
    WindowInput {
        columns: &batch.descs,
        rows,
        first_token: 0,
        lasting: &[],
        owners: &[],
    }
}

/// What came out of a stream: its rows, before the first morsel with an error, and what this was:
/// the position of the value that failed, or the error of a call.
pub struct Streamed {
    pub rows: Vec<Row>,
    pub failure: Option<KernelResult<i32>>,
}

/// The same with several drivers, each with a thread of its own or all in turns. An error of a
/// driver is that of the morsel that it has, and the others go on with those before.
pub fn stream_together(
    case: &Case,
    spec: &Spec,
    longest: usize,
    (drivers, has_threads, most_bytes): (usize, bool, usize),
    rng: &mut StdRng,
    allocator: &QdbAllocator,
) -> KernelResult<Streamed> {
    let mut batches = VecDeque::from(cut(case.relation.rows.len(), longest, rng));
    let mut morsels = vec![];
    while !batches.is_empty() {
        let count = rng.random_range(0..=batches.len().min(3 * MOST_KEPT));
        morsels.push(batches.drain(..count).collect());
    }
    let run = Run {
        case,
        stream: WindowStream::new(Arc::clone(spec), drivers, most_bytes, allocator)?,
        allocator,
        morsels,
        next: AtomicUsize::new(0),
        end: AtomicUsize::new(usize::MAX),
        signals: (0..drivers).map(|_| Signal::default()).collect(),
        results: Mutex::new(vec![]),
    };
    let mut readers: Vec<Reader> = (0..drivers).map(|at| Reader::new(at, rng)).collect();
    if has_threads {
        for_each_driver(readers.iter_mut().collect(), true, |_, reader| loop {
            match reader.step(&run) {
                Step::Goes => {}
                Step::Waits => run.signals[reader.driver].wait(),
                Step::Ends => return Ok(()),
            }
        })?;
    } else {
        let mut open: Vec<(usize, bool)> = (0..drivers).map(|at| (at, false)).collect();
        while !open.is_empty() {
            let ready = |(at, waits): &(usize, bool)| !waits || run.signals[*at].is_set();
            let ready: Vec<usize> = (0..open.len()).filter(|&at| ready(&open[at])).collect();
            assert!(!ready.is_empty(), "all drivers wait");
            let at = ready[rng.random_range(0..ready.len())];
            run.signals[open[at].0].take();
            match readers[open[at].0].step(&run) {
                Step::Goes => open[at].1 = false,
                Step::Waits => open[at].1 = true,
                Step::Ends => drop(open.remove(at)),
            }
        }
    }
    let mut results = run.results.into_inner().unwrap();
    results.sort_by_key(|&(morsel, _, _)| morsel);
    let mut out = Streamed { rows: vec![], failure: None };
    for (at, (morsel, rows, failure)) in results.into_iter().enumerate() {
        assert_eq!(at, morsel);
        out.rows.extend(rows);
        if failure.is_some() {
            out.failure = failure;
            break;
        }
    }
    Ok(out)
}

/// What the drivers share.
struct Run<'a> {
    case: &'a Case,
    stream: WindowStream,
    allocator: &'a QdbAllocator,
    morsels: Vec<VecDeque<Range<usize>>>,
    /// The first morsel that no driver read.
    next: AtomicUsize,
    /// The morsels behind this one have no results.
    end: AtomicUsize,
    signals: Vec<Signal>,
    /// By morsel: its rows, and the error behind them.
    results: Mutex<Vec<Rows>>,
}

type Rows = (usize, Vec<Row>, Option<KernelResult<i32>>);

impl Run<'_> {
    /// No driver goes on with a morsel behind `morsel`.
    fn end_before(&self, morsel: usize) {
        self.end.fetch_min(morsel, Relaxed);
        self.signals.iter().for_each(Signal::set);
    }
}

/// Wakes a driver that waits, or that is about to.
#[derive(Default)]
struct Signal {
    is_set: Mutex<bool>,
    changed: Condvar,
}

impl Signal {
    fn set(&self) {
        *self.is_set.lock().unwrap() = true;
        self.changed.notify_one();
    }

    fn is_set(&self) -> bool {
        *self.is_set.lock().unwrap()
    }

    fn take(&self) -> bool {
        std::mem::take(&mut *self.is_set.lock().unwrap())
    }

    fn wait(&self) {
        let most = Duration::from_secs(60);
        let is_set = self.is_set.lock().unwrap();
        let (mut is_set, wait) = self
            .changed
            .wait_timeout_while(is_set, most, |is_set| !*is_set)
            .unwrap();
        assert!(!wait.timed_out(), "nobody wakes a driver");
        *is_set = false;
    }
}

enum Step {
    Goes,
    /// Until its signal is set.
    Waits,
    Ends,
}

enum State {
    /// Has no morsel.
    Idle,
    Reads,
    /// Read the morsel to its end.
    Ended,
}

struct Reader {
    driver: usize,
    rng: StdRng,
    state: State,
    morsel: usize,
    /// Those of the morsel that it did not read.
    batches: VecDeque<Range<usize>>,
    /// Those without results.
    kept: VecDeque<(Batch, RowBatch)>,
    rows: Vec<Row>,
    failure: Option<i32>,
}

impl Reader {
    fn new(driver: usize, rng: &mut StdRng) -> Self {
        Self {
            driver,
            rng: StdRng::seed_from_u64(rng.random()),
            state: State::Idle,
            morsel: 0,
            batches: VecDeque::new(),
            kept: VecDeque::new(),
            rows: vec![],
            failure: None,
        }
    }

    fn step(&mut self, run: &Run) -> Step {
        self.go_on(run)
            .unwrap_or_else(|error| self.fail(run, error))
    }

    fn go_on(&mut self, run: &Run) -> KernelResult<Step> {
        let (stream, driver) = (&run.stream, self.driver);
        if matches!(self.state, State::Idle) {
            self.morsel = run.next.fetch_add(1, Relaxed);
            let Some(batches) = run.morsels.get(self.morsel) else {
                return Ok(Step::Ends);
            };
            self.batches = batches.clone();
            // SAFETY: one thread at a time has the driver, and a batch stays where it is until
            // its rows were read, here and below.
            unsafe { stream.begin(driver, self.morsel as u64) }?;
            self.state = State::Reads;
        }
        if self.morsel > run.end.load(Relaxed) {
            return Ok(Step::Ends);
        }
        if matches!(self.state, State::Ended) {
            while let Some(woken) = unsafe { stream.run(driver) }? {
                run.signals[woken].set();
            }
            if !stream.is_done(driver)? {
                return Ok(Step::Waits);
            }
            self.take_all(run)?;
            return Ok(self.finish(run));
        }
        let has_turn = unsafe { stream.has_turn(driver) }?;
        if has_turn && !self.kept.is_empty() {
            assert_eq!(unsafe { stream.run(driver) }?, None);
            self.take_all(run)?;
        } else if let Some(rows) = self.batches.pop_front() {
            if self.kept.len() == MOST_KEPT && !unsafe { stream.await_turn(driver) }? {
                self.batches.push_front(rows);
                return Ok(Step::Waits);
            }
            let own = &run.case.relation.rows[rows];
            let batch = run.case.relation.batch(own, &mut self.rng);
            let input = input_of(&batch, own.len());
            let mut output = RowBatch::new(run.allocator);
            let progress = if self.kept.is_empty() && has_turn {
                unsafe { stream.push(driver, &input, &mut output) }?
            } else {
                let progress = unsafe { stream.keep(driver, &input, &mut output) }?;
                if progress == Progress::HasOutput {
                    // SAFETY: as above. An error ended the morsel.
                    assert!(unsafe { stream.keep(driver, &input, &mut output) }.is_err());
                    self.batches.clear();
                }
                self.kept.push_back((batch, output));
                return Ok(Step::Goes);
            };
            self.take(run, progress, output)?;
            batch.end();
        } else {
            unsafe { stream.end(driver) }?;
            self.state = State::Ended;
        }
        if self.failure.is_some() {
            return Ok(self.finish(run));
        }
        Ok(Step::Goes)
    }

    /// Takes the results of the batches that the driver kept, which are there.
    fn take_all(&mut self, run: &Run) -> KernelResult<()> {
        while self.failure.is_none() {
            let Some((batch, mut output)) = self.kept.pop_front() else {
                break;
            };
            // SAFETY: see `step`.
            let progress = unsafe { run.stream.next(self.driver, &mut output) }?;
            self.take(run, progress, output)?;
            batch.end();
        }
        Ok(())
    }

    /// Takes the rows of `output`, and the error behind them.
    fn take(
        &mut self,
        run: &Run,
        mut progress: Progress,
        mut output: RowBatch,
    ) -> KernelResult<()> {
        while progress == Progress::HasOutput {
            self.rows.extend(read(output.columns(), output.rows()));
            // SAFETY: see `step`.
            progress = unsafe { run.stream.next(self.driver, &mut output) }?;
        }
        self.rows.extend(read(output.columns(), output.rows()));
        self.failure = output.failure().map(|error| error.position);
        assert_eq!(self.failure.is_some(), progress == Progress::Failed);
        Ok(())
    }

    /// Ends the morsel, whose results are there.
    fn finish(&mut self, run: &Run) -> Step {
        let rows = std::mem::take(&mut self.rows);
        let failure = self.failure.take();
        let own = (self.morsel, rows, failure.map(Ok));
        run.results.lock().unwrap().push(own);
        if failure.is_some() {
            run.end_before(self.morsel);
            return Step::Ends;
        }
        self.state = State::Idle;
        Step::Goes
    }

    /// Ends the morsel with the error of a call. The rows that it had are out.
    fn fail(&mut self, run: &Run, error: KernelError) -> Step {
        let rows = std::mem::take(&mut self.rows);
        let own = (self.morsel, rows, Some(Err(error)));
        run.results.lock().unwrap().push(own);
        run.end_before(self.morsel);
        Step::Ends
    }
}

/// 400 rows of 200 partitions, for windows that stream.
fn many_partitions(rng: &mut StdRng) -> Case {
    let mut case = case(&[SqlType::LONG], 400, 200, 0, rng);
    case.orders.truncate(1);
    case
}

/// A driver that waits for the turn has no other way to learn that a lane failed than from the
/// one that ran the lane for it.
#[test]
fn a_lane_fails_the_morsel_that_it_ran() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut case = many_partitions(&mut rng);
    // several lanes from the start
    case.frame = Frame::from_legacy(false, -3, 0, false).unwrap();
    let plan = TestAllocatorState::new();
    let spec = case.spec(1, &plan.allocator());
    let tas = TestAllocatorState::new().with_memory_tracker();
    let allocator = tas.allocator();
    let stream = WindowStream::new(spec, 2, usize::MAX, &allocator).unwrap();
    let mut batches = [0..200, 200..400].map(|rows: Range<usize>| {
        let own = &case.relation.rows[rows];
        (
            case.relation.batch(own, &mut rng),
            RowBatch::new(&allocator),
        )
    });
    // SAFETY: one thread calls the stream, and the batches stay to the end.
    unsafe {
        for (driver, (batch, output)) in batches.iter_mut().enumerate() {
            stream.begin(driver, driver as u64).unwrap();
            let progress = stream.keep(driver, &input_of(batch, 200), output);
            assert_eq!(progress.unwrap(), Progress::NeedsInput);
        }
        // the second driver finds the lanes at the morsel of the first, which it ends only now
        stream.end(1).unwrap();
        assert_eq!(stream.run(1).unwrap(), None);
        stream.end(0).unwrap();
        tas.set_tracker_limit(tas.tracker_used());
        assert_eq!(stream.run(1).unwrap(), Some(0), "who has an error to raise");
        assert_eq!(stream.run(1).unwrap(), None);
        tas.set_tracker_limit(0);
        assert_eq!(stream.run(0).unwrap(), None);
        assert!(stream.is_done(0).unwrap() && !stream.is_done(1).unwrap());
        let error = stream.next(0, &mut batches[0].1).unwrap_err();
        assert!(error.is_out_of_memory(), "{}", error.message());
    }
}

/// The states go by the numbers of the partitions, so no driver may get others because one failed.
#[test]
fn numbers_of_partitions_outlast_a_driver_that_fails() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let case = many_partitions(&mut rng);
    let plan = TestAllocatorState::new();
    let spec = case.spec(1, &plan.allocator());
    let rows = |rows: Range<usize>| &case.relation.rows[rows];
    // the first driver streams the rows from 0 to 200, and the second adds partitions meanwhile
    let mut run = |limit: Option<usize>| -> (KernelResult<Vec<Row>>, Option<KernelError>) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        let stream = WindowStream::new(Arc::clone(&spec), 2, usize::MAX, &allocator).unwrap();
        let [first, second, other] =
            [0..100, 100..200, 200..400].map(|own| case.relation.batch(rows(own), &mut rng));
        let mut outputs = [0; 3].map(|_| RowBatch::new(&allocator));
        let mut out = vec![];
        // SAFETY: as above.
        unsafe {
            stream.begin(0, 0).unwrap();
            stream.begin(1, 1).unwrap();
            stream
                .push(0, &input_of(&first, 100), &mut outputs[0])
                .unwrap();
            out.extend(read(outputs[0].columns(), 100));
            limit.inspect(|limit| tas.set_tracker_limit(tas.tracker_used() + limit));
            let failure = stream
                .keep(1, &input_of(&other, 200), &mut outputs[2])
                .err();
            tas.set_tracker_limit(0);
            let result = stream.push(0, &input_of(&second, 100), &mut outputs[1]);
            let result = result.map(|_| {
                out.extend(read(outputs[1].columns(), 100));
                out
            });
            (result, failure)
        }
    };
    let (expected, _) = run(None);
    let (expected, mut failures) = (expected.unwrap(), 0);
    for limit in (0..1 << 20).step_by(256) {
        let (result, failure) = run(Some(limit));
        match result {
            Ok(rows) => assert!(rows == expected, "with {limit} bytes for the other driver"),
            Err(error) => assert!(error.is_out_of_memory(), "{}", error.message()),
        }
        failures += failure.is_some() as usize;
        if failure.is_none() {
            break;
        }
    }
    assert!(failures > 10, "{failures}");
}

/// An execution that ran out of memory as it told of a result that failed leaves that error to no
/// other one.
#[test]
fn a_stream_that_goes_on_forgets_the_last_error() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut case = case(&[], 200, 1, 0, &mut rng);
    case.orders.truncate(1);
    case.calls = vec![(Family::FirstValue, 0)];
    case.relation.rows[0][case.value as usize] = failed(77);
    let plan = TestAllocatorState::new();
    let spec = case.spec(0, &plan.allocator());
    let [failing, valid] =
        [0..100, 100..200].map(|own| case.relation.batch(&case.relation.rows[own], &mut rng));
    let new_stream = |allocator: &QdbAllocator| {
        WindowStream::new(Arc::clone(&spec), 1, usize::MAX, allocator).unwrap()
    };
    let run = |stream: &WindowStream, input: &Batch| -> KernelResult<(Progress, Vec<Row>)> {
        let mut output = RowBatch::new(&plan.allocator());
        // SAFETY: as above.
        let progress = unsafe {
            stream.begin(0, 0)?;
            stream.push(0, &input_of(input, 100), &mut output)
        }?;
        let has_all = progress == Progress::NeedsInput;
        Ok((
            progress,
            read(output.columns(), if has_all { 100 } else { 0 }),
        ))
    };
    let expected = run(&new_stream(&plan.allocator()), &valid).unwrap();
    assert_eq!(expected.0, Progress::NeedsInput);
    let mut failures = 0;
    for limit in (0..1 << 20).step_by(64) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        let mut stream = new_stream(&allocator);
        tas.set_tracker_limit(tas.tracker_used() + limit);
        let result = run(&stream, &failing);
        tas.set_tracker_limit(0);
        let Err(error) = result else {
            break;
        };
        assert!(error.is_out_of_memory(), "{}", error.message());
        failures += 1;
        if !stream.renew() {
            stream = new_stream(&allocator);
        }
        let result = run(&stream, &valid).unwrap();
        assert!(result == expected, "after one with {limit} bytes");
    }
    assert!(failures > 10, "{failures}");
}

#[test]
fn a_small_stream_takes_no_memory_the_second_time() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // the rows of a frame lie in memory of the function, in the state, or nowhere
    for lo in [-40, -3, UNBOUNDED_PRECEDING] {
        let mut case = many_partitions(&mut rng);
        case.frame = Frame::from_legacy(false, lo, 0, false).unwrap();
        let others = TestAllocatorState::new();
        let (spec, mut output) = (
            case.spec(1, &others.allocator()),
            RowBatch::new(&others.allocator()),
        );
        let batch = case.relation.batch(&case.relation.rows[..10], &mut rng);
        let tas = TestAllocatorState::new();
        let mut stream = WindowStream::new(spec, 1, usize::MAX, &tas.allocator()).unwrap();
        let mut counts = [0; 3];
        for count in &mut counts {
            // SAFETY: as above.
            unsafe {
                stream.begin(0, 0).unwrap();
                stream.push(0, &input_of(&batch, 10), &mut output).unwrap();
            }
            assert!(stream.renew());
            *count = tas.malloc_count() + tas.realloc_count();
        }
        assert_eq!(counts[0], counts[1], "frames from {lo}");
        assert_eq!(counts[0], counts[2], "frames from {lo}");
        // an idle query keeps 16 KB; the memory of each of the four functions begins with 4 KB
        let most = if lo == -40 { 26 * 1024 } else { 16 * 1024 };
        assert!(
            tas.rss_mem_used() < most,
            "{} bytes for frames from {lo}",
            tas.rss_mem_used()
        );
    }
}
