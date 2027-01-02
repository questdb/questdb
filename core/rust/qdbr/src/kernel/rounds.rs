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

//! How threads make one result of what the drivers of a blocking kernel collected.
//!
//! The work comes in [`Rounds`]. One thread plans a [`Round`] of tasks. Any threads run
//! them, in any order and all at once. When all of them ended, one thread takes what they
//! returned and plans the next round, until the result is ready. Work that needs what a task
//! returns is a task of a later round, so no task ever waits for another one.
//!
//! Every other thread waits for the one that plans. So a plan costs a little per partition
//! or per driver, and what costs time per row is a task.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::lists::{Excess, Renew};
use std::sync::{Mutex, MutexGuard, OnceLock, RwLock, TryLockError};

/// One execution of a blocking kernel: its drivers leave an `S` each, an `M` has the tasks
/// that merge them, and any threads read the result `R` at once.
pub struct Rounds<S, M, R> {
    stage: RwLock<Stage<S, M>>,
    result: OnceLock<R>,
}

enum Stage<S, M> {
    /// The drivers run.
    Collecting(AcVec<S>),
    /// The tasks of a round run.
    Merging(M),
    /// The result is ready, or a plan failed.
    Ended,
}

/// What a plan leads to.
pub enum Next<M, R> {
    /// This number of tasks, at least one.
    Tasks(usize, M),
    /// A bounded planning quantum completed without yet producing tasks or the final result;
    /// the caller should check cancellation and call [`Rounds::next_step`] again.
    NotDone(M),
    Result(R),
}

impl<S, M, R> Rounds<S, M, R> {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            stage: RwLock::new(Stage::Collecting(AcVec::new_in(allocator.clone()))),
            result: OnceLock::new(),
        }
    }

    /// Begins another execution, whose drivers leave their work in the empty list `sources`.
    /// Returns the result of the last one, if it had one.
    pub fn renew(&mut self, sources: AcVec<S>) -> Option<R> {
        self.stage = RwLock::new(Stage::Collecting(sources));
        self.result.take()
    }

    /// Renews any kept collecting buffer against `excess`, dropping any incomplete merge or result.
    pub fn renew_sources(&mut self, excess: &mut Excess, allocator: &QdbAllocator) {
        self.result.take();
        if let Ok(Stage::Collecting(sources)) = self.stage.get_mut() {
            sources.renew(excess);
        } else {
            self.stage = RwLock::new(Stage::Collecting(AcVec::new_in(allocator.clone())));
        }
    }

    /// Takes what a driver leaves. Drivers may end at once.
    pub fn add(&self, source: S) -> KernelResult<()> {
        match &mut *self.stage.write().map_err(|_| panicked())? {
            Stage::Collecting(sources) => Ok(sources.push(source)?),
            _ => Err(KernelError::invalid("a driver ends after the first round")),
        }
    }

    /// Plans the next round, once every driver and every task of the last round ended, and
    /// returns its number of tasks, or 0 when the result is ready. `start` makes the merge
    /// of what the drivers left, and `plan` takes it from one round to the next.
    pub fn next(
        &self,
        start: impl FnOnce(AcVec<S>) -> KernelResult<M>,
        plan: impl FnOnce(M) -> KernelResult<Next<M, R>>,
    ) -> KernelResult<usize> {
        self.next_step(start, plan)?
            .ok_or_else(|| KernelError::invalid("rounds step yielded NotDone to a non-step caller"))
    }

    /// Bounded cooperative step of [`Rounds::next`]. Returns `Ok(None)` when a planning quantum
    /// yielded [`Next::NotDone`], `Ok(Some(0))` when the final result is ready, or
    /// `Ok(Some(tasks))` when the next parallel round has `tasks` tasks to run.
    pub fn next_step(
        &self,
        start: impl FnOnce(AcVec<S>) -> KernelResult<M>,
        plan: impl FnOnce(M) -> KernelResult<Next<M, R>>,
    ) -> KernelResult<Option<usize>> {
        let mut stage = self.stage.try_write().map_err(|error| match error {
            TryLockError::Poisoned(_) => panicked(),
            TryLockError::WouldBlock => not_ended(),
        })?;
        let merge = match std::mem::replace(&mut *stage, Stage::Ended) {
            Stage::Collecting(sources) => start(sources)?,
            Stage::Merging(merge) => merge,
            Stage::Ended => return self.result().map(|_| Some(0)),
        };
        match plan(merge)? {
            Next::Tasks(tasks, merge) => {
                *stage = Stage::Merging(merge);
                Ok(Some(tasks))
            }
            Next::NotDone(merge) => {
                *stage = Stage::Merging(merge);
                Ok(None)
            }
            Next::Result(result) => {
                // the lock keeps every other call out
                let _ = self.result.set(result);
                Ok(Some(0))
            }
        }
    }

    /// Calls `run` with the merge, to run a task of the round. Any number of threads may.
    pub fn run<T>(&self, run: impl FnOnce(&M) -> KernelResult<T>) -> KernelResult<T> {
        match &*self.stage.read().map_err(|_| panicked())? {
            Stage::Merging(merge) => run(merge),
            _ => Err(KernelError::invalid("a task of no round")),
        }
    }

    /// Whether the last round ended.
    pub fn is_ready(&self) -> bool {
        self.result.get().is_some()
    }

    pub fn result(&self) -> KernelResult<&R> {
        let result = self.result.get();
        result.ok_or_else(|| KernelError::invalid("a result that is read before it is ready"))
    }
}

/// The tasks of a round. A task is an input of type `T` that waits for a thread, and then
/// what the thread made of it.
pub struct Round<T, R> {
    tasks: AcVec<Mutex<Task<T, R>>>,
}

enum Task<T, R> {
    Waits(T),
    /// A thread runs it, or ended it with an error.
    Taken,
    Ended(R),
}

impl<T, R> Renew for Round<T, R> {
    fn renew(&mut self, excess: &mut Excess) {
        self.tasks.renew(excess);
    }
}

impl<T, R> Round<T, R> {
    /// A round without a task.
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self { tasks: AcVec::new_in(allocator.clone()) }
    }

    /// The number of tasks.
    pub fn tasks(&self) -> usize {
        self.tasks.len()
    }

    pub fn push(&mut self, input: T) -> KernelResult<()> {
        Ok(self.tasks.push(Mutex::new(Task::Waits(input)))?)
    }

    /// The inputs that wait for a thread.
    pub fn inputs(&mut self) -> impl Iterator<Item = &mut T> {
        let tasks = self.tasks.iter_mut();
        tasks.filter_map(|task| match task.get_mut() {
            Ok(Task::Waits(input)) => Some(input),
            _ => None,
        })
    }

    /// Runs the task `index`, each once.
    pub fn run(&self, index: usize, run: impl FnOnce(T) -> KernelResult<R>) -> KernelResult<()> {
        let no_task =
            || KernelError::invalid(format!("no task {index} in this round, or it ran before"));
        let task = self.tasks.get(index).ok_or_else(no_task)?;
        let input = {
            let mut task = lock(task)?;
            match std::mem::replace(&mut *task, Task::Taken) {
                Task::Waits(input) => input,
                other => {
                    *task = other;
                    return Err(no_task());
                }
            }
        };
        let result = run(input)?;
        *lock(task)? = Task::Ended(result);
        Ok(())
    }

    /// Ends the round, whose tasks all ended: calls `take` with the result of each, by
    /// ascending index, and leaves a round without a task.
    pub fn end(&mut self, mut take: impl FnMut(R) -> KernelResult<()>) -> KernelResult<()> {
        for task in self.tasks.iter() {
            match std::mem::replace(&mut *lock(task)?, Task::Taken) {
                Task::Ended(result) => take(result)?,
                _ => return Err(not_ended()),
            }
        }
        self.tasks.clear();
        Ok(())
    }
}

pub fn lock<T>(value: &Mutex<T>) -> KernelResult<MutexGuard<'_, T>> {
    value.lock().map_err(|_| panicked())
}

/// Exclusive access to a [`Mutex`] without locking, reporting a poisoned mutex as [`lock`] does.
pub fn lock_mut<T>(value: &mut Mutex<T>) -> KernelResult<&mut T> {
    value.get_mut().map_err(|_| panicked())
}

/// As [`lock`], or `None` when another thread has it.
pub fn try_lock<T>(value: &Mutex<T>) -> KernelResult<Option<MutexGuard<'_, T>>> {
    match value.try_lock() {
        Ok(value) => Ok(Some(value)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Poisoned(_)) => Err(panicked()),
    }
}

#[cold]
fn panicked() -> KernelError {
    KernelError::invalid("a thread of the query panicked")
}

#[cold]
fn not_ended() -> KernelError {
    KernelError::invalid("the next round before all tasks of the last one ended")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn a_task_runs_once_and_a_round_ends_after_all_of_them() {
        let state = TestAllocatorState::new();
        let mut round = Round::new(&state.allocator());
        // a round without tasks has ended
        round.end(|_: usize| panic!("a result of no task")).unwrap();
        for input in [10, 20, 30] {
            round.push(input).unwrap();
        }
        assert_eq!(round.tasks(), 3);
        let double = |input: usize| Ok(2 * input);
        std::thread::scope(|scope| {
            for task in [2, 0] {
                let round = &round;
                scope.spawn(move || round.run(task, double).unwrap());
            }
        });
        for task in [0, 2, 3] {
            let error = round.run(task, double).unwrap_err();
            let expected = format!("no task {task} in this round, or it ran before");
            assert_eq!(error.message(), expected);
        }
        let error = round.end(|_| Ok(())).unwrap_err();
        assert_eq!(
            error.message(),
            "the next round before all tasks of the last one ended"
        );
    }

    #[test]
    fn a_round_returns_the_results_by_task() {
        let state = TestAllocatorState::new();
        let mut round = Round::new(&state.allocator());
        for first in [0, 100] {
            for input in 0..5 {
                round.push(input).unwrap();
            }
            round.inputs().for_each(|input| *input += first);
            for task in [3, 1, 4, 0, 2] {
                round.run(task, |input| Ok(input + 1)).unwrap();
            }
            let mut results = vec![];
            round
                .end(|result| {
                    results.push(result);
                    Ok(())
                })
                .unwrap();
            assert_eq!(results, (first + 1..first + 6).collect::<Vec<usize>>());
            assert_eq!(round.tasks(), 0);
        }
    }

    #[test]
    fn a_task_that_failed_does_not_end() {
        let state = TestAllocatorState::new();
        let mut round: Round<(), ()> = Round::new(&state.allocator());
        round.push(()).unwrap();
        let fail = |()| Err(KernelError::invalid("no luck"));
        assert_eq!(round.run(0, fail).unwrap_err().message(), "no luck");
        assert!(round.run(0, Ok).is_err());
        assert!(round.end(|()| Ok(())).is_err());
    }

    /// Adds numbers: the first round doubles what each driver left, the second one adds one
    /// to the sum.
    struct Sum {
        round: Round<u32, u32>,
        rounds: usize,
    }

    impl Sum {
        fn start(sources: AcVec<u32>) -> KernelResult<Self> {
            let mut round = Round::new(sources.allocator());
            sources.iter().try_for_each(|&source| round.push(source))?;
            Ok(Self { round, rounds: 0 })
        }

        fn plan(mut self) -> KernelResult<Next<Self, u32>> {
            self.rounds += 1;
            if self.rounds == 1 && self.round.tasks() > 0 {
                return Ok(Next::Tasks(self.round.tasks(), self));
            }
            let mut sum = 0;
            self.round.end(|result| {
                sum += result;
                Ok(())
            })?;
            if self.rounds == 2 {
                self.round.push(sum)?;
                return Ok(Next::Tasks(1, self));
            }
            Ok(Next::Result(sum))
        }

        fn run(&self, task: usize) -> KernelResult<()> {
            self.round.run(task, |input| match self.rounds {
                1 => Ok(2 * input),
                _ => Ok(input + 1),
            })
        }
    }

    #[test]
    fn rounds_follow_each_other_until_the_result() {
        let state = TestAllocatorState::new();
        for drivers in [0, 1, 5] {
            let rounds: Rounds<u32, Sum, u32> = Rounds::new(&state.allocator());
            assert!(rounds.run(|sum| sum.run(0)).is_err());
            (0..drivers).for_each(|driver| rounds.add(driver).unwrap());
            let mut sizes = vec![];
            loop {
                match rounds.next(Sum::start, Sum::plan).unwrap() {
                    0 => break,
                    tasks => {
                        assert!(rounds.result().is_err());
                        assert!(rounds.add(1).is_err());
                        for task in (0..tasks).rev() {
                            rounds.run(|sum| sum.run(task)).unwrap();
                        }
                        sizes.push(tasks);
                    }
                }
            }
            let (expected, sum) = match drivers {
                0 => (vec![], 0),
                _ => (vec![drivers as usize, 1], drivers * (drivers - 1) + 1),
            };
            assert_eq!(sizes, expected);
            assert_eq!(rounds.result().unwrap(), &sum);
            assert_eq!(rounds.next(Sum::start, Sum::plan).unwrap(), 0);
            assert!(rounds.run(|sum| sum.run(0)).is_err());
            assert!(rounds.add(1).is_err());
        }
    }

    #[test]
    fn no_result_follows_a_plan_that_failed_or_came_early() {
        let state = TestAllocatorState::new();
        let rounds: Rounds<u32, Sum, u32> = Rounds::new(&state.allocator());
        rounds.add(1).unwrap();
        assert_eq!(rounds.next(Sum::start, Sum::plan).unwrap(), 1);
        // while a task runs, the plan has to wait
        let mut early = None;
        rounds
            .run(|_| {
                early = Some(rounds.next(Sum::start, Sum::plan));
                Ok(())
            })
            .unwrap();
        let message = |result: KernelResult<usize>| result.unwrap_err().message().to_string();
        let expected = "the next round before all tasks of the last one ended";
        assert_eq!(message(early.unwrap()), expected);
        // and one that finds a task which nobody ran ends the merge
        assert_eq!(message(rounds.next(Sum::start, Sum::plan)), expected);
        let expected = "a result that is read before it is ready";
        assert_eq!(message(rounds.next(Sum::start, Sum::plan)), expected);
    }
}
