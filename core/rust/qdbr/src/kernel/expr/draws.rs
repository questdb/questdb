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

//! The numbers that the random calls of a batch draw, where a program has several of
//! them.
//!
//! The calls of a row take their numbers after those of the row before, so a call
//! draws at places of the sequence that are far apart. [`Numbers`] keeps what the
//! sequence is at each of its places, and a kernel that takes as many numbers for every
//! value computes its vector from the places of its rows, see
//! [`PreparedKernel::draw`](super::prepared::PreparedKernel::draw).
//!
//! - Where every row makes every call, the places follow from the number of the row.
//! - Where conditions decide, the rows walk through them one after another, see
//!   [`Walk`](super::order::Walk). A condition that reads a call evaluates ahead at every
//!   place where a row may reach the call, and one that reads the row at every row, so a
//!   row looks up what it finds. All of this evaluates a vector at a time.
//!
//! A program with a call whose values take different counts of numbers, or may fail, runs
//! its calls for one row after another.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::order::{Step, Walk};
use crate::kernel::expr::program::Program;
use crate::kernel::expr::random::{Made, Rnd, Sequence};
use crate::kernel::expr::registry::Op;
use crate::kernel::expr::vector::Sel;
use crate::kernel::lists::{Excess, Renew};

/// The numbers of a sequence, from the place where a batch finds it on.
pub struct Numbers {
    /// The state at a place is the word there and the next one.
    words: AcVec<i64>,
}

impl Numbers {
    fn new(allocator: &QdbAllocator) -> Self {
        Self { words: AcVec::new_in(allocator.clone()) }
    }

    /// Starts at `from`.
    fn begin(&mut self, from: Rnd) -> KernelResult<()> {
        self.words.clear();
        self.words.extend_from_slice(&from.seeds())?;
        Ok(())
    }

    /// Makes sure of the state at each place up to `place`.
    fn reach(&mut self, place: usize) -> KernelResult<()> {
        let len = self.words.len();
        if place + 2 > len {
            let mut state = self.at(len.saturating_sub(2));
            self.words.resize(place + 2, 0)?;
            for word in self.words.iter_mut().skip(len) {
                state.next_long();
                [_, *word] = state.seeds();
            }
        }
        Ok(())
    }

    /// The state at `place`.
    fn at(&self, place: usize) -> Rnd {
        match self.words.get(place..) {
            Some(&[first, second, ..]) => Rnd::new(first, second),
            _ => Rnd::default(),
        }
    }

    /// The numbers from `place` on.
    #[inline(always)]
    pub fn made(&self, place: usize) -> Made<'_> {
        Made::new(self.words.get(place..).unwrap_or_default())
    }
}

/// Where the rows of a vector draw.
#[derive(Copy, Clone)]
pub enum Places<'a> {
    /// Each row `step` places after the one before, the first at `first`.
    Every { first: usize, step: usize },
    /// The rows of the selection, each at the place in its position times `stride`.
    Each { places: &'a [u32], stride: usize },
}

/// How the calls of a program draw in an execution.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Mode {
    /// Before the first batch.
    Unknown,
    /// As the evaluation comes to them: a single call, or a batch of one row.
    Within,
    /// Before the evaluation, for one row after another.
    RowByRow,
    /// Before the evaluation, a vector at a time.
    Vectors,
}

/// What a state needs to run the calls of its program ahead of an evaluation.
pub struct Draws {
    mode: Mode,
    numbers: Numbers,
    /// By call, how many strides its numbers take.
    strides: AcVec<u16>,
    /// The numbers a stride has: the places where a row may start are that far apart.
    stride: usize,
    /// The most strides a row takes.
    most: usize,
    /// What the conditions are: at each row or at each place, a run for each condition.
    outcomes: AcVec<u8>,
    /// The steps of the walk through a batch.
    stops: AcVec<Stop>,
    /// The rows that make each call, a run of a batch for each, and their places.
    rows: AcVec<u32>,
    places: AcVec<u32>,
}

impl Renew for Draws {
    fn renew(&mut self, excess: &mut Excess) {
        self.end();
        self.numbers.words.renew(excess);
        self.strides.renew(excess);
        self.outcomes.renew(excess);
        self.stops.renew(excess);
        self.rows.renew(excess);
        self.places.renew(excess);
    }
}

impl Draws {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            mode: Mode::Unknown,
            numbers: Numbers::new(allocator),
            strides: AcVec::new_in(allocator.clone()),
            stride: 1,
            most: 1,
            outcomes: AcVec::new_in(allocator.clone()),
            stops: AcVec::new_in(allocator.clone()),
            rows: AcVec::new_in(allocator.clone()),
            places: AcVec::new_in(allocator.clone()),
        }
    }

    /// Reads how many numbers the calls of `program` draw, whose kernels `memory` has.
    pub fn open(&mut self, program: &Program, memory: &Memory) -> KernelResult<()> {
        self.strides.clear();
        self.most = 1;
        self.mode = Mode::Within;
        let order = program.order();
        if !order.runs_ahead() {
            return Ok(());
        }
        // A prepared kernel whose bind values cause it to skip evaluating its operands
        // (e.g. LIKE/ILIKE with a NULL or empty pattern) cannot draw random calls ahead
        // if any skipped operand contains an ordered (random) call.
        for (at, instr) in program.instrs().iter().enumerate() {
            if matches!(instr.op, Op::Prepared(_))
                && !memory.reads_operands(program, at as u16)?
                && has_ordered_descendant(program, at as u16, self.rows.allocator())?
            {
                return Ok(());
            }
        }
        let mut stride = 0;
        for call in order.calls() {
            let Some(count) = memory.numbers(program, call.instr)? else {
                if !order.has_conditions() {
                    self.mode = Mode::RowByRow;
                }
                return Ok(());
            };
            stride = divisor(count, stride);
            self.strides.push(count)?;
        }
        for count in self.strides.iter_mut() {
            *count /= stride;
        }
        self.stride = stride as usize;
        self.most = match order.walk() {
            Some(walk) => self.longest(walk)?,
            None => self.strides.iter().map(|&count| count as usize).sum(),
        };
        self.mode = Mode::Vectors;
        Ok(())
    }

    /// Ends the execution.
    pub fn end(&mut self) {
        self.mode = Mode::Unknown;
    }

    pub fn is_open(&self) -> bool {
        self.mode != Mode::Unknown
    }

    /// Whether the calls run before each evaluation.
    pub fn runs_ahead(&self) -> bool {
        matches!(self.mode, Mode::RowByRow | Mode::Vectors)
    }

    /// The fewest rows the registers must have room for.
    pub fn least_rows(&self) -> usize {
        self.most
    }

    /// The strides of the longest way through `walk`. Every step leads to one before it.
    fn longest(&self, walk: &Walk) -> KernelResult<usize> {
        let mut longest =
            AcVec::with_capacity_in(walk.steps().len(), self.rows.allocator().clone())?;
        for step in walk.steps() {
            let own = step.call.map_or(0, |call| self.strides_of(call));
            let rest = step
                .next
                .iter()
                .map(|&next| longest.get(next as usize).copied().unwrap_or(0));
            longest.push(own + rest.max().unwrap_or(0))?;
        }
        Ok(longest.iter().copied().max().unwrap_or(0).max(1))
    }

    fn strides_of(&self, call: u16) -> usize {
        self.strides
            .get(call as usize)
            .map_or(0, |&count| count as usize)
    }

    /// Computes the vectors of the calls for the rows of `batch`, which says that they are
    /// drawn, and moves the sequence on.
    pub fn draw(
        &mut self,
        evaluator: &mut Evaluator,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        if self.mode == Mode::RowByRow {
            return evaluator.draw_by_row(batch, memory);
        }
        let sequence = batch
            .services
            .random
            .ok_or_else(|| KernelError::invalid("no random sequence"))?;
        self.numbers.begin(sequence.get())?;
        let order = batch.program.order();
        let end = match order.walk() {
            Some(walk) => self.walk(walk, evaluator, batch, memory)?,
            None => {
                let step = self.most * self.stride;
                let end = batch.rows * step;
                self.numbers.reach(end)?;
                let mut first = 0;
                for (call, &strides) in order.calls().iter().zip(self.strides.iter()) {
                    let places = Places::Every { first, step };
                    evaluator.draw(
                        call.instr,
                        Sel::All(batch.rows),
                        &self.numbers,
                        places,
                        batch,
                        memory,
                    )?;
                    first += strides as usize * self.stride;
                }
                end
            }
        };
        sequence.set(self.numbers.at(end));
        Ok(())
    }

    /// Lets the rows walk, and returns the place after the last number they draw.
    fn walk(
        &mut self,
        walk: &Walk,
        evaluator: &mut Evaluator,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<usize> {
        let calls = batch.program.order().calls();
        let rows = batch.rows;
        // the rows that walk at once, as each may take the most strides
        let chunk = (memory.registers.rows() / self.most).max(1).min(rows);
        let run = rows.max(chunk * self.most);
        self.outcomes.resize(walk.conditions().len() * run, 0)?;
        self.rows.resize(calls.len() * rows, 0)?;
        self.places.resize(calls.len() * rows, 0)?;
        self.stops.clear();
        for &Step { call, condition, next } in walk.steps() {
            let reads_call = condition
                .and_then(|index| walk.conditions().get(index as usize))
                .is_some_and(|condition| condition.call.is_some());
            let strides = call.map_or(0, |call| self.strides_of(call));
            self.stops.push(Stop {
                strides,
                first_row: call.map_or(0, |call| call as usize * rows),
                count: 0,
                outcomes: condition.map(|index| index as usize * run),
                reads_call,
                next,
            })?;
        }
        for (condition, outcomes) in walk.conditions().iter().zip(self.outcomes.chunks_mut(run)) {
            if condition.call.is_none() {
                // SAFETY: the caller of the evaluation vouches for the columns of its batch.
                unsafe { evaluator.test(condition.instr, batch, memory, outcomes) }?;
            }
        }
        let mut at = 0;
        let mut first = 0;
        while first < rows {
            let last = rows.min(first + chunk);
            let places = (last - first) * self.most;
            self.numbers.reach((at + places) * self.stride)?;
            for (condition, outcomes) in walk.conditions().iter().zip(self.outcomes.chunks_mut(run))
            {
                let call = condition.call.and_then(|call| calls.get(call as usize));
                if let Some(call) = call {
                    let ahead = Batch { rows: places, ..*batch };
                    let from = Places::Every { first: at * self.stride, step: self.stride };
                    evaluator.draw(
                        call.instr,
                        Sel::All(places),
                        &self.numbers,
                        from,
                        &ahead,
                        memory,
                    )?;
                    // SAFETY: the condition reads no column.
                    unsafe { evaluator.test(condition.instr, &ahead, memory, outcomes) }?;
                }
            }
            let start = at;
            let (stops, outcomes) = (&mut self.stops[..], &self.outcomes[..]);
            let (to_rows, to_places) = (&mut self.rows[..], &mut self.places[..]);
            for row in first..last {
                let mut next = walk.first();
                while let Some(stop) = stops.get_mut(next as usize) {
                    // what the condition reads: the place of the call, or the row
                    let at_condition = if stop.reads_call { at - start } else { row };
                    if stop.strides > 0 {
                        let to = stop.first_row + stop.count;
                        if let (Some(to_row), Some(to_place)) =
                            (to_rows.get_mut(to), to_places.get_mut(to))
                        {
                            *to_row = row as u32;
                            *to_place = at as u32;
                        }
                        stop.count += 1;
                        at += stop.strides;
                    }
                    let holds = stop
                        .outcomes
                        .and_then(|from| outcomes.get(from + at_condition));
                    next = stop.next[(holds == Some(&1)) as usize];
                }
            }
            first = last;
        }
        for (step, stop) in walk.steps().iter().zip(self.stops.iter()) {
            let Some(call) = step.call.and_then(|call| calls.get(call as usize)) else {
                continue;
            };
            let run = stop.first_row..stop.first_row + stop.count;
            let (Some(rows), Some(places)) = (self.rows.get(run.clone()), self.places.get(run))
            else {
                return Err(KernelError::invalid("a call without its rows"));
            };
            let places = Places::Each { places, stride: self.stride };
            evaluator.draw(
                call.instr,
                Sel::Rows(rows),
                &self.numbers,
                places,
                batch,
                memory,
            )?;
        }
        Ok(at * self.stride)
    }
}

/// A [`Step`] on the way of the rows of a batch.
struct Stop {
    /// The strides of its call, or 0 without one.
    strides: usize,
    /// The run of the rows of its call, and how many are there.
    first_row: usize,
    count: usize,
    /// The run of the outcomes of its condition.
    outcomes: Option<usize>,
    /// Whether these are by place, or by row.
    reads_call: bool,
    next: [u16; 2],
}

/// Returns whether `root` has any [`Op::Ordered`] instruction reachable through its operands.
fn has_ordered_descendant(
    program: &Program,
    root: u16,
    allocator: &QdbAllocator,
) -> KernelResult<bool> {
    let mut visited: AcVec<bool> = AcVec::new_in(allocator.clone());
    visited.resize(program.instrs().len(), false)?;
    let mut stack: AcVec<u16> = AcVec::new_in(allocator.clone());
    let instr = program.instr(root as usize)?;
    let args = program.args(instr);
    for index in instr.op.operands(args.len()) {
        let &arg = args
            .get(index)
            .ok_or_else(|| KernelError::invalid("an operand past the last"))?;
        let seen = visited
            .get_mut(arg as usize)
            .ok_or_else(|| KernelError::invalid("an operand past the last instruction"))?;
        if !*seen {
            *seen = true;
            stack.push(arg)?;
        }
    }
    while let Some(&at) = stack.as_slice().last() {
        stack.truncate(stack.len() - 1);
        let child = program.instr(at as usize)?;
        if matches!(child.op, Op::Ordered(_)) {
            return Ok(true);
        }
        let args = program.args(child);
        for index in child.op.operands(args.len()) {
            let &arg = args
                .get(index)
                .ok_or_else(|| KernelError::invalid("an operand past the last"))?;
            let seen = visited
                .get_mut(arg as usize)
                .ok_or_else(|| KernelError::invalid("an operand past the last instruction"))?;
            if !*seen {
                *seen = true;
                stack.push(arg)?;
            }
        }
    }
    Ok(false)
}

/// The greatest common divisor.
fn divisor(a: u16, b: u16) -> u16 {
    if b == 0 {
        a
    } else {
        divisor(b, a % b)
    }
}
