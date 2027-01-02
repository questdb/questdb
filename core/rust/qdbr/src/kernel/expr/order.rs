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

//! The order in which rows evaluate the calls that act on something they
//! share: the random sequence of the execution.
//!
//! Java evaluates a projection with such a call row by row, and the columns of
//! a row from left to right, so the first random call of row 1 draws after the
//! last of row 0. The engine evaluates column at a time, and so keeps that
//! order only where the program has one such call. In a program with more of
//! them the calls run before the evaluation, which then reads their values like
//! any others, see [`crate::kernel::expr::draws`]:
//!
//! - Where every row evaluates every call, each knows which numbers it draws.
//! - Where conditions decide which calls a row makes, the rows walk through the
//!   conditions one after another, see [`Walk`], as far as each condition needs
//!   either the row alone or the value of one call.
//! - Any other program evaluates one row after another, each as a piece of the
//!   batch, see [`crate::kernel::expr::pieces`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::program::{volatility, Instr, Program};
use crate::kernel::expr::registry::{Op, Scope};

/// A call of [`Op::Ordered`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Call {
    /// The index of its root.
    pub root: u16,
    pub instr: u16,
}

/// The calls whose order matters.
pub struct Order {
    /// By root, and within a root in the order a row evaluates them, but for a
    /// call that is an operand of another, which follows it.
    calls: AcVec<Call>,
    rows: Rows,
}

/// How the rows find the calls they make.
enum Rows {
    /// Every row evaluates every call, none of which reads an operand of the row.
    Every,
    Walk(Walk),
    /// None knows before it evaluates.
    Each,
}

/// The way of a row through the conditions that decide which calls it makes.
pub struct Walk {
    /// Every step leads to one before it, or to [`Walk::END`].
    steps: AcVec<Step>,
    conditions: AcVec<Condition>,
    first: u16,
}

/// What a row does at one place of its way.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Step {
    /// The call it makes, by its place in [`Order::calls`].
    pub call: Option<u16>,
    /// The condition it tests then, by its place in [`Walk::conditions`].
    pub condition: Option<u16>,
    /// Where it goes on when the condition does not hold, or without one, and when it does.
    pub next: [u16; 2],
}

/// A condition that cannot fail.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Condition {
    pub instr: u16,
    /// The call whose value it reads, and nothing of the row besides, by its place in
    /// [`Order::calls`], or none for one that reads no call.
    pub call: Option<u16>,
}

impl Walk {
    /// The end of the way of a row.
    pub const END: u16 = u16::MAX;

    pub fn steps(&self) -> &[Step] {
        &self.steps
    }

    pub fn conditions(&self) -> &[Condition] {
        &self.conditions
    }

    /// The step every row starts with.
    pub fn first(&self) -> u16 {
        self.first
    }
}

impl Order {
    /// No calls.
    pub fn new(allocator: QdbAllocator) -> Self {
        Self { calls: AcVec::new_in(allocator), rows: Rows::Every }
    }

    /// The calls of `program`.
    pub fn of(program: &Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut order = Self::new(allocator.clone());
        if !program
            .instrs()
            .iter()
            .any(|instr| matches!(instr.op, Op::Ordered(_)))
        {
            return Ok(order);
        }
        let mut is_every = true;
        // the instructions to visit, and whether every row evaluates each
        let mut open: AcVec<(u16, bool)> = AcVec::new_in(allocator.clone());
        for (root, &instr) in program.roots().iter().enumerate() {
            open.push((instr, true))?;
            while let Some(&(at, is_always)) = open.as_slice().last() {
                open.truncate(open.len() - 1);
                let instr = program.instr(at as usize)?;
                let args = program.args(instr);
                if let Op::Ordered(_) = instr.op {
                    is_every &= is_always && is_leaf(program, instr);
                    order.calls.push(Call { root: root as u16, instr: at })?;
                }
                let from = open.len();
                for index in instr.op.operands(args.len()) {
                    let &arg = args
                        .get(index)
                        .ok_or_else(|| KernelError::invalid("an operand past the last"))?;
                    open.push((arg, is_always && always_evaluates(&instr.op, index)))?;
                }
                // the stack pops the operand a row evaluates first, first
                open[from..].reverse();
            }
        }
        if !is_every && order.calls.len() > 1 {
            order.rows = match Walker::walk(program, &order.calls, allocator)? {
                Some(walk) => Rows::Walk(walk),
                None => Rows::Each,
            };
        }
        Ok(order)
    }

    pub fn calls(&self) -> &[Call] {
        &self.calls
    }

    /// Whether the calls may run before the evaluation.
    pub fn runs_ahead(&self) -> bool {
        self.calls.len() > 1 && !matches!(self.rows, Rows::Each)
    }

    /// Whether conditions decide which calls a row makes.
    pub fn has_conditions(&self) -> bool {
        self.calls.len() > 1 && !matches!(self.rows, Rows::Every)
    }

    pub fn walk(&self) -> Option<&Walk> {
        match &self.rows {
            Rows::Walk(walk) => Some(walk),
            _ => None,
        }
    }
}

/// Whether every operand of the call is one its preparation reads.
fn is_leaf(program: &Program, call: &Instr) -> bool {
    (0..program.args(call).len()).all(|index| call.op.is_setup(index))
}

/// Whether every row that evaluates `op` evaluates its operand `index`.
fn always_evaluates(op: &Op, index: usize) -> bool {
    match op {
        Op::And | Op::Or | Op::Case { .. } | Op::Coalesce | Op::Choose { .. } => index == 0,
        Op::Guarded { first, .. } => index == *first as usize,
        Op::Staged { staging, .. } => (0..)
            .map_while(|at| (staging.operand)(0, at))
            .any(|arg| arg == index),
        _ => true,
    }
}

/// What the tree of an instruction reads.
#[derive(Copy, Clone)]
struct Reads {
    calls: Calls,
    has_row: bool,
    /// Whether every row that evaluates the tree makes its calls.
    is_certain: bool,
    /// Whether it may evaluate at rows no reader needs: it cannot fail, but in a call, and
    /// leaves no trace.
    is_free: bool,
}

/// The calls in a tree.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Calls {
    None,
    /// One, by its place in [`Order::calls`].
    One(u16),
    More,
}

/// Lays out the [`Walk`] of a program from its end to its start.
struct Walker<'a> {
    program: &'a Program,
    /// By instruction.
    reads: AcVec<Reads>,
    walk: Walk,
}

/// The conditions within conditions that a walk follows.
const MAX_DEPTH: usize = 32;

impl<'a> Walker<'a> {
    /// The walk through the conditions of `program`, or none when a condition depends on
    /// more than the row or one of `calls`.
    fn walk(
        program: &'a Program,
        calls: &[Call],
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Walk>> {
        let mut walker = Self {
            program,
            reads: AcVec::with_capacity_in(program.instrs().len(), allocator.clone())?,
            walk: Walk {
                steps: AcVec::new_in(allocator.clone()),
                conditions: AcVec::new_in(allocator.clone()),
                first: Walk::END,
            },
        };
        for (at, instr) in (0..).zip(program.instrs()) {
            let reads = walker.reads(at, instr, calls)?;
            walker.reads.push(reads)?;
        }
        let mut next = Walk::END;
        for &root in program.roots().iter().rev() {
            match walker.value(root, next, 0)? {
                Some(first) => next = first,
                None => return Ok(None),
            }
        }
        walker.walk.first = next;
        Ok(Some(walker.walk))
    }

    fn reads(&self, at: u16, instr: &Instr, calls: &[Call]) -> KernelResult<Reads> {
        if let Op::Ordered(_) = instr.op {
            let call = calls.iter().position(|call| call.instr == at);
            return Ok(Reads {
                calls: call.map_or(Calls::More, |call| Calls::One(call as u16)),
                has_row: false,
                is_certain: true,
                is_free: is_leaf(self.program, instr),
            });
        }
        // an expression over a random call has the flags of the call, which counts on its own
        let is_volatile = |instr: &Instr| volatility(instr.flags) == Scope::Row;
        let mut inherits = false;
        for &arg in self.program.args(instr) {
            inherits |= is_volatile(self.program.instr(arg as usize)?);
        }
        let mut reads = Reads {
            calls: Calls::None,
            // the kernel of some operations reads the column itself
            has_row: matches!(instr.op, Op::Column { .. }) || instr.op.column().is_some(),
            is_certain: true,
            is_free: instr.scope < Scope::Row
                || !instr.op.can_fail()
                    && (inherits || !is_volatile(instr))
                    // a LET keeps its value
                    && !matches!(instr.op, Op::Let | Op::Ref),
        };
        for index in instr.op.operands(self.program.args(instr).len()) {
            let arg = self.of(self.arg(instr, index)?)?;
            reads.calls = match (reads.calls, arg.calls) {
                (Calls::None, calls) | (calls, Calls::None) => calls,
                _ => Calls::More,
            };
            reads.has_row |= arg.has_row;
            reads.is_certain &=
                arg.is_certain && (arg.calls == Calls::None || always_evaluates(&instr.op, index));
            reads.is_free &= arg.is_free;
        }
        Ok(reads)
    }

    fn of(&self, at: u16) -> KernelResult<Reads> {
        self.reads
            .get(at as usize)
            .copied()
            .ok_or_else(|| KernelError::invalid(format!("instruction {at} follows its reader")))
    }

    fn arg(&self, instr: &Instr, index: usize) -> KernelResult<u16> {
        self.program
            .args(instr)
            .get(index)
            .copied()
            .ok_or_else(|| KernelError::invalid("an operand past the last"))
    }

    fn step(&mut self, step: Step) -> KernelResult<Option<u16>> {
        let at = self.walk.steps.len();
        if at >= Walk::END as usize {
            return Ok(None);
        }
        self.walk.steps.push(step)?;
        Ok(Some(at as u16))
    }

    /// The first step of a row that computes the value of `at` and goes on at `next`.
    fn value(&mut self, at: u16, next: u16, depth: usize) -> KernelResult<Option<u16>> {
        let program = self.program;
        let Reads { calls, is_free, .. } = self.of(at)?;
        if calls == Calls::None {
            return Ok(Some(next));
        }
        if depth > MAX_DEPTH {
            return Ok(None);
        }
        let instr = program.instr(at as usize)?;
        match instr.op {
            Op::Ordered(_) => match calls {
                Calls::One(_) if !is_free => Ok(None),
                Calls::One(call) => {
                    self.step(Step { call: Some(call), condition: None, next: [next; 2] })
                }
                _ => Ok(None),
            },
            Op::And | Op::Or => self.condition(at, [next; 2], depth),
            Op::Case { has_else } => {
                let count = program.args(instr).len();
                let arms = (count - has_else as usize) / 2;
                let mut rest = Some(next);
                if has_else {
                    rest = self.value(self.arg(instr, count - 1)?, next, depth + 1)?;
                }
                for arm in (0..arms).rev() {
                    let hit = self.value(self.arg(instr, 2 * arm + 1)?, next, depth + 1)?;
                    let (Some(hit), Some(miss)) = (hit, rest) else {
                        return Ok(None);
                    };
                    rest = self.condition(self.arg(instr, 2 * arm)?, [miss, hit], depth + 1)?;
                }
                Ok(rest)
            }
            _ => {
                let mut first = Some(next);
                // the operands from the last to the first
                let count = instr.op.operands(program.args(instr).len()).count();
                for place in (0..count).rev() {
                    let operand = instr.op.operands(program.args(instr).len()).nth(place);
                    let index = operand.ok_or_else(|| KernelError::invalid("no operand"))?;
                    let arg = self.arg(instr, index)?;
                    let Some(next) = first else {
                        return Ok(None);
                    };
                    if !always_evaluates(&instr.op, index) && self.of(arg)?.calls != Calls::None {
                        return Ok(None);
                    }
                    first = self.value(arg, next, depth + 1)?;
                }
                Ok(first)
            }
        }
    }

    /// The first step of a row that tests `at` and goes on at the first of `next` where it
    /// does not hold, and at the second where it does.
    fn condition(&mut self, at: u16, next: [u16; 2], depth: usize) -> KernelResult<Option<u16>> {
        let instr = self.program.instr(at as usize)?;
        let [miss, hit] = next;
        let is_and = match instr.op {
            Op::And => true,
            Op::Or => false,
            _ if miss == hit => return self.value(at, hit, depth),
            Op::Case { has_else } if self.of(at)?.calls != Calls::None => {
                if depth > MAX_DEPTH {
                    return Ok(None);
                }
                let count = self.program.args(instr).len();
                let arms = (count - has_else as usize) / 2;
                let mut rest = if has_else {
                    let Some(else_step) =
                        self.condition(self.arg(instr, count - 1)?, next, depth + 1)?
                    else {
                        return Ok(None);
                    };
                    else_step
                } else {
                    miss
                };
                for arm in (0..arms).rev() {
                    let Some(hit_arm) =
                        self.condition(self.arg(instr, 2 * arm + 1)?, next, depth + 1)?
                    else {
                        return Ok(None);
                    };
                    let Some(cond_step) =
                        self.condition(self.arg(instr, 2 * arm)?, [rest, hit_arm], depth + 1)?
                    else {
                        return Ok(None);
                    };
                    rest = cond_step;
                }
                return Ok(Some(rest));
            }
            _ => {
                let Reads { calls, has_row, is_certain, is_free } = self.of(at)?;
                let call = match calls {
                    Calls::None => None,
                    Calls::One(call) if !has_row && is_certain => Some(call),
                    _ => return Ok(None),
                };
                if !is_free {
                    return Ok(None);
                }
                let condition = self.walk.conditions.len() as u16;
                self.walk.conditions.push(Condition { instr: at, call })?;
                return self.step(Step { call, condition: Some(condition), next });
            }
        };
        if depth > MAX_DEPTH {
            return Ok(None);
        }
        let (left, right) = (self.arg(instr, 0)?, self.arg(instr, 1)?);
        let Some(right) = self.condition(right, next, depth + 1)? else {
            return Ok(None);
        };
        let next = if is_and { [miss, right] } else { [right, hit] };
        self.condition(left, next, depth + 1)
    }
}
