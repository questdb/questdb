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
//! share: the random sequence of the execution, and the host.
//!
//! Java evaluates a projection with such a call row by row, and the columns of
//! a row from left to right, so the first random call of row 1 draws after the
//! last of row 0. The engine evaluates column at a time, and so keeps that
//! order only where the program has one such call. A program with more of them
//! takes the first of two ways that fits:
//!
//! - Calls that every row evaluates run in a prologue: for each row, each call
//!   in order. The evaluation then reads their values like any others.
//! - Otherwise a condition decides, row by row, which calls evaluate, so the
//!   roots that hold them evaluate for one row after another. The other roots
//!   still evaluate column at a time.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::program::Program;
use crate::kernel::expr::registry::Op;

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
    /// Whether every row evaluates every call, none of which reads an operand
    /// of the row.
    is_prologue: bool,
}

impl Order {
    /// No calls.
    pub fn new(allocator: QdbAllocator) -> Self {
        Self { calls: AcVec::new_in(allocator), is_prologue: true }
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
        // the instructions to visit, and whether every row evaluates each
        let mut open: AcVec<(u16, bool)> = AcVec::new_in(allocator.clone());
        for (root, &instr) in program.roots().iter().enumerate() {
            open.push((instr, true))?;
            while let Some(&(at, is_always)) = open.as_slice().last() {
                open.truncate(open.len() - 1);
                let instr = program.instr(at as usize)?;
                let args = program.args(instr);
                if let Op::Ordered(_) = instr.op {
                    let is_leaf = (0..args.len()).all(|index| instr.op.is_setup(index));
                    order.is_prologue &= is_always && is_leaf;
                    order.calls.push(Call { root: root as u16, instr: at })?;
                }
                // the stack pops the operand a row evaluates first, first
                let mut visit = |index: usize| -> KernelResult<()> {
                    let &arg = args
                        .get(index)
                        .ok_or_else(|| KernelError::invalid("an operand past the last"))?;
                    if !instr.op.is_setup(index) {
                        let is_always = is_always && always_evaluates(&instr.op, index);
                        open.push((arg, is_always))?;
                    }
                    Ok(())
                };
                match instr.op {
                    // the LET of the value evaluates it
                    Op::Ref => {}
                    Op::Reversed(_) => (0..args.len()).try_for_each(visit)?,
                    Op::Guarded { first, .. } => {
                        let first = first as usize;
                        (0..args.len())
                            .rev()
                            .filter(|&index| index != first)
                            .try_for_each(&mut visit)?;
                        visit(first)?;
                    }
                    _ => (0..args.len()).rev().try_for_each(visit)?,
                }
            }
        }
        Ok(order)
    }

    pub fn calls(&self) -> &[Call] {
        &self.calls
    }

    /// Whether the calls run before the evaluation, row by row.
    pub fn is_prologue(&self) -> bool {
        self.is_prologue && self.calls.len() > 1
    }

    /// Whether the roots of the calls evaluate row by row.
    pub fn is_by_row(&self) -> bool {
        !self.is_prologue && self.calls.len() > 1
    }

    /// The indexes of the roots with a call.
    pub fn roots(&self) -> impl Iterator<Item = u16> + '_ {
        self.calls
            .iter()
            .enumerate()
            .filter(|&(at, call)| at == 0 || self.calls[at - 1].root != call.root)
            .map(|(_, call)| call.root)
    }

    pub fn has_root(&self, root: u16) -> bool {
        self.calls
            .binary_search_by_key(&root, |call| call.root)
            .is_ok()
    }
}

/// Whether every row that evaluates `op` evaluates its operand `index`.
fn always_evaluates(op: &Op, index: usize) -> bool {
    match op {
        Op::And | Op::Or | Op::Case { .. } | Op::Coalesce { .. } | Op::Choose { .. } => index == 0,
        Op::Guarded { first, .. } => index == *first as usize,
        _ => true,
    }
}
