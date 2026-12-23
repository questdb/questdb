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

//! Kernels with compiled state: the automaton of a pattern, the transitions of
//! a time zone, the steps of a date format, the hash table of a set of
//! constants.
//!
//! Such an operation resolves to a [`Preparer`]: a function that builds the
//! compiled state, a [`PreparedKernel`], from the values of the operands it
//! names as its setup. The engine evaluates those operands and runs the
//! function once per [`Scope`] of them:
//!
//! - **program**, when the operands are constants: while the program parses.
//!   All drivers of all executions share the kernel, so it is `Sync`, and
//!   nothing changes it.
//! - **execution**, when an operand depends on a bind variable or another
//!   value of the execution: when the state opens
//!   ([`State::open`](crate::kernel::expr::state::State::open)), and again
//!   when it opens after a slot received another value.
//!
//! An operand that changes from row to row is no setup: the family resolves
//! such a call to another operation, or declines it.
//!
//! A kernel owns everything it keeps. A [`View`](crate::kernel::expr::view)
//! its setup read points at memory that ends with the preparation, and the
//! compiler does not see that, so the kernel copies the text.
//!
//! What a kernel writes while it runs lives in its scratch, one per state, so
//! that drivers share the kernel without locks. The state makes the scratch when
//! it opens and keeps it from batch to batch.

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{Fault, RowError};
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::registry::{Args, Cx, Scope};
use crate::kernel::expr::services::Services;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Vector;
use std::any::Any;
use std::cell::RefCell;

/// A kernel with compiled state.
pub trait PreparedKernel: Send + Sync + 'static {
    /// What the kernel writes while it runs, besides its output.
    type Scratch: 'static;

    /// Whether the kernel needs the operands its setup does not read. One
    /// whose setup decides every row, such as a NULL pattern, does not, and as
    /// Java leaves them alone then, no error of theirs counts.
    fn reads_operands(&self) -> bool {
        true
    }

    /// The scratch of a state, which charges what it allocates to
    /// `allocator`.
    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Self::Scratch>;

    /// Starts an execution, which must not see what the scratch counted or
    /// collected in the last one. Runs before the first batch of each, for one
    /// kernel after another in the order of the instructions.
    fn open(&self, _scratch: &mut Self::Scratch, _services: &Services) -> KernelResult<()> {
        Ok(())
    }

    /// Goes back to the first row of the execution, whose rows evaluate again.
    fn to_top(&self, _scratch: &mut Self::Scratch) -> KernelResult<()> {
        Ok(())
    }

    /// Computes the instruction's vector as any
    /// [`KernelFn`](crate::kernel::expr::registry::KernelFn) does. `args`
    /// holds the operands at their positions in the call; those of the setup
    /// have no values here.
    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut Self::Scratch,
        out: &mut Vector,
    ) -> KernelResult<()>;
}

/// A [`PreparedKernel`] of any type.
pub struct Prepared(Box<dyn Erased, QdbAllocator>);

/// The scratch of a [`Prepared`] kernel, once it ran.
type Scratch = Option<Box<dyn Any, QdbAllocator>>;

impl Prepared {
    pub fn new(kernel: impl PreparedKernel, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self(Box::try_new_in(kernel, allocator.clone())?))
    }
}

/// [`PreparedKernel`] without the type of its scratch.
trait Erased: Send + Sync {
    fn open(
        &self,
        scratch: &mut Scratch,
        services: &Services,
        allocator: &QdbAllocator,
    ) -> KernelResult<()>;

    fn to_top(&self, scratch: &mut Scratch) -> KernelResult<()>;

    fn reads_operands(&self) -> bool;

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut Scratch,
        allocator: &QdbAllocator,
        out: &mut Vector,
    ) -> KernelResult<()>;
}

impl<K: PreparedKernel> Erased for K {
    fn reads_operands(&self) -> bool {
        PreparedKernel::reads_operands(self)
    }

    fn open(
        &self,
        scratch: &mut Scratch,
        services: &Services,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        let scratch = match scratch {
            Some(scratch) => scratch,
            None => {
                let made = PreparedKernel::scratch(self, allocator)?;
                scratch.insert(Box::try_new_in(made, allocator.clone())?)
            }
        };
        PreparedKernel::open(self, scratch_of::<K>(scratch)?, services)
    }

    fn to_top(&self, scratch: &mut Scratch) -> KernelResult<()> {
        match scratch {
            Some(scratch) => PreparedKernel::to_top(self, scratch_of::<K>(scratch)?),
            None => Ok(()),
        }
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut Scratch,
        allocator: &QdbAllocator,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if scratch.is_none() {
            Erased::open(self, scratch, &cx.services, allocator)?;
        }
        let scratch = scratch
            .as_mut()
            .ok_or_else(|| KernelError::invalid("a kernel without its scratch"))?;
        PreparedKernel::run(self, cx, args, scratch_of::<K>(scratch)?, out)
    }
}

fn scratch_of<K: PreparedKernel>(
    scratch: &mut Box<dyn Any, QdbAllocator>,
) -> KernelResult<&mut K::Scratch> {
    scratch
        .downcast_mut::<K::Scratch>()
        .ok_or_else(|| KernelError::invalid("the scratch of another kernel"))
}

/// The arguments of a call that its setup reads, by position.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct SetupArgs(u64);

impl SetupArgs {
    /// The last bit stands for its argument and all that follow it.
    const LAST: usize = u64::BITS as usize - 1;

    /// No argument: a kernel with nothing to prepare that keeps a scratch, or
    /// does what only a prepared one may.
    pub const NONE: Self = Self(0);

    /// Argument `index` alone.
    pub const fn at(index: usize) -> Self {
        assert!(index < Self::LAST);
        Self(1 << index)
    }

    /// Argument `index` and all that follow it.
    pub const fn from(index: usize) -> Self {
        assert!(index < Self::LAST);
        Self(u64::MAX << index)
    }

    pub const fn and(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn contains(self, index: usize) -> bool {
        let bit = if index < Self::LAST {
            index
        } else {
            Self::LAST
        };
        self.0 >> bit & 1 != 0
    }
}

/// What a preparation reads besides its operands.
pub struct SetupCx<'a> {
    /// The type of the instruction's result.
    pub ty: SqlType,
    pub flags: u16,
    pub imms: &'a [i64],
    /// Allocates what the kernel keeps.
    pub allocator: &'a QdbAllocator,
    /// The data of the errors.
    pub data: RefCell<&'a mut Arena>,
    pub services: Services<'a>,
}

impl SetupCx<'_> {
    /// `error` with a copy of `data`, which the preparation does not keep.
    pub fn with_copy(&self, error: RowError, data: &[u8]) -> KernelResult<RowError> {
        let mut kept = self.data.borrow_mut();
        Ok(error.with_data(kept.store(data, 1)?))
    }

    /// Immediate `index` of the instruction.
    pub fn imm(&self, index: usize) -> KernelResult<i64> {
        self.imms
            .get(index)
            .copied()
            .ok_or_else(|| KernelError::invalid(format!("the call has no immediate {index}")))
    }
}

/// Builds a kernel from the operands of its setup, each a vector of one value
/// or, for a value list, of as many as the list has. A [`Fault::Value`] is an
/// error of the query, which the state reports when it opens.
pub type PrepareFn = fn(&SetupCx, &Args) -> Result<Prepared, Fault>;

/// How an operation prepares its kernel.
#[derive(Copy, Clone)]
pub struct Preparer {
    pub name: &'static str,
    pub prepare: PrepareFn,
    /// The arguments `prepare` reads, none of which changes from row to row.
    pub setup: SetupArgs,
    /// Whether a row of the kernel can fail.
    pub can_fail: bool,
}

/// A prepared kernel of a program: the instruction it computes, and the
/// kernel, when the program could build it.
pub struct Preparation {
    pub instr: u16,
    pub scope: Scope,
    pub kernel: Option<Prepared>,
}

/// What a state keeps for a [`Preparation`]: the kernel, unless the program
/// holds it, and the scratch.
#[derive(Default)]
pub struct DriverKernel {
    kernel: Option<Prepared>,
    scratch: Scratch,
}

impl DriverKernel {
    pub fn is_prepared(&self) -> bool {
        self.kernel.is_some()
    }

    pub fn set(&mut self, kernel: Option<Prepared>) {
        // another kernel may size its scratch differently
        self.scratch = None;
        self.kernel = kernel;
    }

    /// Starts an execution of the kernel of `preparation`.
    pub fn open(
        &mut self,
        preparation: &Preparation,
        services: &Services,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        match preparation.kernel.as_ref().or(self.kernel.as_ref()) {
            Some(Prepared(kernel)) => kernel.open(&mut self.scratch, services, allocator),
            None => Ok(()),
        }
    }

    /// Goes back to the first row of the execution.
    pub fn to_top(&mut self, preparation: &Preparation) -> KernelResult<()> {
        match preparation.kernel.as_ref().or(self.kernel.as_ref()) {
            Some(Prepared(kernel)) => kernel.to_top(&mut self.scratch),
            None => Ok(()),
        }
    }

    /// Whether the kernel of `preparation` reads its operands.
    pub fn reads_operands(&self, preparation: &Preparation) -> KernelResult<bool> {
        let Prepared(kernel) = self.kernel(preparation)?;
        Ok(kernel.reads_operands())
    }

    /// Runs the kernel of `preparation`.
    pub fn run(
        &mut self,
        preparation: &Preparation,
        cx: &mut Cx,
        args: &Args,
        allocator: &QdbAllocator,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let Prepared(kernel) = preparation
            .kernel
            .as_ref()
            .or(self.kernel.as_ref())
            .ok_or_else(|| not_prepared(preparation))?;
        kernel.run(cx, args, &mut self.scratch, allocator, out)
    }

    fn kernel<'a>(&'a self, preparation: &'a Preparation) -> KernelResult<&'a Prepared> {
        let kernel = preparation.kernel.as_ref().or(self.kernel.as_ref());
        kernel.ok_or_else(|| not_prepared(preparation))
    }
}

#[cold]
fn not_prepared(preparation: &Preparation) -> KernelError {
    KernelError::invalid(format!(
        "instruction {} is not prepared, its state is not open",
        preparation.instr
    ))
}

/// Evaluates the setup of the instruction `at` and builds its kernel, or
/// returns `None` when a value of the setup is invalid, which `memory`
/// records as the failure of row 0.
///
/// `batch` has one row and no columns: a setup reads none. `allocator`
/// allocates the kernel.
pub fn prepare(
    at: u16,
    batch: &Batch,
    evaluator: &mut Evaluator,
    memory: &mut Memory,
    allocator: &QdbAllocator,
) -> KernelResult<Option<Prepared>> {
    let instr = batch.program.instr(at as usize)?;
    let Some(preparer) = instr.op.preparer() else {
        return Err(KernelError::invalid(format!(
            "instruction {at} prepares no kernel"
        )));
    };
    let args = batch.program.args(instr);
    memory.failures.begin_root(0)?;
    for (index, &arg) in args.iter().enumerate() {
        if !preparer.setup.contains(index) {
            continue;
        }
        // SAFETY: the batch describes no columns.
        unsafe { evaluator.evaluate(arg, batch, memory) }?;
        if memory.failures.has_root_failures() {
            return Ok(None);
        }
    }
    let cx = SetupCx {
        ty: instr.ty,
        flags: instr.flags,
        imms: batch.program.imms(instr),
        allocator,
        data: RefCell::new(memory.failures.data()),
        services: batch.services,
    };
    let args = Args::of(batch.program, instr, &memory.vectors);
    match (preparer.prepare)(&cx, &args) {
        Ok(kernel) => Ok(Some(kernel)),
        Err(Fault::Kernel(error)) => Err(error),
        Err(Fault::Value(error)) => {
            memory.failures.locate(instr.position);
            memory.failures.fail(0, error)?;
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_args_cover_a_variadic_tail() {
        let tail = SetupArgs::from(1);
        assert!(!tail.contains(0));
        for index in [1, 2, 62, 63, 64, 1_000, u16::MAX as usize] {
            assert!(tail.contains(index), "{index}");
        }
        let both = SetupArgs::at(0).and(SetupArgs::at(2));
        assert_eq!(
            [true, false, true, false, false],
            [0, 1, 2, 3, 64].map(|index| both.contains(index))
        );
    }
}
