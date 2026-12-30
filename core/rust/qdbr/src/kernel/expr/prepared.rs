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

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::draws::{Numbers, Places};
use crate::kernel::expr::errors::{Fault, RowError};
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::ops::time::buckets::FixedBuckets;
use crate::kernel::expr::program::Program;
use crate::kernel::expr::registers::vector_mut;
use crate::kernel::expr::registry::{Args, Cx, Scope};
use crate::kernel::expr::services::Services;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Vector};
use crate::kernel::lists::Excess;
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

    /// Releases per-execution resources held in `scratch`, freeing reusable memory while `excess`
    /// asks. Returns whether the boxed scratch stays for the next execution.
    fn renew(&self, _scratch: &mut Self::Scratch, _excess: &mut Excess) -> bool {
        false
    }

    /// What the kernel has counted over its rows, for one that does: where a piece of a batch
    /// evaluates again, the state puts back what it was before.
    fn count<'a>(&self, _scratch: &'a mut Self::Scratch) -> Option<&'a mut i64> {
        None
    }

    /// How many numbers of the random sequence a value takes, for a kernel every value of
    /// which takes as many, and none fails.
    fn numbers(&self) -> Option<u16> {
        None
    }

    /// The buckets of the timestamps `first` and `last`, for a kernel that rounds each timestamp
    /// down to the start of its bucket, if all buckets between the two have the same width.
    fn fixed_buckets(&self, _first: i64, _last: i64) -> Option<FixedBuckets> {
        None
    }

    /// Computes the vector as [`PreparedKernel::run`] does, for a kernel with
    /// [`PreparedKernel::numbers`]: from those of `numbers` at the `places` of the rows,
    /// and leaves the sequence where it is.
    fn draw(&self, _: &Cx, _numbers: &Numbers, _: Places, _: &mut Vector) -> KernelResult<()> {
        Err(KernelError::invalid("a kernel that draws from no place"))
    }

    /// Computes the instruction's vector as any
    /// [`KernelFn`](crate::kernel::expr::registry::KernelFn) does. `args`
    /// holds the operands at their positions in the call; those of the setup
    /// have no values here. A text of the vector lies in the arena of `cx`, in that of an
    /// operand or in the kernel, never in `scratch`, which the next batch writes.
    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut Self::Scratch,
        out: &mut Vector,
    ) -> KernelResult<()>;

    /// Computes the vector as [`PreparedKernel::run`] does, from the column `desc` of the
    /// batch, its number `column`: for a kernel whose [`Preparer`] names an argument that it
    /// reads there.
    ///
    /// # Safety
    /// As for [`load`](crate::kernel::expr::input::load).
    unsafe fn run_on(
        &self,
        _desc: &ColumnDesc,
        _column: u32,
        _: &mut Cx,
        _scratch: &mut Self::Scratch,
        _: &mut Vector,
    ) -> KernelResult<()> {
        Err(KernelError::invalid("a kernel that reads no column"))
    }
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

    fn renew(&self, scratch: &mut Scratch, excess: &mut Excess);

    fn count<'a>(&self, scratch: &'a mut Scratch) -> KernelResult<Option<&'a mut i64>>;

    fn reads_operands(&self) -> bool;

    fn numbers(&self) -> Option<u16>;

    fn fixed_buckets(&self, first: i64, last: i64) -> Option<FixedBuckets>;

    fn draw(
        &self,
        cx: &Cx,
        numbers: &Numbers,
        places: Places,
        out: &mut Vector,
    ) -> KernelResult<()>;

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut Scratch,
        allocator: &QdbAllocator,
        out: &mut Vector,
    ) -> KernelResult<()>;

    /// # Safety
    /// As for [`PreparedKernel::run_on`].
    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        scratch: &mut Scratch,
        allocator: &QdbAllocator,
        out: &mut Vector,
    ) -> KernelResult<()>;
}

impl<K: PreparedKernel> Erased for K {
    fn reads_operands(&self) -> bool {
        PreparedKernel::reads_operands(self)
    }

    fn numbers(&self) -> Option<u16> {
        PreparedKernel::numbers(self)
    }

    fn fixed_buckets(&self, first: i64, last: i64) -> Option<FixedBuckets> {
        PreparedKernel::fixed_buckets(self, first, last)
    }

    fn draw(
        &self,
        cx: &Cx,
        numbers: &Numbers,
        places: Places,
        out: &mut Vector,
    ) -> KernelResult<()> {
        PreparedKernel::draw(self, cx, numbers, places, out)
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

    fn renew(&self, scratch: &mut Scratch, excess: &mut Excess) {
        if let Some(boxed) = scratch.as_mut() {
            if let Ok(inner) = scratch_of::<K>(boxed) {
                if PreparedKernel::renew(self, inner, excess) {
                    return;
                }
            }
            *scratch = None;
        }
    }

    fn count<'a>(&self, scratch: &'a mut Scratch) -> KernelResult<Option<&'a mut i64>> {
        Ok(match scratch {
            Some(scratch) => PreparedKernel::count(self, scratch_of::<K>(scratch)?),
            None => None,
        })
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

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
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
        // SAFETY: forwarded to the caller.
        unsafe { PreparedKernel::run_on(self, desc, column, cx, scratch_of::<K>(scratch)?, out) }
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

    pub const fn bits(self) -> u64 {
        self.0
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
    pub prepare: PrepareFn,
    /// The arguments `prepare` reads, none of which changes from row to row.
    pub setup: SetupArgs,
    /// Whether a row of the kernel can fail, or leaves a trace, as one that is counted does: the
    /// kernel then sees the rows that a reader needs, and no others.
    pub can_fail: bool,
    /// Whether the kernel computes the SYMBOL of its argument, a STRING.
    pub is_interning: bool,
    /// The argument that the kernel reads from the column of the batch if it is one, see
    /// [`PreparedKernel::run_on`], so that no batch evaluates it. The setup reads the others.
    pub column: Option<u8>,
    /// Whether the kernel [cuts](KernelError::cut) a piece whose rows take long.
    pub may_cut: bool,
    /// Whether the kernel tests a bare VARCHAR column against a compile-time NULL constant,
    /// enabling direct aux-header NULL checks in [`crate::kernel::expr::filter`].
    pub is_varchar_null: bool,
}

impl Preparer {
    /// A preparer that reads the arguments `setup`, for a kernel no row of which fails.
    pub const fn new(prepare: PrepareFn, setup: SetupArgs) -> Self {
        Self {
            prepare,
            setup,
            can_fail: false,
            is_interning: false,
            column: None,
            may_cut: false,
            is_varchar_null: false,
        }
    }

    /// The preparer of a kernel that may cut a piece.
    pub const fn cutting(self) -> Self {
        Self { may_cut: true, ..self }
    }

    /// The preparer of a kernel that can read its argument `index` from a column.
    pub const fn on_column(self, index: u8) -> Self {
        Self { column: Some(index), ..self }
    }

    /// Marks a prepared equality kernel that tests a bare VARCHAR column against a compile-time
    /// NULL constant.
    pub const fn varchar_null(self) -> Self {
        Self { is_varchar_null: true, ..self }
    }

    /// The preparer of a kernel some of whose rows may fail.
    pub const fn failing(prepare: PrepareFn, setup: SetupArgs) -> Self {
        Self { can_fail: true, ..Self::new(prepare, setup) }
    }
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
    /// What the kernel had counted before the piece, see [`PreparedKernel::count`].
    count: i64,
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

    /// Releases per-execution state, keeping reusable scratch for program-scoped kernels unless
    /// `excess` asks to free it.
    pub fn renew(&mut self, preparation: &Preparation, excess: &mut Excess) {
        self.count = 0;
        if self.kernel.is_some() {
            self.set(None);
            return;
        }
        match preparation.kernel.as_ref() {
            Some(Prepared(kernel)) => kernel.renew(&mut self.scratch, excess),
            None => self.scratch = None,
        }
    }

    /// Notes what the kernel of `preparation` counted so far.
    pub fn mark(&mut self, preparation: &Preparation) -> KernelResult<()> {
        if let Some(Prepared(kernel)) = preparation.kernel.as_ref().or(self.kernel.as_ref()) {
            let count = kernel.count(&mut self.scratch)?;
            self.count = count.map_or(0, |count| *count);
        }
        Ok(())
    }

    /// Goes back to the last [`DriverKernel::mark`], as the rows since then evaluate again.
    pub fn rewind(&mut self, preparation: &Preparation) -> KernelResult<()> {
        if let Some(Prepared(kernel)) = preparation.kernel.as_ref().or(self.kernel.as_ref()) {
            if let Some(count) = kernel.count(&mut self.scratch)? {
                *count = self.count;
            }
        }
        Ok(())
    }

    /// Whether the kernel of `preparation` reads its operands.
    pub fn reads_operands(&self, preparation: &Preparation) -> KernelResult<bool> {
        let Prepared(kernel) = self.kernel(preparation)?;
        Ok(kernel.reads_operands())
    }

    /// See [`PreparedKernel::numbers`].
    pub fn numbers(&self, preparation: &Preparation) -> KernelResult<Option<u16>> {
        let Prepared(kernel) = self.kernel(preparation)?;
        Ok(kernel.numbers())
    }

    /// See [`PreparedKernel::fixed_buckets`].
    pub fn fixed_buckets(
        &self,
        preparation: &Preparation,
        first: i64,
        last: i64,
    ) -> Option<FixedBuckets> {
        let Prepared(kernel) = self.kernel(preparation).ok()?;
        kernel.fixed_buckets(first, last)
    }

    /// See [`PreparedKernel::draw`].
    pub fn draw(
        &self,
        preparation: &Preparation,
        cx: &Cx,
        numbers: &Numbers,
        places: Places,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let Prepared(kernel) = self.kernel(preparation)?;
        kernel.draw(cx, numbers, places, out)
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

    /// See [`PreparedKernel::run_on`].
    ///
    /// # Safety
    /// As there.
    pub unsafe fn run_on(
        &mut self,
        preparation: &Preparation,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        allocator: &QdbAllocator,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let Prepared(kernel) = preparation
            .kernel
            .as_ref()
            .or(self.kernel.as_ref())
            .ok_or_else(|| not_prepared(preparation))?;
        // SAFETY: forwarded to the caller.
        unsafe { kernel.run_on(desc, column, cx, &mut self.scratch, allocator, out) }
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
    let program = batch.program;
    let args = program.args(instr);
    memory.failures.begin_root(0)?;
    // Clears every vector aliased to a temporary list `OwnedVector` before `lists` drops on
    // any exit path (normal return, setup cell failure, OOM, or unwind).
    struct ListGuard<'a> {
        program: &'a Program,
        args: &'a [u16],
        memory: &'a mut Memory,
        lists: AcVec<OwnedVector>,
    }

    impl Drop for ListGuard<'_> {
        fn drop(&mut self) {
            for &arg in self.args {
                if self
                    .program
                    .instr(arg as usize)
                    .is_ok_and(|instr| instr.op.is_list())
                {
                    if let Ok(vector) = vector_mut(&mut self.memory.registers.vectors, arg) {
                        vector.clear();
                    }
                }
            }
        }
    }

    let prepared = {
        // no register has room for a list
        let mut guard = ListGuard {
            program,
            args,
            memory: &mut *memory,
            lists: AcVec::new_in(allocator.clone()),
        };
        for (index, &arg) in args.iter().enumerate() {
            if !preparer.setup.contains(index) {
                continue;
            }
            if program.instr(arg as usize)?.op.is_list() {
                guard.lists.reserve(1)?;
                let values = evaluator.read_list(arg, batch, guard.memory)?;
                guard.lists.push(values)?;
                continue;
            }
            evaluator.evaluate_setup(arg, batch, guard.memory)?;
            if guard.memory.failures.has_root_failures() {
                return Ok(None);
            }
        }
        let Memory { registers, failures, .. } = &mut *guard.memory;
        let cx = SetupCx {
            ty: instr.ty,
            flags: instr.flags,
            imms: program.imms(instr),
            allocator,
            data: RefCell::new(failures.data()),
            services: batch.services,
        };
        (preparer.prepare)(&cx, &Args::of(program, instr, &registers.vectors))
    };
    match prepared {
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
